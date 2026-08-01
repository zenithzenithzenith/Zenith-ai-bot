import asyncio
import json
import logging
import os
import re
import time

# 在 import litellm 前设置环境变量，禁掉远程价格表抓取与 telemetry
os.environ["LITELLM_LOCAL_MODEL_COST_MAP"] = "True"
os.environ["LITELLM_TELEMETRY"] = "False"

import litellm
import config
import database

logger = logging.getLogger(__name__)

litellm.telemetry = False
litellm.suppress_debug_info = True


def extract_json(text: str) -> dict | list | None:
    """从 LLM 返回文本中提取 JSON"""
    if not text:
        return None
    text = text.strip()
    match = re.search(r"(\{.*\}|\[.*\])", text, re.DOTALL)
    if match:
        try:
            return json.loads(match.group(1))
        except Exception:
            pass
    try:
        return json.loads(text)
    except Exception:
        return None


def call_llm(prompt: str, system_prompt: str, llm_cfg: dict) -> tuple[str, int]:
    """同步调用 LLM，返回 (内容文本, 消耗token数)，超时 120s，最多重试 2 次 (间隔 3s)"""
    api_key = llm_cfg.get("api_key", "").strip()
    if not api_key:
        raise ValueError("LLM API Key 未配置，请在 .env 文件中配置 LLM_API_KEY")

    model_name = llm_cfg.get("model", "mimo-v2.5")
    if not (model_name.startswith("openai/") or "/" in model_name):
        model_name = f"openai/{model_name}"

    api_base = llm_cfg.get("base_url", "")

    messages = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": prompt},
    ]

    last_err = None
    for attempt in range(2):
        try:
            response = litellm.completion(
                model=model_name,
                api_key=api_key,
                api_base=api_base,
                messages=messages,
                temperature=0.2,
                timeout=120,
            )
            content = response.choices[0].message.content or ""
            usage = getattr(response, "usage", None)
            token_used = 0
            if usage:
                token_used = getattr(usage, "total_tokens", 0) or (
                    getattr(usage, "prompt_tokens", 0) + getattr(usage, "completion_tokens", 0)
                )
            return content, token_used
        except Exception as e:
            last_err = e
            logger.warning(f"LLM 第 {attempt+1} 次调用异常 (超时 120s 限制): {e}")
            if attempt == 0:
                time.sleep(3)

    raise RuntimeError(f"LLM 经过 2 次重试后依旧失败: {last_err}")


async def run_ai_filter(articles: list[dict], run_id: str) -> list[dict]:
    """
    输入：文章列表（含 id/title/url/published_at/content_snippet）
    输出：经过筛选+分档+摘要的文章列表（每篇含 tier 和 summary）
    如发生不可修复的异常，引发异常由上层标记 run 状态为 failed
    """
    if not articles:
        database.update_run(run_id, token_used=0, filtered_count=0, t1_count=0, t2_count=0)
        return []

    llm_cfg = config.get_llm_config()
    filter_cfg = config.get_filter_config()
    total_tokens = 0

    # 预处理：为每篇文章补全 id
    for art in articles:
        if not art.get("id"):
            art["id"] = database.get_md5(art.get("url", ""))

    # ==================== 第一步：AI 剔除 ====================
    raw_rules = filter_cfg.get("exclude_rules", [])
    exclude_rules = [
        r.strip() for r in raw_rules
        if r and isinstance(r, str) and r.strip() and r.strip() not in ("\ufffd", "")
    ]

    step1_articles = []
    if not exclude_rules:
        logger.info("剔除规则为空，跳过 AI 剔除步骤，保留所有文章")
        step1_articles = list(articles)
    else:
        logger.info(f"开始第一步（AI 剔除），当前剔除规则: {exclude_rules}")
        batch_size = 50
        for i in range(0, len(articles), batch_size):
            batch = articles[i : i + batch_size]
            batch_input = [
                {"id": a["id"], "title": a["title"], "snippet": a.get("content_snippet", "")[:300]}
                for a in batch
            ]

            sys_prompt = "你是一个专业的资讯筛选助手。请严格根据用户提供的剔除规则对文章进行判断，并返回 JSON。"
            user_prompt = f"""根据以下剔除规则，从文章列表中移除符合规则的文章，返回剩余文章的 id 列表。
剔除规则：{json.dumps(exclude_rules, ensure_ascii=False)}
注意：规则之外的文章一律保留，不得自行扩大剔除范围。

请以 JSON 格式输出，格式：
{{"remaining_ids": ["id1", "id2"]}}

文章列表：
{json.dumps(batch_input, ensure_ascii=False)}
"""
            resp_text, tokens = await asyncio.to_thread(call_llm, user_prompt, sys_prompt, llm_cfg)
            total_tokens += tokens

            data = extract_json(resp_text)
            remaining_ids = None
            if isinstance(data, dict):
                remaining_ids = data.get("remaining_ids")

            if isinstance(remaining_ids, list):
                remaining_set = set(remaining_ids)
                kept = [a for a in batch if a["id"] in remaining_set]
                step1_articles.extend(kept)
            else:
                logger.warning("AI 剔除解析失败，保留本批次所有文章")
                step1_articles.extend(batch)

    logger.info(f"第一步（AI 剔除）完成，剔除前 {len(articles)} 篇，剔除后剩余 {len(step1_articles)} 篇")

    if not step1_articles:
        database.update_run(run_id, token_used=total_tokens, filtered_count=0, t1_count=0, t2_count=0)
        return []

    # ==================== 第二步：T1/T2 分档 ====================
    tier_preference = filter_cfg.get("tier_rules") or filter_cfg.get("filter_preferences", "")
    logger.info(f"开始第二步（T1/T2 分档），用户偏好: '{tier_preference}'")

    step2_articles = list(step1_articles)
    batch_size = 50

    for i in range(0, len(step2_articles), batch_size):
        batch = step2_articles[i : i + batch_size]
        batch_input = [
            {"id": a["id"], "title": a["title"], "snippet": a.get("content_snippet", "")[:300]}
            for a in batch
        ]

        sys_prompt = "你是一个专业的资讯分类助手。请将文章划分为 T1 或 T2 两档，并返回 JSON。"
        user_prompt = f"""请将以下文章分为 T1（重要/值得优先阅读）和 T2（一般资讯）两档。
若用户提供了偏好描述则参考，否则由你自行判断。
用户偏好：{tier_preference}
要求：所有文章必须归入 T1 或 T2，不得删除任何文章。

请以 JSON 格式输出，格式：
{{"classifications": [{{"id": "id1", "tier": "T1"}}, {{"id": "id2", "tier": "T2"}}]}}

文章列表：
{json.dumps(batch_input, ensure_ascii=False)}
"""
        resp_text, tokens = await asyncio.to_thread(call_llm, user_prompt, sys_prompt, llm_cfg)
        total_tokens += tokens

        data = extract_json(resp_text)
        classifications_map = {}
        if isinstance(data, dict) and isinstance(data.get("classifications"), list):
            for item in data["classifications"]:
                if isinstance(item, dict) and "id" in item and "tier" in item:
                    classifications_map[item["id"]] = str(item["tier"]).upper()

        for a in batch:
            assigned_tier = classifications_map.get(a["id"], "T2")
            if assigned_tier not in ("T1", "T2"):
                assigned_tier = "T2"
            a["tier"] = assigned_tier

    # ==================== 第三步：摘要生成 ====================
    logger.info("开始第三步（摘要生成）")
    for i in range(0, len(step2_articles), batch_size):
        batch = step2_articles[i : i + batch_size]
        batch_input = [
            {"id": a["id"], "title": a["title"], "snippet": a.get("content_snippet", "")[:400]}
            for a in batch
        ]

        sys_prompt = "你是一个专业的资讯摘要助手。请为每篇文章生成一句话中文摘要，并返回 JSON。"
        user_prompt = f"""为每篇文章生成一句话中文摘要（30字以内），只描述文章核心内容，不加评价。

请以 JSON 格式输出，格式：
{{"summaries": [{{"id": "id1", "summary": "摘要内容..."}}, {{"id": "id2", "summary": "摘要内容..."}}]}}

文章列表：
{json.dumps(batch_input, ensure_ascii=False)}
"""
        resp_text, tokens = await asyncio.to_thread(call_llm, user_prompt, sys_prompt, llm_cfg)
        total_tokens += tokens

        data = extract_json(resp_text)
        summary_map = {}
        if isinstance(data, dict) and isinstance(data.get("summaries"), list):
            for item in data["summaries"]:
                if isinstance(item, dict) and "id" in item and "summary" in item:
                    summary_map[item["id"]] = str(item["summary"]).strip()

        for a in batch:
            summary_text = summary_map.get(a["id"]) or a["title"]
            if len(summary_text) > 50:
                summary_text = summary_text[:50]
            a["summary"] = summary_text

    # ==================== 更新数据库 ====================
    t1_count = 0
    t2_count = 0

    for a in step2_articles:
        database.update_article(a["id"], tier=a["tier"], summary=a["summary"])
        if a["tier"] == "T1":
            t1_count += 1
        elif a["tier"] == "T2":
            t2_count += 1

    filtered_count = len(step2_articles)
    database.update_run(
        run_id,
        token_used=total_tokens,
        filtered_count=filtered_count,
        t1_count=t1_count,
        t2_count=t2_count,
    )

    logger.info(
        f"AI 筛选完成：剩余文章 {filtered_count} 篇 (T1: {t1_count}, T2: {t2_count})，共消耗 {total_tokens} tokens"
    )
    return step2_articles
