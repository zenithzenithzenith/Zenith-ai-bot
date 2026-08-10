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


async def run_ai_filter(articles: list[dict], run_id: str, override_filter_cfg: dict = None) -> list[dict]:
    """
    输入：文章列表（含 id/title/url/published_at/content_snippet）
    输出：经过筛选+分档+摘要的文章列表（每篇含 tier 和 summary）
    override_filter_cfg: 可选，运行时覆盖的筛选偏好（试运行 custom 用）
    如发生不可修复的异常，引发异常由上层标记 run 状态为 failed
    """
    if not articles:
        database.update_run(run_id, token_used=0, filtered_count=0, t1_count=0, t2_count=0)
        return []

    llm_cfg = config.get_llm_config()
    filter_cfg = override_filter_cfg or config.get_filter_config()
    total_tokens = 0

    # 预处理：为每篇文章补全 id
    for art in articles:
        if not art.get("id"):
            art["id"] = database.get_md5(art.get("url", ""))

    # ==================== 并发 LLM 辅助函数 ====================
    _sem = asyncio.Semaphore(2)   # 同时最多 2 个 LLM 请求在飞
    _last_call = {"ts": 0.0}     # 上一次调用完成时间

    async def _call_llm_rate_limited(prompt: str, sys_prompt: str, cfg: dict) -> tuple[str, int]:
        """带并发信号量和速率限制的 LLM 调用"""
        async with _sem:
            now = time.monotonic()
            gap = now - _last_call["ts"]
            if gap < 5.0:
                await asyncio.sleep(5.0 - gap)
            result = await asyncio.to_thread(call_llm, prompt, sys_prompt, cfg)
            _last_call["ts"] = time.monotonic()
            return result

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

        # 构建所有批次
        step1_batches = []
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
            step1_batches.append({
                "batch": batch,
                "sys_prompt": sys_prompt,
                "user_prompt": user_prompt,
            })

        # 并发调用所有批次
        step1_tasks = [
            _call_llm_rate_limited(b["user_prompt"], b["sys_prompt"], llm_cfg)
            for b in step1_batches
        ]
        step1_results = await asyncio.gather(*step1_tasks, return_exceptions=True)

        for idx, result in enumerate(step1_results):
            batch = step1_batches[idx]["batch"]
            if isinstance(result, Exception):
                logger.warning(f"AI 剔除批次 {idx} 异常: {result}，保留本批次所有文章")
                step1_articles.extend(batch)
                continue
            resp_text, tokens = result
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

    # ==================== 第二步：T1/T2 分档 + 摘要生成（合并） ====================
    tier_preference = filter_cfg.get("tier_rules") or filter_cfg.get("filter_preferences", "")
    logger.info(f"开始第二步（T1/T2 分档 + 摘要生成），用户偏好: '{tier_preference}'")

    step2_articles = list(step1_articles)
    batch_size = 50

    # 构建所有批次
    step2_batches = []
    for i in range(0, len(step2_articles), batch_size):
        batch = step2_articles[i : i + batch_size]
        batch_input = [
            {"id": a["id"], "title": a["title"], "snippet": a.get("content_snippet", "")[:400]}
            for a in batch
        ]
        sys_prompt = "你是一个专业的资讯分类与摘要助手。请将文章划分为 T1 或 T2 两档，并为每篇生成一句话中文摘要，返回 JSON。"
        user_prompt = f"""请将以下文章分为 T1（重要/值得优先阅读）和 T2（一般资讯）两档，并为每篇文章生成一句话中文摘要（30字以内，只描述核心内容，不加评价）。
若用户提供了偏好描述则参考，否则由你自行判断。
用户偏好：{tier_preference}
要求：所有文章必须归入 T1 或 T2，不得删除任何文章。

请以 JSON 格式输出，格式：
{{"classifications": [{{"id": "id1", "tier": "T1", "summary": "摘要内容..."}}, {{"id": "id2", "tier": "T2", "summary": "摘要内容..."}}]}}

文章列表：
{json.dumps(batch_input, ensure_ascii=False)}
"""
        step2_batches.append({
            "batch": batch,
            "sys_prompt": sys_prompt,
            "user_prompt": user_prompt,
        })

    # 并发调用所有批次
    step2_tasks = [
        _call_llm_rate_limited(b["user_prompt"], b["sys_prompt"], llm_cfg)
        for b in step2_batches
    ]
    step2_results = await asyncio.gather(*step2_tasks, return_exceptions=True)

    for idx, result in enumerate(step2_results):
        batch = step2_batches[idx]["batch"]
        if isinstance(result, Exception):
            logger.warning(f"分档+摘要批次 {idx} 异常: {result}，本批次全部归 T2")
            for a in batch:
                a["tier"] = "T2"
                a["summary"] = a["title"][:50]
            continue
        resp_text, tokens = result
        total_tokens += tokens

        data = extract_json(resp_text)
        classifications_map = {}
        summary_map = {}
        if isinstance(data, dict) and isinstance(data.get("classifications"), list):
            for item in data["classifications"]:
                if isinstance(item, dict) and "id" in item:
                    if "tier" in item:
                        classifications_map[item["id"]] = str(item["tier"]).upper()
                    if "summary" in item:
                        summary_map[item["id"]] = str(item["summary"]).strip()

        for a in batch:
            assigned_tier = classifications_map.get(a["id"], "T2")
            if assigned_tier not in ("T1", "T2"):
                assigned_tier = "T2"
            a["tier"] = assigned_tier
            summary_text = summary_map.get(a["id"]) or a["title"]
            if len(summary_text) > 50:
                summary_text = summary_text[:50]
            a["summary"] = summary_text

    # ==================== 篇数限制检查 ====================
    t1_min = filter_cfg.get("t1_min")
    t1_max = filter_cfg.get("t1_max")
    t2_min = filter_cfg.get("t2_min")
    t2_max = filter_cfg.get("t2_max")

    limit_warnings = []

    t1_articles_list = [a for a in step2_articles if a.get("tier") == "T1"]
    t2_articles_list = [a for a in step2_articles if a.get("tier") != "T1"]

    # 软下限：仅 warning，永不阻断运行
    if t1_min is not None and len(t1_articles_list) < int(t1_min):
        msg = f"T1 仅 {len(t1_articles_list)} 篇，低于建议下限 {int(t1_min)} 篇"
        logger.warning(msg)
        limit_warnings.append({"t1_low": msg})

    if t2_min is not None and len(t2_articles_list) < int(t2_min):
        msg = f"T2 仅 {len(t2_articles_list)} 篇，低于建议下限 {int(t2_min)} 篇"
        logger.warning(msg)
        limit_warnings.append({"t2_low": msg})

    # 硬上限截断：超出的文章标记 _truncated，不进后续推送
    if t1_max is not None and len(t1_articles_list) > int(t1_max):
        t1_max_int = int(t1_max)
        logger.info(f"T1 硬上限截断: {len(t1_articles_list)} → {t1_max_int} 篇")
        for a in t1_articles_list[t1_max_int:]:
            a["_truncated"] = True

    if t2_max is not None and len(t2_articles_list) > int(t2_max):
        t2_max_int = int(t2_max)
        logger.info(f"T2 硬上限截断: {len(t2_articles_list)} → {t2_max_int} 篇")
        for a in t2_articles_list[t2_max_int:]:
            a["_truncated"] = True

    # active_articles: 参与推送的文章（未被截断的）
    active_articles = [a for a in step2_articles if not a.get("_truncated")]
    # 清理临时标记
    for a in step2_articles:
        a.pop("_truncated", None)

    # ==================== 更新数据库 ====================
    # 全量 step2_articles 都写入 DB（含被截断的，供用户回看）
    t1_count = 0
    t2_count = 0
    for a in step2_articles:
        database.update_article(a["id"], tier=a["tier"], summary=a.get("summary", ""))
        if a["tier"] == "T1":
            t1_count += 1
        elif a["tier"] == "T2":
            t2_count += 1

    # active 中 T1/T2 计数（推送用）
    active_t1 = len([a for a in active_articles if a.get("tier") == "T1"])
    active_t2 = len([a for a in active_articles if a.get("tier") != "T1"])

    warnings_json = json.dumps(limit_warnings, ensure_ascii=False) if limit_warnings else ""

    database.update_run(
        run_id,
        token_used=total_tokens,
        filtered_count=len(active_articles),
        t1_count=active_t1,
        t2_count=active_t2,
        limit_warnings=warnings_json,
    )

    logger.info(
        f"AI 筛选完成：总篇数 {len(step2_articles)}，推送 {len(active_articles)} 篇 (T1: {active_t1}, T2: {active_t2})，共消耗 {total_tokens} tokens"
    )
    if limit_warnings:
        logger.warning(f"篇数限制提醒: {limit_warnings}")

    return active_articles
