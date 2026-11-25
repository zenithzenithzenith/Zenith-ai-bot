import asyncio
import json
import logging
import os
import re
import time
from collections import defaultdict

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

    model_name = config.get_llm_model_for_litellm()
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


def _balanced_truncate(articles: list[dict], max_count: int) -> tuple[list[dict], list[dict]]:
    """
    信源均衡截断算法：
    1. 每个信源保底 1 篇（名额足够时）
    2. 剩余名额按各信源剩余文章数比例分配
    3. 信源内部按原始顺序（RSS 顺序）取前 N 篇
    返回 (保留的文章列表, 被截断的文章列表)
    """
    if max_count is None or len(articles) <= max_count:
        return articles, []

    # 按信源分组，保留原始顺序
    source_groups: dict[str, list[dict]] = defaultdict(list)
    for a in articles:
        source_groups[a.get("source_name", "Unknown")].append(a)

    active_sources = {s: arts for s, arts in source_groups.items() if arts}
    num_sources = len(active_sources)

    if num_sources == 0:
        return [], articles

    kept: list[dict] = []

    # 名额不够给每个信源都分 1 篇：按信源出现顺序取前 max_count 个
    if num_sources >= max_count:
        count = 0
        for s, arts in active_sources.items():
            if count < max_count:
                kept.append(arts[0])
                count += 1
        kept_ids = set(a["id"] for a in kept)
        truncated = [a for a in articles if a["id"] not in kept_ids]
        return kept, truncated

    # 正常情况：每个信源 1 篇保底 + 按比例分配剩余
    remaining_arts: dict[str, list[dict]] = {}
    for s, arts in active_sources.items():
        kept.append(arts[0])
        if len(arts) > 1:
            remaining_arts[s] = arts[1:]

    remaining_slots = max_count - len(kept)
    total_remaining = sum(len(arts) for arts in remaining_arts.values())

    if remaining_slots > 0 and total_remaining > 0 and remaining_arts:
        allocations: dict[str, int] = {}
        allocated_total = 0
        for s, arts in remaining_arts.items():
            alloc = (remaining_slots * len(arts)) // total_remaining
            allocations[s] = min(alloc, len(arts))
            allocated_total += allocations[s]

        # 分配余数（剩余的名额给文章最多的信源）
        leftover = remaining_slots - allocated_total
        if leftover > 0:
            sorted_sources = sorted(
                remaining_arts.keys(),
                key=lambda s: len(remaining_arts[s]),
                reverse=True,
            )
            for s in sorted_sources:
                if leftover <= 0:
                    break
                if allocations[s] < len(remaining_arts[s]):
                    allocations[s] += 1
                    leftover -= 1

        for s, arts in remaining_arts.items():
            n = allocations.get(s, 0)
            kept.extend(arts[:n])

    kept_ids = set(a["id"] for a in kept)
    truncated = [a for a in articles if a["id"] not in kept_ids]
    return kept, truncated


async def run_ai_filter(articles: list[dict], run_id: str, override_filter_cfg: dict = None) -> list[dict]:
    """
    输入：文章列表（含 id/title/url/published_at/content_snippet/source_name）
    输出：经过筛选+分档+摘要的文章列表（每篇含 tier 和 summary）
    override_filter_cfg: 可选，运行时覆盖的筛选偏好（试运行 custom 用）

    新三步流程：
    1. AI 剔除 + T1/T2 分档（合并为一次 LLM 调用，不生成摘要）
    2. 信源均衡截断（纯算法，保证每个信源至少 1 篇）
    3. 摘要生成（仅对截断后保留的文章）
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

    # ==================== 预截断：每信源 AI 处理上限 ====================
    feeds_config = config.get_feeds()
    source_limits: dict[str, int] = {}
    for f in feeds_config:
        name = f.get("name")
        max_art = f.get("max_articles")
        if name and max_art is not None:
            try:
                source_limits[name] = int(max_art)
            except (ValueError, TypeError):
                pass

    if source_limits:
        pre_filtered_out: list[dict] = []
        kept_articles: list[dict] = []
        source_counts: dict[str, list[dict]] = defaultdict(list)
        for a in articles:
            source_counts[a.get("source_name", "Unknown")].append(a)

        for src, arts in source_counts.items():
            limit = source_limits.get(src)
            if limit is not None and len(arts) > limit:
                kept_articles.extend(arts[:limit])
                pre_filtered_out.extend(arts[limit:])
                logger.info(f"信源 [{src}] 预截断: {len(arts)} → {limit} 篇（超出 {len(arts) - limit} 篇不送 AI）")
            else:
                kept_articles.extend(arts)

        # 被预截断的文章写入 DB（tier=null，供回看，不推送）
        for a in pre_filtered_out:
            database.update_article(a["id"], tier=None, summary="")

        truncated_count = len(pre_filtered_out)
        if truncated_count > 0:
            logger.info(f"预截断完成: {len(articles)} → {len(kept_articles)} 篇（{truncated_count} 篇不送 AI）")
        articles = kept_articles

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

    # ==================== 第一步：AI 剔除 + T1/T2 分档（合并） ====================
    raw_rules = filter_cfg.get("exclude_rules", [])
    exclude_rules = [
        r.strip() for r in raw_rules
        if r and isinstance(r, str) and r.strip() and r.strip() not in ("\ufffd", "")
    ]

    tier_preference = filter_cfg.get("tier_rules") or filter_cfg.get("filter_preferences", "")
    interest_focus = (filter_cfg.get("interest_focus") or "").strip()
    logger.info(f"开始第一步（AI 剔除 + T1/T2 分档），剔除规则: {exclude_rules}，关注领域: '{interest_focus}'，用户偏好: '{tier_preference}'")

    batch_size = 50

    step1_batches = []
    for i in range(0, len(articles), batch_size):
        batch = articles[i : i + batch_size]
        batch_input = [
            {"id": a["id"], "title": a["title"], "snippet": a.get("content_snippet", "")[:300]}
            for a in batch
        ]
        sys_prompt = "你是一个专业的资讯筛选与分类助手。请根据剔除规则、关注领域和用户偏好，将文章分为 T1、T2 或 EXCLUDED 三类，返回 JSON。"
        rules_text = f"\n剔除规则：{json.dumps(exclude_rules, ensure_ascii=False)}" if exclude_rules else ""
        focus_text = f"\n关注重点领域：{interest_focus}\n与关注领域高度相关的文章应优先归为 T1。" if interest_focus else ""
        user_prompt = f"""请将以下文章分为 T1（重要/值得优先阅读）、T2（一般资讯）或 EXCLUDED（应剔除）三类。{rules_text}{focus_text}
若提供了剔除规则，符合规则的文章标记为 EXCLUDED；规则之外的文章一律保留，不得自行扩大剔除范围。
若未提供剔除规则，所有文章只能分为 T1 或 T2，不得使用 EXCLUDED。
用户偏好：{tier_preference}
要求：除 EXCLUDED 外，所有文章必须归入 T1 或 T2。

请以 JSON 格式输出，格式：
{{"classifications": [{{"id": "id1", "tier": "T1"}}, {{"id": "id2", "tier": "T2"}}, {{"id": "id3", "tier": "EXCLUDED"}}]}}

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

    classified_articles = []
    excluded_count = 0

    for idx, result in enumerate(step1_results):
        batch = step1_batches[idx]["batch"]
        if isinstance(result, Exception):
            logger.warning(f"分类批次 {idx} 异常: {result}，本批次全部保留为 T2")
            for a in batch:
                a["tier"] = "T2"
            classified_articles.extend(batch)
            continue
        resp_text, tokens = result
        total_tokens += tokens

        data = extract_json(resp_text)
        classifications_map = {}
        if isinstance(data, dict) and isinstance(data.get("classifications"), list):
            for item in data["classifications"]:
                if isinstance(item, dict) and "id" in item:
                    tier = str(item.get("tier", "T2")).upper()
                    if tier not in ("T1", "T2", "EXCLUDED"):
                        tier = "T2"
                    classifications_map[item["id"]] = tier

        for a in batch:
            tier = classifications_map.get(a["id"], "T2")
            if tier == "EXCLUDED":
                excluded_count += 1
                continue
            a["tier"] = tier
            classified_articles.append(a)

    logger.info(f"第一步（AI 剔除 + 分档）完成，剔除前 {len(articles)} 篇，剔除 {excluded_count} 篇，剩余 {len(classified_articles)} 篇")

    if not classified_articles:
        database.update_run(run_id, token_used=total_tokens, filtered_count=0, t1_count=0, t2_count=0)
        return []

    # ==================== 安全闸：Step 1 后单信源硬顶 ====================
    # 再次强制执行单信源上限，防止任何代码路径绕过预截断
    if source_limits:
        hc_by_source: dict[str, list] = defaultdict(list)
        for a in classified_articles:
            hc_by_source[a.get("source_name", "Unknown")].append(a)
        hc_kept: list[dict] = []
        hc_removed = 0
        for src, arts in hc_by_source.items():
            lim = source_limits.get(src)
            if lim is not None and len(arts) > lim:
                hc_kept.extend(arts[:lim])
                hc_removed += len(arts) - lim
                logger.warning(f"安全闸: 信源 [{src}] Step1 后 {len(arts)} 篇，硬限 {lim}，截断 {len(arts) - lim} 篇")
                for excess in arts[lim:]:
                    database.update_article(excess["id"], tier=None, summary="")
            else:
                hc_kept.extend(arts)
        if hc_removed > 0:
            logger.warning(f"安全闸: 共截断 {hc_removed} 篇超出单信源硬限的文章")
            classified_articles = hc_kept
            if not classified_articles:
                database.update_run(run_id, token_used=total_tokens, filtered_count=0, t1_count=0, t2_count=0)
                return []

    # ==================== 第二步：信源均衡截断（纯算法） ====================
    t1_min = filter_cfg.get("t1_min")
    t1_max = filter_cfg.get("t1_max")
    t2_min = filter_cfg.get("t2_min")
    t2_max = filter_cfg.get("t2_max")

    limit_warnings = []

    t1_articles = [a for a in classified_articles if a.get("tier") == "T1"]
    t2_articles = [a for a in classified_articles if a.get("tier") == "T2"]

    # 软下限：仅 warning，永不阻断运行
    if t1_min is not None and len(t1_articles) < int(t1_min):
        msg = f"T1 仅 {len(t1_articles)} 篇，低于建议下限 {int(t1_min)} 篇"
        logger.warning(msg)
        limit_warnings.append({"t1_low": msg})

    if t2_min is not None and len(t2_articles) < int(t2_min):
        msg = f"T2 仅 {len(t2_articles)} 篇，低于建议下限 {int(t2_min)} 篇"
        logger.warning(msg)
        limit_warnings.append({"t2_low": msg})

    # 均衡截断：超出的文章标记 _truncated，不进后续摘要生成和推送
    if t1_max is not None and len(t1_articles) > int(t1_max):
        t1_max_int = int(t1_max)
        kept_t1, truncated_t1 = _balanced_truncate(t1_articles, t1_max_int)
        logger.info(f"T1 均衡截断: {len(t1_articles)} → {len(kept_t1)} 篇")
        for a in truncated_t1:
            a["_truncated"] = True
        t1_articles = kept_t1

    if t2_max is not None and len(t2_articles) > int(t2_max):
        t2_max_int = int(t2_max)
        kept_t2, truncated_t2 = _balanced_truncate(t2_articles, t2_max_int)
        logger.info(f"T2 均衡截断: {len(t2_articles)} → {len(kept_t2)} 篇")
        for a in truncated_t2:
            a["_truncated"] = True
        t2_articles = kept_t2

    # active_articles: 参与摘要生成和推送的文章
    active_articles = t1_articles + t2_articles

    logger.info(f"第二步（均衡截断）完成，T1: {len(t1_articles)} 篇，T2: {len(t2_articles)} 篇，推送 {len(active_articles)} 篇")

    # ==================== 第三步：摘要生成（仅对保留的文章） ====================
    logger.info(f"开始第三步（摘要生成），为 {len(active_articles)} 篇文章生成摘要")

    if active_articles:
        summary_batches = []
        for i in range(0, len(active_articles), batch_size):
            batch = active_articles[i : i + batch_size]
            batch_input = [
                {"id": a["id"], "title": a["title"], "snippet": a.get("content_snippet", "")[:400]}
                for a in batch
            ]
            sys_prompt = "你是一个专业的资讯摘要助手。请为每篇文章生成一句话中文摘要，返回 JSON。"
            user_prompt = f"""请为以下文章各生成一句话中文摘要（30字以内，只描述核心内容，不加评价）。

请以 JSON 格式输出，格式：
{{"summaries": [{{"id": "id1", "summary": "摘要内容..."}}, {{"id": "id2", "summary": "摘要内容..."}}]}}

文章列表：
{json.dumps(batch_input, ensure_ascii=False)}
"""
            summary_batches.append({
                "batch": batch,
                "sys_prompt": sys_prompt,
                "user_prompt": user_prompt,
            })

        summary_tasks = [
            _call_llm_rate_limited(b["user_prompt"], b["sys_prompt"], llm_cfg)
            for b in summary_batches
        ]
        summary_results = await asyncio.gather(*summary_tasks, return_exceptions=True)

        for idx, result in enumerate(summary_results):
            batch = summary_batches[idx]["batch"]
            if isinstance(result, Exception):
                logger.warning(f"摘要批次 {idx} 异常: {result}，本批次摘要取标题前50字")
                for a in batch:
                    a["summary"] = a["title"][:50]
                continue
            resp_text, tokens = result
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
    else:
        logger.info("无文章需要生成摘要")

    logger.info("第三步（摘要生成）完成")

    # ==================== 更新数据库 ====================
    # 全量 classified_articles 都写入 DB（含被截断的，供用户回看）
    # 被 Step 2 截断的文章 tier 置空（不推送，不出现在筛选视图）
    for a in classified_articles:
        if not a.get("summary"):
            a["summary"] = a.get("title", "")[:50]
        if a.get("_truncated"):
            # Step 2 截断：DB 中 tier 置空，仅保留记录供回看
            database.update_article(a["id"], tier=None, summary=a.get("summary", ""))
        else:
            database.update_article(a["id"], tier=a.get("tier", "T2"), summary=a.get("summary", ""))

    # active 中 T1/T2 计数（推送用）
    active_t1 = len([a for a in active_articles if a.get("tier") == "T1"])
    active_t2 = len([a for a in active_articles if a.get("tier") == "T2"])

    # 清理临时标记
    for a in classified_articles:
        a.pop("_truncated", None)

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
        f"AI 筛选完成：总篇数 {len(classified_articles)}，推送 {len(active_articles)} 篇 (T1: {active_t1}, T2: {active_t2})，共消耗 {total_tokens} tokens"
    )
    if limit_warnings:
        logger.warning(f"篇数限制提醒: {limit_warnings}")

    # ==================== 最终安全闸：推送前单信源硬限 ====================
    if source_limits:
        final_by_source: dict[str, list] = defaultdict(list)
        for a in active_articles:
            final_by_source[a.get("source_name", "Unknown")].append(a)
        final_kept: list[dict] = []
        final_removed = 0
        for src, arts in final_by_source.items():
            lim = source_limits.get(src)
            if lim is not None and len(arts) > lim:
                final_kept.extend(arts[:lim])
                final_removed += len(arts) - lim
                logger.warning(f"最终安全闸: 信源 [{src}] 推送前 {len(arts)} 篇，硬限 {lim}，截断 {len(arts) - lim} 篇")
                for excess in arts[lim:]:
                    database.update_article(excess["id"], tier=None, summary="")
            else:
                final_kept.extend(arts)
        if final_removed > 0:
            logger.warning(f"最终安全闸: 共截断 {final_removed} 篇，推送 {len(final_kept)} 篇")
            active_articles = final_kept
            # 重新计算计数
            active_t1 = len([a for a in active_articles if a.get("tier") == "T1"])
            active_t2 = len([a for a in active_articles if a.get("tier") == "T2"])
            database.update_run(run_id, filtered_count=len(active_articles), t1_count=active_t1, t2_count=active_t2)

    return active_articles
