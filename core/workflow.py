# core/workflow.py
"""
用 Prefect 替代 agent.py 中 run_bot_job() 的裸函数执行。
提供任务重试、执行历史、失败告警、DAG 可视化。
"""
import logging
from prefect import flow, task, get_run_logger
from prefect.tasks import task_input_hash
from datetime import timedelta
from ai_news_bot import ScraperService, AIService, DeduplicationService, NotificationService

@task(
    retries=3,
    retry_delay_seconds=60,
    cache_key_fn=task_input_hash,
    cache_expiration=timedelta(hours=1),
)
def scrape_task(run_id: str = None) -> list:
    logger = get_run_logger()
    logger.info("开始抓取文章...")
    
    if run_id:
        try:
            from agent import registry, sync_task_to_db, TaskState
            context = registry.get(run_id)
            if context:
                context.stage = "scraping"
                context.progress = 10
                context.message = "开始抓取文章..."
                sync_task_to_db(context)
        except Exception as e:
            logger.warning(f"Failed to update task context: {e}")

    scraper = ScraperService()
    articles = scraper.fetch_all()
    logger.info(f"抓取完成，共 {len(articles)} 篇")
    
    if run_id:
        try:
            from agent import registry, sync_task_to_db, TaskState
            context = registry.get(run_id)
            if context:
                context.stage = "ai_filter"
                context.progress = 40
                context.message = f"抓取完成，共 {len(articles)} 篇，开始AI过滤筛选..."
                sync_task_to_db(context)
        except Exception as e:
            logger.warning(f"Failed to update task context: {e}")
            
    return articles

@task(retries=2, retry_delay_seconds=30)
def filter_and_rewrite_task(articles: list, run_id: str = None) -> list:
    logger = get_run_logger()
    sent_urls = DeduplicationService.load_sent_urls()
    ai = AIService()
    results = []
    
    processed_ok = 0
    processed_skip = 0
    processed_fail = 0

    from agent import _mark_article_status, safe_parse_llm_json
    from core.llm_client import LLMNetworkError
    from db import get_db
    try:
        db_ctx = get_db()
    except Exception:
        db_ctx = None
    db = db_ctx.__enter__() if db_ctx else None

    try:
        total = len(articles)
        for idx, a in enumerate(articles):
            article_id = a.get("id") or a.get("url") or a.get("link", "unknown")
            # Update progress periodically
            if run_id and total > 0 and idx % 3 == 0:
                try:
                    from agent import registry, sync_task_to_db
                    context = registry.get(run_id)
                    if context:
                        context.progress = int(40 + (idx / total) * 35)
                        context.message = f"筛选改写中 ({idx}/{total})..."
                        sync_task_to_db(context)
                except Exception:
                    pass
                    
            try:
                if a.get("link") in sent_urls:
                    processed_skip += 1
                    continue
                tier = ai.classify_tier(a.get("title", ""), a.get("summary", ""))
                if tier == "skip":
                    _mark_article_status(db, article_id, "SKIP")
                    processed_skip += 1
                    continue
                a["tier"] = tier
                rewritten_raw = ai.rewrite_content(f"{a['title']}\n{a.get('summary','')}")
                a["rewritten"] = rewritten_raw
                results.append(a)
                processed_ok += 1
            except LLMNetworkError as e:
                _mark_article_status(db, article_id, "FAILED")
                logger.error(
                    f"[Article] id={article_id} LLM 网络错误，已标记 FAILED，"
                    f"继续下一篇。原因: {e}"
                )
                processed_fail += 1
                continue
            except Exception as e:
                _mark_article_status(db, article_id, "FAILED")
                logger.error(
                    f"[Article] id={article_id} 未知异常，已标记 FAILED，"
                    f"继续下一篇。原因: {type(e).__name__}: {e}",
                    exc_info=True,
                )
                processed_fail += 1
                continue
    finally:
        if db_ctx and db:
            db_ctx.__exit__(None, None, None)

    logger.info(
        f"[Batch] 全部文章处理完成: 成功={processed_ok}, "
        f"跳过={processed_skip}, 失败={processed_fail}"
    )
    return results

@task
def notify_task(articles: list, run_id: str, dry_run: bool = False) -> dict:
    logger = get_run_logger()
    
    if run_id:
        try:
            from agent import registry, sync_task_to_db
            context = registry.get(run_id)
            if context:
                context.stage = "notify"
                context.progress = 80
                context.message = "AI筛选与改写完成，开始发送推送..."
                sync_task_to_db(context)
        except Exception:
            pass
            
    if not articles:
        logger.info("无新文章，跳过推送")
        if run_id:
            try:
                from agent import registry, sync_task_to_db
                context = registry.get(run_id)
                if context:
                    context.progress = 100
                    context.message = "无新文章，跳过推送"
                    sync_task_to_db(context)
            except Exception:
                pass
        return {"sent": 0}
        
    if dry_run:
        logger.info("dry-run 模式，跳过推送与保存去重库")
        if run_id:
            try:
                from agent import registry, sync_task_to_db
                context = registry.get(run_id)
                if context:
                    context.progress = 100
                    context.message = "试运行(dry-run)成功"
                    # Sync articles info to context result so it shows up in dashboard
                    context.result["articles_pushed"] = len(articles)
                    sync_task_to_db(context)
            except Exception:
                pass
        return {"sent": len(articles)}

    # 调用原有 NotificationService（复用现有多渠道推送）
    from channels.base import ChannelMessage
    from channels.registry import ChannelRegistry
    from ai_news_bot import run_async
    msg = ChannelMessage(
        title="AI 资讯日报",
        content="\n\n".join([a.get("rewritten", a["title"]) for a in articles]),
        articles=articles,
        run_id=run_id,
        tier="T1",
    )
    # ChannelRegistry.broadcast is async, so we must wrap it using run_async
    run_async(ChannelRegistry.broadcast(msg))
    
    DeduplicationService.save_sent_urls(articles, run_id=run_id)
    logger.info(f"推送完成，共 {len(articles)} 篇")
    
    if run_id:
        try:
            from agent import registry, sync_task_to_db
            context = registry.get(run_id)
            if context:
                context.progress = 100
                context.message = f"推送完成，共 {len(articles)} 篇"
                context.result["articles_pushed"] = len(articles)
                sync_task_to_db(context)
        except Exception:
            pass
            
    return {"sent": len(articles)}

@flow(name="ai-news-pipeline", log_prints=True)
def news_pipeline_flow(run_id: str = "manual", dry_run: bool = False):
    """
    主工作流。在 agent.py 中将 run_bot_job() 替换为：
    from core.workflow import news_pipeline_flow
    news_pipeline_flow(run_id=run_id)
    """
    from core.config import get_settings, load_filter_preferences_from_file
    settings = get_settings()
    file_prefs = load_filter_preferences_from_file()
    if file_prefs:
        settings.filter_preferences = file_prefs

    articles = scrape_task(run_id=run_id)
    filtered = filter_and_rewrite_task(articles, run_id=run_id)
    result = notify_task(filtered, run_id, dry_run=dry_run)
    return result
