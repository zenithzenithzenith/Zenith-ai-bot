# core/news_agent.py
"""
用 Agno 构建真正的 Tool-Calling Agent，替代 agent.py 中 run_pipeline() 函数的顺序调用逻辑。
Agent 可自主决策：是否需要补充抓取、是否文章质量达标、是否触发推送。
"""
import logging
from agno.agent import Agent
from agno.models.openai import OpenAILike
from agno.tools import tool
from ai_news_bot import ScraperService, AIService, DeduplicationService
from core.config import get_settings

settings = get_settings()

# ── 工具定义（每个工具对应原有 Service 方法）──

_fetched_articles_cache = {}

@tool
def fetch_news_tool(source: str = "all") -> list[dict]:
    """抓取最新 AI 资讯，source 可指定单一来源或 'all'"""
    try:
        from agent import _current_run_id, registry, sync_task_to_db
        run_id = _current_run_id.get()
        context = registry.get(run_id)
        if context:
            context.stage = "scraping"
            context.progress = 10
            context.message = "正在抓取最新 AI 资讯..."
            sync_task_to_db(context)
    except Exception:
        pass

    scraper = ScraperService()
    articles = scraper.fetch_all()

    # 缓存抓取到的文章，用于在 agent.py 生成 markdown 报告时回填正确的发布时间
    global _fetched_articles_cache
    for a in articles:
        url = a.get('link') or a.get('url')
        if url:
            _fetched_articles_cache[url] = a
    
    try:
        from agent import _current_run_id, registry, sync_task_to_db
        run_id = _current_run_id.get()
        context = registry.get(run_id)
        if context:
            context.stage = "ai_filter"
            context.progress = 40
            context.message = f"抓取完成，共获取 {len(articles)} 篇文章，开始 AI 评估筛选..."
            sync_task_to_db(context)
    except Exception:
        pass
        
    return articles[:20]  # 限制返回数量防止 token 超限

@tool
def score_article_tool(title: str, summary: str) -> dict:
    """对单篇文章打分，返回 tier(T1/T2/skip) 和 reason"""
    ai = AIService()
    tier = ai.classify_tier(title=title, summary=summary)
    return {"tier": tier, "title": title}

@tool  
def check_duplicate_tool(url: str) -> bool:
    """检查文章是否已推送过"""
    sent = DeduplicationService.load_sent_urls()
    return url in sent

@tool
def fetch_body_tool(url: str) -> str:
    """根据 URL 提取指定文章的网页正文内容。改写文章正文前必须先调用此工具获取正文。"""
    scraper = ScraperService()
    try:
        body = scraper.extract_body_text(url)
        return body or ""
    except Exception as e:
        logging.warning(f"Agent failed to fetch body for {url}: {e}")
        return ""

@tool
def rewrite_article_tool(title: str, body: str) -> str:
    """AI 改写文章正文为资讯风格"""
    try:
        from agent import _current_run_id, registry, sync_task_to_db
        run_id = _current_run_id.get()
        context = registry.get(run_id)
        if context:
            context.stage = "ai_filter"
            context.progress = 60
            context.message = f"正在改写文章: {title}..."
            sync_task_to_db(context)
    except Exception:
        pass

    ai = AIService()
    return ai.rewrite_content(f"标题：{title}\n正文：{body}")

# ── Agent 构建 ──

def build_news_agent() -> Agent:
    model = OpenAILike(
        id=settings.xiaomi_model,
        api_key=settings.xiaomi_api_key,
        base_url=settings.xiaomi_api_base,
    )
    
    return Agent(
        model=model,
        tools=[fetch_news_tool, score_article_tool, check_duplicate_tool, fetch_body_tool, rewrite_article_tool],
        instructions="""
        你是一个 AI 资讯编辑 Agent。每次运行时：
        1. 调用 fetch_news_tool 获取最新文章列表（包含 title, link, summary, source 等字段）
        2. 对每篇文章调用 check_duplicate_tool 过滤已推送过的文章（若返回 True 则直接忽略，跳过后续步骤）
        3. 对未推送的文章调用 score_article_tool 评级，只保留评级为 T1 或 T2 的文章
        4. 对于保留的文章，先调用 fetch_body_tool 传入该文章 of link 抓取网页正文，然后调用 rewrite_article_tool 对其正文进行改写，获取改写后的内容
        5. 返回最终推送列表（严格为 JSON 格式的 JSON 数组），数组中的每个对象必须包含：
           - "title": 文章标题
           - "link": 原文链接 (link)
           - "source": 数据源名称
           - "tier": 评级 ("T1" 或 "T2")
           - "rewritten_content": 改写后的正文内容
        
        跳过质量差或重复的内容，优先选择有实质技术价值的文章。只输出最终的 JSON 数组，不要在回复中夹带其他闲聊内容。
        """,
        markdown=True,
    )
