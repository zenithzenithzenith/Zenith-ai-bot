import logging
import httpx
import config

logger = logging.getLogger(__name__)

WXPUSHER_URL = "https://wxpusher.zjiecode.com/api/send/message"


def format_article_md(art: dict) -> str:
    """格式化单篇文章为 WxPusher Markdown 文本"""
    tier_tag = "【T1】" if art.get("tier") == "T1" else "【T2】"
    title = art.get("title", "无标题")
    pub_time = art.get("published_at", "")
    summary = art.get("summary", "")
    url = art.get("url", "")

    return f"""{tier_tag}{title}
发布时间：{pub_time}
摘要：{summary}
原文链接：{url}"""


async def send_wxpusher_message(content: str, app_token: str, uid: str) -> bool:
    """调用 WxPusher API 发送 Markdown 消息"""
    payload = {
        "appToken": app_token,
        "content": content,
        "contentType": 3,  # 3 代表 Markdown 格式
        "uids": [uid],
    }
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(WXPUSHER_URL, json=payload)
            if resp.status_code == 200:
                data = resp.json()
                if data.get("code") == 1000:
                    return True
                else:
                    logger.warning(f"WxPusher 推送响应状态码异常: {data}")
            else:
                logger.warning(f"WxPusher HTTP 状态码非 200: {resp.status_code}")
    except Exception as e:
        logger.error(f"WxPusher 推送网络请求失败: {e}")
    return False


async def push_articles(articles: list[dict]) -> dict:
    """
    输入：含 tier/title/published_at/summary/url 的文章列表
    输出：{"pushed": int, "skipped": int, "failed": int}
    """
    if not config.is_wxpusher_enabled():
        logger.info("WxPusher 推送未启用 (enabled=false)，跳过推送")
        return {"pushed": 0, "skipped": len(articles), "failed": 0}

    wx_cfg = config.get_wxpusher_config()
    app_token = wx_cfg.get("app_token", "").strip()
    uid = wx_cfg.get("uid", "").strip()

    if not app_token or not uid:
        logger.warning("WxPusher 配置缺失 (app_token 或 uid 为空)，跳过推送")
        return {"pushed": 0, "skipped": len(articles), "failed": 0}

    if not articles:
        return {"pushed": 0, "skipped": 0, "failed": 0}

    t1_articles = [a for a in articles if a.get("tier") == "T1"]
    t2_articles = [a for a in articles if a.get("tier") != "T1"]

    pushed_count = 0
    failed_count = 0
    skipped_count = 0

    # 1. T1 文章单条推送
    for art in t1_articles:
        msg_md = format_article_md(art)
        success = await send_wxpusher_message(msg_md, app_token, uid)
        if success:
            pushed_count += 1
        else:
            failed_count += 1

    # 2. T2 文章合并批量推送
    if t2_articles:
        t2_md_list = [format_article_md(art) for art in t2_articles]
        merged_md = "\n\n---\n\n".join(t2_md_list)
        success = await send_wxpusher_message(merged_md, app_token, uid)
        if success:
            pushed_count += len(t2_articles)
        else:
            failed_count += len(t2_articles)

    logger.info(f"WxPusher 推送完毕：成功 {pushed_count} 篇，失败 {failed_count} 篇，跳过 {skipped_count} 篇")
    return {
        "pushed": pushed_count,
        "skipped": skipped_count,
        "failed": failed_count,
    }
