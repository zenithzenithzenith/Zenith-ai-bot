import asyncio
import calendar
from datetime import datetime, timezone
import logging
import os
import re
import socket
from urllib.parse import urlparse
import dateutil.parser
import feedparser
import httpx
import requests
from scrapling import Fetcher

import config
import database

logger = logging.getLogger(__name__)


def clean_html(text: str) -> str:
    """清理 HTML 标签，返回纯文本"""
    if not text:
        return ""
    cleaned = re.sub(r"<[^>]+>", " ", text)
    return re.sub(r"\s+", " ", cleaned).strip()


def parse_entry_date(entry: dict) -> tuple[datetime | None, str]:
    """解析 RSS 规范中的发布时间，返回 (UTC datetime, 格式化时间字符串)"""
    st = entry.get("published_parsed") or entry.get("updated_parsed") or entry.get("created_parsed")
    if st:
        try:
            timestamp = calendar.timegm(st)
            dt = datetime.fromtimestamp(timestamp, tz=timezone.utc)
            return dt, dt.isoformat()
        except Exception:
            pass

    date_str = entry.get("published") or entry.get("updated") or entry.get("created")
    if date_str:
        try:
            dt = dateutil.parser.parse(date_str)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = dt.astimezone(timezone.utc)
            return dt, dt.isoformat()
        except Exception:
            return None, str(date_str)

    now_iso = datetime.now(timezone.utc).isoformat()
    return None, now_iso


def fetch_single_source_sync(feed: dict, time_range_hours: int, proxy: str = None) -> list[dict]:
    """同步抓取单个信源，单次请求最长超时控制在 10s 以内"""
    source_name = feed.get("name", "Unknown Source")
    url = feed.get("url")

    # 如果是 RSSHub 类型且缺少完整 URL，补全 route
    if not url and feed.get("type") == "rsshub" and feed.get("route"):
        url = f"https://rsshub.app{feed['route']}"

    if not url:
        logger.warning(f"信源 [{source_name}] 缺失 URL，跳过")
        return []

    logger.info(f"开始抓取信源: {source_name} ({url})")
    parsed_feed = None

    headers = {
        "User-Agent": getattr(feedparser, "USER_AGENT", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Feedparser/6.0")
    }

    proxies_dict = {"http": proxy, "https": proxy} if proxy else None

    # 方式 1：使用 Scrapling 抓取
    try:
        fetcher = Fetcher()
        kwargs = {}
        if proxy:
            kwargs["proxy"] = proxy
        response = fetcher.get(url, timeout=10, **kwargs)
        if response and hasattr(response, "body") and response.body:
            parsed_feed = feedparser.parse(response.body)
    except Exception as e:
        logger.warning(f"Scrapling 抓取 [{source_name}] 异常: {e}")

    # 方式 2：使用 requests + 代理抓取
    if not parsed_feed or not getattr(parsed_feed, "entries", None):
        try:
            resp = requests.get(url, headers=headers, proxies=proxies_dict, timeout=10)
            if resp.status_code == 200:
                parsed_feed = feedparser.parse(resp.content)
        except Exception as e:
            logger.warning(f"Requests 抓取 [{source_name}] 异常: {e}")

    # 方式 3：使用 httpx + 代理抓取
    if not parsed_feed or not getattr(parsed_feed, "entries", None):
        try:
            client_kwargs = {}
            if proxy:
                client_kwargs["proxy"] = proxy
            with httpx.Client(**client_kwargs, timeout=10.0, follow_redirects=True) as client:
                resp = client.get(url, headers=headers)
                if resp.status_code == 200:
                    parsed_feed = feedparser.parse(resp.content)
        except Exception as e:
            logger.warning(f"HTTPX 抓取 [{source_name}] 异常: {e}")

    # 方式 4：如果代理均失败，尝试直连 feedparser 兜底
    if not parsed_feed or not getattr(parsed_feed, "entries", None):
        try:
            parsed_feed = feedparser.parse(url, agent=headers["User-Agent"])
        except Exception as e:
            logger.error(f"信源 [{source_name}] 全部模式抓取失败: {e}")
            return []

    entries = getattr(parsed_feed, "entries", [])
    raw_entry_count = len(entries)
    logger.info(f"信源 [{source_name}] 返回 {raw_entry_count} 条原始数据")

    now_utc = datetime.now(timezone.utc)
    articles = []

    for entry in entries:
        entry_url = entry.get("link") or entry.get("id") or entry.get("href")
        if not entry_url:
            continue

        # 去重检查：如果已在 dedup 库中，跳过
        try:
            if database.is_duplicate(entry_url):
                logger.debug(f"文章已存在去重库中，跳过: {entry_url}")
                continue
        except Exception:
            pass

        # 时间筛选
        pub_dt, pub_str = parse_entry_date(entry)
        if pub_dt:
            age_hours = (now_utc - pub_dt).total_seconds() / 3600.0
            if age_hours > time_range_hours:
                continue
            if age_hours < -24:
                continue

        # 提取标题
        title = entry.get("title", "Untitled").strip()

        # 提取正文/摘要片段
        raw_summary = entry.get("summary") or entry.get("description") or ""
        if not raw_summary and entry.get("content"):
            content_list = entry.get("content")
            if isinstance(content_list, list) and len(content_list) > 0:
                raw_summary = content_list[0].get("value", "")

        snippet = clean_html(raw_summary)
        if len(snippet) > 500:
            snippet = snippet[:500] + "..."

        articles.append({
            "url": entry_url,
            "title": title,
            "published_at": pub_str,
            "source_name": source_name,
            "content_snippet": snippet,
        })

    logger.info(f"信源 [{source_name}] 经过时间筛选与去重后剩余 {len(articles)} 篇文章")
    return {"articles": articles, "raw_count": raw_entry_count}


async def fetch_single_source_with_timeout(feed: dict, time_range_hours: int, proxy: str = None) -> dict:
    """带有 30s 超时防护的单信源异步抓取，返回 {articles: [...], raw_count: N}"""
    source_name = feed.get("name", "Unknown Source")
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(fetch_single_source_sync, feed, time_range_hours, proxy),
            timeout=30.0
        )
    except asyncio.TimeoutError:
        logger.warning(f"信源 [{source_name}] 抓取超过 30 秒限制，已超时跳过")
        return {"articles": [], "raw_count": 0}
    except Exception as e:
        logger.error(f"抓取信源 [{source_name}] 发生未捕获异常: {e}")
        return {"articles": [], "raw_count": 0}


def _check_proxy_reachable(proxy_url: str, timeout: float = 1.5) -> bool:
    """快速 TCP 连接测试，判断代理端口是否可达"""
    if not proxy_url:
        return False
    try:
        parsed = urlparse(proxy_url)
        host = parsed.hostname
        port = parsed.port
        if not host or not port:
            return False
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        result = sock.connect_ex((host, port))
        sock.close()
        return result == 0
    except Exception:
        return False


async def fetch_all_sources(feeds: list) -> list[dict]:
    """并发爬取所有信源，每个信源独立 30s 超时防死锁，失败不中断总体流程"""
    database.init_db()
    filter_cfg = config.get_filter_config()
    time_range_hours = filter_cfg.get("time_range_hours", 120)
    proxy = filter_cfg.get("http_proxy") or None

    # 代理健康预检：不可达时直接降级为直连，避免每个信源浪费十几秒在无效重试上
    if proxy:
        if _check_proxy_reachable(proxy):
            logger.info(f"代理 {proxy} 可达，本次抓取使用代理")
        else:
            logger.warning(f"代理 {proxy} 不可达，本次抓取降级为直连")
            proxy = None

    enabled_feeds = [f for f in feeds if f.get("enabled", True) is not False]
    if not enabled_feeds:
        return []

    tasks = [
        fetch_single_source_with_timeout(feed, time_range_hours, proxy)
        for feed in enabled_feeds
    ]

    results = await asyncio.gather(*tasks, return_exceptions=True)

    all_articles = []
    total_raw_count = 0
    for res in results:
        if isinstance(res, dict):
            all_articles.extend(res.get("articles", []))
            total_raw_count += res.get("raw_count", 0)
        elif isinstance(res, Exception):
            logger.error(f"抓取信源发生未捕获异常: {res}")

    return {"articles": all_articles, "raw_count": total_raw_count}
