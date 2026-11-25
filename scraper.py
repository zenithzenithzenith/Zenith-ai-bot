import asyncio
import calendar
from datetime import datetime, timezone
import logging
import os
import re
import socket
from urllib.parse import urlparse, urljoin
import dateutil.parser
import feedparser
import httpx
import requests

try:
    from bs4 import BeautifulSoup
    _HAS_BS4 = True
except ImportError:
    _HAS_BS4 = False

try:
    from scrapling import Fetcher
    _HAS_SCRAPLING = True
except ImportError:
    _HAS_SCRAPLING = False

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


def _resolve_url(base_url: str, href: str) -> str:
    """将页面内的相对链接解析为完整 URL"""
    if not href:
        return ""
    href = href.strip()
    if href.startswith(("http://", "https://")):
        return href
    return urljoin(base_url, href)


def parse_html_source_sync(feed: dict, time_range_hours: int, proxy: str = None) -> dict:
    """解析 HTML 类型的信源（无 RSS，需按 CSS 选择器从页面提取文章列表）。

    feed 需包含 selectors 配置：
      selectors.item   — 文章卡片容器的 CSS 选择器（必填）
      selectors.title  — 卡片内标题元素的选择器（必填）
      selectors.link   — 卡片内链接元素的选择器（可选，空则用卡片 href）
      selectors.date   — 卡片内日期元素的选择器（可选）
    返回 {"articles": [...], "raw_count": N}
    """
    source_name = feed.get("name", "Unknown Source")
    url = feed.get("url")
    if not url:
        logger.warning(f"HTML 信源 [{source_name}] 缺失 URL，跳过")
        return {"articles": [], "raw_count": 0}

    if not _HAS_BS4:
        logger.error(f"HTML 信源 [{source_name}] 需要 beautifulsoup4，请先安装")
        return {"articles": [], "raw_count": 0}

    selectors = feed.get("selectors") or {}
    item_sel = selectors.get("item", "")
    title_sel = selectors.get("title", "")
    if not item_sel or not title_sel:
        logger.warning(f"HTML 信源 [{source_name}] 缺少 selectors.item / selectors.title 配置")
        return {"articles": [], "raw_count": 0}

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
    }
    proxies_dict = {"http": proxy, "https": proxy} if proxy else None

    html_text = None
    # 方式 1：requests + 代理
    try:
        resp = requests.get(url, headers=headers, proxies=proxies_dict, timeout=10)
        if resp.status_code == 200:
            html_text = resp.text
    except Exception as e:
        logger.warning(f"HTML 信源 [{source_name}] requests 抓取异常: {e}")

    # 方式 2：httpx + 代理
    if html_text is None:
        try:
            client_kwargs = {}
            if proxy:
                client_kwargs["proxy"] = proxy
            with httpx.Client(**client_kwargs, timeout=10.0, follow_redirects=True) as client:
                resp = client.get(url, headers=headers)
                if resp.status_code == 200:
                    html_text = resp.text
        except Exception as e:
            logger.warning(f"HTML 信源 [{source_name}] httpx 抓取异常: {e}")

    if not html_text:
        logger.error(f"HTML 信源 [{source_name}] 抓取页面失败")
        return {"articles": [], "raw_count": 0}

    soup = BeautifulSoup(html_text, "html.parser")
    items = soup.select(item_sel)
    raw_count = len(items)
    logger.info(f"HTML 信源 [{source_name}] 按选择器命中 {raw_count} 个条目")

    now_utc = datetime.now(timezone.utc)
    articles = []
    for item in items:
        # 标题
        title_el = item.select_one(title_sel) if title_sel else None
        if not title_el:
            continue
        title = clean_html(str(title_el)).strip()
        if not title:
            continue

        # 链接：优先从 selectors.link，其次卡片 href
        link_el = None
        link_sel = selectors.get("link", "")
        if link_sel:
            link_el = item.select_one(link_sel)
        href = ""
        if link_el is not None and link_el.get("href"):
            href = link_el["href"]
        elif item.name == "a" and item.get("href"):
            href = item["href"]
        else:
            a = item.find("a")
            if a and a.get("href"):
                href = a["href"]
        entry_url = _resolve_url(url, href)
        if not entry_url:
            continue

        # 去重检查
        try:
            if database.is_duplicate(entry_url):
                continue
        except Exception:
            pass

        # 日期
        pub_str = ""
        pub_dt = None
        date_sel = selectors.get("date", "")
        date_text = ""
        if date_sel:
            date_el = item.select_one(date_sel)
            if date_el:
                date_text = clean_html(str(date_el)).strip()
        # 选择器未命中或取到的不是日期 → 用 YYYY-MM-DD 正则从容器文本兜底
        if not re.search(r"\d{4}-\d{2}-\d{2}", date_text):
            m = re.search(r"(\d{4}-\d{2}-\d{2})", clean_html(str(item)))
            if m:
                date_text = m.group(1)
        if date_text:
            try:
                pub_dt = dateutil.parser.parse(date_text)
                if pub_dt.tzinfo is None:
                    pub_dt = pub_dt.replace(tzinfo=timezone.utc)
                else:
                    pub_dt = pub_dt.astimezone(timezone.utc)
                pub_str = pub_dt.isoformat()
            except Exception:
                pub_str = date_text

        # 时间筛选
        if pub_dt:
            age_hours = (now_utc - pub_dt).total_seconds() / 3600.0
            if age_hours > time_range_hours:
                continue
            if age_hours < -24:
                continue

        # 提取卡片文本片段（供 AI 筛选参考，类似 RSS 的 summary）
        card_text = clean_html(str(item)).strip()
        # 去掉标题和日期后的剩余文本
        if title and title in card_text:
            card_text = card_text.replace(title, "", 1).strip()
        if date_text and date_text in card_text:
            card_text = card_text.replace(date_text, "", 1).strip()
        snippet = card_text[:300] if card_text else ""

        articles.append({
            "url": entry_url,
            "title": title,
            "published_at": pub_str,
            "source_name": source_name,
            "content_snippet": snippet,
        })

    logger.info(f"HTML 信源 [{source_name}] 时间筛选与去重后剩余 {len(articles)} 篇文章")
    return {"articles": articles, "raw_count": raw_count}


def fetch_single_source_sync(feed: dict, time_range_hours: int, proxy: str = None) -> list[dict]:
    """同步抓取单个信源，单次请求最长超时控制在 10s 以内"""
    source_name = feed.get("name", "Unknown Source")

    # HTML 类型走独立解析分支（无 RSS）
    if feed.get("type") == "html":
        return parse_html_source_sync(feed, time_range_hours, proxy)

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

    # 方式 1：使用 Scrapling 抓取（可选依赖，未安装时跳过）
    if _HAS_SCRAPLING:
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

    # 单信源硬限：在爬取层直接截断，最早的强制点
    max_art = feed.get("max_articles")
    if max_art is not None:
        try:
            limit = int(max_art)
            if limit > 0 and len(articles) > limit:
                logger.info(f"信源 [{source_name}] 爬取层硬限: {len(articles)} → {limit} 篇")
                articles = articles[:limit]
        except (ValueError, TypeError):
            pass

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

    exclude_rules = filter_cfg.get("exclude_rules") or []
    # 预编译排除关键词（大小写不敏感匹配标题）
    exclude_keywords = [r.lower() for r in exclude_rules if r and isinstance(r, str) and r.strip()] if exclude_rules else []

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
    excluded_by_rules = 0
    for res in results:
        if isinstance(res, dict):
            src_articles = res.get("articles", [])
            total_raw_count += res.get("raw_count", 0)
            # 筛选偏好预过滤：标题命中 exclude_rules 的文章直接剔除
            if exclude_keywords:
                for art in src_articles:
                    title_lower = (art.get("title") or "").lower()
                    if any(kw in title_lower for kw in exclude_keywords):
                        excluded_by_rules += 1
                        logger.debug(f"筛选偏好预过滤剔除: [{art.get('source_name')}] {art.get('title')}")
                        continue
                    all_articles.append(art)
            else:
                all_articles.extend(src_articles)
        elif isinstance(res, Exception):
            logger.error(f"抓取信源发生未捕获异常: {res}")

    if excluded_by_rules:
        logger.info(f"筛选偏好预过滤：共剔除 {excluded_by_rules} 篇命中 exclude_rules 的文章")
    return {"articles": all_articles, "raw_count": total_raw_count}
