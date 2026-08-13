"""
信源快捷发现模块 — 纯程序化实现

流程：
  关键词模式：DDG搜索 → Bing搜索 → 提取网站 → RSS自动发现 → feedparser验证
  URL模式：直接访问 → RSS自动发现 → feedparser验证

搜索引擎优先级：
  1. DuckDuckGo（需 ddgs 库 + 网络/代理，结果质量高）
  2. Bing cn.bing.com（国内直连可用，<cite> 标签提取）
  任一引擎返回结果即停止，不再尝试下一个
"""

import asyncio
import logging
import os
import re
from urllib.parse import urljoin, urlparse

import feedparser
import httpx

logger = logging.getLogger(__name__)

# ── 代理配置 ──

def _get_proxy() -> str | None:
    """从 filter_config.json 读取代理地址（与 scraper 统一），env 作为兜底"""
    try:
        import config
        filter_cfg = config.get_filter_config()
        proxy = filter_cfg.get("http_proxy") or None
        if proxy:
            return proxy
    except Exception:
        pass
    return os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY") or None


def _build_httpx_kwargs() -> dict:
    """构建 httpx.AsyncClient 的公共 kwargs（含代理）"""
    proxy = _get_proxy()
    kwargs = {
        "timeout": 10.0,
        "follow_redirects": True,
        "headers": {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                          "AppleWebKit/537.36 (KHTML, like Gecko) "
                          "Chrome/126.0 Safari/537.36",
        },
    }
    if proxy:
        kwargs["proxy"] = proxy
        logger.info(f"feed_discovery 使用代理: {proxy}")
    return kwargs


# ── 判断输入模式 ──

def _is_url(text: str) -> bool:
    """判断输入是 URL 还是关键词"""
    t = text.strip()
    if t.startswith("http://") or t.startswith("https://"):
        return True
    if re.match(r'^[\w.-]+\.\w{2,}(/|$)', t):
        return True
    return False


def _normalize_url(text: str) -> str:
    """将裸域名补全为 https URL"""
    t = text.strip()
    if not t.startswith("http"):
        t = "https://" + t
    return t.rstrip("/")


# ── 搜索引擎 1：DuckDuckGo（优先，结果质量高） ──

async def _search_duckduckgo(keyword: str, max_results: int = 10) -> list[dict]:
    """
    用 ddgs 库搜索关键词。
    v9+ 包名从 duckduckgo_search 改为 ddgs，只有同步 DDGS。
    如果库未安装或搜索失败，返回空列表。
    """
    # 尝试导入新包名 ddgs，再试旧包名
    DDGS = None
    for mod_name in ("ddgs", "duckduckgo_search"):
        try:
            mod = __import__(mod_name)
            DDGS = getattr(mod, "DDGS", None)
            if DDGS:
                break
        except ImportError:
            continue
    if DDGS is None:
        logger.debug("ddgs / duckduckgo-search 均未安装，跳过 DDG 搜索")
        return []

    try:
        def _sync_search():
            proxy = _get_proxy()
            kwargs = {}
            if proxy:
                kwargs["proxy"] = proxy
            with DDGS(**kwargs) as ddgs:
                return list(ddgs.text(f"{keyword} RSS feed", max_results=max_results))

        results_raw = await asyncio.to_thread(_sync_search)
        return [
            {"title": r.get("title", ""), "url": r.get("href", ""), "snippet": r.get("body", "")}
            for r in results_raw
            if r.get("href")
        ]
    except Exception as e:
        logger.warning(f"DuckDuckGo 搜索失败: {e}")
        return []


# ── 搜索引擎 2：Bing cn.bing.com（国内直连可用） ──

async def _search_bing(keyword: str, max_results: int = 10) -> list[dict]:
    """
    用 cn.bing.com 搜索提取网站列表。
    cn.bing.com 在国内可直连，即使触发 CAPTCHA 仍可能返回搜索结果。
    使用 <cite> 标签 + b_algo 双重提取策略。
    """
    try:
        kwargs = _build_httpx_kwargs()
        async with httpx.AsyncClient(**kwargs) as client:
            # 中文搜索词提高国内结果命中率
            query = f"{keyword} RSS 订阅 feed"
            resp = await client.get(
                "https://cn.bing.com/search",
                params={"q": query, "count": str(max_results)},
            )
            if resp.status_code != 200:
                logger.warning(f"Bing 搜索返回 HTTP {resp.status_code}")
                return []

            html = resp.text
            results = []
            seen = set()

            # 策略 1：从 <cite> 标签提取 URL
            for match in re.finditer(r'<cite[^>]*>(.*?)</cite>', html, re.DOTALL):
                raw = match.group(1)
                # 清理 HTML 标签和 › 箭头
                url_text = re.sub(r'<[^>]+>', '', raw).strip()
                url_text = url_text.split('›')[0].strip()
                # 补全协议
                if url_text and not url_text.startswith("http"):
                    url_text = "https://" + url_text
                if url_text and url_text.startswith("http") and url_text not in seen:
                    if 'bing.com' not in url_text and 'microsoft.com' not in url_text:
                        seen.add(url_text)
                        results.append({"title": "", "url": url_text, "snippet": ""})

            # 策略 2：从 b_algo <a> 标签提取（补充标题）
            algo_links = {}
            for match in re.finditer(
                r'<li\s+class="b_algo"[^>]*>.*?<a[^>]+href\s*=\s*["\']([^"\']+)["\'][^>]*>(.*?)</a>',
                html, re.IGNORECASE | re.DOTALL
            ):
                url = match.group(1)
                title = re.sub(r'<[^>]+>', '', match.group(2)).strip()
                if url.startswith("http") and 'bing.com' not in url:
                    algo_links[url] = title

            # 用 b_algo 的标题补充 <cite> 结果
            for r in results:
                if not r["title"] and r["url"] in algo_links:
                    r["title"] = algo_links[r["url"]]

            # b_algo 中有但 <cite> 中没出现的也加上
            for url, title in algo_links.items():
                if url not in seen:
                    seen.add(url)
                    results.append({"title": title, "url": url, "snippet": ""})

            results = results[:max_results]
            logger.info(f"Bing 搜索 [{keyword}] 返回 {len(results)} 个结果")
            return results

    except Exception as e:
        logger.warning(f"Bing 搜索失败: {e}")
        return []


# ── RSS 自动发现 ──

# 匹配 HTML <head> 中的 RSS/Atom <link> 标签
_RSS_LINK_RE = re.compile(
    r'<link[^>]+rel\s*=\s*["\']alternate["\'][^>]+'
    r'type\s*=\s*["\']application/(rss|atom)\+xml["\'][^>]+'
    r'href\s*=\s*["\']([^"\']+)["\']',
    re.IGNORECASE | re.DOTALL
)

_RSS_LINK_RE_ALT = re.compile(
    r'<link[^>]+href\s*=\s*["\']([^"\']+)["\'][^>]+'
    r'type\s*=\s*["\']application/(rss|atom)\+xml["\']',
    re.IGNORECASE | re.DOTALL
)

_COMMON_RSS_PATHS = [
    "/feed", "/rss", "/feed.xml", "/index.xml",
    "/atom.xml", "/rss.xml", "/feeds", "/feeds/all",
    "/feed/atom", "/feed/rss",
]


async def _discover_rss_from_html(client: httpx.AsyncClient, site_url: str) -> list[dict]:
    """
    访问网站首页，从 HTML 中提取 RSS/Atom 链接。
    返回 [{url, type, name}]
    """
    feeds = []
    try:
        resp = await client.get(site_url, follow_redirects=True, timeout=8.0)
        if resp.status_code != 200:
            return feeds
        html = resp.text
    except Exception as e:
        logger.debug(f"访问 {site_url} 失败: {e}")
        return feeds

    found_urls = set()

    for match in _RSS_LINK_RE.finditer(html):
        feed_type, href = match.group(1), match.group(2)
        abs_url = urljoin(site_url, href)
        if abs_url not in found_urls:
            found_urls.add(abs_url)
            feeds.append({"url": abs_url, "type": feed_type, "name": ""})

    for match in _RSS_LINK_RE_ALT.finditer(html):
        href, feed_type = match.group(1), match.group(2)
        abs_url = urljoin(site_url, href)
        if abs_url not in found_urls:
            found_urls.add(abs_url)
            feeds.append({"url": abs_url, "type": feed_type, "name": ""})

    title_match = re.search(r'<title[^>]*>([^<]+)</title>', html, re.IGNORECASE)
    site_title = title_match.group(1).strip() if title_match else ""

    if not feeds:
        parsed = urlparse(site_url)
        base = f"{parsed.scheme}://{parsed.netloc}"
        for path in _COMMON_RSS_PATHS:
            candidate = base + path
            if candidate not in found_urls:
                found_urls.add(candidate)
                feeds.append({"url": candidate, "type": "rss", "name": ""})

    for f in feeds:
        if not f["name"]:
            f["name"] = site_title

    return feeds


# ── Feed 验证 ──

async def _verify_feed(client: httpx.AsyncClient, feed_info: dict) -> dict | None:
    """
    验证单个 feed URL 是否可用。
    用 GET 请求 + feedparser.parse 确认 feed 有效。
    """
    url = feed_info["url"]
    try:
        resp = await client.get(url, follow_redirects=True, timeout=8.0)
        if resp.status_code != 200:
            return None

        parsed = feedparser.parse(resp.text)

        feed_title = ""
        feed_desc = ""
        if parsed.get("feed"):
            feed_title = parsed["feed"].get("title", "") or ""
            feed_desc = parsed["feed"].get("description", "") or parsed["feed"].get("subtitle", "") or ""

        if not feed_title and not parsed.get("entries"):
            return None

        name = feed_info.get("name", "")
        if not name or name == feed_info.get("_site_title"):
            name = feed_title or urlparse(url).netloc

        return {
            "name": name,
            "url": str(resp.url),
            "type": feed_info.get("type", "rss"),
            "description": feed_desc or feed_info.get("description", ""),
            "verified": True,
        }
    except Exception as e:
        logger.debug(f"验证 feed {url} 失败: {e}")
        return None


# ── 主入口 ──

async def discover_feeds(input_text: str) -> dict:
    """
    信源快捷发现主入口。

    参数：
        input_text: 用户输入（关键词或 URL）

    返回：
        {
            "mode": "keyword" | "url",
            "keyword": "原始输入",
            "feeds": [{name, url, type, description, verified}],
            "error": "可选错误信息"
        }
    """
    input_text = input_text.strip()
    if not input_text:
        return {"mode": "keyword", "keyword": "", "feeds": []}

    is_url_mode = _is_url(input_text)

    # ── 阶段 1：获取候选网站列表 ──
    candidate_sites = []

    if is_url_mode:
        target_url = _normalize_url(input_text)
        candidate_sites.append({"url": target_url, "title": "", "snippet": ""})
        # 尝试加/去 www 前缀（很多中文站 www 与裸域名行为不同）
        parsed = urlparse(target_url)
        host = parsed.netloc
        if host.startswith("www."):
            alt_url = target_url.replace(f"://www.", "://", 1)
            candidate_sites.append({"url": alt_url, "title": "", "snippet": ""})
        else:
            alt_url = target_url.replace("://", "://www.", 1)
            candidate_sites.append({"url": alt_url, "title": "", "snippet": ""})
    else:
        # 关键词模式：先 DDG（结果质量高），再 Bing（国内可用）
        candidate_sites = await _search_duckduckgo(input_text, max_results=10)
        if candidate_sites:
            logger.info(f"关键词 [{input_text}] DDG 搜索成功，{len(candidate_sites)} 个结果")
        else:
            candidate_sites = await _search_bing(input_text, max_results=10)
            if candidate_sites:
                logger.info(f"关键词 [{input_text}] Bing 搜索成功，{len(candidate_sites)} 个结果")

        if not candidate_sites:
            return {
                "mode": "keyword",
                "keyword": input_text,
                "feeds": [],
                "error": "搜索引擎均不可用。请尝试直接输入网站 URL（如 36kr.com、ign.com），或在 .env 中配置 HTTP_PROXY"
            }

    # ── 阶段 2：对每个网站做 RSS 自动发现 ──
    all_discovered = []

    httpx_kwargs = _build_httpx_kwargs()
    async with httpx.AsyncClient(**httpx_kwargs) as client:
        sem = asyncio.Semaphore(5)

        async def _discover_with_sem(site_info: dict) -> list[dict]:
            async with sem:
                discovered = await _discover_rss_from_html(client, site_info["url"])
                for f in discovered:
                    if site_info.get("snippet") and not f.get("description"):
                        f["description"] = site_info["snippet"]
                    f["_site_title"] = site_info.get("title", "")
                return discovered

        tasks = [_discover_with_sem(site) for site in candidate_sites]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for res in results:
            if isinstance(res, list):
                all_discovered.extend(res)
            elif isinstance(res, Exception):
                logger.warning(f"RSS 自动发现异常: {res}")

    if not all_discovered:
        return {
            "mode": "url" if is_url_mode else "keyword",
            "keyword": input_text,
            "feeds": [],
            "error": "未在搜索到的网站中发现 RSS 订阅源" if not is_url_mode else "未在该网站中发现 RSS 订阅源",
        }

    # ── 阶段 3：并发验证所有发现的 feed URL ──
    async with httpx.AsyncClient(**httpx_kwargs) as client:
        verify_sem = asyncio.Semaphore(8)

        async def _verify_with_sem(feed_info: dict) -> dict | None:
            async with verify_sem:
                return await _verify_feed(client, feed_info)

        verify_tasks = [_verify_with_sem(f) for f in all_discovered]
        verified_results = await asyncio.gather(*verify_tasks, return_exceptions=True)

    verified_feeds = []
    seen_urls = set()
    for res in verified_results:
        if isinstance(res, dict) and res["url"] not in seen_urls:
            seen_urls.add(res["url"])
            verified_feeds.append(res)

    return {
        "mode": "url" if is_url_mode else "keyword",
        "keyword": input_text,
        "feeds": verified_feeds,
    }
