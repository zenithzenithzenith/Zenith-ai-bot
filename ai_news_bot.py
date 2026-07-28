"""
AI 行业硬核资讯自动化抓取与 AI 处理脚本 (Service Layer v2.0)
"""

# ========================================================
# THIRD-PARTY LICENSE NOTICE
# This software utilizes the 'Scrapling' framework (https://github.com/D4Vinci/Scrapling)
# for advanced web scraping and WAF bypass under the BSD 3-Clause License.
# Copyright (c) Karim shoair (D4Vinci). All rights reserved.
# ========================================================

import os
os.environ["OTEL_SDK_DISABLED"] = "true"
os.environ["OTEL_PYTHON_DISABLED"] = "true"
os.environ["OTEL_TRACES_EXPORTER"] = "none"

from core.config import get_settings, reload_settings
import asyncio
import sys
import re
import json
import logging
import shutil
import logging.handlers  # 修复 E5：RotatingFileHandler 所需
import calendar
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading
import pytz
import feedparser
import requests
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

import random
from scrapling.fetchers import Fetcher
from bs4 import BeautifulSoup
from dotenv import load_dotenv
# 修复 #3: 增加 tenacity 重试组件导入
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

# 脚本顶部加载 .env 配置文件 (TASK-08)
load_dotenv()

from channels.base import BaseChannel, ChannelMessage
from channels.registry import ChannelRegistry, initialize_channels
from core.llm_client import _acquire_llm_token, LLMNetworkError, call_llm_with_backoff, LLM_RPM_LIMIT, LLM_WINDOW_SEC

# UPGRADE-04: 语义去重（基于标题向量相似度，避免同事件多次推送）
class ArticleDict(dict):
    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name)
    def __setattr__(self, name, value):
        self[name] = value


_SCRAPER_UA_LIST = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:126.0) Gecko/20100101 Firefox/126.0",
]

class ScraperService:
    def __init__(self):
        import json, os, pathlib, logging, requests, urllib3
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

        # ===== 物理级代理加载 =====
        # 彻底抛弃 get_settings()，直接从磁盘读取 filter_config.json
        # 这是唯一能在 APScheduler 后台子线程中 100% 拿到最新代理的方式
        proxy_str = ""
        try:
            cfg_path = pathlib.Path(__file__).parent / "filter_config.json"
            if cfg_path.exists():
                with open(cfg_path, "r", encoding="utf-8") as f:
                    cfg = json.load(f)
                proxy_str = (
                    cfg.get("http_proxy", "")
                    or cfg.get("proxy", "")
                    or cfg.get("httpProxy", "")
                    or ""
                ).strip()
        except Exception as e:
            logging.warning(f"[ScraperService] 物理读取 filter_config.json 失败: {e}")

        # 若 filter_config.json 中没有，再尝试读取 settings.json
        if not proxy_str:
            try:
                s_path = pathlib.Path(__file__).parent / "settings.json"
                if s_path.exists():
                    with open(s_path, "r", encoding="utf-8") as f:
                        s = json.load(f)
                    proxy_str = (
                        s.get("http_proxy", "")
                        or s.get("proxy", "")
                        or ""
                    ).strip()
            except Exception as e:
                logging.warning(f"[ScraperService] 物理读取 settings.json 失败: {e}")

        # 强制写入 OS 环境变量（所有大小写组合），确保底层 urllib3 自动识别
        if proxy_str:
            # 自动补全 http:// 前缀
            if not proxy_str.startswith("http"):
                proxy_str = "http://" + proxy_str
            for k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
                os.environ[k] = proxy_str
            self._proxies = {"http": proxy_str, "https": proxy_str}
            logging.info(f"[ScraperService] 代理已从物理文件载入并注入 OS 环境: {proxy_str}")
        else:
            self._proxies = None
            logging.warning("[ScraperService] 未检测到任何代理配置，将尝试直连（海外信源可能失败）")

        self._node_fail_count = {}

    def _fetch_url(self, url: str):
        """用标准 requests 替代 Scrapling Fetcher，确保代理可靠传递。"""
        import requests as _req

        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/125.0.0.0 Safari/537.36"
            ),
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        }

        class _Response:
            def __init__(self, status, body):
                self.status = status
                self.body = body

        try:
            resp = _req.get(
                url,
                headers=headers,
                proxies=self._proxies,
                timeout=15,
                verify=False,
                allow_redirects=True,
            )
            return _Response(resp.status_code, resp.text)
        except _req.exceptions.Timeout:
            logging.error(f"[_fetch_url] 连接超时 (>15s): {url}")
            return _Response(408, "")
        except _req.exceptions.ProxyError as e:
            logging.error(f"[_fetch_url] 代理连接失败 [{url}]: {e}")
            return _Response(502, "")
        except Exception as e:
            logging.error(f"[_fetch_url] 请求失败 [{url}]: {type(e).__name__}: {e}")
            return _Response(500, "")

    def _get_scraper_headers(self) -> dict:
        return {
            "User-Agent":      random.choice(_SCRAPER_UA_LIST),
            "Accept":          "application/rss+xml,application/xml,text/xml,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8",
            "Accept-Encoding": "gzip, deflate",
            "Connection":      "keep-alive",
            "Cache-Control":   "no-cache",
        }

    def _fetch_rss_source(self, url: str, source_name: str) -> list:
        try:
            resp = requests.get(
                url,
                headers=self._get_scraper_headers(),
                timeout=12,           # 单源最长等待 12 秒
                allow_redirects=True,
                proxies=self._proxies,
                verify=False,   # 走代理时忽略境外站点 SSL 证书校验，大幅提升成功率
            )
            resp.raise_for_status()
            parsed = feedparser.parse(resp.text)
            if parsed.bozo and not parsed.entries:
                raise RuntimeError(f"feedparser 解析失败: {parsed.bozo_exception}")
            return self._parse_feed_entries(parsed.entries, source_name)
        except requests.HTTPError as e:
            raise RuntimeError(f"HTTP {e.response.status_code}") from e
        except requests.Timeout:
            raise RuntimeError("连接超时 (>12s)") from None
        except Exception as e:
            raise RuntimeError(str(e)) from e

    def fetch_from_rsshub(self, route: str) -> bytes:
        """多镜像容灾机制获取 RSSHub 路由"""
        from core.resilience import RssHubNodeCircuitBreaker, CircuitBreakerError
        for base_url in get_settings().rsshub_instances:
            # 修复 N2【速度】：若该节点本次运行已累计失败 2 次则直接跳过，避免无效等待
            if self._node_fail_count.get(base_url, 0) >= 2:
                logging.debug(f"节点 [{base_url}] 本次运行已累计失败 2 次，自动跳过")
                continue
            breaker = RssHubNodeCircuitBreaker.get(base_url)
            
            def _fetch_node():
                url = f"{base_url.rstrip('/')}{route}"
                logging.info(f"尝试从 RSSHub 节点 [{base_url}] 获取 {route}...")
                response = self._fetch_url(url)
                if response.status != 200 or not response.body:
                    raise Exception(f"HTTP {response.status} or empty body")
                return response.body

            try:
                return breaker(_fetch_node)()
            except CircuitBreakerError:
                logging.warning(f"RSSHub 节点 [{base_url}] 处于熔断开路状态，跳过")
            except Exception as e:
                logging.warning(f"节点 [{base_url}] 发生请求异常: {e}")
                self._node_fail_count[base_url] = self._node_fail_count.get(base_url, 0) + 1  # 修复 N2：异常计入失败次数
        return None

    def _scrape_anthropic_fallback(self) -> list:
        """Next.js 页面 __NEXT_DATA__ 解析 & A 标签提取双重容灾抓取 Anthropic 新闻"""
        url = "https://www.anthropic.com/news"
        logging.info("启动 Anthropic 官网直接网页抓取备份方案...")
        try:
            response = self._fetch_url(url)
            if response.status != 200:
                return []
            soup = BeautifulSoup(response.body, 'html.parser')
            posts = []

            # 1. 尝试解析 Next.js 的 __NEXT_DATA__ JSON 块（无损还原）
            next_data_script = soup.find('script', id='__NEXT_DATA__')
            if next_data_script:
                try:
                    data = json.loads(next_data_script.string)
                    extracted = []

                    def _extract_nextdata_posts(obj):  # 修复 E2：重命名消除同名歧义
                        if isinstance(obj, dict):
                            if 'slug' in obj and 'title' in obj:
                                extracted.append({
                                    'title': obj['title'],
                                    'link': f"https://www.anthropic.com/news/{obj['slug']}",
                                    'published_parsed': None,
                                    'summary': obj.get('summary', '') or obj.get('description', ''),
                                    'source': 'Anthropic News'
                                })
                            for v in obj.values():
                                _extract_nextdata_posts(v)
                        elif isinstance(obj, list):
                            for item in obj:
                                _extract_nextdata_posts(item)

                    _extract_nextdata_posts(data)
                    if extracted:
                        logging.info(f"通过 __NEXT_DATA__ 解析成功还原出 {len(extracted)} 篇 Anthropic 文章")
                        return extracted
                except Exception as ex:
                    logging.debug(f"__NEXT_DATA__ 树递归解析失败: {ex}")

            # 2. 兜底 A 标签提取
            for a in soup.find_all('a', href=True):
                href = a['href']
                if '/news/' in href or href.startswith('/news/'):
                    title = a.get_text(strip=True)
                    if len(title) > 10:
                        full_url = href if href.startswith('http') else f"https://www.anthropic.com{href}"
                        posts.append({
                            'title': title,
                            'link': full_url,
                            'published_parsed': None,
                            'summary': '',
                            'source': 'Anthropic News'
                        })
            unique_posts = {p['link']: p for p in posts}.values()
            logging.info(f"BeautifulSoup A 标签方式兜底抓取到 {len(unique_posts)} 篇 Anthropic 新闻")
            return list(unique_posts)
        except Exception as e:
            logging.error(f"Anthropic 官网网页兜底抓取发生异常: {e}")
            return []

    # 修复 #10【可维护性】：定义通用的私有 HTML Fallback 爬虫方法以消除冗余代码
    def _generic_html_fallback(
        self,
        url: str,
        source_name: str,
        path_keyword: str,
        domain_prefix: str,
        enable_json_block: bool = False,
        enable_regex_fallback: bool = False,
        min_title_len: int = 10
    ) -> list:
        logging.info(f"启动通用 HTML 兜底爬取方案: {url}...")
        try:
            response = self._fetch_url(url)
            if response.status != 200:
                logging.error(f"通用 HTML 爬取失败，状态码: {response.status}")
                return []
            soup = BeautifulSoup(response.body, 'html.parser')
            posts = []

            # 1. 优先尝试寻找并解析静态 JSON 块
            if enable_json_block:
                def _extract_json_posts(obj, posts, depth=0, max_depth=25, counter=None):
                    if counter is None:
                        counter = {"count": 0}
                    if depth > max_depth:
                        return
                    counter["count"] += 1
                    if counter["count"] > 3000:
                        return
                    if isinstance(obj, dict):
                        title = obj.get('title')
                        link = obj.get('link') or obj.get('url') or obj.get('href') or obj.get('pathname') or obj.get('slug')
                        if isinstance(title, str) and len(title.strip()) > min_title_len and isinstance(link, str):
                            full_url = link if link.startswith('http') else (domain_prefix + link if link.startswith('/') else f"{domain_prefix}/{link}")
                            if path_keyword in full_url:
                                posts.append({
                                    'title': title.strip(),
                                    'link': full_url,
                                    'published_parsed': None,
                                    'summary': obj.get('summary', '') or obj.get('description', '') or '',
                                    'source': source_name
                                })
                        for v in obj.values():
                            _extract_json_posts(v, posts, depth + 1, max_depth, counter)
                    elif isinstance(obj, list):
                        for item in obj:
                            _extract_json_posts(item, posts, depth + 1, max_depth, counter)

                json_scripts = soup.find_all('script', type='application/json')
                for script in json_scripts:
                    if script.string:
                        try:
                            data = json.loads(script.string)
                            _extract_json_posts(data, posts)
                        except (json.JSONDecodeError, RecursionError, TypeError) as e:
                            logging.debug(f"通用 HTML 爬虫解析 JSON script 块出错: {e}")
                        except Exception as e:
                            logging.debug(f"通用 HTML 爬虫解析 JSON script 块出错: {e}")

            # 2. 传统 A 标签遍历
            for a in soup.find_all('a', href=True):
                href = a['href']
                if path_keyword in href:
                    title = a.get_text(strip=True)
                    if not title:
                        inner_elem = a.find(['h3', 'h4', 'div'])
                        if inner_elem:
                            title = inner_elem.get_text(strip=True)
                    if title and len(title) > min_title_len:
                        full_url = href if href.startswith('http') else (domain_prefix + href if href.startswith('/') else f"{domain_prefix}/{href}")
                        posts.append({
                            'title': title,
                            'link': full_url,
                            'published_parsed': None,
                            'summary': '',
                            'source': source_name
                        })

            unique_posts = list({p['link']: p for p in posts}.values())

            # 3. 终极正则暴力兜底
            if not unique_posts and enable_regex_fallback:
                logging.info("A 标签和 JSON 块未捕获到任何结果，启动终极正则暴力提取...")
                html_str = response.body.decode('utf-8', errors='ignore')
                pattern = re.compile(r'"title":\s*"([^"]+?)".*?(?:"url"|"link"|"slug"|"href"|"pathname"):\s*"([^"]+?)"')
                for match in pattern.finditer(html_str):
                    title, path = match.groups()
                    path = path.replace('\\/', '/')
                    if path_keyword in path or path.startswith(path_keyword):
                        full_url = path if path.startswith('http') else (domain_prefix + path if path.startswith('/') else f"{domain_prefix}/{path}")
                        title_clean = title.encode().decode('unicode-escape', errors='ignore') if '\\u' in title else title
                        title_clean = title_clean.replace('\\"', '"').strip()
                        if len(title_clean) > min_title_len:
                            posts.append({
                                'title': title_clean,
                                'link': full_url,
                                'published_parsed': None,
                                'summary': '',
                                'source': source_name
                            })
                unique_posts = list({p['link']: p for p in posts}.values())

            logging.info(f"{source_name} 官网兜底共抓取到 {len(unique_posts)} 篇文章")
            return unique_posts
        except Exception as e:
            logging.error(f"{source_name} 官网网页兜底抓取发生异常: {e}")
            return []

    def _scrape_deepmind_fallback(self) -> list:
        # 修复 #10【可维护性】：调用通用 HTML 爬取私有方法简化 DeepMind 博客提取
        return self._generic_html_fallback(
            url="https://deepmind.google/blog/",
            source_name="Google DeepMind Blog",
            path_keyword="/blog/",
            domain_prefix="https://deepmind.google",
            enable_json_block=False,
            enable_regex_fallback=False,
            min_title_len=8
        )

    def _scrape_meta_fallback(self) -> list:
        # 修复 #10【可维护性】：调用通用 HTML 爬取私有方法简化 Meta AI 博客提取
        return self._generic_html_fallback(
            url="https://ai.meta.com/blog/",
            source_name="Meta AI Blog",
            path_keyword="/blog/",
            domain_prefix="https://ai.meta.com",
            enable_json_block=True,
            enable_regex_fallback=True,
            min_title_len=10
        )

    def _scrape_mistral_fallback(self) -> list:
        # 修复 #10【可维护性】：调用通用 HTML 爬取私有方法简化 Mistral AI 博客提取
        return self._generic_html_fallback(
            url="https://mistral.ai/news/",
            source_name="Mistral AI Blog",
            path_keyword="/news/",
            domain_prefix="https://mistral.ai",
            enable_json_block=False,
            enable_regex_fallback=True,
            min_title_len=8
        )

    def _parse_feed_entries(self, entries: list, source_name: str) -> list:
        """
        通用 RSS 条目解析器 — 不绑定任何特定领域或站点。
        自动适配所有符合 RSS 2.0 / Atom 规范的 Feed。
        """
        articles = []
        for entry in entries:
            # ── 标题（必填，空标题直接跳过）─────────────────────
            title = (getattr(entry, "title", None) or "").strip()
            if not title:
                continue
            
            # ── 链接（必填，无链接跳过）──────────────────────────
            link = (getattr(entry, "link", None) or "").strip()
            if not link:
                continue
            
            # ── 正文（优先级：content > summary > title）─────────
            content = ""
            if hasattr(entry, "content") and entry.content:
                content = entry.content[0].get("value", "")
            elif hasattr(entry, "summary"):
                content = entry.summary or ""
            elif hasattr(entry, "description"):
                content = entry.description or ""
            
            # 移除 HTML 标签，保留纯文本
            content = re.sub(r"<[^>]+>", " ", content).strip()
            
            # ── 发布时间（宽松处理，获取不到则用当前时间）──────────
            pub_time = ""
            for attr in ("published", "updated", "created"):
                val = getattr(entry, attr, None)
                if val:
                    pub_time = val
                    break
            
            published_parsed = getattr(entry, "published_parsed", None) or getattr(entry, "updated_parsed", None)

            articles.append({
                "title":        title,
                "url":          link,
                "link":         link,
                "content":      content[:2000],  # 截断防止 token 溢出
                "summary":      content[:2000],
                "source":       source_name,
                "publish_time": pub_time,
                "published_parsed": published_parsed,
            })
        MAX_ARTICLES_PER_SOURCE = getattr(get_settings(), "max_articles_per_source", 30)

        if len(articles) > MAX_ARTICLES_PER_SOURCE:
            # 按 publish_time 降序排序，保留最新的 N 篇
            articles.sort(
                key=lambda x: str(x.get("publish_time", "")),
                reverse=True
            )
            articles = articles[:MAX_ARTICLES_PER_SOURCE]
            logging.info(
                f"[信源截断] 信源 [{source_name}] 文章数超过上限，已截取最新 {MAX_ARTICLES_PER_SOURCE} 篇"
            )

        return articles

    def _fetch_feed_with_retry(self, feed: dict) -> tuple:
        """对单个信源进行抓取，结合 tenacity 重试与熔断机制"""
        from core.resilience import SourceCircuitBreaker, CircuitBreakerError
        name = feed['name']
        breaker = SourceCircuitBreaker.get(name)

        @retry(
            retry=retry_if_exception_type((RuntimeError, Exception)),
            stop=stop_after_attempt(3),
            wait=wait_exponential(multiplier=1, min=2, max=10),
            reraise=True,
        )
        def _fetch_with_tenacity():
            # ✅ articles 和 failed_info 在这里赋值，后续处理也必须在这里
            articles, failed_info = self._fetch_single_source(feed)
            if failed_info:
                raise RuntimeError(failed_info["error"])

            # ✅ 截断逻辑必须在嵌套函数内部
            MAX_ARTICLES_PER_SOURCE = getattr(get_settings(), "max_articles_per_source", 30)
            if len(articles) > MAX_ARTICLES_PER_SOURCE:
                articles.sort(
                    key=lambda x: str(x.get("publish_time", "")),
                    reverse=True
                )
                articles_truncated = articles[:MAX_ARTICLES_PER_SOURCE]
                logging.info(
                    f"[信源截断] 信源 [{name}] 文章数超过上限，"
                    f"已截取最新 {MAX_ARTICLES_PER_SOURCE} 篇"
                )
                return articles_truncated

            # ✅ return 在嵌套函数内部
            return articles

        # ✅ @breaker 装饰的 _execute 必须在 _fetch_with_tenacity 定义之后、
        #    且在 _fetch_feed_with_retry 的主体（非嵌套）层级上定义
        @breaker
        def _execute():
            return _fetch_with_tenacity()

        # ✅ 主体逻辑：调用 _execute() 并做熔断异常处理
        try:
            articles = _execute()
            return articles, None
        except CircuitBreakerError:
            logging.warning(f"信源 [{name}] 熔断器已开路，安全跳过该信源")
            url = feed.get('url', f"RSSHub {feed.get('route', '')}")
            return [], {
                "name": name,
                "source": name,
                "url": url,
                "error": "熔断器开路，已自动跳过"
            }
        except Exception as e:
            import traceback
            logging.error(
                f"[信源失败] {name}: {type(e).__name__}: {e}\n"
                + traceback.format_exc()
            )
            url = feed.get('url', f"RSSHub {feed.get('route', '')}")
            return [], {
                "name": name,
                "source": name,
                "url": url,
                "error": str(e)
            }

    def _fetch_single_source(self, feed: dict) -> tuple:
        """在并发子线程中独立获取单条 Feed (TASK-09) — 通用解析无特定站点特判"""
        import time
        from core.metrics import scraper_latency, scraper_fetch_total
        from core.tracing import tracer
        from opentelemetry import trace

        name = feed['name']
        ftype = feed['type']
        
        source_articles = []
        failed_info = None
        
        start_time = time.time()
        with tracer.start_as_current_span("fetch_source", attributes={"source": name, "type": ftype}) as span:
            try:
                feed_type = feed.get("type", "rss")
                # 将 tsshub 视同 rsshub，走 RSSHub 路由抓取
                if feed_type in ("rsshub", "tsshub"):
                    route = feed.get("route", "")
                    if not route:
                        # route 为空则尝试从 url 字段提取路径部分
                        from urllib.parse import urlparse
                        parsed = urlparse(feed.get("url", ""))
                        route = parsed.path
                    raw_bytes = self.fetch_from_rsshub(route)
                    if raw_bytes is None:
                        raise Exception(f"所有 RSSHub 镜像均不可达，route={route}")
                    import feedparser
                    parsed_feed = feedparser.parse(raw_bytes)
                    source_articles = self._parse_feed_entries(parsed_feed.entries, feed.get("name", route))

                elif feed_type in ("rss", "atom"):
                    # atom 与 rss 本质均可用 feedparser 解析
                    url = feed.get("url", "")
                    source_articles = self._fetch_rss_source(url, feed.get("name", url))

                else:
                    # 未知类型回退
                    url = feed.get("url", feed.get("route", ""))
                    source_articles = self._fetch_rss_source(url, feed.get("name", url))

            except Exception as e:
                url = feed.get('url', f"RSSHub {feed.get('route', '')}")
                failed_info = {
                    "name": name,
                    "source": name,
                    "url": url,
                    "error": str(e)
                }
                logging.error(f"并发抓取源 [{name}] 线程内部异常: {e}")
                span.record_exception(e)
                span.set_status(trace.StatusCode.ERROR, str(e))
            finally:
                duration = time.time() - start_time
                scraper_latency.labels(source=name).observe(duration)
                if failed_info:
                    scraper_fetch_total.labels(source=name, status="failed").inc()
                    span.set_attribute("fetch.status", "failed")
                    span.set_attribute("fetch.error", failed_info["error"])
                else:
                    scraper_fetch_total.labels(source=name, status="success").inc()
                    span.set_attribute("fetch.status", "success")
                    span.set_attribute("fetch.articles_count", len(source_articles))
            
        return source_articles, failed_info

    def fetch_all_sources(self, feeds: list = None) -> tuple:
        """并发抓取加速，完美做到多线程写保护安全，最多8个工作线程，整批30秒超时强制收尾"""
        if feeds is None:
            feeds = get_settings().load_feeds()

        total_feeds = len(feeds)
        logging.info(f"[FETCH_SUMMARY] 开始并发抓取，共 {total_feeds} 个激活信源")
        results, failed = [], []
        
        with ThreadPoolExecutor(max_workers=8) as executor:
            futures = {
                executor.submit(self._fetch_feed_with_retry, feed): feed
                for feed in feeds
            }
            try:
                for future in as_completed(futures, timeout=30):
                    feed = futures[future]
                    try:
                        articles, err = future.result(timeout=3)
                        if err:
                            err_msg = err["error"] if isinstance(err, dict) and "error" in err else str(err)
                            failed.append({
                                "name": feed["name"],
                                "source": feed["name"],
                                "url": feed.get('url', f"RSSHub {feed.get('route', '')}"),
                                "error": err_msg
                            })
                        else:
                            results.extend(articles)
                    except Exception as e:
                        failed.append({
                            "name": feed["name"],
                            "source": feed["name"],
                            "url": feed.get('url', f"RSSHub {feed.get('route', '')}"),
                            "error": str(e)
                        })
            except TimeoutError:
                logging.warning("[FETCH_SUMMARY] 整批抓取超过全局 30 秒超时限制，自动收取已完成信源并跳过未完成任务")
                for future, feed in futures.items():
                    if not future.done():
                        future.cancel()
                        failed.append({
                            "name": feed["name"],
                            "source": feed["name"],
                            "url": feed.get('url', f"RSSHub {feed.get('route', '')}"),
                            "error": "全局超时(30s)被跳过"
                        })
        
        success_count = total_feeds - len(failed)
        logging.info(
            f"[FETCH_SUMMARY] 抓取完成: 成功 {success_count}/{total_feeds}, "
            f"失败 {len(failed)}/{total_feeds}, "
            f"共 {len(results)} 篇原始文章"
        )

        normalized_articles = []
        for a in results:
            art = ArticleDict(a)
            if 'published_parsed' not in art:
                art['published_parsed'] = None
            if 'published_time' not in art:
                art['published_time'] = None
            
            if art['published_parsed'] and not art['published_time']:
                try:
                    timestamp = calendar.timegm(art['published_parsed'])
                    art['published_time'] = datetime.fromtimestamp(timestamp, pytz.utc)
                except Exception:
                    pass
            if art['published_time'] is None:
                inferred = _try_extract_date_from_url(art.get('link', art.get('url', '')))
                if inferred:
                    art['published_time'] = inferred
                    art['_time_inferred'] = True
                    logging.debug(f"从 URL 推断发布时间: {art.get('title','?')[:40]} -> {inferred.date()}")
            normalized_articles.append(art)

        return normalized_articles, failed

    def filter_articles_by_time(self, articles: list) -> list:
        filtered = []
        now_utc = datetime.now(pytz.utc)
        
        max_age_hours = get_settings().max_article_age_hours
        
        if max_age_hours > 0:
            time_threshold = now_utc - timedelta(hours=max_age_hours)
        else:
            time_threshold = None

        for a in articles:
            # Get the timezone-aware published_time we attached
            published_time = a.get('published_time', None)
            if published_time:
                if published_time.tzinfo is None:
                    published_time = published_time.replace(tzinfo=pytz.utc)
                    logging.warning(f"naive datetime 强制按 UTC 处理: {a.get('title','?')[:40]}")
                if time_threshold:
                    age_hours = (now_utc - published_time).total_seconds() / 3600
                    if age_hours > max_age_hours:
                        # 【硬性丢弃】有时间戳但超龄：直接跳过，不进入后续 AI 处理
                        logging.debug(
                            f"硬性丢弃超龄文章 (age={age_hours:.1f}h > {max_age_hours}h): "
                            f"{a.get('title','?')[:50]}"
                        )
                        continue
                    else:
                        filtered.append(a)
                else:
                    filtered.append(a)
            else:
                # 无时间戳：根据环境变量决策，默认丢弃（严格模式）
                # 注意：ALLOW_NO_TIME_ARTICLES 仅控制「无时间戳」文章；
                # 有时间戳但超龄的文章由上方独立逻辑拦截，与此开关无关。
                allow_no_time = os.getenv("ALLOW_NO_TIME_ARTICLES", "false").lower() == "true"
                if allow_no_time:
                    a['_time_unverified'] = True
                    filtered.append(a)
                    logging.debug(f"无时间文章（宽松模式保留）: {a.get('title','?')[:40]}")
                else:
                    logging.info(f"丢弃无发布时间文章（严格模式）: {a.get('title','?')[:40]}")

        # 全局去重（根据 URL）
        # 修复 #7【数据完整性】：同一 URL 出现多次时，保留 summary 最长的那条记录，以保证信息完整性
        unique = {}
        for a in filtered:
            existing = unique.get(a['link'])
            if existing is None or len(a.get('summary', '')) > len(existing.get('summary', '')):
                unique[a['link']] = a

        final_list = list(unique.values())[:get_settings().max_articles]
        
        # Print expected verification log
        logging.info(f"时效性过滤：保留 {len(final_list)} 篇")
        
        logging.info(f"时效过滤与全局去重完成。最近 {max_age_hours if max_age_hours > 0 else '不限'} 小时共有 {len(final_list)} 篇资讯进入 Stage 1")
        return final_list

    def extract_body_text(self, url: str) -> str:
        """三级优先深度正文提取，正文截取上限扩容至 3000 字 (TASK-06)"""
        logging.info(f"正在拉取目标文章正文进行高纯度提取: {url}")
        try:
            response = self._fetch_url(url)
            if response.status != 200:
                # 修复 N4【可观测性】：为非 200 的正文抓取失败添加可见的 warning 日志，403 单独提示检查伪装配置
                if response.status == 403:
                    logging.warning(f"正文抓取被拒绝 (403 Forbidden)，该文章将以空正文进入 Stage 2，"
                                    f"如持续出现请检查代理配置或 stealthy 设置: {url}")
                else:
                    logging.warning(f"正文抓取失败 (HTTP {response.status})，该文章将以空正文进入 Stage 2: {url}")
                return ""
                
            # --- 级联级别 1: 优先解析 Next.js 的 __NEXT_DATA__ (TASK-06) ---
            soup_pre = BeautifulSoup(response.body, 'html.parser')
            next_script = soup_pre.find('script', id='__NEXT_DATA__')
            if next_script:
                try:
                    data = json.loads(next_script.string)
                    found_contents = []
                    
                    def find_body_fields(obj):
                        if isinstance(obj, dict):
                            for k, v in obj.items():
                                if k in ('body', 'content', 'htmlContent', 'markdown', 'post_content'):
                                    if isinstance(v, str) and len(v) > 100:
                                        txt = BeautifulSoup(v, 'html.parser').get_text(strip=True)
                                        found_contents.append(txt)
                                else:
                                    find_body_fields(v)
                        elif isinstance(obj, list):
                            for item in obj:
                                find_body_fields(item)
                                
                    find_body_fields(data)
                    if found_contents:
                        # 挑选最长的一段内容作为主正文
                        found_contents.sort(key=len, reverse=True)
                        body_text = found_contents[0]
                        body_text = re.sub(r'\s+', ' ', body_text).strip()
                        logging.info("【级联提取】成功通过官网 __NEXT_DATA__ JSON 块提取到详细内容")
                        return body_text[:3000]
                except Exception as ex:
                    logging.debug(f"通过 __NEXT_DATA__ 正文属性提取异常: {ex}")
            
            # 对普通 HTML 执行清理去噪
            soup = BeautifulSoup(response.body, 'html.parser')
            for tag in soup(["script", "style", "head", "nav", "footer", "iframe", "header", "noscript", "aside"]):
                tag.decompose()

            # --- 级联级别 2: 尝试抓取语义化 <article> 标签 (TASK-06) ---
            article_tag = soup.find('article')
            if article_tag:
                txt = article_tag.get_text(strip=True)
                txt = re.sub(r'\s+', ' ', txt).strip()
                if len(txt) > 200:
                    logging.info("【级联提取】成功通过 <article> 标签提取到正文")
                    return txt[:3000]

            paragraphs = soup.find_all('p')
            cleaned_texts = []
            for p in paragraphs:
                txt = p.get_text(strip=True)
                if len(txt) > 25:
                    cleaned_texts.append(txt)

            full_text = "\n".join(cleaned_texts)
            full_text = re.sub(r'\s+', ' ', full_text).strip()
            truncated = full_text[:3000]
            logging.info(f"【级联提取】已采用 <p> 段落方案兜底提取正文，共提取 {len(truncated)} 字符")
            return truncated
        except Exception as e:
            logging.error(f"提取目标文章正文失败 ({url}): {e}")
            return ""

    def fetch_all(self) -> list:
        """抓取并过滤最新 AI 资讯，以适配 Tool-Calling Agent 调用"""
        raw_articles, failed_sources = self.fetch_all_sources()
        recent_articles = self.filter_articles_by_time(raw_articles)
        return recent_articles


# ==================== 3. DEDUPLICATION SERVICE ====================

class DeduplicationService:
    """去重服务（基于 SQLAlchemy ORM，替代 sent_articles.json + filelock）"""

    @classmethod
    def health_check(cls) -> dict:
        """返回去重库健康统计信息"""
        from db import get_db, Article
        from sqlalchemy import func

        with get_db() as db:
            record_count = db.query(func.count(Article.id)).scalar() or 0
            oldest_pushed = db.query(func.min(Article.pushed_at)).scalar()

        oldest_record = oldest_pushed.isoformat() if oldest_pushed else ""

        db_size_kb = 0.0
        try:
            from db.database import DATABASE_URL
            if DATABASE_URL.startswith("sqlite"):
                db_path = DATABASE_URL.replace("sqlite:///", "")
                if os.path.exists(db_path):
                    db_size_kb = os.path.getsize(db_path) / 1024.0
        except Exception:
            pass

        return {
            "record_count": record_count,
            "db_size_kb": round(db_size_kb, 2),
            "has_backup": False,
            "oldest_record": oldest_record,
            "engine": "sqlalchemy",
        }

    @classmethod
    def load_sent_urls(cls) -> set:
        """加载所有已推送文章的 URL 集合（用于去重判断）"""
        from db import get_db, Article

        with get_db() as db:
            rows = db.query(Article.url).all()
            return {row[0] for row in rows}

    @classmethod
    def save_sent_urls(cls, new_articles: list, run_id: str = None):
        """保存新推送的文章到数据库，并清理 30 天前的旧记录"""
        if not new_articles:
            return
        from db import get_db, Article
        import hashlib

        now_utc = datetime.now(pytz.utc)

        with get_db() as db:
            for a in new_articles:
                url = a.get('link', a.get('url', ''))
                if not url:
                    continue

                exists = db.query(Article.id).filter(Article.url == url).first()
                if exists:
                    continue

                content_hash = None
                body = a.get('body_text', '')
                if body:
                    content_hash = hashlib.md5(body.encode('utf-8')).hexdigest()

                article = Article(
                    url=url,
                    title=a.get('title', ''),
                    tier=a.get('tier', 'T2'),
                    source=a.get('source', ''),
                    pushed_at=now_utc,
                    run_id=run_id,
                    content_hash=content_hash,
                )
                db.add(article)

            thirty_days_ago = now_utc - timedelta(days=30)
            deleted_count = db.query(Article).filter(
                Article.pushed_at < thirty_days_ago
            ).delete(synchronize_session=False)

            if deleted_count:
                logging.info(f"去重库自动清理：移除 {deleted_count} 条超过 30 天的旧记录")

        total = len(new_articles)
        logging.info(f"去重库成功同步，本批次写入 {total} 条记录")

    @classmethod
    def load_all_records(cls) -> list:
        """加载所有已推送文章记录，按推送时间降序"""
        from db import get_db, Article

        with get_db() as db:
            rows = db.query(Article).order_by(Article.pushed_at.desc()).all()
            return [row.to_dict() for row in rows]

    @classmethod
    def delete_record(cls, url: str) -> dict:
        """删除指定 URL 的去重记录"""
        from db import get_db, Article

        with get_db() as db:
            deleted = db.query(Article).filter(Article.url == url).delete(
                synchronize_session=False
            )
            if not deleted:
                return {"deleted": False, "error": "未找到该 URL 的记录"}

            remaining = db.query(Article).count()
            return {"deleted": True, "url": url, "remaining": remaining}

    @classmethod
    def clear_all(cls) -> dict:
        """清空全部去重记录"""
        from db import get_db, Article

        with get_db() as db:
            db.query(Article).delete(synchronize_session=False)
            return {"cleared": True, "message": "去重库已清空，下次运行将重新评估所有文章"}


# ==================== 4. AI SERVICE ====================

def log_before_sleep(retry_state):
    logging.warning(
        f"LLM 接口请求遭遇网络抖动或5xx错误，正在进行第 {retry_state.attempt_number} 次重试... "
        f"触发原因: {retry_state.outcome.exception()}"
    )

class AIService:
    def __init__(self):
        self.stage1_tokens = {}
        self.stage2_tokens = {}

    @retry(
        retry=retry_if_exception_type((requests.exceptions.RequestException, requests.exceptions.HTTPError)),
        stop=stop_after_attempt(2),
        wait=wait_exponential(multiplier=1, min=2, max=15),
        before_sleep=log_before_sleep,
        reraise=True
    )
    def _call_single_llm(
        self,
        base_url: str,
        api_key: str,
        model: str,
        system_prompt: str,
        user_content: str,
        stage: str = "stage1"
    ) -> tuple:
        _acquire_llm_token()  # ← 滑动窗口限速，防止触及 RPM 上限
        import time
        from core.metrics import llm_latency, llm_tokens
        from core.tracing import tracer
        from opentelemetry import trace

        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json"
        }
        payload = {
            "model": model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_content}
            ],
            "temperature": 0.2
        }

        proxies = None
        if get_settings().http_proxy:
            proxies = {'http': get_settings().http_proxy, 'https': get_settings().http_proxy}

        api_url = f"{base_url.rstrip('/')}/chat/completions"

        stop_event = threading.Event()

        def heartbeat_worker():
            elapsed = 0
            while not stop_event.wait(15):
                elapsed += 15
                logging.info(f"⏳ 正在等待 LLM 响应... (已等待约 {elapsed} 秒，最长等待 120 秒)")

        heartbeat_thread = threading.Thread(target=heartbeat_worker, daemon=True)
        heartbeat_thread.start()

        start_time = time.time()
        with tracer.start_as_current_span("llm_call", attributes={"model": model, "stage": stage}) as span:
            try:
                response = requests.post(api_url, headers=headers, json=payload, proxies=proxies, timeout=120)
                response.raise_for_status()
                
                res_json = response.json()
                content = res_json['choices'][0]['message']['content']
                usage = res_json.get('usage', {})
                
                duration = time.time() - start_time
                llm_latency.labels(model=model, stage=stage).observe(duration)
                
                prompt_tokens = usage.get("prompt_tokens", 0)
                completion_tokens = usage.get("completion_tokens", 0)
                llm_tokens.labels(model=model, stage=stage, type="prompt").inc(prompt_tokens)
                llm_tokens.labels(model=model, stage=stage, type="completion").inc(completion_tokens)
                
                try:
                    from agent import record_token_usage
                    record_token_usage(
                        stage=stage,
                        prompt_tokens=prompt_tokens,
                        completion_tokens=completion_tokens,
                        total_tokens=usage.get("total_tokens", 0) or (prompt_tokens + completion_tokens)
                    )
                except Exception as ex:
                    logging.warning(f"Failed to record token usage in _call_single_llm: {ex}")
                
                span.set_attribute("llm.prompt_tokens", prompt_tokens)
                span.set_attribute("llm.completion_tokens", completion_tokens)
                span.set_attribute("llm.total_tokens", usage.get("total_tokens", 0))
                
                return content, usage
            except Exception as e:
                span.record_exception(e)
                span.set_status(trace.StatusCode.ERROR, str(e))
                raise
            finally:
                stop_event.set()

    def _call_llm_primary(self, system_prompt: str, user_content: str, stage: str) -> tuple:
        return self._call_single_llm(
            get_settings().xiaomi_api_base,
            get_settings().xiaomi_api_key,
            get_settings().xiaomi_model,
            system_prompt,
            user_content,
            stage=stage
        )

    def _call_llm_fallback(self, system_prompt: str, user_content: str, stage: str) -> tuple:
        if get_settings().fallback_llm_base and get_settings().fallback_llm_key:
            return self._call_single_llm(
                get_settings().fallback_llm_base,
                get_settings().fallback_llm_key,
                get_settings().fallback_llm_model,
                system_prompt,
                user_content,
                stage=stage
            )
        raise Exception("Fallback LLM is not configured")

    def _call_llm_with_fallback(self, system_prompt: str, user_content: str, stage: str) -> tuple:
        from core.resilience import LLMCircuitBreaker, CircuitBreakerError
        breaker = LLMCircuitBreaker.get("primary")
        try:
            return breaker(self._call_llm_primary)(system_prompt, user_content, stage)
        except (CircuitBreakerError, Exception) as e:
            logging.warning(f"Primary LLM 调用失败/熔断: {e}，切换 Fallback LLM")
            return self._call_llm_fallback(system_prompt, user_content, stage)

    def _call_llm(self, system_prompt: str, user_content: str, stage: str = "stage1") -> tuple:
        """Primary → Fallback 双轨 LLM 调用入口（带熔断与降级）"""
        return self._call_llm_with_fallback(system_prompt, user_content, stage)

    def _build_stage1_system_prompt(self) -> str:
        user_prefs = getattr(get_settings(), "filter_preferences", "").strip()
        
        user_rules_block = ""
        if user_prefs:
            user_rules_block = f"""
═══════════════════════════════════════════════════════
🔥 【用户自定义筛选偏好 — 最高优先级，必须100%严格遵守】
{user_prefs}
═══════════════════════════════════════════════════════
⚠️ 以上用户规则优先于所有默认逻辑。任何不符合上述规则的文章，
   无论内容质量多高，必须直接判定为不通过（keep: false）并说明原因。
"""
        
        return f"""你是一个专业的多领域资讯筛选助手。
{user_rules_block}
请严格根据以上规则对资讯进行判断，返回 JSON 格式，
包含字段：keep(bool)、reason(str)、score(0-10)。
如果没有用户自定义规则，则基于资讯的时效性、独家性、实用性进行评分。
禁止返回任何 Markdown 包裹符号（如 ```json），只返回纯 JSON。"""

    def classify_tier(self, title: str, summary: str) -> str:
        """评估单篇 AI 资讯的技术价值并分类 (T1/T2/skip)"""
        base_stage1_prompt = self._build_stage1_system_prompt()
        system_prompt = (
            f"{base_stage1_prompt}\n\n"
            "你是一个专家级的 AI 行业情报分析师，负责评估单篇 AI 资讯的技术价值并分类。\n"
            "分类标准如下：\n"
            "- T1（硬核核心）：大模型重大迭代、底层技术突破、重大开源项目、巨头核心技术动作。\n"
            "- T2（次等资讯）：专业的行业八卦、巨头商业博弈、次一级的有实质内容的技术更新（必须包含具体新功能或架构描述，纯 bugfix/patch 不算）。\n"
            "- skip（丢弃）：套壳营销、无脑吹捧、低质水文、纯版本号 bugfix release（如没有重大更新 of vX.Y.Z 形式）等无实质价值的内容。\n\n"
            "请评估该文章，并严格只输出 'T1', 'T2' 或 'skip'，不要包含任何其他字符或 Markdown 标记。"
        )
        user_content = f"标题: {title}\n摘要: {summary}"
        try:
            res, _ = self._call_llm(system_prompt, user_content, stage="stage1")
            cleaned = res.strip().lower()
            if "t1" in cleaned:
                return "T1"
            elif "t2" in cleaned:
                return "T2"
            else:
                return "skip"
        except Exception as e:
            logging.error(f"Error classifying tier: {e}")
            return "skip"

    def rewrite_content(self, prompt: str) -> str:
        """AI 改写文章正文为资讯风格"""
        content, _ = self._call_llm(
            system_prompt="你是一名有强烈个人风格的资深科技记者，写作风格直接、不废话、带主观判断，擅长用短句制造节奏感，偶尔夹杂口语和反问。你绝不使用\"值得注意的是\"\"总的来说\"\"综上所述\"\"不得不说\"等AI惯用套话。请用150-250字概括该文章的核心技术事实与洞察，严格控制在250字以内，禁止展开举例或重复表述。",
            user_content=prompt,
            stage="stage2"
        )
        return content

    def _article_to_prompt_snippet(self, article: dict) -> str:
        """每篇文章的正文最多取前 300 字符（约 150 token），标题限 100 字符"""
        title = str(article.get("title", ""))[:100]
        content = str(article.get("content", "") or article.get("summary", ""))[:300]
        source = str(article.get("source", ""))[:30]
        return f"[{source}] {title}\n{content}"

    def _call_stage1_llm(
        self,
        chunk: list,
        interest_override: str = "",
        exclude_override: str = "",
        user_id: str = "default_user",
    ) -> list:
        """单批次调用 LLM 进行 Stage 1 筛选"""
        if not chunk:
            return []

        content_lines = []
        for idx, a in enumerate(chunk, 1):
            snippet = self._article_to_prompt_snippet(a)
            if a.get('_time_unverified'):
                snippet = "[⚠️ 发布时间未知，请根据内容判断时效性] " + snippet
            content_lines.append(
                f"{idx}. {snippet}\n"
                f"   链接: {a.get('link', '')}"
            )
        articles_text = "\n\n".join(content_lines)

        interest_val = interest_override if interest_override else os.getenv("INTEREST_FOCUS", get_settings().interest_focus)
        exclude_val = exclude_override if exclude_override else os.getenv("EXCLUDE_TOPICS", get_settings().exclude_topics)

        focus_section = (
            f"用户当前的关注重点领域（优先提升这些话题的权重）：{interest_val}\n"
            f"明确排除以下类型（即使看起来有价值也要剔除）：{exclude_val}\n"
        )
        custom_t1 = os.getenv("CUSTOM_T1_RULE", get_settings().custom_t1_rule)
        custom_t2 = os.getenv("CUSTOM_T2_RULE", get_settings().custom_t2_rule)
        if custom_t1:
            focus_section += f"T1 补充规则：{custom_t1}\n"
        if custom_t2:
            focus_section += f"T2 补充规则：{custom_t2}\n"

        try:
            from core.memory_service import get_user_preferences
            user_prefs = get_user_preferences(user_id)
        except Exception as e:
            logging.warning(f"[STAGE1] 加载用户偏好失败，降级为默认: {e}")
            user_prefs = ""
        if user_prefs:
            focus_section += f"{user_prefs}\n"

        t1_min = get_settings().t1_min
        t1_max = get_settings().t1_max
        t2_min = get_settings().t2_min
        t2_max = get_settings().t2_max

        filter_prefs = get_settings().filter_preferences
        filter_section = ""
        if filter_prefs:
            if isinstance(filter_prefs, list):
                rules_text = "\n".join(f"- {r}" for r in filter_prefs if str(r).strip())
            else:
                rules_text = str(filter_prefs).strip()
            if rules_text:
                filter_section = (
                    f"\n\n【用户自定义筛选规则 — 必须严格遵守】\n"
                    f"{rules_text}\n\n"
                    f"以上规则优先级高于一切默认逻辑，任何不符合上述规则的文章必须被排除。"
                )

        stage1_base_prompt = self._build_stage1_system_prompt()
        system_prompt = (
            f"{stage1_base_prompt}\n\n"
            "你是一个专家级的 AI 行业情报分析师，负责从海量的 AI 资讯中筛选出高价值情报。\n\n"
            "请阅读我提供的抓取到的 AI 资讯列表（包含序号、标题 and 摘要）。\n\n"
            "你的筛选标准放宽为两梯队：\n"
            "- T1（硬核核心）：大模型重大迭代、底层技术突破、重大开源项目、巨头核心技术动作。\n"
            "- T2（次等资讯）：专业的行业八卦、巨头商业博弈、次一级的有实质内容的技术更新（必须包含具体新功能或架构描述，纯 bugfix/patch 不算）。注意：依然要无情剔除套壳营销、无脑吹捧和低质水文。\n\n"
            "【强制丢弃规则】以下类型文章不得进入 T1 或 T2，必须直接忽略，不计入任何序号数组：\n"
            "1. 纯版本号 patch/bugfix release：标题格式形如 \"vX.Y.Z 版本发布\" 或 \"bXXXX 版本发布\"，且正文仅含 changelog 链接、bug 修复列表、微小参数调整，无架构级变化或重大新功能；\n"
            "2. 同一工具在同一推送周期内出现多个连续版本号 release，只允许保留最新的一个，其余全部丢弃；\n"
            "3. 内容仅为\"查看完整更新日志\"类的占位 release，无任何具体功能描述的条目。\n\n"
            f"{focus_section}"
            f"{filter_section}\n\n"
            "你必须将挑选出的高价值文章分级。严格输出 JSON 对象格式：\n"
            '{"T1": [序号数组], "T2": [序号数组]}\n\n'
            f"输出数量参考范围：T1（硬核核心）期望 {t1_min}–{t1_max} 篇，T2（行业速递）期望 {t2_min}–{t2_max} 篇。\n"
            "【最高优先级原则】：质量高于数量。若当前批次中符合 T1/T2 标准的文章数量不足，必须如实输出实际达标数量，允许 T1 或 T2 为空数组 []，绝对禁止为凑数而将不达标文章（营销软文、套壳产品宣传、无实质内容的版本号 patch 等）纳入输出。宁可输出空结果，也不输出低质内容。\n\n"
            "注意：绝对不要包含任何解释、开头、结尾、或 Markdown 代码块标记（如 ```json），只输出 JSON 对象本身。"
        )

        custom_s1 = os.getenv("CUSTOM_S1_PROMPT", "").strip()
        if custom_s1:
            system_prompt += f"\n\n用户自定义 Stage 1 补充提示词：\n{custom_s1}"

        try:
            from core.llm_router import call_llm
            from core.config import safe_parse_json
            usage = {}
            response_text = call_llm(system_prompt=system_prompt, user_content=articles_text, usage_dict=usage, stage="stage1")
            
            if not hasattr(self, 'stage1_tokens') or self.stage1_tokens is None:
                self.stage1_tokens = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
            for k, v in usage.items():
                self.stage1_tokens[k] = self.stage1_tokens.get(k, 0) + v

            logging.info(f"Stage 1 LLM 原始决策输出: {response_text.strip()}")

            parsed_data = safe_parse_json(response_text)
            if not isinstance(parsed_data, dict):
                parsed_data = {}

            selected_articles = []
            t1_indices = parsed_data.get("T1", [])
            t2_indices = parsed_data.get("T2", [])
            seen_links = set()

            for idx in t1_indices:
                if isinstance(idx, int) and 1 <= idx <= len(chunk):
                    a = chunk[idx - 1].copy()
                    a['tier'] = 'T1'
                    if a['link'] not in seen_links:
                        selected_articles.append(a)
                        seen_links.add(a['link'])

            for idx in t2_indices:
                if isinstance(idx, int) and 1 <= idx <= len(chunk):
                    a = chunk[idx - 1].copy()
                    a['tier'] = 'T2'
                    if a['link'] not in seen_links:
                        selected_articles.append(a)
                        seen_links.add(a['link'])

            return selected_articles
        except Exception as e:
            logging.error(f"Stage 1 LLM 调用或解析失败: {e}")
            return []

    def filter_articles_in_chunks(
        self,
        articles: list,
        interest_override: str = "",
        exclude_override: str = "",
        user_id: str = "default_user",
    ) -> list:
        """分批调用 LLM 进行 Stage 1 筛选，彻底防止超限。"""
        STAGE1_CHUNK_SIZE = 15
        passed = []
        total = len(articles)
        
        for i in range(0, total, STAGE1_CHUNK_SIZE):
            chunk = articles[i : i + STAGE1_CHUNK_SIZE]
            batch_num = i // STAGE1_CHUNK_SIZE + 1
            total_batches = (total + STAGE1_CHUNK_SIZE - 1) // STAGE1_CHUNK_SIZE
            
            logging.info(
                f"[Stage1] 正在处理第 {batch_num}/{total_batches} 批，"
                f"本批 {len(chunk)} 篇文章"
            )
            try:
                result = self._call_stage1_llm(chunk, interest_override, exclude_override, user_id)
                passed.extend(result)
            except Exception as e:
                logging.error(
                    f"[Stage1] 第 {batch_num} 批 LLM 调用失败: {e}，跳过本批"
                )
                continue
        
        logging.info(f"[Stage1] 全部批次完成，共通过 {len(passed)} 篇")
        return passed

    def filter_stage1(
        self,
        articles: list,
        interest_override: str = "",
        exclude_override: str = "",
        user_id: str = "default_user",
    ) -> list:
        if not articles:
            return []

        logging.info(f"开始执行 Stage 1 (硬核高纯度技术情报鉴权与筛选)，送入文章数量: {len(articles)}")

        max_per_source = int(os.getenv("MAX_ARTICLES_PER_SOURCE", str(getattr(get_settings(), "max_articles_per_source", 30))))
        capped_articles = []
        source_counts = {}
        for a in articles:
            source = a.get('source', '未知信源')
            count = source_counts.get(source, 0)
            if count < max_per_source:
                capped_articles.append(a)
                source_counts[source] = count + 1
        articles = capped_articles

        return self.filter_articles_in_chunks(articles, interest_override, exclude_override, user_id)

    def deconstruct_stage2(self, top_articles: list) -> str:
        if not top_articles:
            return "本时段未监测到核心官方 AI 技术情报。"

        logging.info(f"开始执行 Stage 2 (防幻觉深度解构提炼)，当前文章数量: {len(top_articles)}")

        MAX_TOTAL_BODY_CHARS = 15000
        num_articles = len(top_articles)
        per_article_body_limit = max(300, MAX_TOTAL_BODY_CHARS // num_articles)
        logging.info(f"Stage 2 Token 预算：共 {num_articles} 篇，每篇正文限制 {per_article_body_limit} 字符")

        detailed_lines = []
        for idx, a in enumerate(top_articles, 1):
            raw_body = a.get('body_text', '') or a.get('summary', '') or "未获取到正文"
            body_context = raw_body[:per_article_body_limit]
            detailed_lines.append(
                f"[{idx}] 标题: {a['title']}\n"
                f"    传送门: {a['link']}\n"
                f"    数据源: {a.get('source', '未知信源')}\n"
                f"    发布时间: {a.get('published_parsed', '未知时间')}\n"
                f"    资讯评级: {a.get('tier', 'T2')}\n"
                f"    正文片段:\n{body_context}\n"
            )
        articles_detailed_text = "\n---\n".join(detailed_lines)

        system_prompt = (
            "你是一个冷酷、客观的情报分拣与清洗程序。\n"
            "请对输入的资讯进行 T1（重大突破/核心迭代/开源）或 T2（商业博弈/行业周边/次级更新）的分类。\n"
            "输出格式要求：\n"
            "使用标准 Markdown 格式输出，结构如下：\n\n"
            "## 🔬 T1 核心情报\n\n"
            "### [序号]. [文章标题]\n"
            "- **来源**：[数据源]\n"
            "- **链接**：[原文链接]\n"
            "- **时间**：[发布时间，如未知则填\"未知\"]\n"
            "- **核心事实**：[用150-250字概括该文章的最核心技术事实、技术参数或架构变动，严格控制在250字以内，禁止展开举例或重复表述。若无具体数据则填\"无参数披露\"，禁止臆测]\n\n"
            "## 📰 T2 行业速递\n\n"
            "### [序号]. [文章标题]\n"
            "- **来源**：[数据源]\n"
            "- **链接**：[原文链接]\n"
            "- **时间**：[发布时间，如未知则填\"未知\"]\n"
            "- **核心事实**：[用150-250字概括该文章的核心事实，严格控制在250字以内，禁止展开举例或重复表述]\n\n"
            "【链接字段强制规则】\n"
            "1. **链接**字段必须原样复制输入数据中'传送门'字段的完整 URL（以 http:// 或 https:// 开头），不得修改或缩短。\n"
            "2. 禁止输出任何占位文字（例如'此处应为原文链接'、'[原文链接]'、'链接'等）。\n"
            "3. 若某条文章输入数据中确实没有有效 URL（传送门字段为空或缺失），则整条跳过，不得输出该条目。"
        )

        custom_s2 = os.getenv("CUSTOM_S2_PROMPT", "").strip()
        if custom_s2:
            system_prompt += f"\n\n用户自定义 Stage 2 补充提示词：\n{custom_s2}"

        try:
            from core.llm_router import call_llm
            usage = {}
            result_markdown = call_llm(system_prompt=system_prompt, user_content=articles_detailed_text, usage_dict=usage, stage="stage2")
            
            self.stage2_tokens = usage
            logging.info("Stage 2 深度解构分析生成成功。")
            return result_markdown.strip()
        except Exception as e:
            logging.error(f"Stage 2 提炼发生异常: {e}")
            return f"数据解构阶段发生错误: {str(e)}"

# ==================== 5. NOTIFICATION SERVICE ====================

# Helper to run async tasks in sync environments
def run_async(coro):
    import asyncio
    try:
        loop = asyncio.get_event_loop()
    except RuntimeError:
        loop = None
    
    if loop and loop.is_running():
        new_loop = asyncio.new_event_loop()
        try:
            return new_loop.run_until_complete(coro)
        finally:
            new_loop.close()
    else:
        return asyncio.run(coro)

class ReturnOnlyChannel(BaseChannel):
    """Capture content without pushing it to an external service."""
    channel_id = "return_only"
    enabled = True

    def __init__(self):
        super().__init__(enabled=True, config={})
        self.last_content = ""

    async def send(self, message: ChannelMessage) -> bool:
        self.last_content = message.content
        logging.info("ReturnOnlyChannel: 内容已捕获，不执行实际推送")
        return True

    def health_check(self) -> dict:
        return {"status": "healthy"}


class NotificationService:
    @classmethod
    def send_to_wxpusher(cls, markdown_text: str) -> bool:
        # 兼容旧代码：WX 单点推送请求转发至 send()，使其实际广播至所有已启用的插件渠道
        return cls.send(
            content=markdown_text,
            title="AI 行业技术资讯",
            articles=[],
            run_id="system_status"
        )

    @staticmethod
    def send_to_channels(markdown_text: str, title: str = "", channels: list = None, run_id: str = "") -> bool:
        message = ChannelMessage(
            title=title,
            content=markdown_text,
            articles=[],
            run_id=run_id or "manual_run",
            tier="digest"
        )
        
        # 兼容自定义传入 channels 列表的情况（如 dry_run 时传入 [ReturnOnlyChannel()]）
        if channels is not None:
            if not channels:
                logging.info(markdown_text)
                return True
            
            async def _send_to_specific():
                tasks = []
                for ch in channels:
                    if hasattr(ch, "send") and asyncio.iscoroutinefunction(ch.send):
                        tasks.append(ch.send(message))
                    else:
                        async def _wrap_sync(c):
                            try:
                                return c.send(markdown_text, title)
                            except Exception:
                                try:
                                    return await c.send(message)
                                except Exception as ex:
                                    logging.error(f"Failed to send to custom channel: {ex}")
                                    return False
                        tasks.append(_wrap_sync(ch))
                results = await asyncio.gather(*tasks, return_exceptions=True)
                return any(r is True for r in results)
            
            return run_async(_send_to_specific())

        # 正常广播：从 ChannelRegistry 中获取配置并广播
        has_any_enabled = any(ch.enabled for ch in ChannelRegistry.get_all_channels().values())
        if not has_any_enabled:
            logging.warning("未配置或启用任何推送渠道，本次仅写入日志")
            logging.info(markdown_text)
            return True

        results = run_async(ChannelRegistry.broadcast(message))
        success_count = sum(1 for r in results.values() if r)
        return success_count > 0

    @classmethod
    def send(cls, content: str, title: str, articles: list, run_id: str, channels: list = None) -> bool:
        """发送通知，带熔断器和死信队列机制"""
        from core.resilience import NotificationCircuitBreaker, CircuitBreakerError
        breaker = NotificationCircuitBreaker.get("notification")

        @breaker
        def _execute_send():
            success = cls.send_to_channels(content, title, channels=channels, run_id=run_id)
            if not success:
                raise Exception("All notification channels failed to send")
            return True

        try:
            _execute_send()
            return True
        except (CircuitBreakerError, Exception) as e:
            logging.error(f"推送服务发生异常/熔断，写入死信队列: {e}")
            if not channels or not any(isinstance(ch, ReturnOnlyChannel) for ch in channels):
                cls.write_to_dead_letter_queue(articles, run_id)
            return False

    @staticmethod
    def write_to_dead_letter_queue(articles: list, run_id: str):
        from db import get_db, FailedNotification
        import pytz
        if not articles:
            return
        
        now_utc = datetime.now(pytz.utc)

        with get_db() as db:
            for a in articles:
                url = a.get('link', a.get('url', ''))
                if not url:
                    continue
                exists = db.query(FailedNotification.id).filter(
                    FailedNotification.run_id == run_id,
                    FailedNotification.url == url
                ).first()
                if exists:
                    continue

                failed_item = FailedNotification(
                    run_id=run_id,
                    url=url,
                    title=a.get('title', ''),
                    tier=a.get('tier', 'T2'),
                    source=a.get('source', ''),
                    body_text=a.get('body_text', ''),
                    summary=a.get('summary', ''),
                    failed_at=now_utc,
                    retry_count=0
                )
                db.add(failed_item)

# ==================== 6. MAIN WORKFLOW ====================

def main():
    # 使用 errors='replace' 防止 Windows GBK 终端因 Emoji 报错
    out = sys.stdout
    out.reconfigure(errors='replace') if hasattr(out, 'reconfigure') else None

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s'
    )

    # 修复 E5【运维必要】：添加 RotatingFileHandler 实现日志持久化，按文件大小轮转，保留最近 5 个日志文件
    log_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
    os.makedirs(log_dir, exist_ok=True)
    log_file_path = os.path.join(log_dir, "ai_news_bot.log")
    file_handler = logging.handlers.RotatingFileHandler(
        log_file_path,
        maxBytes=5 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8"
    )
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(logging.Formatter(
        "%(asctime)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s"
    ))
    logging.getLogger().addHandler(file_handler)
    logging.info(f"日志文件持久化已启动，写入路径: {log_file_path}")
    
    # 修复 #1: ConfigService 已经在类定义完毕后，在模块载入时立即自动执行了启动强校验，此处免于重复校验
    initialize_channels()
    ai = None
    # Python 顶层包裹 try-except，末尾使用 input，双重撑住终端防止闪退
    try:
        from core.config import get_settings, load_filter_preferences_from_file
        settings = get_settings()
        file_prefs = load_filter_preferences_from_file()
        if file_prefs:
            settings.filter_preferences = file_prefs

        logging.info("========================================")
        logging.info(" AI 行业高净值资讯工作流 v2.0 启动")
        logging.info("========================================")
        logging.info(f"配置参数: MAX_ARTICLE_AGE_HOURS={get_settings().max_article_age_hours}")
        logging.info(f"配置参数: MAX_ARTICLES={get_settings().max_articles}")
        logging.info(f"配置参数: MAX_OUTPUT_ARTICLES={get_settings().max_output_articles}")
        if get_settings().http_proxy:
            logging.info(f"代理配置: {get_settings().http_proxy}")

        scraper = ScraperService()
        ai = AIService()

        # 1. 并发抓取源并收集抓取失败的源 (TASK-01 & TASK-09)
        logging.info("正在拉取全部官方及极客资讯源...")
        raw_articles, failed_sources = scraper.fetch_all_sources()
        logging.info(f"所有源并发拉取完毕，累积拉取到 {len(raw_articles)} 篇原始文章条目")

        # 2. 时效过滤与去重
        recent_articles = scraper.filter_articles_by_time(raw_articles)
        if not recent_articles:
            logging.info("本时段未监测到任何新增文章，工作流提前结束")
            NotificationService.send_to_wxpusher("本时段未监测到任何新增官方 AI 技术资讯。")
            return

        # 2.5. 按信源 round-robin 交错排列
        source_groups = {}
        for a in recent_articles:
            src = a.get('source', '未知信源')
            if src not in source_groups:
                source_groups[src] = []
            source_groups[src].append(a)
        
        interleaved_articles = []
        max_len = max(len(g) for g in source_groups.values()) if source_groups else 0
        for i in range(max_len):
            for src in source_groups:
                if i < len(source_groups[src]):
                    interleaved_articles.append(source_groups[src][i])
        recent_articles = interleaved_articles

        # 3. Stage 1: 大模型鉴权过滤
        top_articles = ai.filter_stage1(recent_articles)
        if not top_articles:
            logging.info("Stage 1 评估结果为零硬核内容，工作流提前结束")
            NotificationService.send_to_wxpusher("本时段无高浓度 AI 硬核技术情报。")
            return

        # 4. 本地持久化去重，防止消息通道高频推送重复信息 (TASK-05)
        sent_urls = DeduplicationService.load_sent_urls()
        new_top_articles = []
        reset_semantic_session()  # UPGRADE-04: 清空批内 session，开始新一轮语义去重
        for a in top_articles:
            if a['link'] in sent_urls:
                logging.info(f"持久化去重命中：已过滤重复推送文章: {a['title']} ({a['link']})")
                continue
            # UPGRADE-04: 语义去重（URL 去重之后，基于标题向量相似度避免同事件多次推送）
            if is_semantically_duplicate(a.get('title', '')):
                logging.info(f"语义去重命中：跳过同事件重复报道: {a.get('title', '')}")
                continue
            new_top_articles.append(a)

        if not new_top_articles:
            logging.info("所有筛选出的核心新闻已在去重库中，流程终止")
            return

        # Push count controls
        T1_MIN = get_settings().t1_min
        T1_MAX = get_settings().t1_max
        T2_MIN = get_settings().t2_min
        T2_MAX = get_settings().t2_max

        t1_articles = [a for a in new_top_articles if a.get('tier') == 'T1']
        t2_articles = [a for a in new_top_articles if a.get('tier') == 'T2']

        # Truncation
        t1_articles = t1_articles[:T1_MAX]
        t2_articles = t2_articles[:T2_MAX]

        # Log warnings if count is below minimum
        if len(t1_articles) < T1_MIN:
            logging.warning(f"T1 仅有 {len(t1_articles)} 篇，低于最小值 {T1_MIN}")
        if len(t2_articles) < T2_MIN:
            logging.warning(f"T2 仅有 {len(t2_articles)} 篇，低于最小值 {T2_MIN}")

        new_top_articles = t1_articles + t2_articles

        if not new_top_articles:
            logging.info("经过数量限制过滤后，无核心新闻需要推送")
            return

        logging.info(f"最终进入深度解构的文章数量: {len(new_top_articles)} (T1: {len(t1_articles)}, T2: {len(t2_articles)})")

        # 5. 对选中的新增文章进行 3000 字三级深度正文爬取并采用 ThreadPoolExecutor 并发处理 (修复 #2)
        logging.info(f"正文加载队列已启动，准备并发载入 {len(new_top_articles)} 篇新增文章正文(上限3000字)...")
        
        # 修复 #2【性能】：定义并发正文提取的局部闭包函数，将正文提取结果写入 body_text 字段
        def fetch_body(a):
            try:
                a['body_text'] = scraper.extract_body_text(a['link'])  # 提取正文并回写
            except Exception as e:
                logging.warning(f"并发抓取正文失败 ({a['link']}): {e}")  # 修复 #2【性能】：捕获异常并记录为 warning，防止进程崩溃且将 body_text 设为空字符串
                a['body_text'] = ""

        # 修复 #2【性能】：利用顶部已经导入的 ThreadPoolExecutor(max_workers=5) 进行并发，且 executor.map 完美保持文章顺序不变
        with ThreadPoolExecutor(max_workers=5) as executor:
            executor.map(fetch_body, new_top_articles)

        # 6. Stage 2: 防幻觉解构提炼
        final_report = ai.deconstruct_stage2(new_top_articles)

        # 7. 消息推送并追加持久化去重 (TASK-05)
        # 修复 #5: 修复去重库"先推送后写库"的时序风险，先写库后推送
        DeduplicationService.save_sent_urls(new_top_articles)  # 修复 E4：传入完整文章对象列表
        # UPGRADE-04: 将已推送文章标题向量入库，供后续语义去重
        try:
            add_articles_to_index(new_top_articles)
        except Exception as _e:
            logging.warning(f"语义去重索引更新失败（不影响本次推送）: {_e}")
        logging.info("去重库已预写入，正在通过 NotificationService 执行推送...")
        pushed_success = NotificationService.send(
            content=final_report,
            title="AI 行业高净值资讯",
            articles=new_top_articles,
            run_id="manual_run"
        )
        if pushed_success:
            from core.metrics import articles_processed
            for a in new_top_articles:
                articles_processed.labels(tier=a.get('tier', 'T2'), source=a.get('source', '未知信源')).inc()

        # ========================================
        # [Warning] TASK-01 失败源汇总打印看板
        # ========================================
        if failed_sources:
            print("\n========================================")
            print("[Warning] 本次运行以下源抓取失败，请检查：")
            for idx, failed in enumerate(failed_sources, 1):
                print(f"[{idx}] {failed['name']} → {failed['url']} ({failed['error']})")
            print("========================================\n")
        else:
            logging.info("恭喜！本次所有权威极客信源并发抓取 100% 成功。")

        logging.info("========================================")
        logging.info(" AI 工作流全步骤完美执行完毕，进入静默状态")
        logging.info("========================================")

    except Exception as e:
        logging.critical(f"工作流内部抛出顶级未捕获异常: {e}", exc_info=True)
    finally:
        if ai:
            # ========================================
            # TASK-02 Token 消耗统计看板
            # ========================================
            s1_p = ai.stage1_tokens.get('prompt_tokens', 0)
            s1_c = ai.stage1_tokens.get('completion_tokens', 0)
            s2_p = ai.stage2_tokens.get('prompt_tokens', 0)
            s2_c = ai.stage2_tokens.get('completion_tokens', 0)
            total_p = s1_p + s2_p
            total_c = s1_c + s2_c
            total = total_p + total_c

            # 使用 errors='replace' 防止 Windows GBK 终端因 Emoji 报错
            out = sys.stdout
            out.reconfigure(errors='replace') if hasattr(out, 'reconfigure') else None
            print("========================================")
            print("[Token] 本次 AI 处理 Token 消耗统计:")
            print(f"Stage 1 (筛选)  : Prompt ~{s1_p} / Completion ~{s1_c}")
            print(f"Stage 2 (解构)  : Prompt ~{s2_p} / Completion ~{s2_c}")
            print(f"合计消耗        : ~{total} tokens")
            print("========================================\n")

        # 确保无论工作流是成功打印“进入静默状态”还是抛出异常，控制台都必须强制挂起等待用户输入
        input("\n按任意键退出...")

if __name__ == "__main__":
    main()
