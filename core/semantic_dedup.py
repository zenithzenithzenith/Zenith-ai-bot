"""
core/semantic_dedup.py — UPGRADE-04 语义去重服务
==================================================

在 DeduplicationService 的 URL 精确去重 + content_hash MD5 去重之上，再增加一层
基于标题向量的语义相似度判断，避免同一事件（如「GPT-5 发布」）被不同信源重复推送。

设计要点
--------
1. embedding 后端：fastembed (ONNX CPU) + BAAI/bge-small-zh-v1.5（中文友好，约 95MB）。
2. 向量存储：复用 db.Article 表的 embedding / embedding_model 列，随现有 30 天自动清理，
   不引入独立的 chroma_db 目录。
   - 不使用 chromadb：Python 3.14 下 chroma-hnswlib / tokenizers 需 Rust 编译，无预编译 wheel。
   - 不使用 llama-index：原代码中的 VectorStoreIndex / storage_context 是死代码，从未被使用。
3. 相似度：numpy 余弦相似度。存储与查询时均预归一化为单位向量，点积即余弦相似度。
4. 优雅降级：任何初始化或计算异常一律 return False / 0，让现有 URL+MD5 去重继续兜底，
   绝不阻塞主推送流程。
5. 批内去重：filter 循环中已判通过的标题会登记进 session，后续候选会与之比对，
   避免同一批次内两篇同事件文章都通过（URL 去重抓不到这种情况）。
6. 幂等：add_articles_to_index 用 UPDATE 写入向量，重复调用安全。

集成位置
--------
- filter 循环中 URL 去重之后调用 is_semantically_duplicate(title)；
- 推送前（与 DeduplicationService.save_sent_urls 同位置）调用 add_articles_to_index(articles)；
- 每轮 filter 循环开始前调用 reset_semantic_session() 清空批内 session。
"""
import logging
import threading
import time
from typing import Optional

try:
    import numpy as np
    _NUMPY_OK = True
except ImportError:  # 极端兜底：numpy 缺失时降级为 no-op，不破坏主流程
    _NUMPY_OK = False
    np = None

from core.config import get_settings

_logger = logging.getLogger(__name__)

# ---------------- 模块级单例（懒加载） ----------------
_embedder = None                  # fastembed.TextEmbedding 实例
_embedder_lock = threading.Lock()
_embedder_failed = False          # 加载失败标记，避免反复重试拖慢主流程

# ---------------- 历史向量缓存（DB 最近 30 天） ----------------
# 结构: [(url, np.ndarray)]，均归一化为单位向量
_emb_cache: Optional[list] = None
_emb_cache_lock = threading.Lock()

# ---------------- 当前批次 session（批内去重） ----------------
# 结构: [(url, title, np.ndarray)]
_session: list = []
_session_lock = threading.Lock()


# ============================================================
# 1. embedding 后端
# ============================================================

def _get_embedder():
    """懒加载 fastembed 模型。失败时置 _embedder_failed=True，后续直接返回 None。"""
    global _embedder, _embedder_failed
    if _embedder is not None:
        return _embedder
    if _embedder_failed:
        return None
    with _embedder_lock:
        if _embedder is not None:
            return _embedder
        if _embedder_failed:
            return None
        try:
            from fastembed import TextEmbedding
            model_name = get_settings().semantic_dedup_model
            t0 = time.time()
            _embedder = TextEmbedding(model_name=model_name)
            # 触发一次真实加载（fastembed 首次需下载模型权重，约 95MB）
            list(_embedder.embed(["__warmup__"]))
            _logger.info(
                f"[SEMANTIC_DEDUP] fastembed 模型 {model_name} 加载完成，耗时 {time.time()-t0:.1f}s"
            )
            return _embedder
        except Exception as e:
            _embedder_failed = True
            _logger.warning(
                f"[SEMANTIC_DEDUP] fastembed 模型加载失败，语义去重将自动降级"
                f"（URL+MD5 去重仍生效）。原因: {e}"
            )
            return None


def _normalize(vec) -> Optional["np.ndarray"]:
    """L2 归一化。空向量/错误返回 None。"""
    if not _NUMPY_OK or vec is None:
        return None
    try:
        arr = np.asarray(vec, dtype=np.float32)
        n = np.linalg.norm(arr)
        if n <= 0:
            return None
        return arr / n
    except Exception:
        return None


def _embed_one(title: str):
    """单条标题转向量（归一化）。失败返回 None。"""
    embedder = _get_embedder()
    if embedder is None:
        return None
    try:
        vec = next(iter(embedder.embed([title])))
        return _normalize(vec)
    except Exception as e:
        _logger.warning(f"[SEMANTIC_DEDUP] 单条向量化失败: {e}")
        return None


def _embed_batch(titles: list) -> list:
    """批量标题转向量（fastembed 内部批量推理，更快）。失败项为 None。"""
    if not titles:
        return []
    embedder = _get_embedder()
    if embedder is None:
        return [None] * len(titles)
    try:
        vecs = list(embedder.embed(titles))
        return [_normalize(v) for v in vecs]
    except Exception as e:
        _logger.warning(f"[SEMANTIC_DEDUP] 批量向量化失败，回退逐条: {e}")
        return [_embed_one(t) for t in titles]


# ============================================================
# 2. 历史向量缓存（从 DB 读取）
# ============================================================

def _load_embedding_cache() -> list:
    """从 DB 加载最近 30 天已入库的 (url, vec)。带内存缓存。"""
    global _emb_cache
    if _emb_cache is not None:
        return _emb_cache
    with _emb_cache_lock:
        if _emb_cache is not None:
            return _emb_cache
        if not _NUMPY_OK:
            _emb_cache = []
            return _emb_cache
        try:
            from db import get_db, Article
            from datetime import datetime, timezone, timedelta
            cutoff = datetime.now(timezone.utc) - timedelta(days=30)
            with get_db() as db:
                rows = (
                    db.query(Article.url, Article.embedding)
                    .filter(Article.pushed_at >= cutoff)
                    .filter(Article.embedding.isnot(None))
                    .all()
                )
            cache = []
            for url, blob in rows:
                try:
                    vec = np.frombuffer(blob, dtype=np.float32)
                    nvec = _normalize(vec)
                    if nvec is not None:
                        cache.append((url, nvec))
                except Exception:
                    continue
            _emb_cache = cache
            _logger.info(f"[SEMANTIC_DEDUP] 已加载 {len(cache)} 条历史向量索引")
            return _emb_cache
        except Exception as e:
            _logger.warning(f"[SEMANTIC_DEDUP] 历史向量加载失败: {e}")
            _emb_cache = []  # 置空缓存，避免反复击穿 DB
            return _emb_cache


def reset_semantic_session() -> None:
    """每轮 filter 循环开始前调用：清空批内 session 并失效 DB 缓存。

    确保：(1) 批内 session 不跨批次残留；(2) 新一轮运行看到最新入库的向量。
    """
    with _session_lock:
        _session.clear()
    with _emb_cache_lock:
        global _emb_cache
        _emb_cache = None


# ============================================================
# 3. 对外核心 API
# ============================================================

def is_semantically_duplicate(title: str, threshold: Optional[float] = None) -> bool:
    """判断标题是否与近期已推送文章语义重复。

    在 URL 去重之后调用。判通过的标题会登记进 session 供批内去重。
    任何异常或未启用场景均返回 False（非重复），不阻塞主流程。
    """
    if not _NUMPY_OK:
        return False
    if not title:
        return False
    s = get_settings()
    if not s.semantic_dedup_enabled:
        return False
    if threshold is None:
        threshold = s.semantic_dedup_threshold

    vec = _embed_one(title)
    if vec is None:
        return False  # 降级：向量化失败，放行

    # 1) 计算与历史缓存的最大相似度
    cache = _load_embedding_cache()
    best_sim, best_url = 0.0, ""
    for url, v in cache:
        try:
            simv = float(np.dot(vec, v))  # 均已归一化，点积即余弦相似度
            if simv > best_sim:
                best_sim, best_url = simv, url
        except Exception:
            continue

    # 2) 在 session 锁内完成「批内检查 + 历史阈值检查 + 登记」
    with _session_lock:
        for _url, t, v in _session:
            try:
                simv = float(np.dot(vec, v))
                if simv >= threshold:
                    _logger.info(
                        f"[SEMANTIC_DEDUP] 批内重复相似度 {simv:.3f}：'{title}' ≈ '{t}'"
                    )
                    return True
            except Exception:
                continue

        if best_sim >= threshold:
            _logger.info(
                f"[SEMANTIC_DEDUP] 历史重复相似度 {best_sim:.3f}：'{title}'，匹配历史 url={best_url}"
            )
            return True

        # 判通过 -> 登记进 session，供本批次后续候选比对
        _session.append(("", title, vec))
    return False


def add_articles_to_index(articles: list) -> int:
    """文章推送前调用：将标题向量写入 DB。

    优先复用 session 中已算好的向量（filter 循环里 is_semantically_duplicate 算过），
    缺失的批量补算。用 UPDATE 写入对应 url 行，幂等。
    返回成功写入的向量数。
    """
    if not _NUMPY_OK:
        return 0
    if not articles:
        return 0
    s = get_settings()
    if not s.semantic_dedup_enabled:
        return 0

    # 1) 收集 session 中已算好的向量，按 title 索引（同一批次去重通过过）
    session_by_title = {}
    with _session_lock:
        for _url, t, v in _session:
            if t and v is not None:
                session_by_title.setdefault(t, v)

    # 2) 为每篇文章准备 (url, title, vec)，缺失向量先占位
    to_write = []          # [(url, title, vec_or_None)]
    missing = []           # [(title, index_in_to_write)]
    for a in articles:
        url = a.get('link', a.get('url', ''))
        title = a.get('title', '') or ''
        if not url or not title:
            continue
        v = session_by_title.get(title)
        if v is not None:
            to_write.append((url, title, v))
        else:
            missing.append((title, len(to_write)))
            to_write.append((url, title, None))

    # 3) 批量补算缺失向量
    if missing:
        vecs = _embed_batch([t for t, _ in missing])
        for (title, idx), v in zip(missing, vecs):
            if v is not None:
                to_write[idx] = (to_write[idx][0], title, v)

    # 4) 写入 DB（UPDATE by url，幂等）
    written = 0
    model_name = s.semantic_dedup_model
    try:
        from db import get_db, Article
        with get_db() as db:
            for url, title, v in to_write:
                if v is None:
                    continue
                try:
                    blob = np.asarray(v, dtype=np.float32).tobytes()
                    updated = (
                        db.query(Article)
                        .filter(Article.url == url)
                        .update({"embedding": blob, "embedding_model": model_name},
                                synchronize_session=False)
                    )
                    if updated:
                        written += 1
                except Exception as e:
                    _logger.warning(f"[SEMANTIC_DEDUP] 写入向量失败 url={url}: {e}")
    except Exception as e:
        _logger.warning(f"[SEMANTIC_DEDUP] 向量入库失败（不影响本次推送）: {e}")
        return 0

    # 5) 新向量并入内存缓存，供同进程后续查询
    with _emb_cache_lock:
        if _emb_cache is not None:
            for url, title, v in to_write:
                if v is not None:
                    _emb_cache.append((url, np.asarray(v, dtype=np.float32)))

    # 6) 清空 session（本批次结束）
    with _session_lock:
        _session.clear()

    _logger.info(f"[SEMANTIC_DEDUP] 本批次写入 {written} 条向量到索引")
    return written


# ============================================================
# 4. 运维 API（供 dashboard / 管理端点合并调用）
# ============================================================

def semantic_dedup_health() -> dict:
    """语义去重健康检查，供 dashboard /api/dedup/health 合并返回。"""
    s = get_settings()
    try:
        from db import get_db, Article
        from sqlalchemy import func
        with get_db() as db:
            total = db.query(func.count(Article.id)).scalar() or 0
            indexed = (
                db.query(func.count(Article.id))
                .filter(Article.embedding.isnot(None))
                .scalar() or 0
            )
        status = "ok" if not _embedder_failed else "degraded"
        return {
            "enabled": s.semantic_dedup_enabled,
            "model": s.semantic_dedup_model,
            "threshold": s.semantic_dedup_threshold,
            "indexed_count": indexed,
            "total_count": total,
            "embedder_ready": _embedder is not None,
            "status": status,
        }
    except Exception as e:
        return {
            "enabled": s.semantic_dedup_enabled,
            "status": "error",
            "error": str(e),
        }


def clear_semantic_index() -> dict:
    """清空所有向量（保留文章行，仅置 embedding=NULL）。供管理端点调用。"""
    try:
        from db import get_db, Article
        with get_db() as db:
            count = (
                db.query(Article)
                .filter(Article.embedding.isnot(None))
                .update({"embedding": None, "embedding_model": None},
                        synchronize_session=False)
            )
        with _emb_cache_lock:
            global _emb_cache
            _emb_cache = None
        with _session_lock:
            _session.clear()
        _logger.info(f"[SEMANTIC_DEDUP] 已清空 {count} 条向量")
        return {"cleared": count, "status": "ok"}
    except Exception as e:
        return {"status": "error", "error": str(e)}
