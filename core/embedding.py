"""
共享的本地嵌入层（fastembed / ONNX）。

设计目标：为 mem0 持久化记忆与未来的语义去重提供同一种嵌入方案，
避免在项目里并存两套 embedding 库（如 OpenAI 嵌入 + HF 嵌入混用）。

- mem0 在其内部用 fastembed 做记忆向量化（见 core/memory_service.py 的配置）。
- 本模块对外暴露一个进程级单例 TextEmbedding，供其它需要嵌入的代码
  （如未来的 DeduplicationService 语义去重）复用，确保向量空间一致、
  嵌入模型只加载一次。

模型选型：BAAI/bge-small-zh-v1.5
- 对中文 AI 资讯语义匹配效果好
- 体积小（约 100MB），512 维
- 纯本地 ONNX 推理，无任何外部 API 依赖，无需 OpenAI / 小米嵌入 key
"""
import logging
import threading
from typing import List, Optional

logger = logging.getLogger(__name__)

# 统一的嵌入模型与维度。mem0 配置与本单例共用同一组常量，
# 保证向量空间一致、可互换检索。
EMBEDDING_MODEL = "BAAI/bge-small-zh-v1.5"
EMBEDDING_DIMS = 512

_lock = threading.Lock()
_singleton = None  # type: ignore[var-annotated]  # 懒加载的 fastembed.TextEmbedding 实例


def get_embedder():
    """返回进程级单例 fastembed TextEmbedding（懒加载，线程安全）。"""
    global _singleton
    if _singleton is None:
        with _lock:
            if _singleton is None:
                try:
                    from fastembed import TextEmbedding
                    logger.info(f"[EMBEDDING] 初始化 fastembed 模型: {EMBEDDING_MODEL}")
                    _singleton = TextEmbedding(model_name=EMBEDDING_MODEL)
                except Exception as e:
                    logger.exception(f"[EMBEDDING] fastembed 初始化失败: {e}")
                    raise
    return _singleton


def embed_texts(texts: List[str]) -> List[List[float]]:
    """对一组文本批量嵌入，返回与输入等长的向量列表。"""
    if not texts:
        return []
    embedder = get_embedder()
    # fastembed.embed 接受 list[str]，返回生成器（逐条 yield numpy 向量）
    return [list(v) for v in embedder.embed(list(texts))]


def embed_query(text: str) -> List[float]:
    """单条查询嵌入（供语义去重/检索场景使用）。"""
    return embed_texts([text])[0]
