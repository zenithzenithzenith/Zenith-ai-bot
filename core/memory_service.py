"""
持久化记忆层（UPGRADE-03：跨会话的文章偏好学习）。

记录用户对文章的反馈（点赞 / 跳过 / 收藏），下次推送时 Agent 参考历史
偏好做个性化筛选。

技术栈：
- 向量存储：本地 Chroma（./chroma_db），无需新增基础设施。
- 嵌入：fastembed 本地 ONNX（BAAI/bge-small-zh-v1.5），与 core/embedding.py
  共用同一套嵌入方案，无 OpenAI / 小米嵌入依赖。
- 记忆写入：默认采用原文直存（mem0 infer=False），不依赖 LLM 抽取。

可靠性设计（遵循项目"生产级"风格）：
- 懒加载：mem0 / fastembed / 模型下载都在首次调用时发生，agent.py 启动
  不会被拖慢；初始化失败也不阻断主进程。
- 容错降级：remember_preference / get_user_preferences 永不向调用方抛异常，
  记忆层不可用时退化为 no-op / 中性提示，绝不影响文章筛选与推送主流程。
"""
import logging
import threading
from typing import Optional

from core.config import get_settings
from core.embedding import EMBEDDING_MODEL, EMBEDDING_DIMS

logger = logging.getLogger(__name__)

DEFAULT_USER_ID = "default_user"
_CHROMA_PATH = "./chroma_db"
_CHROMA_COLLECTION = "news_preferences"

# 是否启用 mem0 的 LLM 记忆抽取（infer=True）。本项目主 LLM 为小米 MiMo，
# 实测不支持 mem0 抽取所需的结构化 tool-calling —— infer=True 会静默抽取为空
# （HTTP 200 但什么都不落库）。故默认 False，改用原文直存：稳定可靠、零额外
# LLM 调用，且 bge-small-zh 对原文的语义检索相似度充足（实测 ~0.5+）。
# 若未来切换到支持 tool-calling 的 LLM（如 OpenAI gpt-4o），可改 True 以获得
# 记忆去重 / 归纳。
MEM0_INFER_EXTRACTION = False

_lock = threading.Lock()
_memory = None  # 懒加载的 mem0.Memory 实例
_init_error: Optional[str] = None  # 记录初始化失败原因，避免反复重试刷屏


def _build_config() -> dict:
    """构造 mem0 配置（chroma + fastembed + 小米 MiMo LLM）。"""
    s = get_settings()
    return {
        "vector_store": {
            "provider": "chroma",
            "config": {
                "collection_name": _CHROMA_COLLECTION,
                "path": _CHROMA_PATH,
            },
        },
        "llm": {
            "provider": "openai",
            "config": {
                # 注意：mem0 的 openai provider 读 openai_base_url（不是 base_url），
                # 否则会误连 OpenAI 官方端点。
                "model": s.xiaomi_model,
                "api_key": s.xiaomi_api_key,
                "openai_base_url": s.xiaomi_api_base,
                "temperature": 0.1,
            },
        },
        "embedder": {
            "provider": "fastembed",
            "config": {
                "model": EMBEDDING_MODEL,
                "embedding_dims": EMBEDDING_DIMS,
            },
        },
    }


def _get_memory():
    """懒加载 mem0.Memory 单例；初始化失败则永久降级为 None。"""
    global _memory, _init_error
    if _memory is not None:
        return _memory
    if _init_error is not None:
        return None
    with _lock:
        if _memory is not None:
            return _memory
        if _init_error is not None:
            return None
        try:
            from mem0 import Memory
            logger.info("[MEMORY] 初始化 mem0（chroma + fastembed + 小米 LLM）…")
            _memory = Memory.from_config(_build_config())
            logger.info("[MEMORY] mem0 初始化完成")
            return _memory
        except Exception as e:
            _init_error = str(e)
            logger.exception(f"[MEMORY] mem0 初始化失败，记忆功能将降级为 no-op: {e}")
            return None


def remember_preference(user_id: str, article_title: str, action: str) -> bool:
    """
    记录用户对某篇文章的偏好动作。

    action: "liked" | "skipped" | "saved"
    在 agent.py 的 /api/feedback 端点中调用。

    返回是否成功落库。失败时静默降级，不抛异常。
    """
    uid = (user_id or DEFAULT_USER_ID).strip() or DEFAULT_USER_ID
    title = (article_title or "").strip()
    action_norm = (action or "").strip().lower()
    if not title or action_norm not in ("liked", "skipped", "saved"):
        logger.warning(f"[MEMORY] 跳过非法偏好记录: action={action!r}, title={title!r}")
        return False

    mem = _get_memory()
    if mem is None:
        return False

    message = f"用户对文章《{title}》的操作：{action_norm}"
    try:
        # 原文直存（infer=MEM0_INFER_EXTRACTION，默认 False）。详见模块顶部常量
        # 说明：MiMo 不支持 mem0 的 tool-calling 抽取，infer=True 会静默丢失记忆。
        mem.add(message, user_id=uid, infer=MEM0_INFER_EXTRACTION)
        logger.info(f"[MEMORY] 已记录偏好: {action_norm} → {title} (user={uid})")
        return True
    except Exception as e:
        logger.exception(f"[MEMORY] 记录偏好失败: {e}")
        return False


def get_user_preferences(user_id: str) -> str:
    """
    获取用户偏好摘要，作为 Agent system prompt 的一部分注入筛选阶段。

    无偏好 / 记忆系统不可用时，返回中性提示，不阻断筛选流程。
    """
    uid = (user_id or DEFAULT_USER_ID).strip() or DEFAULT_USER_ID
    mem = _get_memory()
    if mem is None:
        return "（记忆系统未启用，按默认规则筛选）"

    try:
        # mem0 2.0：search 用 filters={"user_id": ...} + top_k=，不再支持旧的
        # user_id= / limit= 关键字。threshold=0.0 保证最大召回——库中每条记忆
        # 都是该用户的偏好数据，均属有效上下文，按相似度取 top_k 即可。
        res = mem.search(
            "用户喜欢、跳过或收藏了哪些类型的 AI 资讯与话题",
            filters={"user_id": uid},
            top_k=10,
            threshold=0.0,
        )
    except Exception as e:
        logger.warning(f"[MEMORY] 偏好检索失败，降级为默认: {e}")
        return "（偏好检索暂时不可用，按默认规则筛选）"

    results = (res or {}).get("results") or []
    if not results:
        return "暂无用户偏好数据，按默认规则筛选"

    prefs = []
    for m in results:
        text = (m.get("memory") or "").strip() if isinstance(m, dict) else ""
        if text:
            prefs.append(text)
    if not prefs:
        return "暂无用户偏好数据，按默认规则筛选"

    return "用户历史偏好（供筛选参考，可适当提升相关话题权重）：\n" + "\n".join(
        f"- {p}" for p in prefs
    )


def is_available() -> bool:
    """记忆系统是否可用（可用于健康检查 / 状态展示）。"""
    return _get_memory() is not None
