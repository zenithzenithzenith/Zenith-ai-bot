# core/llm_client.py
"""
全局 LLM 限速与重试退避封装模块
"""

import collections
import logging
import threading
import time as _time
from openai import RateLimitError, APIStatusError, APIConnectionError, APITimeoutError

# ──────────────────────────────────────────────────────────────
# 全局滑动窗口速率限制器（线程安全）
# 规则：任意 60 秒滑动窗口内，最多允许发起 LLM_RPM_LIMIT 次大模型调用
# ──────────────────────────────────────────────────────────────

LLM_RPM_LIMIT  = 15        # 每分钟最大调用次数（留安全余量，供应商上限 20）
LLM_WINDOW_SEC = 60.0      # 滑动窗口长度（秒）

_rpm_lock       = threading.Lock()
_rpm_timestamps: collections.deque = collections.deque()


def _acquire_llm_token() -> None:
    """
    调用大模型前必须先调用此函数。
    若当前 60 秒窗口内已达到 LLM_RPM_LIMIT 次，则阻塞等待直至窗口滑出为止。
    保证从源头杜绝 429 Rate Limit 错误。
    """
    while True:
        with _rpm_lock:
            now = _time.monotonic()
            # 移除窗口外的过期时间戳
            while _rpm_timestamps and now - _rpm_timestamps[0] >= LLM_WINDOW_SEC:
                _rpm_timestamps.popleft()

            if len(_rpm_timestamps) < LLM_RPM_LIMIT:
                # 窗口内尚有配额，记录本次调用时间戳并放行
                _rpm_timestamps.append(now)
                return
            else:
                # 窗口已满，计算需要等待的最短时间
                wait_sec = LLM_WINDOW_SEC - (now - _rpm_timestamps[0]) + 0.1
        # 在锁外等待，避免死锁
        logging.info(
            f"[RateLimiter] RPM 窗口已达上限（{LLM_RPM_LIMIT}/min），"
            f"平滑等待 {wait_sec:.1f}s 后继续..."
        )
        _time.sleep(max(wait_sec, 0.1))


# 专用的网络层异常，用于向上游传递失败状态（禁止将错误文本当正常返回值）
class LLMNetworkError(RuntimeError):
    """大模型网络层异常：涵盖 429 / Timeout / ConnectionError 等"""


def call_llm_with_backoff(
    client,
    *,
    model: str,
    messages: list,
    max_tokens: int = 2048,
    temperature: float = 0.3,
    # 重试配置
    max_retries: int = 5,
    base_backoff: float = 15.0,   # 首轮退避时间（秒），不低于 15s
    max_backoff: float  = 60.0,   # 最大退避时间（秒）
) -> str:
    """
    统一大模型调用封装，内置 429 专属指数退避重试。
    
    返回：LLM 输出的纯文本字符串（保证非空）。
    异常：若所有重试均失败，抛出 LLMNetworkError（禁止返回错误文本给下游）。
    """
    last_exc = None

    for attempt in range(1, max_retries + 1):
        try:
            _acquire_llm_token()
            resp = client.chat.completions.create(
                model=model,
                messages=messages,
                max_tokens=max_tokens,
                temperature=temperature,
            )
            content = resp.choices[0].message.content or ""
            if not content.strip():
                raise LLMNetworkError("LLM 返回了空响应")
            return content

        except RateLimitError as e:
            last_exc = e
            # 优先读取 Retry-After 响应头
            retry_after = None
            if hasattr(e, "response") and e.response is not None:
                retry_after = e.response.headers.get("Retry-After")
            
            if retry_after:
                wait = float(retry_after) + 1.0
            else:
                # 指数退避：15s, 30s, 60s, 60s, 60s
                wait = min(base_backoff * (2 ** (attempt - 1)), max_backoff)
            
            logging.warning(
                f"[LLM] 429 Rate Limit（第 {attempt}/{max_retries} 次），"
                f"退避等待 {wait:.0f}s 后重试..."
            )
            _time.sleep(wait)

        except APITimeoutError as e:
            last_exc = e
            wait = min(5.0 * attempt, 30.0)
            logging.warning(f"[LLM] 请求超时（第 {attempt} 次），{wait:.0f}s 后重试...")
            _time.sleep(wait)

        except APIConnectionError as e:
            last_exc = e
            wait = min(5.0 * attempt, 30.0)
            logging.warning(f"[LLM] 连接异常（第 {attempt} 次），{wait:.0f}s 后重试...")
            _time.sleep(wait)

        except APIStatusError as e:
            # 非 429 的其他 HTTP 错误（如 400 Bad Request），直接抛出不重试
            raise LLMNetworkError(
                f"LLM API 返回非预期状态码 {e.status_code}，不重试"
            ) from e

    # 所有重试均失败，抛出专用网络异常，禁止将 last_exc 的文本返回给下游
    raise LLMNetworkError(
        f"LLM 调用在 {max_retries} 次重试后彻底失败: {last_exc}"
    ) from last_exc
