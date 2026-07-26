# core/llm_router.py
"""
统一 LLM 路由层，替换 ai_news_bot.py 中所有 AIService._call_llm() 直接调用小米 API 的逻辑。
支持 OpenAI / 小米 / Claude / Gemini / 本地 Ollama 一键切换，零修改上层代码。
"""
import os
import time
import logging
import threading
from litellm import completion
from core.config import get_settings
from core.metrics import llm_latency, llm_tokens
from core.tracing import tracer
from opentelemetry import trace
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

def log_before_sleep(retry_state):
    logging.warning(
        f"⏳ LLM 接口调用异常，即将重试... "
        f"当前尝试次数: {retry_state.attempt_number}，异常信息: {retry_state.outcome.exception()}"
    )

@retry(
    retry=retry_if_exception_type(Exception),
    stop=stop_after_attempt(2),
    wait=wait_exponential(multiplier=1, min=2, max=15),
    before_sleep=log_before_sleep,
    reraise=True
)
def _completion_with_retry(model: str, messages: list, temperature: float, **kwargs) -> tuple:
    """带 Tenacity 重试的 LiteLLM 接口调用封装"""
    from core.llm_client import _acquire_llm_token
    _acquire_llm_token()  # ← 滑动窗口限速，防止触及 RPM 上限
    response = completion(
        model=model,
        messages=messages,
        temperature=temperature,
        **kwargs
    )
    content = response.choices[0].message.content
    usage = getattr(response, "usage", None)

    # 兼容处理各种 usage 对象/字典格式
    usage_dict = {}
    if usage:
        if hasattr(usage, "model_dump"):
            usage_dict = usage.model_dump()
        elif hasattr(usage, "dict"):
            usage_dict = usage.dict()
        elif isinstance(usage, dict):
            usage_dict = usage
        else:
            usage_dict = {
                "prompt_tokens": getattr(usage, "prompt_tokens", 0),
                "completion_tokens": getattr(usage, "completion_tokens", 0),
                "total_tokens": getattr(usage, "total_tokens", 0)
            }
    return content, usage_dict

def call_llm(system_prompt: str, user_content: str, temperature: float = 0.7, usage_dict: dict = None, stage: str = "stage1") -> str:
    """
    统一入口。通过环境变量 LLM_PROVIDER 切换：
      - "xiaomi"   → openai/moonshot (xiaomi compatible)
      - "openai"   → gpt-4o
      - "claude"   → claude-3-5-sonnet
      - "ollama"   → ollama/qwen2.5
    """
    settings = get_settings()
    provider = settings.llm_provider or "xiaomi"

    model_map = {
        "xiaomi": f"openai/{settings.xiaomi_model}",
        "openai": "gpt-4o",
        "claude": "claude-3-5-sonnet-20241022",
        "ollama": f"ollama/{settings.ollama_model}",
    }

    model = model_map.get(provider, f"openai/{settings.xiaomi_model}")
    messages = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_content},
    ]

    kwargs = {}
    if provider == "xiaomi":
        if not settings.xiaomi_api_key:
            raise ValueError("当前 LLM Provider 为 xiaomi，但未配置 XIAOMI_API_KEY，请检查环境或配置。")
        kwargs["api_key"] = settings.xiaomi_api_key
        kwargs["api_base"] = settings.xiaomi_api_base

    # 处理代理环境变量
    old_http_proxy = os.environ.get("HTTP_PROXY")
    old_https_proxy = os.environ.get("HTTPS_PROXY")
    if settings.http_proxy:
        os.environ["HTTP_PROXY"] = settings.http_proxy
        os.environ["HTTPS_PROXY"] = settings.http_proxy

    # 心跳工作线程
    stop_event = threading.Event()
    def heartbeat_worker():
        elapsed = 0
        while not stop_event.wait(15):
            elapsed += 15
            logging.info(f"⏳ [llm_router] 正在等待 LLM 响应... (已等待约 {elapsed} 秒，最长等待 120 秒)")

    heartbeat_thread = threading.Thread(target=heartbeat_worker, daemon=True)
    heartbeat_thread.start()

    start_time = time.time()
    with tracer.start_as_current_span("llm_call", attributes={"model": model, "stage": stage}) as span:
        try:
            content, usage = _completion_with_retry(
                model=model,
                messages=messages,
                temperature=temperature,
                **kwargs
            )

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
                logging.warning(f"Failed to record token usage in call_llm: {ex}")

            span.set_attribute("llm.prompt_tokens", prompt_tokens)
            span.set_attribute("llm.completion_tokens", completion_tokens)
            span.set_attribute("llm.total_tokens", usage.get("total_tokens", 0))

            if usage_dict is not None:
                usage_dict.update(usage)

            return content
        except Exception as e:
            span.record_exception(e)
            span.set_status(trace.StatusCode.ERROR, str(e))
            logging.exception(f"❌ [llm_router] LLM 调用失败: {e}")
            raise
        finally:
            stop_event.set()
            # 还原代理环境变量
            if settings.http_proxy:
                if old_http_proxy is None:
                    os.environ.pop("HTTP_PROXY", None)
                else:
                    os.environ["HTTP_PROXY"] = old_http_proxy
                if old_https_proxy is None:
                    os.environ.pop("HTTPS_PROXY", None)
                else:
                    os.environ["HTTPS_PROXY"] = old_https_proxy
