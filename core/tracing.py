"""
core/tracing.py
──────────────────────────────────────────────────────────────
OpenTelemetry 链路追踪模块 (禁用遥测导出)。

彻底彻底关闭 OTLP 导出与网络连通尝试，全量采用 NoOpTracerProvider，
完全消除 port=4318 的 WinError 10061 报错及日志污染。
──────────────────────────────────────────────────────────────
"""
import os

os.environ["OTEL_SDK_DISABLED"] = "true"
os.environ["OTEL_PYTHON_DISABLED"] = "true"
os.environ["OTEL_TRACES_EXPORTER"] = "none"
os.environ["OTEL_METRICS_EXPORTER"] = "none"
os.environ["OTEL_LOGS_EXPORTER"] = "none"

from opentelemetry import trace
from opentelemetry.trace import NoOpTracerProvider


def setup_tracer(service_name: str = "ai_news_bot") -> trace.Tracer:
    """
    初始化 NoOpTracerProvider，静默禁用一切导出。
    """
    provider = NoOpTracerProvider()
    trace.set_tracer_provider(provider)
    return trace.get_tracer(service_name)


# 模块级 Tracer，供全项目 import 使用
tracer = setup_tracer()
