"""
core/tracing.py
──────────────────────────────────────────────────────────────
OpenTelemetry 链路追踪初始化模块。

策略：
  - 若环境变量 OTEL_EXPORTER_OTLP_ENDPOINT 有效（非空），
    则启用 OTLP HTTP 导出器（带探活检查，连接失败则静默降级）。
  - 若 OTEL_EXPORTER_OTLP_ENDPOINT 为空或未设置，
    则完全不注册任何 Exporter，Tracer 正常工作但不上报，
    彻底消除无谓的网络重试与日志噪声。
──────────────────────────────────────────────────────────────
"""
import logging
import os
import socket

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

_logger = logging.getLogger(__name__)


def _endpoint_is_reachable(host: str, port: int, timeout: float = 1.0) -> bool:
    """快速探活：TCP connect 测试，1 秒内拒绝则视为不可达。"""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def setup_tracer(service_name: str = "ai_news_bot") -> trace.Tracer:
    """
    初始化全局 TracerProvider 并返回 Tracer 实例。
    安全降级：无 Collector 时零副作用，不产生任何网络请求或错误日志。
    """
    provider = TracerProvider()

    raw_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip()

    if raw_endpoint:
        # 解析 host / port 用于探活
        try:
            from urllib.parse import urlparse
            parsed = urlparse(raw_endpoint)
            host = parsed.hostname or "localhost"
            port = parsed.port or 4318

            if _endpoint_is_reachable(host, port):
                from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
                    OTLPSpanExporter,
                )
                exporter = OTLPSpanExporter(
                    endpoint=raw_endpoint,
                    timeout=3,          # 单次导出超时 3s，不拖累主流程
                )
                provider.add_span_processor(
                    BatchSpanProcessor(
                        exporter,
                        max_queue_size=256,
                        max_export_batch_size=32,
                        schedule_delay_millis=5000,    # 5s 批次间隔，降低频率
                        export_timeout_millis=3000,    # 导出超时 3s
                    )
                )
                _logger.info(
                    "OpenTelemetry OTLP 导出已启用，Endpoint: %s", raw_endpoint
                )
            else:
                _logger.debug(
                    "OTLP Collector 不可达 (%s:%s)，链路追踪已静默降级（不导出）。",
                    host, port,
                )
        except Exception as exc:
            _logger.debug("OTLP 初始化异常，已静默跳过: %s", exc)
    else:
        _logger.debug(
            "OTEL_EXPORTER_OTLP_ENDPOINT 未配置，链路追踪仅在内存中运行（不导出）。"
        )

    trace.set_tracer_provider(provider)
    return trace.get_tracer(service_name)


# 模块级 Tracer，供全项目 import 使用
tracer = setup_tracer()
