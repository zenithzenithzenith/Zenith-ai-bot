import logging
from circuitbreaker import circuit, CircuitBreakerError

CIRCUIT_BREAKER_FAILURE_THRESHOLD = 3   # 连续失败3次才开路
CIRCUIT_BREAKER_RECOVERY_TIMEOUT = 300  # 5分钟后自动尝试半开路
CIRCUIT_BREAKER_SUCCESS_THRESHOLD = 1   # 半开路成功1次即恢复

class SourceCircuitBreaker:
    """每个 RSS 信源独立熔断，失败3次开路，300s 后半开探测"""
    _breakers: dict[str, circuit] = {}

    @classmethod
    def get(cls, source_name: str):
        if source_name not in cls._breakers:
            cls._breakers[source_name] = circuit(
                failure_threshold=CIRCUIT_BREAKER_FAILURE_THRESHOLD,
                recovery_timeout=CIRCUIT_BREAKER_RECOVERY_TIMEOUT,
                expected_exception=RuntimeError
            )
        return cls._breakers[source_name]

class RssHubNodeCircuitBreaker:
    """每个 RSSHub 镜像节点独立熔断，失败3次开路，300s 后半开探测"""
    _breakers: dict[str, circuit] = {}

    @classmethod
    def get(cls, node_url: str):
        if node_url not in cls._breakers:
            cls._breakers[node_url] = circuit(
                failure_threshold=CIRCUIT_BREAKER_FAILURE_THRESHOLD,
                recovery_timeout=CIRCUIT_BREAKER_RECOVERY_TIMEOUT,
                expected_exception=RuntimeError
            )
        return cls._breakers[node_url]

class LLMCircuitBreaker:
    """LLM 熔断器，失败3次开路，300s 后半开探测"""
    _breakers: dict[str, circuit] = {}

    @classmethod
    def get(cls, name: str = "primary"):
        if name not in cls._breakers:
            cls._breakers[name] = circuit(
                failure_threshold=CIRCUIT_BREAKER_FAILURE_THRESHOLD,
                recovery_timeout=CIRCUIT_BREAKER_RECOVERY_TIMEOUT,
                expected_exception=RuntimeError
            )
        return cls._breakers[name]

class NotificationCircuitBreaker:
    """推送通道熔断器，失败3次开路，300s 后半开探测"""
    _breakers: dict[str, circuit] = {}

    @classmethod
    def get(cls, name: str = "notification"):
        if name not in cls._breakers:
            cls._breakers[name] = circuit(
                failure_threshold=CIRCUIT_BREAKER_FAILURE_THRESHOLD,
                recovery_timeout=CIRCUIT_BREAKER_RECOVERY_TIMEOUT,
                expected_exception=RuntimeError
            )
        return cls._breakers[name]
