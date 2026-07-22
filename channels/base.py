from abc import ABC, abstractmethod
from dataclasses import dataclass

@dataclass
class ChannelMessage:
    title: str
    content: str
    articles: list[dict]
    run_id: str
    tier: str  # "T1" | "T2" | "digest"

class BaseChannel(ABC):
    channel_id: str
    enabled: bool = True
    config: dict = {}

    def __init__(self, enabled: bool = True, config: dict = None):
        self.enabled = enabled
        self.config = config or {}

    @abstractmethod
    async def send(self, message: ChannelMessage) -> bool: ...
    
    @abstractmethod
    def health_check(self) -> dict: ...
