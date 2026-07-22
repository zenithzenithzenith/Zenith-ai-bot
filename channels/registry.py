import asyncio
import json
import logging
import os
from channels.base import BaseChannel, ChannelMessage

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHANNELS_CONFIG_FILE = os.path.join(BASE_DIR, "channels_config.json")

class ChannelRegistry:
    _channels: dict[str, BaseChannel] = {}

    @classmethod
    def register(cls, channel: BaseChannel):
        cls._channels[channel.channel_id] = channel
        logging.info(f"Registered channel: {channel.channel_id} (enabled={channel.enabled})")

    @classmethod
    def get_channel(cls, channel_id: str) -> BaseChannel | None:
        return cls._channels.get(channel_id)

    @classmethod
    def get_all_channels(cls) -> dict[str, BaseChannel]:
        return cls._channels

    @classmethod
    async def broadcast(cls, message: ChannelMessage) -> dict[str, bool]:
        """并行发送所有 enabled 渠道，返回各渠道结果"""
        active_channels = [ch for ch in cls._channels.values() if ch.enabled]
        if not active_channels:
            logging.warning("No active notification channels enabled to broadcast.")
            return {}

        try:
            from core.metrics import push_failures
            from core.tracing import tracer
        except ImportError:
            # Fallback mock for testing or environments where core is not loaded
            class MockMetric:
                def labels(self, *args, **kwargs): return self
                def inc(self): pass
            push_failures = MockMetric()
            
            from contextlib import nullcontext
            class MockTracer:
                def start_as_current_span(self, *args, **kwargs): return nullcontext()
            tracer = MockTracer()
        
        async def _send_with_observability(ch: BaseChannel) -> bool:
            channel_name = ch.__class__.__name__
            with tracer.start_as_current_span("send_notification", attributes={"channel": channel_name}):
                try:
                    success = await ch.send(message)
                    if not success:
                        push_failures.labels(channel=channel_name).inc()
                    return success
                except Exception as e:
                    push_failures.labels(channel=channel_name).inc()
                    logging.error(f"Error sending to channel {channel_name}: {e}")
                    return False

        # Gather all send tasks with observability
        tasks = [_send_with_observability(ch) for ch in active_channels]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        broadcast_results = {}
        for ch, res in zip(active_channels, results):
            if isinstance(res, Exception):
                logging.error(f"Broadcasting exception for channel '{ch.channel_id}': {res}", exc_info=res)
                broadcast_results[ch.channel_id] = False
            else:
                broadcast_results[ch.channel_id] = bool(res)
        return broadcast_results


    @classmethod
    def reload_channels(cls):
        cls._channels.clear()
        initialize_channels()


def load_channels_config() -> dict:
    if os.path.exists(CHANNELS_CONFIG_FILE):
        try:
            with open(CHANNELS_CONFIG_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            logging.error(f"Failed to read channels_config.json: {e}")
    
    # Initialize defaults from environment variables for backward compatibility
    wx_enabled = os.getenv("WXPUSHER_ENABLED", "true").lower() == "true"
    wx_token = os.getenv("WX_APP_TOKEN", "")
    wx_uid = os.getenv("WX_UID", "")

    smtp_host = os.getenv("SMTP_HOST", "")
    smtp_port_val = os.getenv("SMTP_PORT", "465")
    smtp_user = os.getenv("SMTP_USER", "")
    smtp_pass = os.getenv("SMTP_PASS", "")
    smtp_to = os.getenv("SMTP_TO", "")
    try:
        smtp_port = int(smtp_port_val)
    except ValueError:
        smtp_port = 465
    email_enabled = bool(smtp_host and smtp_user and smtp_pass and smtp_to)

    webhook_url = os.getenv("WEBHOOK_URL", "")
    webhook_type = os.getenv("WEBHOOK_TYPE", "feishu")
    webhook_enabled = bool(webhook_url)

    defaults = {
        "wxpusher": {
            "enabled": wx_enabled,
            "config": {
                "app_token": wx_token,
                "uid": wx_uid
            }
        },
        "telegram": {
            "enabled": False,
            "config": {
                "bot_token": "",
                "chat_id": ""
            }
        },
        "email": {
            "enabled": email_enabled,
            "config": {
                "smtp_host": smtp_host,
                "smtp_port": smtp_port,
                "smtp_user": smtp_user,
                "smtp_pass": smtp_pass,
                "smtp_to": smtp_to
            }
        },
        "webhook": {
            "enabled": webhook_enabled and webhook_type != "feishu",
            "config": {
                "url": webhook_url if webhook_type != "feishu" else "",
                "type": webhook_type if webhook_type != "feishu" else "generic"
            }
        },
        "feishu": {
            "enabled": webhook_enabled and webhook_type == "feishu",
            "config": {
                "webhook_url": webhook_url if webhook_type == "feishu" else ""
            }
        }
    }
    
    save_channels_config(defaults)
    return defaults


def save_channels_config(cfg: dict):
    tmp = CHANNELS_CONFIG_FILE + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)
        os.replace(tmp, CHANNELS_CONFIG_FILE)
    except Exception as e:
        logging.error(f"Failed to save channels_config.json: {e}")


def initialize_channels():
    from channels.wxpusher import WxPusherChannel
    from channels.telegram import TelegramChannel
    from channels.email import EmailChannel
    from channels.webhook import WebhookChannel
    from channels.feishu import FeishuChannel

    cfg = load_channels_config()

    channel_classes = {
        "wxpusher": WxPusherChannel,
        "telegram": TelegramChannel,
        "email": EmailChannel,
        "webhook": WebhookChannel,
        "feishu": FeishuChannel
    }

    for ch_id, ch_cls in channel_classes.items():
        ch_info = cfg.get(ch_id, {"enabled": False, "config": {}})
        channel_inst = ch_cls(
            enabled=ch_info.get("enabled", False),
            config=ch_info.get("config", {})
        )
        ChannelRegistry.register(channel_inst)
