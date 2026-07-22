import httpx
import logging
import os
from channels.base import BaseChannel, ChannelMessage

class FeishuChannel(BaseChannel):
    channel_id = "feishu"

    async def send(self, message: ChannelMessage) -> bool:
        webhook_url = self.config.get("webhook_url")
        if not webhook_url:
            logging.error("Feishu config missing webhook_url.")
            return False

        title = message.title or "AI News Bot"
        content = message.content or "暂无内容"

        payload = {
            "msg_type": "interactive",
            "card": {
                "config": {
                    "wide_screen_mode": True
                },
                "header": {
                    "title": {
                        "tag": "plain_text",
                        "content": title
                    }
                },
                "elements": [
                    {
                        "tag": "markdown",
                        "content": content
                    }
                ]
            }
        }

        # Resolve proxy
        proxy = self.config.get("proxy") or os.getenv("HTTP_PROXY") or ""
        client_kwargs = {}
        if proxy:
            client_kwargs["proxy"] = proxy

        try:
            async with httpx.AsyncClient(**client_kwargs) as client:
                response = await client.post(webhook_url, json=payload, timeout=15)
                response.raise_for_status()
                logging.info("Feishu card notification sent successfully.")
                return True
        except Exception as e:
            logging.error(f"Feishu card send exception: {e}")
            return False

    def health_check(self) -> dict:
        webhook_url = self.config.get("webhook_url")
        if not webhook_url:
            return {"status": "unconfigured", "error": "Missing webhook_url"}
        return {"status": "healthy"}
