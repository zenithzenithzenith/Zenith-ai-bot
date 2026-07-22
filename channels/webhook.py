import httpx
import logging
import os
from channels.base import BaseChannel, ChannelMessage

class WebhookChannel(BaseChannel):
    channel_id = "webhook"

    async def send(self, message: ChannelMessage) -> bool:
        url = self.config.get("url")
        webhook_type = self.config.get("type", "generic").lower()
        if not url:
            logging.error("Webhook config missing url.")
            return False

        title = message.title or "AI News Bot"
        content = message.content

        # Build payload according to type
        if webhook_type == "wecom":
            payload = {
                "msgtype": "markdown",
                "markdown": {
                    "content": f"**{title}**\n{content}"
                }
            }
        elif webhook_type == "discord":
            payload = {
                "content": f"**{title}**\n\n{content}"
            }
        else:  # generic or default
            payload = {
                "title": title,
                "content": content,
                "run_id": message.run_id,
                "tier": message.tier,
                "articles": message.articles
            }

        # Resolve proxy
        proxy = self.config.get("proxy") or os.getenv("HTTP_PROXY") or ""
        client_kwargs = {}
        if proxy:
            client_kwargs["proxy"] = proxy

        try:
            async with httpx.AsyncClient(**client_kwargs) as client:
                response = await client.post(url, json=payload, timeout=15)
                response.raise_for_status()
                logging.info(f"Webhook ({webhook_type}) notification sent successfully.")
                return True
        except Exception as e:
            logging.error(f"Webhook ({webhook_type}) send exception: {e}")
            return False

    def health_check(self) -> dict:
        url = self.config.get("url")
        if not url:
            return {"status": "unconfigured", "error": "Missing webhook URL"}
        return {"status": "healthy"}
