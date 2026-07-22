import httpx
import logging
import os
from channels.base import BaseChannel, ChannelMessage

class TelegramChannel(BaseChannel):
    channel_id = "telegram"

    async def send(self, message: ChannelMessage) -> bool:
        bot_token = self.config.get("bot_token")
        chat_id = self.config.get("chat_id")
        if not bot_token or not chat_id:
            logging.error("Telegram config missing bot_token or chat_id.")
            return False

        # Telegram message limit is 4096 characters
        text = f"*{message.title}*\n\n{message.content}"
        if len(text) > 4096:
            logging.warning(f"Telegram message too long ({len(text)} bytes), truncating...")
            text = text[:4000] + "\n\n...(truncated)"

        url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        payload = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "Markdown"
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
                res_json = response.json()
                if res_json.get("ok"):
                    logging.info("Telegram notification sent successfully.")
                    return True
                logging.error(f"Telegram returned error response: {res_json}")
                return False
        except Exception as e:
            logging.error(f"Telegram send exception: {e}")
            return False

    def health_check(self) -> dict:
        bot_token = self.config.get("bot_token")
        chat_id = self.config.get("chat_id")
        if not bot_token or not chat_id:
            return {"status": "unconfigured", "error": "Missing bot_token or chat_id"}
        return {"status": "healthy"}
