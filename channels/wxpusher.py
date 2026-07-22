import httpx
import logging
import os
from channels.base import BaseChannel, ChannelMessage

class WxPusherChannel(BaseChannel):
    channel_id = "wxpusher"

    def __init__(self, enabled: bool = True, config: dict = None):
        super().__init__(enabled, config)
        if os.getenv("WXPUSHER_ENABLED", "").lower() == "false":
            self.enabled = False
        
        # Fallback to env variables if empty
        if not self.config.get("app_token"):
            self.config["app_token"] = os.getenv("WX_APP_TOKEN", "")
        if not self.config.get("uid"):
            self.config["uid"] = os.getenv("WX_UID", "")

        app_token = self.config.get("app_token")
        uid = self.config.get("uid")
        if self.enabled and (not app_token or not uid or app_token == "your_wxpusher_app_token" or uid == "your_wxpusher_uid"):
            logging.warning("WxPusher config missing or using placeholders. Dynamically disabling WxPusher channel.")
            self.enabled = False

    async def send(self, message: ChannelMessage) -> bool:
        # Fallback to env variables if empty
        if not self.config.get("app_token"):
            self.config["app_token"] = os.getenv("WX_APP_TOKEN", "")
        if not self.config.get("uid"):
            self.config["uid"] = os.getenv("WX_UID", "")

        app_token = self.config.get("app_token")
        uid = self.config.get("uid")
        if not app_token or not uid or app_token == "your_wxpusher_app_token" or uid == "your_wxpusher_uid":
            logging.warning("WxPusher config missing, invalid or using default placeholders. Dynamically disabling WxPusher channel.")
            self.enabled = False
            return True

        content = message.content

        # WxPusher 4000 character limit protection
        if len(content) > 4000:
            logging.warning(f"WxPusher report message too long ({len(content)} bytes), truncating...")
            content = content[:3900] + "\n\n> 报告内容过长已截断，请查看完整日志。"

        url = "https://wxpusher.zjiecode.com/api/send/message"
        headers = {"Content-Type": "application/json"}

        # Resolve proxy
        proxy = self.config.get("proxy") or os.getenv("HTTP_PROXY") or ""
        client_kwargs = {}
        if proxy:
            client_kwargs["proxy"] = proxy

        payload = {
            "appToken": app_token,
            "content": content,
            "summary": message.title or "AI 行业情报已送达",
            "contentType": 3,  # Markdown format
            "uids": [uid]
        }

        try:
            async with httpx.AsyncClient(**client_kwargs) as client:
                response = await client.post(url, headers=headers, json=payload, timeout=15)
                response.raise_for_status()
                res_json = response.json()
                if res_json.get('success'):
                    logging.info("WxPusher message pushed successfully to user terminal")
                    return True
                logging.error(f"WxPusher returned error response: {res_json}")
                return False
        except Exception as e:
            logging.error(f"WxPusher send exception: {e}")
            return False

    def health_check(self) -> dict:
        app_token = self.config.get("app_token")
        uid = self.config.get("uid")
        if not app_token or not uid:
            return {"status": "unconfigured", "error": "Missing app_token or uid"}
        if app_token in ("your_wxpusher_app_token", "") or uid in ("your_wxpusher_uid", ""):
            return {"status": "invalid_credentials", "error": "Using default placeholders"}
        return {"status": "healthy"}
