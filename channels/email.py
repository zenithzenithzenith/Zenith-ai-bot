import logging
import aiosmtplib
from email.mime.text import MIMEText
from email.header import Header
from channels.base import BaseChannel, ChannelMessage

class EmailChannel(BaseChannel):
    channel_id = "email"

    async def send(self, message: ChannelMessage) -> bool:
        smtp_host = self.config.get("smtp_host")
        smtp_port_val = self.config.get("smtp_port", 465)
        smtp_user = self.config.get("smtp_user")
        smtp_pass = self.config.get("smtp_pass")
        smtp_to = self.config.get("smtp_to")

        if not all([smtp_host, smtp_user, smtp_pass, smtp_to]):
            logging.error("Email config missing required fields.")
            return False

        try:
            smtp_port = int(smtp_port_val)
        except ValueError:
            smtp_port = 465

        try:
            msg = MIMEText(message.content, 'plain', 'utf-8')
            msg['Subject'] = Header(message.title or "AI News Bot Notification", 'utf-8')
            msg['From'] = Header(smtp_user, 'utf-8')
            msg['To'] = Header(smtp_to, 'utf-8')

            use_tls = (smtp_port == 465)
            
            smtp_client = aiosmtplib.SMTP(
                hostname=smtp_host,
                port=smtp_port,
                use_tls=use_tls,
                timeout=15
            )
            
            await smtp_client.connect()
            if smtp_port in (587, 25) and not use_tls:
                try:
                    await smtp_client.starttls()
                except Exception as e:
                    logging.warning(f"STARTTLS failed: {e}, attempting login without TLS upgrade")
            
            await smtp_client.login(smtp_user, smtp_pass)
            await smtp_client.send_message(msg)
            await smtp_client.quit()
            logging.info("Email notification sent successfully via aiosmtplib.")
            return True
        except Exception as e:
            logging.error(f"Email send exception: {e}")
            return False

    def health_check(self) -> dict:
        smtp_host = self.config.get("smtp_host")
        smtp_user = self.config.get("smtp_user")
        smtp_pass = self.config.get("smtp_pass")
        smtp_to = self.config.get("smtp_to")
        if not all([smtp_host, smtp_user, smtp_pass, smtp_to]):
            return {"status": "unconfigured", "error": "Missing SMTP host, user, pass, or to recipient."}
        return {"status": "healthy"}
