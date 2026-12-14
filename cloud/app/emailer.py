"""SMTP 邮件发送（同步库，用线程池调用避免阻塞事件循环）"""

import asyncio
import smtplib
from email.header import Header
from email.mime.text import MIMEText

from .config import settings


def _send_sync(to: str, subject: str, body: str) -> None:
    sender = settings.SMTP_FROM or settings.SMTP_USER
    msg = MIMEText(body, "plain", "utf-8")
    msg["From"] = sender
    msg["To"] = to
    msg["Subject"] = Header(subject, "utf-8")
    with smtplib.SMTP_SSL(settings.SMTP_HOST, settings.SMTP_PORT, timeout=15) as smtp:
        smtp.login(settings.SMTP_USER, settings.SMTP_PASSWORD)
        smtp.sendmail(sender, [to], msg.as_string())


async def send_mail(to: str, subject: str, body: str) -> None:
    await asyncio.to_thread(_send_sync, to, subject, body)
