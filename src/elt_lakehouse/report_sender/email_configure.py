import os
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from dotenv import load_dotenv

from elt_lakehouse.report_sender.report_render import format_html_report
from elt_lakehouse.spark.common.logger import get_logger

logger = get_logger(__name__)

load_dotenv()

SMTP_SERVER = "smtp.gmail.com"
SMTP_PORT = 587

EMAIL_ADDRESS = os.getenv("EMAIL_ADDRESS")
EMAIL_PASSWORD = os.getenv("EMAIL_PASSWORD")
RECIPIENT_EMAIL = os.getenv("RECIPIENT_EMAIL")


def email_configured() -> bool:
    return all([EMAIL_ADDRESS, EMAIL_PASSWORD, RECIPIENT_EMAIL])


def send_email(
    text_body: str, html_body: str, subject: str = "ELT Pipeline Report"
) -> bool:
    if not email_configured():
        logger.warning("Email reporting skipped: SMTP credentials are not configured.")
        return False
    try:
        msg = MIMEMultipart("alternative")
        msg["From"] = EMAIL_ADDRESS
        msg["To"] = RECIPIENT_EMAIL
        msg["Subject"] = subject
        msg["Reply-To"] = EMAIL_ADDRESS

        msg.attach(MIMEText(text_body, "plain", "utf-8"))
        msg.attach(MIMEText(html_body, "html", "utf-8"))

        with smtplib.SMTP(SMTP_SERVER, SMTP_PORT, timeout=20) as server:
            server.starttls()
            server.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
            server.sendmail(EMAIL_ADDRESS, RECIPIENT_EMAIL, msg.as_string())
        logger.info("Email sent successfully")
        return True

    except Exception:
        logger.exception("Failed to send email.")
        return False
