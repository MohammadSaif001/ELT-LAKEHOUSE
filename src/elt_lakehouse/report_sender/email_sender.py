from elt_lakehouse.spark.common.logger import get_logger

logger = get_logger(__name__)


def send_pipeline_report() -> None:
    """Build and send the latest pipeline report."""
    try:
        from elt_lakehouse.report_sender.email_configure import send_email
        from elt_lakehouse.report_sender.log_parsing import generate_report
        from elt_lakehouse.report_sender.report_render import (
            format_html_report,
            format_report,
        )

        report = generate_report()
        status = str(report.get("status") or "UNKNOWN").upper()

        send_email(
            text_body=format_report(report),
            html_body=format_html_report(report),
            subject=f"ELT Pipeline Report - {status}",
        )
    except Exception:
        logger.exception("Failed to generate or send the pipeline report.")
