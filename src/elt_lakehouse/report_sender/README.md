# Pipeline email reports

This package parses the latest pipeline activity from
`logs/application.log`, renders a plain-text and HTML summary, and optionally
sends it through Gmail SMTP.

## Report flow

| Module | Responsibility |
| --- | --- |
| `log_parsing.py` | Extract run status, layer outcomes, durations, datasets, and errors from the application log |
| `report_render.py` | Render normalized report data as plain text and HTML |
| `email_configure.py` | Configure Gmail SMTP delivery using environment variables |
| `email_sender.py` | Build and send the report after a pipeline action |

## Enable email

Add `--send-report` to any action, for example:

```bash
uv run elt --all --send-report
```

Set `EMAIL_ADDRESS`, `EMAIL_PASSWORD`, and `RECIPIENT_EMAIL` in the environment
or a local `.env` file. `EMAIL_PASSWORD` should be a Gmail app password. Email
delivery uses SMTP with STARTTLS; if credentials are missing, the report is
skipped with a warning. Never commit credentials or `.env` files.

`--send-report` can be combined with any action. Use `--run-id <id>` to attach
an external run identifier to report and tracking output.

The report parser still reads log messages; migration to the structured
tracking-event file is planned.
