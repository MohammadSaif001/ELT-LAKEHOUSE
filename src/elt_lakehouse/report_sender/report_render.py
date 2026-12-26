import html
from numbers import Real
from textwrap import fill
from typing import TypeGuard

REPORT_WIDTH = 72
DEFAULT_LAYERS = ("bronze", "silver", "gold")
STAGE_ORDER = ("pool", "dataset", "bronze", "silver", "gold", "serve_gold", "publish")


def _is_number(value: object) -> TypeGuard[float]:
    return isinstance(value, Real) and not isinstance(value, bool)


def _display(value, fallback: str = "N/A") -> str:
    if value is None or value == "":
        return fallback
    return str(value)


def _format_duration(seconds: float | None, fallback: str = "-") -> str:
    if seconds is None or not _is_number(seconds) or seconds < 0:
        return fallback
    if seconds < 60:
        return f"{seconds:.2f}s"
    total = round(seconds)
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours}h {minutes:02d}m {secs:02d}s"
    return f"{minutes}m {secs:02d}s"


def _format_compact(count: int) -> str:
    if count >= 1_000_000:
        return f"{count / 1_000_000:.2f}M"
    if count >= 10_000:
        return f"{count / 1_000:.1f}K"
    return f"{count:,}"


def _parse_report(report: dict) -> dict:
    """Normalize raw pipeline report data for both text and HTML renderers."""
    if not isinstance(report, dict):
        raise TypeError("report must be a dictionary")

    raw_datasets = report.get("datasets")
    if not isinstance(raw_datasets, dict):
        raw_datasets = {}

    raw_layers = report.get("layers")
    if not isinstance(raw_layers, dict):
        raw_layers = {}

    raw_errors = report.get("errors")
    if not isinstance(raw_errors, (list, tuple)):
        raw_errors = []

    status = _display(report.get("status"), "UNKNOWN").upper()
    duration = report.get("duration")
    valid_duration = float(duration) if _is_number(duration) and duration >= 0 else None

    # Normalize datasets (supports both int counts and dicts with records/failed/skipped)
    datasets = []
    total_records = 0
    total_failed = 0
    total_skipped = 0

    for name, val in raw_datasets.items():
        if _is_number(val) and val >= 0:
            rec, fail, skip = int(val), 0, 0
        elif isinstance(val, dict):
            rec = val.get("records", 0)
            fail = val.get("failed", 0)
            skip = val.get("skipped", 0)
            rec = int(rec) if _is_number(rec) and rec >= 0 else 0
            fail = int(fail) if _is_number(fail) and fail >= 0 else 0
            skip = int(skip) if _is_number(skip) and skip >= 0 else 0
        else:
            rec, fail, skip = 0, 0, 0

        total_records += rec
        total_failed += fail
        total_skipped += skip
        datasets.append(
            {
                "name": str(name).replace("_", " ").title(),
                "records": rec,
                "failed": fail,
                "skipped": skip,
            }
        )

    # Order stages chronologically; always include Bronze/Silver/Gold
    ordered_known = [
        stage for stage in STAGE_ORDER if stage in DEFAULT_LAYERS or stage in raw_layers
    ]
    extra_stages = [str(name) for name in raw_layers if str(name) not in STAGE_ORDER]
    layer_names = ordered_known + extra_stages

    layers = []
    layer_failures = False
    for name in layer_names:
        layer = raw_layers.get(name)
        if not isinstance(layer, dict):
            layer = {}
        layer_status = str(layer.get("status") or "NOT EXECUTED").upper()
        layer_dur = layer.get("duration")
        valid_layer_dur = (
            float(layer_dur) if _is_number(layer_dur) and layer_dur >= 0 else None
        )
        if layer_status in ("FAILED", "ERROR", "CRITICAL"):
            layer_failures = True

        share = None
        if valid_duration and valid_duration > 0 and valid_layer_dur is not None:
            share = min(round((valid_layer_dur / valid_duration) * 100), 100)

        layers.append(
            {
                "name": name.replace("_", " ").title(),
                "status": layer_status,
                "duration": _format_duration(valid_layer_dur),
                "share": f"{share}%" if share is not None else "-",
            }
        )

    # Normalize errors and warnings
    issues = []
    error_count = 0
    warning_count = 0
    for err in raw_errors:
        if isinstance(err, dict):
            level = str(err.get("level", "ERROR")).upper()
            timestamp = _display(err.get("timestamp"), "-")
            message = _display(err.get("message"), "Unknown error")
        else:
            level = "ERROR"
            timestamp = "-"
            message = _display(err, "Unknown error")

        if level in ("ERROR", "CRITICAL", "FATAL"):
            error_count += 1
        elif level == "WARNING":
            warning_count += 1
        issues.append({"level": level, "timestamp": timestamp, "message": message})

    failed = status in ("FAILED", "ERROR", "CRITICAL")
    successful = status in ("SUCCESS", "COMPLETED")

    if failed or layer_failures or error_count:
        health = "FAILED"
    elif successful and not warning_count and not total_failed:
        health = "SUCCESS"
    else:
        health = "WARNING"

    if valid_duration and valid_duration > 0 and total_records > 0:
        rate_val = total_records / valid_duration
        rate_str = f"{rate_val:,.0f}" if rate_val >= 1000 else f"{rate_val:,.1f}"
        throughput = f"{rate_str} rec/s"
    else:
        rate_str = "-"
        throughput = "-"

    total_seen = total_records + total_failed
    failure_rate = (total_failed / total_seen * 100) if total_seen > 0 else 0.0
    batch_id = report.get("batch_id")

    return {
        "pipeline_name": _display(report.get("pipeline_name"), "ELT Pipeline"),
        "execution_id": _display(report.get("execution_id")),
        "batch_id": str(batch_id) if batch_id else None,
        "environment": _display(report.get("environment")),
        "start_time": _display(report.get("start_time")),
        "end_time": _display(report.get("end_time")),
        "duration": _format_duration(valid_duration, fallback="N/A"),
        "duration_exact": (
            f"{valid_duration:.2f}s" if valid_duration is not None else "N/A"
        ),
        "throughput": throughput,
        "throughput_rate": rate_str,
        "status": status,
        "health": health,
        "layers": layers,
        "datasets": datasets,
        "total_records": total_records,
        "total_failed": total_failed,
        "total_skipped": total_skipped,
        "failure_rate": failure_rate,
        "issues": issues,
        "error_count": error_count,
        "warning_count": warning_count,
    }


def format_report(report: dict) -> str:
    """Generate a minimal, production-style plain-text ELT run report."""
    d = _parse_report(report)
    show_skipped = d["total_skipped"] > 0

    lines = [
        f"[{d['health']}] {d['pipeline_name']} ({d['environment']})",
        "=" * REPORT_WIDTH,
        f"Run ID       : {d['execution_id']}",
    ]
    if d["batch_id"]:
        lines.append(f"Batch ID     : {d['batch_id']}")

    records_summary = (
        f"{d['total_records']:,} processed | "
        f"{d['total_failed']:,} failed ({d['failure_rate']:.2f}%)"
    )
    if show_skipped:
        records_summary += f" | {d['total_skipped']:,} skipped"

    lines.extend(
        [
            f"Started      : {d['start_time']}",
            f"Completed    : {d['end_time']}",
            f"Duration     : {d['duration']}"
            + (f" ({d['throughput']})" if d["throughput"] != "-" else ""),
            f"Records      : {records_summary}",
            f"Issues       : {d['error_count']} errors, {d['warning_count']} warnings",
            "",
            "STAGES",
            "-" * REPORT_WIDTH,
            f"{'Stage':<16} {'Status':<16} {'Duration':>12} {'Share':>8}",
        ]
    )

    for layer in d["layers"]:
        lines.append(
            f"{layer['name']:<16} {layer['status']:<16} "
            f"{layer['duration']:>12} {layer['share']:>8}"
        )

    lines.extend(["", "DATASETS", "-" * REPORT_WIDTH])
    if d["datasets"]:
        if show_skipped:
            lines.append(
                f"{'Dataset':<32} {'Processed':>12} {'Failed':>10} {'Skipped':>10}"
            )
            for ds in d["datasets"]:
                lines.append(
                    f"{ds['name']:<32.32} {ds['records']:>12,} "
                    f"{ds['failed']:>10,} {ds['skipped']:>10,}"
                )
            if len(d["datasets"]) > 1:
                lines.append("-" * REPORT_WIDTH)
                lines.append(
                    f"{'Total':<32} {d['total_records']:>12,} "
                    f"{d['total_failed']:>10,} {d['total_skipped']:>10,}"
                )
        else:
            lines.append(f"{'Dataset':<36} {'Processed':>14} {'Failed':>12}")
            for ds in d["datasets"]:
                lines.append(
                    f"{ds['name']:<36.36} {ds['records']:>14,} {ds['failed']:>12,}"
                )
            if len(d["datasets"]) > 1:
                lines.append("-" * REPORT_WIDTH)
                lines.append(
                    f"{'Total':<36} {d['total_records']:>14,} {d['total_failed']:>12,}"
                )
    else:
        lines.append("No dataset metrics recorded.")

    if d["issues"]:
        lines.extend(["", "ISSUES", "-" * REPORT_WIDTH])
        for issue in d["issues"]:
            lines.append(f"[{issue['level']}] {issue['timestamp']}")
            lines.extend(
                f"  {line}"
                for line in fill(issue["message"], width=REPORT_WIDTH - 2).splitlines()
            )

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# HTML email renderer
# Email clients support limited CSS, so layout uses tables and inline styles.
# ---------------------------------------------------------------------------

# status -> (text colour, light background, border)
_GREEN = ("#166534", "#dcfce7", "#86efac")
_AMBER = ("#92400e", "#fef3c7", "#fcd34d")
_BLUE = ("#1e40af", "#dbeafe", "#93c5fd")
_RED = ("#991b1b", "#fee2e2", "#fca5a5")
_GREY = ("#475569", "#f1f5f9", "#cbd5e1")

_STATUS_STYLES = {
    "SUCCESS": _GREEN,
    "COMPLETED": _GREEN,
    "WARNING": _AMBER,
    "RUNNING": _BLUE,
    "FAILED": _RED,
    "ERROR": _RED,
    "CRITICAL": _RED,
    "FATAL": _RED,
}

# health -> (accent colour, headline)
_HEALTH_BANNERS = {
    "SUCCESS": ("#15803d", "Pipeline run succeeded"),
    "WARNING": ("#b45309", "Pipeline run needs attention"),
    "FAILED": ("#b91c1c", "Pipeline run failed"),
}

_SANS = "-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif"
_MONO = "ui-monospace,SFMono-Regular,Menlo,Consolas,monospace"
_TABLE = 'role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0"'


def _badge(status: str) -> str:
    fg, bg, border = _STATUS_STYLES.get(status, _GREY)
    return (
        f'<span style="display:inline-block;padding:3px 9px;font-size:11px;'
        f"font-weight:700;letter-spacing:0.4px;white-space:nowrap;color:{fg};"
        f'background:{bg};border:1px solid {border};border-radius:4px;">'
        f"{html.escape(status)}</span>"
    )


def _section_title(title: str) -> str:
    return (
        f'<div style="margin:26px 0 10px;font-size:11px;font-weight:700;'
        f'text-transform:uppercase;letter-spacing:0.8px;color:#475569;">{title}</div>'
    )


def _kpi_card(label: str, value: str, caption: str, color: str = "#0f172a") -> str:
    """One metric card with a fixed three-line structure."""
    return f"""<td class="kpi" width="25%" valign="top" style="width:25%;padding:4px;">
        <div style="padding:12px;background:#ffffff;border:1px solid #e2e8f0;border-radius:6px;">
            <div style="font-size:10px;line-height:14px;font-weight:600;color:#64748b;text-transform:uppercase;letter-spacing:0.6px;white-space:nowrap;">{label}</div>
            <div style="margin-top:6px;font-size:16px;line-height:22px;font-weight:700;font-variant-numeric:tabular-nums;color:{color};white-space:nowrap;">{value}</div>
            <div style="margin-top:4px;font-size:11px;line-height:15px;color:#64748b;white-space:nowrap;">{caption}</div>
        </div>
    </td>"""


def _layers_table(layers: list) -> str:
    rows = "".join(
        f"""<tr>
            <td style="padding:10px 14px;border-top:{"0" if index == 0 else "1px solid #e2e8f0"};border-left:4px solid {_STATUS_STYLES.get(layer["status"], _GREY)[2]};font-weight:600;">{html.escape(layer["name"])}</td>
            <td style="padding:10px 8px;border-top:{"0" if index == 0 else "1px solid #e2e8f0"};">{_badge(layer["status"])}</td>
            <td style="padding:10px 8px;border-top:{"0" if index == 0 else "1px solid #e2e8f0"};text-align:right;font-family:{_MONO};color:#0f172a;white-space:nowrap;">{html.escape(layer["duration"])}</td>
            <td style="padding:10px 14px 10px 4px;border-top:{"0" if index == 0 else "1px solid #e2e8f0"};text-align:right;font-family:{_MONO};font-size:11px;color:#64748b;width:44px;white-space:nowrap;">{html.escape(layer["share"])}</td>
        </tr>"""
        for index, layer in enumerate(layers)
    )
    return (
        f'<table {_TABLE} style="font-size:13px;border:1px solid #e2e8f0;'
        f'border-radius:6px;border-collapse:separate;overflow:hidden;">{rows}</table>'
    )


def _datasets_table(d: dict) -> str:
    if not d["datasets"]:
        return '<p style="margin:0;font-size:13px;color:#64748b;">No dataset metrics recorded.</p>'

    show_skipped = d["total_skipped"] > 0
    headers = ["Dataset", "Processed", "Failed"] + (["Skipped"] if show_skipped else [])
    head = "".join(
        f'<th style="padding:9px 10px;text-align:{"left" if i == 0 else "right"};'
        f"font-size:11px;font-weight:700;text-transform:uppercase;"
        f'letter-spacing:0.5px;color:#475569;background:#f1f5f9;">{title}</th>'
        for i, title in enumerate(headers)
    )

    def row(name, records, failed, skipped, background, weight="400"):
        cell = f"padding:9px 10px;border-top:1px solid #e2e8f0;font-weight:{weight};"
        number = (
            f"{cell}text-align:right;font-family:{_MONO};"
            "font-variant-numeric:tabular-nums;"
        )
        failed_style = (
            "color:#991b1b;background:#fee2e2;font-weight:700;"
            if failed
            else "color:#64748b;"
        )
        skipped_cell = (
            f'<td style="{number}color:#64748b;">{skipped:,}</td>'
            if show_skipped
            else ""
        )
        return (
            f'<tr style="background:{background};">'
            f'<td style="{cell}">{html.escape(name)}</td>'
            f'<td style="{number}">{records:,}</td>'
            f'<td style="{number}{failed_style}">{failed:,}</td>'
            f"{skipped_cell}</tr>"
        )

    rows = "".join(
        row(
            ds["name"],
            ds["records"],
            ds["failed"],
            ds["skipped"],
            "#f8fafc" if index % 2 else "#ffffff",
        )
        for index, ds in enumerate(d["datasets"])
    )
    if len(d["datasets"]) > 1:
        rows += row(
            "Total",
            d["total_records"],
            d["total_failed"],
            d["total_skipped"],
            "#f1f5f9",
            "700",
        )

    return (
        f'<table width="100%" cellpadding="0" cellspacing="0" border="0" '
        f'style="font-size:13px;border:1px solid #e2e8f0;border-collapse:collapse;">'
        f"<thead><tr>{head}</tr></thead><tbody>{rows}</tbody></table>"
    )


def _issues_section(d: dict) -> str:
    if not d["issues"]:
        return ""

    cards = []
    for issue in d["issues"]:
        _, _, border = _STATUS_STYLES.get(issue["level"], _GREY)
        cards.append(
            f"""<div style="margin-bottom:10px;padding:12px 14px;background:#f8fafc;border:1px solid #e2e8f0;border-left:4px solid {border};border-radius:6px;">
                <div style="margin-bottom:8px;">{_badge(issue["level"])} <span style="margin-left:6px;font-size:11px;color:#64748b;font-family:{_MONO};">{html.escape(issue["timestamp"])}</span></div>
                <div style="font-size:12px;line-height:1.6;color:#1e293b;font-family:{_MONO};white-space:pre-wrap;word-break:break-all;overflow-wrap:anywhere;">{html.escape(issue["message"])}</div>
            </div>"""
        )

    title = _section_title(
        f"Issues ({d['error_count']} errors, {d['warning_count']} warnings)"
    )
    return title + "".join(cards)


def format_html_report(report: dict) -> str:
    """Generate an HTML email report directly from the report dict."""
    d = _parse_report(report)
    esc = html.escape
    color, headline = _HEALTH_BANNERS[d["health"]]

    meta_items = [("Environment", d["environment"]), ("Run ID", d["execution_id"])]
    if d["batch_id"]:
        meta_items.append(("Batch ID", d["batch_id"]))
    meta_items += [("Started", d["start_time"]), ("Completed", d["end_time"])]
    meta_rows = "".join(
        f'<tr><td style="padding:3px 16px 3px 0;color:#64748b;white-space:nowrap;">{label}</td>'
        f'<td width="100%" style="padding:3px 0;font-family:{_MONO};color:#0f172a;word-break:break-all;">{esc(value)}</td></tr>'
        for label, value in meta_items
    )

    processed_display = _format_compact(d["total_records"])
    processed_caption = (
        f"{d['total_records']:,} rows"
        if d["total_records"] >= 10_000
        else "Total records"
    )
    failed_caption = (
        f"{d['failure_rate']:.2f}% failure rate"
        if d["total_failed"]
        else "No failed rows"
    )

    cards = "".join(
        [
            _kpi_card("Duration", esc(d["duration"]), esc(d["duration_exact"])),
            _kpi_card("Throughput", esc(d["throughput_rate"]), "Records per second"),
            _kpi_card("Processed", processed_display, processed_caption),
            _kpi_card(
                "Failed",
                _format_compact(d["total_failed"]),
                failed_caption,
                "#b91c1c" if d["total_failed"] else "#0f172a",
            ),
        ]
    )

    preheader = esc(
        f"{d['health']}: {d['total_records']:,} records in {d['duration']} "
        f"({d['total_failed']:,} failed, {d['error_count']} errors)"
    )
    preheader_pad = "&zwnj;&nbsp;" * 35

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{esc(d["pipeline_name"])} - {d["health"]}</title>
    <style>
        @media only screen and (max-width:520px) {{
            .kpi {{ display:inline-block !important; width:50% !important; box-sizing:border-box; }}
            .pad {{ padding-left:16px !important; padding-right:16px !important; }}
        }}
    </style>
</head>
<body style="margin:0;padding:0;background:#eef2f7;font-family:{_SANS};color:#0f172a;">
    <div style="display:none;max-height:0;overflow:hidden;opacity:0;">{preheader}{preheader_pad}</div>
    <table {_TABLE} bgcolor="#eef2f7">
        <tr>
            <td align="center" style="padding:24px 10px;">
                <table {_TABLE} bgcolor="#ffffff" style="max-width:640px;background:#ffffff;border:1px solid #e2e8f0;border-radius:8px;border-collapse:separate;overflow:hidden;text-align:left;">

                    <!-- Header -->
                    <tr>
                        <td class="pad" bgcolor="#0f172a" style="background:#0f172a;padding:22px 28px;border-bottom:4px solid {color};">
                            <table {_TABLE}>
                                <tr>
                                    <td valign="middle">
                                        <div style="font-size:18px;font-weight:700;color:#ffffff;">{esc(d["pipeline_name"])}</div>
                                        <div style="margin-top:4px;font-size:13px;color:#cbd5e1;">{headline} &middot; {esc(d["environment"])}</div>
                                    </td>
                                    <td align="right" valign="middle" style="padding-left:12px;">{_badge(d["health"])}</td>
                                </tr>
                            </table>
                        </td>
                    </tr>

                    <tr>
                        <td class="pad" style="padding:20px 28px 26px;">
                            <!-- KPI cards -->
                            <table {_TABLE} style="table-layout:fixed;"><tr>{cards}</tr></table>

                            {_section_title("Run details")}
                            <table {_TABLE} style="font-size:12px;line-height:1.5;">{meta_rows}</table>

                            {_section_title("Stages")}
                            {_layers_table(d["layers"])}

                            {_section_title("Datasets")}
                            {_datasets_table(d)}

                            {_issues_section(d)}
                        </td>
                    </tr>

                    <!-- Footer -->
                    <tr>
                        <td class="pad" bgcolor="#f8fafc" style="background:#f8fafc;border-top:1px solid #e2e8f0;padding:14px 28px;font-size:11px;color:#64748b;">
                            Automated notification &middot; {esc(d["pipeline_name"])}
                        </td>
                    </tr>
                </table>
            </td>
        </tr>
    </table>
</body>
</html>"""
