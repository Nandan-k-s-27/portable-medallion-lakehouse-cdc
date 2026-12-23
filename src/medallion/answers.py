"""The five business answers as CSV, so that platforms can be compared byte for byte."""

import csv
import io
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from .platforms import Platform

QUESTIONS = {
    "q1_revenue_by_month_city": "order_month, city",
    "q2_repeat_purchase_rate": "first_order_month",
    "q3_top_products": "position",
    "q4_segment_change_spend": "old_segment, new_segment",
    "q5_monthly_revenue": "order_month",
}


def _text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    return str(value)


def answers(platform: Platform) -> dict[str, str]:
    result = {}
    for view, order in QUESTIONS.items():
        names, rows = platform.columns(f"SELECT * FROM gold.{view} ORDER BY {order}")
        buffer = io.StringIO()
        writer = csv.writer(buffer, lineterminator="\n")
        writer.writerow(names)
        writer.writerows([_text(v) for v in row] for row in rows)
        result[view] = buffer.getvalue()
    return result


def write(platform: Platform, folder: Path) -> list[Path]:
    folder.mkdir(parents=True, exist_ok=True)
    paths = []
    for view, text in answers(platform).items():
        paths.append(folder / f"{view}.csv")
        paths[-1].write_text(text, encoding="utf-8", newline="\n")
    return paths


def compare(left: Path, right: Path) -> list[str]:
    """Names of the answers that differ between two folders."""
    differ = []
    for view in QUESTIONS:
        a, b = left / f"{view}.csv", right / f"{view}.csv"
        if not a.exists() or not b.exists() or a.read_bytes() != b.read_bytes():
            differ.append(view)
    return differ
