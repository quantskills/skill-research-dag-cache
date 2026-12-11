"""UTC and ISO date helpers shared by the tools."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Iterable


def parse_date(value: object) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if "T" in text:
            return parse_datetime(text).date()
        return date.fromisoformat(text)
    raise TypeError("date value must be an ISO date, date, or datetime")


def parse_datetime(value: object) -> datetime:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        result = datetime.fromisoformat(text)
    else:
        raise TypeError("datetime value must be an ISO timestamp or datetime")
    if result.tzinfo is None:
        return result.replace(tzinfo=timezone.utc)
    return result.astimezone(timezone.utc)


def iso_utc(value: datetime | None = None) -> str:
    current = value or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    return current.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def date_range(start: object, end: object) -> list[str]:
    first = parse_date(start)
    last = parse_date(end)
    if last < first:
        raise ValueError("end date must not be before start date")
    result: list[str] = []
    current = first
    while current <= last:
        result.append(current.isoformat())
        current += timedelta(days=1)
    return result


def normalize_dates(
    dates: Iterable[object] | None = None,
    *,
    start: object | None = None,
    end: object | None = None,
) -> list[str | None]:
    if dates is not None and (start is not None or end is not None):
        raise ValueError("provide dates or start/end, not both")
    if dates is not None:
        normalized = sorted({parse_date(value).isoformat() for value in dates})
        if not normalized:
            raise ValueError("dates must contain at least one date")
        return normalized
    if start is None and end is None:
        return [None]
    if start is None or end is None:
        raise ValueError("start and end must be provided together")
    return date_range(start, end)

