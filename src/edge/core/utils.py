"""
Core Data Parsing and Datetime Utilities
Optimized for safe casting, error handling, and timezone-aware operations.
"""

from datetime import date, datetime, timedelta, UTC
from typing import Any
from zoneinfo import ZoneInfo

# Global Default Timezone
IST = ZoneInfo("Asia/Kolkata")
APP_TZ = IST  # Application-wide default timezone for datetime operations


# =====================================================================
# 1. Primitive Data Type Parsing Utilities
# =====================================================================

def parse_float(value: Any, default: float = 0.0) -> float:
    """
    Safely converts a value to a float, returning a default value on failure.
    Prevents crashing on None types or unparsable string formats.
    """
    text = str(value if value is not None else "").strip()
    if not text:
        return default
    try:
        return float(text)
    except ValueError:
        return default


def parse_int(value: Any, default: int = 0) -> int:
    """
    Safely converts a value to an integer, returning a default value on failure.
    First casts to float to handle numeric string formats like "12.0".
    """
    text = str(value if value is not None else "").strip()
    if not text:
        return default
    try:
        return int(float(text))
    except ValueError:
        return default


# =====================================================================
# 2. Date and Time Parsing Utilities
# =====================================================================

def parse_iso_datetime(value: str, *, default_tz=APP_TZ) -> datetime:
    text = str(value).strip()
    if text.endswith("Z"):
        return datetime.fromisoformat(text[:-1] + "+00:00")
    return ensure_tz(datetime.fromisoformat(text.replace("T", " ")), default_tz)


def parse_date(value: Any, format_str: str, default: date | None = None) -> date | None:
    """
    Parses a string into a naive datetime.date object.
    Timezone information is ignored as date objects do not hold timezone data.
    """
    text = str(value if value is not None else "").strip()
    if not text:
        return default
    try:
        return datetime.strptime(text, format_str).date()
    except ValueError:
        return default


def parse_datetime(value: Any, format_str: str, default: datetime | None = None) -> datetime | None:
    """
    Parses a string into a NAIVE datetime object (no timezone attached).
    If the format string explicitly included a timezone offset, it is stripped.
    """
    text = str(value if value is not None else "").strip()
    if not text:
        return default
    try:
        dt = datetime.strptime(text, format_str)
        if dt.tzinfo is not None:
            return dt.replace(tzinfo=None)
        return dt
    except ValueError:
        return default


def parse_datetime_tzaware(
    value: Any, 
    format_str: str, 
    fallback_tz: ZoneInfo = IST, 
    default: datetime | None = None
) -> datetime | None:
    """
    Parses a string into a TIMEZONE-AWARE datetime object.
    
    1. If the string contains an offset (parsed via %z), it creates an aware object natively.
    2. If the string is naive (no offset), it explicitly attaches the `fallback_tz`.
    """
    text = str(value if value is not None else "").strip()
    if not text:
        return default
    try:
        dt = datetime.strptime(text, format_str)
        if dt.tzinfo is not None:
            return dt
        return dt.replace(tzinfo=fallback_tz)
    except ValueError:
        return default


# =====================================================================
# 3. Dynamic Datetime Operations
# =====================================================================

def now(tz: ZoneInfo = APP_TZ) -> datetime:
    """Returns the current absolute datetime in the specified timezone."""
    return datetime.now(tz)


def today(tz: ZoneInfo = APP_TZ) -> date:
    """Returns the current calendar date in the specified timezone."""
    return datetime.now(tz).date()

def is_tz_aware(value: datetime) -> bool:
    return value.tzinfo is not None

def tz_aware(value: datetime, tz=APP_TZ) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=tz)
    return value

def ensure_tz(value: datetime, tz=APP_TZ) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=tz)
    return value.astimezone(tz)

def get_next_aligned_time(target_second: int, tz: ZoneInfo = APP_TZ) -> datetime:
    """
    Calculates the next upcoming datetime that lands exactly on target_second.
    Example: target_second=0 (0th sec) or target_second=10 (10th sec).
    """
    if not (0 <= target_second < 60):
        raise ValueError("target_second must be between 0 and 59 inclusive.")
        
    now_dt = datetime.now(tz)
    target = now_dt.replace(second=target_second, microsecond=0)
    
    if target <= now_dt:
        target += timedelta(minutes=1)
        
    return target
