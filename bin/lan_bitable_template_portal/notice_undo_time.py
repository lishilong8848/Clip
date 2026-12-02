"""Operation and expiry timestamps of persisted notice undo checkpoints."""
from datetime import datetime, timedelta, timezone
import math


BEIJING = timezone(timedelta(hours=8))
DEFAULT_UNDO_LIFETIME = 7 * 24 * 3600


def undo_epoch(value):
    """Return Unix seconds. Unzoned legacy operation times were Beijing wall time."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return 0.0
    try:
        seconds = float(value)
    except ValueError:
        try:
            text = value.strip()
            if 'T' not in text and ' ' not in text:
                return 0.0
            stamp = datetime.fromisoformat(text.replace('Z', '+00:00'))
            return max(0.0, (stamp if stamp.tzinfo else stamp.replace(tzinfo=BEIJING)).timestamp())
        except (ValueError, OSError, OverflowError):
            return 0.0
    except OverflowError:
        return 0.0
    if not math.isfinite(seconds) or seconds <= 0:
        return 0.0
    if seconds >= 1e11:
        seconds /= 1000
    # Reject unsupported timestamps rather than treating them as far-future expiry.
    try:
        datetime.fromtimestamp(int(seconds), BEIJING)
        return seconds
    except (ValueError, OSError, OverflowError):
        return 0.0


def undo_time_text(value):
    seconds = undo_epoch(value)
    return datetime.fromtimestamp(int(seconds), BEIJING).strftime('%Y-%m-%d %H:%M:%S') if seconds else ''
