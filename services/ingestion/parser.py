"""
Parse raw SSE JSON frames into flat (time, channel, value, source) rows.

Channel paths use dot notation; nested objects are walked at each segment.
Frames missing a channel are silently skipped — partial frames are valid.
"""
import json
import logging
from datetime import datetime, timezone

log = logging.getLogger(__name__)

# Float channels — one row per channel per frame
_FLOAT_CHANNELS: list[str] = [
    "eulerDeg.roll",
    "eulerDeg.pitch",
    "eulerDeg.yaw",
    "rollRate",
    "pitchRate",
    "yawRate",
    "positionKm.x",
    "positionKm.y",
    "positionKm.z",
    "sawAngles.saw1",
    "sawAngles.saw2",
    "sawAngles.saw3",
    "sawAngles.saw4",
    # Phase 2
    "sawGimbals.saw1.ig",
    "sawGimbals.saw1.og",
    "sawGimbals.saw2.ig",
    "sawGimbals.saw2.og",
    "sawGimbals.saw3.ig",
    "sawGimbals.saw3.og",
    "sawGimbals.saw4.ig",
    "sawGimbals.saw4.og",
]

# Boolean channels — stored as 1.0 / 0.0
_BOOL_CHANNELS: list[str] = [
    "rcsThrusters.thrusters.SR1R",
    "rcsThrusters.thrusters.SR2R",
    "rcsThrusters.thrusters.SA3A",
    "rcsThrusters.thrusters.SA4A",
    "rcsThrusters.thrusters.SR1L",
    "rcsThrusters.thrusters.SR2L",
    "rcsThrusters.thrusters.SB5A",
    "rcsThrusters.thrusters.SB6A",
    "rcsThrusters.thrusters.SR4R",
    "rcsThrusters.thrusters.SR3R",
    "rcsThrusters.thrusters.SC2A",
    "rcsThrusters.thrusters.SC1A",
    "rcsThrusters.thrusters.SC2F",
    "rcsThrusters.thrusters.SC1F",
]

# Pre-split all paths once at import time
_FLOAT_CHANNEL_PATHS: list[tuple[str, list[str]]] = [
    (ch, ch.split(".")) for ch in _FLOAT_CHANNELS
]
_BOOL_CHANNEL_PATHS: list[tuple[str, list[str]]] = [
    (ch, ch.split(".")) for ch in _BOOL_CHANNELS
]


def _resolve(frame: dict, parts: list[str]) -> float | None:
    """Walk nested dicts via path segments; return None if any key is absent."""
    node: object = frame
    for part in parts:
        if not isinstance(node, dict):
            return None
        node = node.get(part)
        if node is None:
            return None
    try:
        return float(node)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def _resolve_bool(frame: dict, parts: list[str]) -> float | None:
    """
    Walk nested dicts via path segments and coerce the leaf to 1.0 / 0.0.

    Accepts: Python bool, int (0/1), or string literals "true"/"false".
    Returns None if the key is absent or the value is not a recognisable boolean.
    Kept separate from _resolve so the coercion intent is explicit and auditable.
    """
    node: object = frame
    for part in parts:
        if not isinstance(node, dict):
            return None
        node = node.get(part)
        if node is None:
            return None
    if isinstance(node, bool):
        return 1.0 if node else 0.0
    if isinstance(node, int) and node in (0, 1):
        return float(node)
    if isinstance(node, str):
        low = node.lower()
        if low == "true":
            return 1.0
        if low == "false":
            return 0.0
    return None


def _parse_timestamp(frame: dict, field: str) -> datetime:
    raw = frame.get(field)
    if raw is None:
        return datetime.now(timezone.utc)
    if isinstance(raw, (int, float)):
        return datetime.fromtimestamp(raw, tz=timezone.utc)
    try:
        return datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        log.warning("Unparseable timestamp %r; using server time", raw)
        return datetime.now(timezone.utc)


def parse_frame(
    raw: str,
    default_source: str,
    timestamp_field: str,
) -> list[tuple[datetime, str, float, str]]:
    """
    Return one (time, channel, value, source) tuple per present channel.
    Returns [] on JSON parse failure or if no known channels appear in the frame.
    """
    try:
        frame: dict = json.loads(raw)
    except json.JSONDecodeError:
        log.warning("Malformed JSON frame (len=%d); skipping", len(raw))
        return []

    time = _parse_timestamp(frame, timestamp_field)
    source = str(frame.get("source", default_source))

    rows: list[tuple[datetime, str, float, str]] = []

    for channel, parts in _FLOAT_CHANNEL_PATHS:
        value = _resolve(frame, parts)
        if value is not None:
            rows.append((time, channel, value, source))

    for channel, parts in _BOOL_CHANNEL_PATHS:
        value = _resolve_bool(frame, parts)
        if value is not None:
            rows.append((time, channel, value, source))

    if not rows:
        log.warning("Frame yielded no known channels: %s", raw[:200])

    return rows
