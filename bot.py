import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import aiohttp
import discord


def clean_url(env_name: str) -> str:
    raw = os.getenv(env_name, "").strip()
    if "](http" in raw:
        raw = raw.split("](http", 1)[0]
    return raw.strip().strip('"').strip("'")


TOKEN = os.getenv("DISCORD_TOKEN", "").strip()
CHANNEL_ID = int(os.getenv("CHANNEL_ID", "0"))
SOURCE_URL = clean_url("SOURCE_URL")
SNOWSTORM_URL = clean_url("SNOWSTORM_URL")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "15"))
LIVE_REFRESH_SECONDS = int(os.getenv("LIVE_REFRESH_SECONDS", "60"))
DEFAULT_EMISSION_INTERVAL_MIN = int(os.getenv("EMISSION_INTERVAL_MIN", "180"))
EMISSION_WINDOW_START_MIN = int(os.getenv("EMISSION_WINDOW_START_MIN", "120"))
EMISSION_WINDOW_END_MIN = int(os.getenv("EMISSION_WINDOW_END_MIN", "240"))
LOOT_WINDOW_MIN = int(os.getenv("LOOT_WINDOW_MIN", "30"))
LOOT_REMINDER_MIN = int(os.getenv("LOOT_REMINDER_MIN", "20"))
PIN_MODE = os.getenv("PIN_MODE", "keep_bottom").strip().lower()
KEEP_PINNED = os.getenv("KEEP_PINNED", "1").strip() not in {"0", "false", "no"}

STATE_FILE = Path("state.json")
MSK = timezone(timedelta(hours=3))
SNOWSTORM_JITTER_THRESHOLD = timedelta(minutes=3)
NO_MENTIONS = discord.AllowedMentions.none()

intents = discord.Intents.default()
client = discord.Client(intents=intents)


def load_state() -> dict:
    if STATE_FILE.exists():
        raw = json.loads(STATE_FILE.read_text(encoding="utf-8"))
    else:
        raw = {}

    raw.setdefault(
        "emission",
        {
            "initialized": False,
            "last_start": None,
            "last_end": None,
            "next_start": None,
            "loot_since": None,
            "history_starts": [],
            "sent_20m": False,
            "sent_loot": False,
            "sent_loot_20m": False,
            "sent_end": False,
        },
    )
    raw.setdefault(
        "snowstorm",
        {
            "initialized": False,
            "last_start": None,
            "last_end": None,
            "sent_20m": False,
            "sent_end": False,
        },
    )
    raw.setdefault(
        "live_status",
        {
            "message_id": None,
            "last_signature": None,
            "last_edit_ts": 0.0,
            "needs_reanchor": False,
            "pin_denied": False,
        },
    )
    return raw


def save_state(state: dict) -> None:
    STATE_FILE.write_text(
        json.dumps(state, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def parse_dt(value: object) -> datetime | None:
    if value is None or value is False:
        return None
    if isinstance(value, (int, float)):
        ts = value / 1000.0 if value > 1e12 else float(value)
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(
        timezone.utc
    )


def parse_emission(payload: object) -> dict | None:
    if not isinstance(payload, dict) or payload.get("success") is not True:
        return None
    data = payload.get("data")
    if not isinstance(data, dict):
        return None

    prev_start = parse_dt(data.get("previousStart"))
    prev_end = parse_dt(data.get("previousEnd"))
    active_start = parse_dt(
        data.get("currentStart")
        or data.get("activeStart")
        or data.get("startedAt")
        or data.get("start")
    )
    next_start = parse_dt(
        data.get("nextStart")
        or data.get("estimatedNext")
        or data.get("nextEmission")
        or data.get("predictedStart")
    )

    is_active = bool(
        data.get("isActive")
        or data.get("active")
        or data.get("inProgress")
        or (active_start is not None)
    )
    api_phase = data.get("phase") or data.get("status") or data.get("stage")

    effective_start = active_start or prev_start
    return {
        "start": effective_start,
        "prev_start": prev_start,
        "end": prev_end,
        "next_start": next_start,
        "is_active": is_active,
        "api_phase": str(api_phase).strip() if api_phase else None,
    }


def parse_snowstorm_ru(payload: object) -> dict | None:
    if not isinstance(payload, dict):
        return None

    regions = payload
