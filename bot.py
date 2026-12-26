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
LIVE_REFRESH_SECONDS = int(os.getenv("LIVE_REFRESH_SECONDS", "120"))
DEFAULT_EMISSION_INTERVAL_MIN = int(os.getenv("EMISSION_INTERVAL_MIN", "180"))
EMISSION_WINDOW_START_MIN = int(os.getenv("EMISSION_WINDOW_START_MIN", "120"))
EMISSION_WINDOW_END_MIN = int(os.getenv("EMISSION_WINDOW_END_MIN", "240"))

STATE_FILE = Path("state.json")
MSK = timezone(timedelta(hours=3))
SNOWSTORM_JITTER_THRESHOLD = timedelta(minutes=3)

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
            "history_starts": [],
            "sent_20m": False,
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
    next_start = parse_dt(
        data.get("nextStart")
        or data.get("estimatedNext")
        or data.get("nextEmission")
        or data.get("predictedStart")
    )
    return {
        "start": prev_start,
        "end": prev_end,
        "next_start": next_start,
    }


def parse_snowstorm_ru(payload: object) -> dict | None:
    if not isinstance(payload, dict):
        return None

    regions = payload.get("regions")
    region_data = regions.get("RU") if isinstance(regions, dict) else None
    source = region_data if isinstance(region_data, dict) else payload

    active_start = parse_dt(source.get("started_at"))
    last_start = parse_dt(source.get("last_started_at"))
    last_end = parse_dt(source.get("last_ended_at"))

    return {
        "active_start": active_start,
        "last_start": last_start,
        "last_end": last_end,
        "fresh": bool(source.get("fresh", payload.get("fresh", False))),
    }


def format_msk_hm(dt: datetime | None) -> str:
    if dt is None:
        return "—"
    return dt.astimezone(MSK).strftime("%H:%M")


def format_window_msk(start: datetime | None, end: datetime | None) -> str:
    if start is None and end is None:
        return "—"
    start_s = format_msk_hm(start)
    end_s = format_msk_hm(end)
    if start is not None and end is not None and end >= start:
        return f"{start_s}–{end_s} МСК"
    return f"{start_s} МСК"


def format_discord_ts(dt: datetime | None, style: str = "R") -> str:
    if dt is None:
        return "—"
    return f"<t:{int(dt.timestamp())}:{style}>"


def compute_emission_phase(
    now: datetime, start: datetime | None, end: datetime | None
) -> tuple[str, discord.Color]:
    if start is None:
        return "Безопасно", discord.Color.blurple()

    elapsed = now - start
    if elapsed < timedelta(minutes=0):
        return "Безопасно", discord.Color.blurple()

    if elapsed < timedelta(seconds=45):
        return "Начало", discord.Color.gold()
    if elapsed < timedelta(minutes=2):
        return "Опасно", discord.Color.orange()
    if elapsed < timedelta(minutes=4):
        return "Смертельно", discord.Color.red()

    if end is not None and now <= end + timedelta(minutes=15):
        return "Можно лутать", discord.Color.green()
    if elapsed < timedelta(minutes=20):
        return "Можно лутать", discord.Color.green
