import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import aiohttp
import discord

try:
    from dotenv import load_dotenv

    load_dotenv()
except Exception:
    pass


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
STORM_REMINDER_MIN = int(os.getenv("STORM_REMINDER_MIN", "20"))
PIN_MODE = os.getenv("PIN_MODE", "keep_bottom").strip().lower()
KEEP_PINNED = os.getenv("KEEP_PINNED", "1").strip() not in {"0", "false", "no"}

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
STATE_FILE = DATA_DIR / "state.json"
MSK = timezone(timedelta(hours=3))
SNOWSTORM_JITTER_THRESHOLD = timedelta(minutes=3)
NO_MENTIONS = discord.AllowedMentions.none()
STATE_LOCK = asyncio.Lock()

intents = discord.Intents.default()
client = discord.Client(intents=intents)


def default_state() -> dict:
    return {
        "emission": {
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
        "snowstorm": {
            "initialized": False,
            "last_start": None,
            "last_end": None,
            "storm_timer_since": None,
            "history_starts": [],
            "sent_20m": False,
            "sent_end": False,
        },
        "live_status": {
            "message_id": None,
            "last_signature": None,
            "last_edit_ts": 0.0,
            "needs_reanchor": False,
            "pin_denied": False,
        },
    }


def normalize_state(raw: object) -> dict:
    base = default_state()
    if not isinstance(raw, dict):
        return base
    for section in ("emission", "snowstorm", "live_status"):
        part = raw.get(section)
        if isinstance(part, dict):
            base[section].update(part)
    base["emission"]["history_starts"] = list(base["emission"].get("history_starts") or [])[-15:]
    base["snowstorm"]["history_starts"] = list(base["snowstorm"].get("history_starts") or [])[-20:]
    return base


def load_state() -> dict:
    if not STATE_FILE.exists():
        return default_state()
    try:
        raw = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        return normalize_state(raw)
    except Exception as exc:
        bak = STATE_FILE.with_suffix(".json.corrupt")
        try:
            STATE_FILE.replace(bak)
        except Exception:
            pass
        print(f"[state] Повреждён state.json, сброс ({type(exc).__name__}: {exc})", flush=True)
        return default_state()


def save_state_sync(state: dict) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = STATE_FILE.with_name(f".{STATE_FILE.name}.tmp.{os.getpid()}")
    payload = json.dumps(state, ensure_ascii=False, indent=2)
    with open(tmp_path, "w", encoding="utf-8") as fh:
        fh.write(payload)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, STATE_FILE)


async def save_state(state: dict) -> None:
    async with STATE_LOCK:
        await asyncio.to_thread(save_state_sync, state)


def parse_dt(value: object) -> datetime | None:
    if value is None or value is False:
        return None
    if isinstance(value, (int, float)):
        ts = value / 1000.0 if value > 1e12 else float(value)
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(
            timezone.utc
        )
    except ValueError:
        return None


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


def format_single_msk(dt: datetime | None) -> str:
    if dt is None:
        return "—"
    return f"{format_msk_hm(dt)} МСК"


def format_discord_ts(dt: datetime | None, style: str = "R") -> str:
    if dt is None:
        return "—"
    return f"<t:{int(dt.timestamp())}:{style}>"


def map_api_phase(api_phase: str | None) -> tuple[str, discord.Color] | None:
    if not api_phase:
        return None
    norm = api_phase.strip().lower()
    if norm in {"start", "начало", "starting"}:
        return "Начало", discord.Color.gold()
    if norm in {"danger", "опасно", "warning"}:
        return "Опасно", discord.Color.orange()
    if norm in {"deadly", "смертельно", "lethal", "peak"}:
        return "Смертельно", discord.Color.red()
    if norm in {"loot", "можно лутать", "aftermath", "cooldown"}:
        return "Можно лутать", discord.Color.green()
    if norm in {"safe", "безопасно", "none", "idle"}:
        return "Выброс закончился, можно передохнуть", discord.Color.blurple()
    return None


def compute_emission_phase(
    now: datetime,
    start: datetime | None,
    end: datetime | None,
    em_state: dict,
    api_phase: str | None = None,
    is_active: bool = False,
) -> tuple[str, discord.Color]:
    loot_since = parse_dt(em_state.get("loot_since"))
    loot_window = timedelta(minutes=LOOT_WINDOW_MIN)

    if loot_since is not None and now < loot_since + loot_window:
        return "Можно лутать", discord.Color.green()

    if start is not None and now - start > timedelta(hours=2):
        return "Выброс закончился, можно передохнуть", discord.Color.blurple()

    mapped = map_api_phase(api_phase)
    if mapped is not None:
        phase_name
