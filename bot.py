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
STORM_REMINDER_MIN = int(os.getenv("STORM_REMINDER_MIN", "20"))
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
            "storm_timer_since": None,
            "history_starts": [],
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

    if loot_since is not None and now >= loot_since + loot_window:
        em_state["loot_since"] = None
        loot_since = None

    if loot_since is not None:
        return "Можно лутать", discord.Color.green()

    if start is not None and now - start > timedelta(hours=2):
        return "Выброс закончился, можно передохнуть", discord.Color.blurple()

    mapped = map_api_phase(api_phase)
    if mapped is not None:
        phase_name, phase_color = mapped
        if phase_name == "Можно лутать":
            em_state["loot_since"] = now.isoformat()
            return "Можно лутать", discord.Color.green()
        return phase_name, phase_color

    if start is None:
        return "Выброс закончился, можно передохнуть", discord.Color.blurple()

    elapsed = now - start
    if elapsed < timedelta(minutes=0):
        return "Выброс закончился, можно передохнуть", discord.Color.blurple()

    if elapsed < timedelta(minutes=3):
        return "Начало", discord.Color.gold()
    if elapsed < timedelta(minutes=5):
        return "Опасно", discord.Color.orange()
    if elapsed < timedelta(minutes=8):
        return "Смертельно", discord.Color.red()

    if is_active or (end is not None and now >= end and now < end + loot_window):
        em_state["loot_since"] = (end or now).isoformat()
        return "Можно лутать", discord.Color.green()

    return "Выброс закончился, можно передохнуть", discord.Color.blurple()


def compute_expected_emission_window(
    now: datetime,
    em_state: dict,
    api_next: datetime | None,
    last_start: datetime | None,
    last_end: datetime | None,
) -> tuple[datetime | None, datetime | None, bool]:
    if api_next is not None and api_next > now - timedelta(minutes=15):
        return (
            api_next - timedelta(minutes=10),
            api_next + timedelta(minutes=20),
            False,
        )

    base = last_end or last_start
    if base is None:
        return None, None, True

    win_start = base + timedelta(minutes=EMISSION_WINDOW_START_MIN)
    win_end = base + timedelta(minutes=EMISSION_WINDOW_END_MIN)
    step = timedelta(
        minutes=max(EMISSION_WINDOW_END_MIN, DEFAULT_EMISSION_INTERVAL_MIN, 60)
    )

    while win_end < now - timedelta(minutes=15):
        win_start += step
        win_end += step

    return win_start, win_end, True


async def fetch_json(session: aiohttp.ClientSession, url: str) -> object:
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=20)) as resp:
        text = await resp.text()
        if resp.status >= 400:
            server = resp.headers.get("Server", "")
            cf_ray = resp.headers.get("CF-RAY", "")
            raise RuntimeError(
                f"HTTP {resp.status} (Server={server}, CF-RAY={cf_ray}): {text[:200]!r}"
            )
        return json.loads(text)


async def send_feed_alert(
    channel: discord.abc.Messageable, state: dict, text: str
) -> None:
    await channel.send(text, allowed_mentions=NO_MENTIONS)
    if PIN_MODE == "keep_bottom":
        state["live_status"]["needs_reanchor"] = True
        save_state(state)


async def delete_pin_notice(channel: discord.abc.Messageable) -> None:
    if not hasattr(channel, "history"):
        return
    for _ in range(3):
        try:
            async for msg in channel.history(limit=10):
                if msg.type == discord.MessageType.pins_add:
                    await msg.delete()
                    return
        except discord.Forbidden:
            print(
                "[live] Нет права Manage Messages / Read Message History для удаления уведомления о закрепе",
                flush=True,
            )
            return
        except Exception as exc:
            print(
                f"[live] Ошибка удаления уведомления о закрепе: {type(exc).__name__}: {exc}",
                flush=True,
            )
            return
        await asyncio.sleep(1.0)


async def ensure_pinned(msg: discord.Message, state: dict) -> None:
    if not KEEP_PINNED:
        return
    live_state = state["live_status"]
    if live_state.get("pin_denied"):
        return
    if not getattr(msg, "pinned", False) and hasattr(msg, "pin"):
        try:
            await msg.pin(reason="Live-статус выбросов и бури")
            await asyncio.sleep(0.5)
            await delete_pin_notice(msg.channel)
        except discord.Forbidden:
            live_state["pin_denied"] = True
            save_state(state)
            print("[live] Нет права Manage Messages для закрепления карточки", flush=True)
        except Exception:
            pass


async def delete_message_quietly(channel: discord.abc.Messageable, msg_id: int) -> None:
    try:
        old = await channel.fetch_message(int(msg_id))
        await old.delete()
    except Exception:
        pass


async def create_live_message(
    channel: discord.abc.Messageable, state: dict, embed: discord.Embed
) -> discord.Message | None:
    live_state = state["live_status"]
    old_id = live_state.get("message_id")
    try:
        msg = await channel.send(
            embed=embed, silent=True, allowed_mentions=NO_MENTIONS
        )
        live_state["message_id"] = msg.id
        live_state["needs_reanchor"] = False
        save_state(state)
        await ensure_pinned(msg, state)
        if old_id and int(old_id) != msg.id:
            await delete_message_quietly(channel, int(old_id))
        return msg
    except Exception as exc:
        print(
            f"[live] Не удалось создать карточку: {type(exc).__name__}: {exc}",
            flush=True,
        )
        return None


async def get_or_create_live_message(
    channel: discord.abc.Messageable, state: dict, embed: discord.Embed
) -> discord.Message | None:
    live_state = state["live_status"]
    msg_id = live_state.get("message_id")

    if PIN_MODE == "keep_bottom" and live_state.get("needs_reanchor"):
        return await create_live_message(channel, state, embed)

    if msg_id:
        try:
            msg = await channel.fetch_message(int(msg_id))
            await ensure_pinned(msg, state)
            return msg
        except Exception:
            pass

    if client.user is not None and hasattr(channel, "history"):
        try:
            async for msg in channel.history(limit=15):
                if msg.author.id == client.user.id and msg.embeds:
                    title = msg.embeds[0].title or ""
                    if "Live-статус" in title or "505 • Зона RU" in title:
                        live_state["message_id"] = msg.id
                        save_state(state)
                        await ensure_pinned(msg, state)
                        return msg
        except Exception:
            pass

    initial_embed = discord.Embed(
        title="📡 505 • Зона RU — Live-статус",
        description="Загрузка телеметрии...",
        color=discord.Color.blurple(),
        timestamp=datetime.now(timezone.utc),
    )
    return await create_live_message(channel, state, initial_embed)


async def sync_live_card(
    channel: discord.abc.Messageable, state: dict, snapshot: dict
) -> None:
    now = datetime.now(timezone.utc)
    em_state = state["emission"]
    prev_loot_since = em_state.get("loot_since")

    em_start = parse_dt(snapshot.get("emission_start"))
    em_end = parse_dt(snapshot.get("emission_end"))
    em_next = parse_
