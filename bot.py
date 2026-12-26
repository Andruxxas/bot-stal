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
        return "Можно лутать", discord.Color.green()

    return "Безопасно", discord.Color.blurple()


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


async def get_or_create_live_message(
    channel: discord.abc.Messageable, state: dict
) -> discord.Message | None:
    live_state = state["live_status"]
    msg_id = live_state.get("message_id")

    if msg_id:
        try:
            msg = await channel.fetch_message(int(msg_id))
            if not getattr(msg, "pinned", False) and hasattr(msg, "pin"):
                try:
                    await msg.pin(reason="Live-статус выбросов и бури")
                except Exception:
                    pass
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
                        if not getattr(msg, "pinned", False) and hasattr(msg, "pin"):
                            try:
                                await msg.pin(reason="Live-статус выбросов и бури")
                            except Exception:
                                pass
                        return msg
        except Exception:
            pass

    try:
        embed = discord.Embed(
            title="📡 505 • Зона RU — Live-статус",
            description="Загрузка телеметрии...",
            color=discord.Color.blurple(),
            timestamp=datetime.now(timezone.utc),
        )
        msg = await channel.send(embed=embed, silent=True)
        live_state["message_id"] = msg.id
        save_state(state)
        try:
            await msg.pin(reason="Live-статус выбросов и бури")
        except discord.Forbidden:
            print("[live] Нет права Manage Messages для закрепления карточки", flush=True)
        except Exception as exc:
            print(
                f"[live] Не удалось закрепить карточку: {type(exc).__name__}: {exc}",
                flush=True,
            )
        return msg
    except Exception as exc:
        print(
            f"[live] Не удалось создать карточку: {type(exc).__name__}: {exc}",
            flush=True,
        )
        return None


async def sync_live_card(
    channel: discord.abc.Messageable, state: dict, snapshot: dict
) -> None:
    now = datetime.now(timezone.utc)
    em_start = parse_dt(snapshot.get("emission_start"))
    em_end = parse_dt(snapshot.get("emission_end"))
    em_next = parse_dt(snapshot.get("emission_next_start"))

    em_phase, em_color = compute_emission_phase(now, em_start, em_end)
    exp_from, exp_to, is_approx = compute_expected_emission_window(
        now, state["emission"], em_next, em_start, em_end
    )

    storm_start = parse_dt(snapshot.get("storm_start"))
    storm_end = parse_dt(snapshot.get("storm_end"))
    storm_active = bool(snapshot.get("storm_active"))
    storm_status = "Идёт" if storm_active else "Бури нет"

    view_model = {
        "em_phase": em_phase,
        "em_start": em_start.isoformat() if em_start else None,
        "em_end": em_end.isoformat() if em_end else None,
        "exp_from": exp_from.isoformat() if exp_from else None,
        "exp_to": exp_to.isoformat() if exp_to else None,
        "is_approx": is_approx,
        "storm_status": storm_status,
        "storm_start": storm_start.isoformat() if storm_start else None,
        "storm_end": storm_end.isoformat() if storm_end else None,
    }

    live_state = state["live_status"]
    signature = json.dumps(view_model, sort_keys=True, ensure_ascii=False)
    now_ts = asyncio.get_running_loop().time()

    changed = signature != live_state.get("last_signature")
    stale_refresh = (
        now_ts - float(live_state.get("last_edit_ts", 0.0))
    ) >= LIVE_REFRESH_SECONDS

    if not changed and not stale_refresh:
        return

    msg = await get_or_create_live_message(channel, state)
    if msg is None:
        return

    if exp_from and exp_to:
        expected_line = f"{format_msk_hm(exp_from)}–{format_msk_hm(exp_to)} МСК"
    else:
        expected_line = "—"

    embed = discord.Embed(
        title="📡 505 • Зона RU — Live-статус",
        color=discord.Color.teal() if storm_active else em_color,
        timestamp=now,
    )

    embed.add_field(
        name="☢️ Выброс",
        value=(
            f"**Статус:** {em_phase}\n"
            f"**Последний выброс:** {format_window_msk(em_start, em_end)} ({format_discord_ts(em_start, 'R')})\n"
            f"**Ожидается:** {expected_line}"
        ),
        inline=False,
    )

    embed.add_field(
        name="❄️ Снежная буря",
        value=(
            f"**Статус:** {storm_status}\n"
            f"**Последняя буря:** {format_window_msk(storm_start, storm_end)} ({format_discord_ts(storm_end or storm_start, 'R')})\n"
            f"**Интервал:** между бурями 70–71 минута"
        ),
        inline=False,
    )

    embed.set_footer(
        text="Окно выброса: +2–4 ч от конца прошлого • алерты в ленте"
    )

    try:
        await msg.edit(embed=embed)
        live_state["last_signature"] = signature
        live_
