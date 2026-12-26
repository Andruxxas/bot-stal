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
        phase_name, phase_color = mapped
        if phase_name == "Можно лутать" and not em_state.get("sent_end"):
            return "Можно лутать", discord.Color.green()
        if phase_name == "Можно лутать":
            return "Выброс закончился, можно передохнуть", discord.Color.blurple()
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

    if (
        not em_state.get("sent_end")
        and (is_active or (end is not None and now >= end and now < end + loot_window))
    ):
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
        async with STATE_LOCK:
            state["live_status"]["needs_reanchor"] = True
            await asyncio.to_thread(save_state_sync, state)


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
            async with STATE_LOCK:
                live_state["pin_denied"] = True
                await asyncio.to_thread(save_state_sync, state)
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
        async with STATE_LOCK:
            live_state["message_id"] = msg.id
            live_state["needs_reanchor"] = False
            await asyncio.to_thread(save_state_sync, state)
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
                        async with STATE_LOCK:
                            live_state["message_id"] = msg.id
                            await asyncio.to_thread(save_state_sync, state)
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

    em_start = parse_dt(snapshot.get("emission_start"))
    em_end = parse_dt(snapshot.get("emission_end"))
    em_next = parse_dt(snapshot.get("emission_next_start"))
    em_api_phase = snapshot.get("emission_api_phase")
    em_active = bool(snapshot.get("emission_active"))

    em_phase, em_color = compute_emission_phase(
        now,
        em_start,
        em_end,
        em_state,
        api_phase=em_api_phase,
        is_active=em_active,
    )

    exp_from, exp_to, is_approx = compute_expected_emission_window(
        now, em_state, em_next, em_start, em_end
    )

    storm_start = parse_dt(snapshot.get("storm_start"))
    storm_end = parse_dt(snapshot.get("storm_end"))
    storm_active = bool(snapshot.get("storm_active"))
    storm_status = "Идёт" if storm_active else "Бури нет"

    view_model = {
        "em_phase": em_phase,
        "em_start": em_start.isoformat() if em_start else None,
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
    needs_reanchor = PIN_MODE == "keep_bottom" and bool(
        live_state.get("needs_reanchor")
    )

    if not changed and not stale_refresh and not needs_reanchor:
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
            f"**Последний выброс:** {format_single_msk(em_start)} ({format_discord_ts(em_start, 'R')})\n"
            f"**Ожидается:** {expected_line}"
        ),
        inline=False,
    )

    embed.add_field(
        name="❄️ Снежная буря",
        value=(
            f"**Статус:** {storm_status}\n"
            f"**Последняя буря:** {format_single_msk(storm_start)} ({format_discord_ts(storm_end or storm_start, 'R')})\n"
            f"**Интервал:** между бурями 70–71 минута"
        ),
        inline=False,
    )

    embed.set_footer(
        text="Окно выброса: +2–4 ч от конца прошлого • алерты в ленте"
    )

    msg = await get_or_create_live_message(channel, state, embed)
    if msg is None:
        return

    try:
        await msg.edit(embed=embed, allowed_mentions=NO_MENTIONS)
        async with STATE_LOCK:
            live_state["last_signature"] = signature
            live_state["last_edit_ts"] = now_ts
            live_state["needs_reanchor"] = False
            await asyncio.to_thread(save_state_sync, state)
    except discord.NotFound:
        async with STATE_LOCK:
            live_state["message_id"] = None
            await asyncio.to_thread(save_state_sync, state)
    except Exception as exc:
        print(
            f"[live] Ошибка обновления карточки: {type(exc).__name__}: {exc}",
            flush=True,
        )


async def step_emission_once(
    channel: discord.abc.Messageable,
    state: dict,
    snapshot: dict,
    data: object,
    now: datetime,
) -> None:
    parsed = parse_emission(data)
    if parsed is None:
        print(f"[emission] Некорректный ответ API: {data}", flush=True)
        return

    em_state = state["emission"]
    prev_start = parsed["start"]
    prev_end = parsed["end"]
    start_iso = prev_start.isoformat() if prev_start else None
    end_iso = prev_end.isoformat() if prev_end else None

    snapshot["emission_start"] = start_iso
    snapshot["emission_end"] = end_iso
    snapshot["emission_next_start"] = (
        parsed["next_start"].isoformat() if parsed["next_start"] else None
    )
    snapshot["emission_api_phase"] = parsed["api_phase"]
    snapshot["emission_active"] = parsed["is_active"]

    loot_reminder = timedelta(minutes=LOOT_REMINDER_MIN)
    loot_window = timedelta(minutes=LOOT_WINDOW_MIN)

    alert_start = False
    alert_loot = False
    alert_loot_20m = False
    alert_end = False

    async with STATE_LOCK:
        if not em_state.get("initialized"):
            em_state["initialized"] = True
            em_state["last_start"] = start_iso
            em_state["last_end"] = end_iso
            em_state["sent_20m"] = True
            em_state["sent_loot"] = True
            em_state["sent_loot_20m"] = True
            em_state["sent_end"] = True
            if prev_end is not None and now < prev_end + loot_window:
                em_state["loot_since"] = prev_end.isoformat()
            else:
                em_state["loot_since"] = None
            if start_iso and start_iso not in em_state["history_starts"]:
                em_state["history_starts"].append(start_iso)
            save_state_sync(state)
            print(f"[emission] Инициализация: start={start_iso}, end={end_iso}", flush=True)
        else:
            start_changed = prev_start is not None and start_iso != em_state.get("last_start")
            end_changed = prev_end is not None and end_iso != em_state.get("last_end")

            if start_changed:
                em_state["last_start"] = start_iso
                em_state["loot_since"] = None
                em_state["sent_20m"] = False
                em_state["sent_loot"] = False
                em_state["sent_loot_20m"] = False
                em_state["sent_end"] = False
                if start_iso not in em_state["history_starts"]:
                    em_state["history_starts"].append(start_iso)
                    em_state["history_starts"] = em_state["history_starts"][-15:]
                if end_changed:
                    em_state["last_end"] = end_iso
                save_state_sync(state)
                print(f"[emission] Новый цикл: start={start_iso}, end={end_iso}", flush=True)
                alert_start = True

            loot_since = parse_dt(em_state.get("loot_since"))
            entered_loot = (
                (parsed["api_phase"] or "").strip().lower()
                in {"loot", "можно лутать", "aftermath", "cooldown"}
                or (
                    prev_end is not None
                    and now >= prev_end
                    and now < prev_end + loot_window
                )
            )
            if loot_since is None and entered_loot and not em_state.get("sent_end"):
                loot_since = prev_end if (prev_end is not None and now >= prev_end) else now
                em_state["loot_since"] = loot_since.isoformat()
                save_state_sync(state)

            if loot_since is not None and not em_state.get("sent_loot"):
                em_state["sent_loot"] = True
                save_state_sync(state)
                alert_loot = True

            if (
                loot_since is not None
                and not em_state.get("sent_loot_20m")
                and not em_state.get("sent_end")
                and now >= loot_since + loot_reminder
            ):
                em_state["sent_loot_20m"] = True
                save_state_sync(state)
                alert_loot_20m = True

            if loot_since is not None and now >= loot_since + loot_window:
                should_send_end = not em_state.get("sent_end")
                if end_changed:
                    em_state["last_end"] = end_iso
                em_state["loot_since"] = None
                em_state["sent_end"] = True
                save_state_sync(state)
                alert_end = should_send_end

    if alert_start:
        await send_feed_alert(channel, state, "☢️ **Выброс начался**")
    if alert_loot:
        await send_feed_alert(channel, state, "🏃 **Бегом за артефактами**")
    if alert_loot_20m:
        await send_feed_alert(channel, state, "⏱️ **20 минут с начала окна лута**")
    if alert_end:
        await send_feed_alert(channel, state, "✅ **Выброс закончился, можно передохнуть**")

    await sync_live_card(channel, state, snapshot)


async def step_snowstorm_once(
    channel: discord.abc.Messageable,
    state: dict,
    snapshot: dict,
    data: object,
    now: datetime,
) -> None:
    parsed = parse_snowstorm_ru(data)
    if parsed is None:
        print(f"[snowstorm] Некорректный ответ API: {data}", flush=True)
        return

    storm_state = state["snowstorm"]
    active_start = parsed["active_start"]
    last_start = parsed["last_start"]
    last_end = parsed["last_end"]

    effective_start = active_start or last_start
    start_iso = effective_start.isoformat() if effective_start else None
    end_iso = last_end.isoformat() if last_end else None

    snapshot["storm_start"] = start_iso
    snapshot["storm_end"] = end_iso
    snapshot["storm_active"] = active_start is not None

    storm_reminder = timedelta(minutes=STORM_REMINDER_MIN)

    alert_start_msk: str | None = None
    alert_20m = False
    alert_end_msk: str | None = None

    async with STATE_LOCK:
        if not storm_state.get("initialized"):
            storm_state["initialized"] = True
            storm_state["last_start"] = start_iso
            storm_state["last_end"] = end_iso
            storm_state["storm_timer_since"] = (
                now.isoformat() if active_start is not None else None
            )
            if start_iso and start_iso not in storm_state["history_starts"]:
                storm_state["history_starts"].append(start_iso)
            storm_state["sent_20m"] = True
            storm_state["sent_end"] = True
            save_state_sync(state)
            print(f"[snowstorm] Инициализация RU: start={start_iso}, end={end_iso}", flush=True)
        else:
            prev_start = parse_dt(storm_state.get("last_start"))

            if effective_start is not None and start_iso != storm_state.get("last_start"):
                is_forward = (
                    prev_start is None
                    or (effective_start - prev_start) >= SNOWSTORM_JITTER_THRESHOLD
                )
                is_unseen = start_iso not in storm_state["history_starts"]
                already_finished = last_end is not None and last_end >= effective_start
                is_fresh = (now - effective_start) < timedelta(minutes=25)

                if is_forward and is_unseen and not already_finished and is_fresh:
                    storm_state["last_start"] = start_iso
                    storm_state["storm_timer_since"] = now.isoformat()
                    storm_state["sent_20m"] = False
                    storm_state["sent_end"] = False
                    storm_state["history_starts"].append(start_iso)
                    storm_state["history_starts"] = storm_state["history_starts"][-20:]
                    save_state_sync(state)
                    alert_start_msk = effective_start.astimezone(MSK).strftime("%H:%M:%S")
                else:
                    if (
                        prev_start is not None
                        and effective_start > prev_start
                        and (effective_start - prev_start) < SNOWSTORM_JITTER_THRESHOLD
                    ):
                        storm_state["last_start"] = start_iso
                        save_state_sync(state)
                    print(
                        f"[snowstorm] Игнор старого/повторного/мелкого старта: {start_iso}",
                        flush=True,
                    )

            storm_timer_since = parse_dt(storm_state.get("storm_timer_since"))
            if (
                storm_timer_since is not None
                and not storm_state.get("sent_20m")
                and not storm_state.get("sent_end")
                and now >= storm_timer_since + storm_reminder
            ):
                storm_state["sent_20m"] = True
                save_state_sync(state)
                alert_20m = True

            if (
                last_end is not None
                and end_iso != storm_state.get("last_end")
                and not storm_state.get("sent_end")
                and (effective_start is None or last_end >= effective_start)
            ):
                storm_state["last_end"] = end_iso
                storm_state["storm_timer_since"] = None
                storm_state["sent_end"] = True
                save_state_sync(state)
                alert_end_msk = last_end.astimezone(MSK).strftime("%H:%M:%S")

    if alert_start_msk is not None:
        await send_feed_alert(
            channel,
            state,
            f"❄️ **Снежная буря началась.** (время начала: {alert_start_msk} МСК)",
        )
    if alert_20m:
        await send_feed_alert(
            channel,
            state,
            "⏳ **До конца снежной бури осталось ~10 минут.**",
        )
    if alert_end_msk is not None:
        await send_feed_alert(
            channel,
            state,
            f"✅ **Снежная буря закончилась.** (окончание: {alert_end_msk} МСК)",
        )

    await sync_live_card(channel, state, snapshot)


async def emission_loop(
    session: aiohttp.ClientSession,
    channel: discord.abc.Messageable,
    state: dict,
    snapshot: dict,
) -> None:
    if not SOURCE_URL:
        print("[emission] SOURCE_URL не задан — опрос выключен", flush=True)
        return

    print(f"[emission] Опрос запущен: {SOURCE_URL} (каждые {POLL_INTERVAL}с)", flush=True)
    while not client.is_closed():
        try:
            data = await fetch_json(session, SOURCE_URL)
            await step_emission_once(channel, state, snapshot, data, datetime.now(timezone.utc))
        except Exception as exc:
            print(f"[emission] Ошибка опроса: {type(exc).__name__}: {exc}", flush=True)
        await asyncio.sleep(POLL_INTERVAL)


async def snowstorm_loop(
    session: aiohttp.ClientSession,
    channel: discord.abc.Messageable,
    state: dict,
    snapshot: dict,
) -> None:
    if not SNOWSTORM_URL:
        print("[snowstorm] SNOWSTORM_URL не задан — опрос выключен", flush=True)
        return

    print(
        f"[snowstorm] Опрос запущен: {SNOWSTORM_URL} (каждые {POLL_INTERVAL}с)",
        flush=True,
    )
    await asyncio.sleep(min(3, POLL_INTERVAL // 2))

    while not client.is_closed():
        try:
            data = await fetch_json(session, SNOWSTORM_URL)
            await step_snowstorm_once(channel, state, snapshot, data, datetime.now(timezone.utc))
        except Exception as exc:
            print(f"[snowstorm] Ошибка опроса: {type(exc).__name__}: {exc}", flush=True)
        await asyncio.sleep(POLL_INTERVAL)


async def watcher_loop() -> None:
    await client.wait_until_ready()
    channel = client.get_channel(CHANNEL_ID) or await client.fetch_channel(CHANNEL_ID)
    state = load_state()

    snapshot = {
        "emission_start": state["emission"].get("last_start"),
        "emission_end": state["emission"].get("last_end"),
        "emission_next_start": state["emission"].get("next_start"),
        "emission_api_phase": None,
        "emission_active": False,
        "storm_start": state["snowstorm"].get("last_start"),
        "storm_end": state["snowstorm"].get("last_end"),
        "storm_active": False,
    }

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        "Referer": "https://lunar-zone.ru/snowstorm/tracking",
        "Origin": "https://lunar-zone.ru",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-origin",
    }

    async with aiohttp.ClientSession(headers=headers) as session:
        await asyncio.gather(
            emission_loop(session, channel, state, snapshot),
            snowstorm_loop(session, channel, state, snapshot),
        )


@client.event
async def on_message(message: discord.Message) -> None:
    if message.channel.id == CHANNEL_ID and message.type == discord.MessageType.pins_add:
        try:
            await message.delete()
        except Exception as exc:
            print(
                f"[live] Не удалось удалить системное сообщение о закрепе: {type(exc).__name__}: {exc}",
                flush=True,
            )


@client.event
async def on_ready() -> None:
    print(f"Бот запущен как {client.user} (ID: {client.user.id})", flush=True)
    if not getattr(client, "_watcher_started", False):
        client._watcher_started = True
        client.loop.create_task(watcher_loop())


if __name__ == "__main__":
    if not TOKEN or not CHANNEL_ID:
        raise RuntimeError("Не заданы DISCORD_TOKEN или CHANNEL_ID.")
    client.run(TOKEN)
