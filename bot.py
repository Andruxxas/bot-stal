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
        return "Выброса нет", discord.Color.blurple()

    elapsed = now - start
    if elapsed < timedelta(minutes=0):
        return "Выброса нет", discord.Color.blurple()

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

    return "Выброса нет", discord.Color.blurple()


def compute_expected_emission_window(
    now: datetime, em_state: dict, api_next: datetime | None
) -> tuple[datetime | None, datetime | None, bool]:
    if api_next is not None and api_next > now - timedelta(minutes=15):
        return api_next - timedelta(minutes=10), api_next + timedelta(minutes=20), False

    starts: list[datetime] = []
    for item in em_state.get("history_starts", []):
        dt = parse_dt(item)
        if dt is not None:
            starts.append(dt)
    last_start = parse_dt(em_state.get("last_start"))
    if last_start is not None and last_start not in starts:
        starts.append(last_start)
    starts.sort()

    interval = timedelta(minutes=DEFAULT_EMISSION_INTERVAL_MIN)
    if len(starts) >= 2:
        deltas = [
            starts[i] - starts[i - 1]
            for i in range(1, len(starts))
            if timedelta(minutes=30) <= (starts[i] - starts[i - 1]) <= timedelta(hours=12)
        ]
        if deltas:
            interval = sum(deltas, timedelta(0)) / len(deltas)

    if last_start is None:
        return None, None, True

    expected_center = last_start + interval
    while expected_center < now - timedelta(minutes=20):
        expected_center += interval

    return (
        expected_center - timedelta(minutes=15),
        expected_center + timedelta(minutes=15),
        True,
    )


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
            print(f"[live] Не удалось закрепить карточку: {type(exc).__name__}: {exc}", flush=True)
        return msg
    except Exception as exc:
        print(f"[live] Не удалось создать карточку: {type(exc).__name__}: {exc}", flush=True)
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
        now, state["emission"], em_next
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
        prefix = "~" if is_approx else ""
        expected_line = (
            f"{prefix}{format_msk_hm(exp_from)}–{format_msk_hm(exp_to)} МСК "
            f"({format_discord_ts(exp_from, 'R')})"
        )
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
        text="Окно выброса по API короткое, поэтому прогноз ориентировочный • алерты в ленте"
    )

    try:
        await msg.edit(embed=embed)
        live_state["last_signature"] = signature
        live_state["last_edit_ts"] = now_ts
        save_state(state)
    except discord.NotFound:
        live_state["message_id"] = None
        save_state(state)
    except Exception as exc:
        print(f"[live] Ошибка обновления карточки: {type(exc).__name__}: {exc}", flush=True)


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
    em_state = state["emission"]
    em_state.setdefault("history_starts", [])

    while not client.is_closed():
        try:
            data = await fetch_json(session, SOURCE_URL)
            parsed = parse_emission(data)
            if parsed is None:
                print(f"[emission] Некорректный ответ API: {data}", flush=True)
            else:
                prev_start = parsed["start"]
                prev_end = parsed["end"]
                now = datetime.now(timezone.utc)
                start_iso = prev_start.isoformat() if prev_start else None
                end_iso = prev_end.isoformat() if prev_end else None

                snapshot["emission_start"] = start_iso
                snapshot["emission_end"] = end_iso
                snapshot["emission_next_start"] = (
                    parsed["next_start"].isoformat() if parsed["next_start"] else None
                )

                if not em_state.get("initialized"):
                    em_state["initialized"] = True
                    em_state["last_start"] = start_iso
                    em_state["last_end"] = end_iso
                    em_state["sent_20m"] = True
                    em_state["sent_end"] = True
                    if start_iso and start_iso not in em_state["history_starts"]:
                        em_state["history_starts"].append(start_iso)
                    save_state(state)
                    print(
                        f"[emission] Инициализация: start={start_iso}, end={end_iso}",
                        flush=True,
                    )
                else:
                    if prev_start is not None and start_iso != em_state.get("last_start"):
                        em_state["last_start"] = start_iso
                        em_state["sent_20m"] = False
                        em_state["sent_end"] = False
                        if start_iso not in em_state["history_starts"]:
                            em_state["history_starts"].append(start_iso)
                            em_state["history_starts"] = em_state["history_starts"][-15:]
                        save_state(state)
                        await channel.send("☢️ **Выброс начался.**")

                    if (
                        prev_start is not None
                        and not em_state.get("sent_20m")
                        and now >= prev_start + timedelta(minutes=20)
                    ):
                        em_state["sent_20m"] = True
                        save_state(state)
                        await channel.send("⏱️ **20-я минута выброса.**")

                    if (
                        prev_end is not None
                        and end_iso != em_state.get("last_end")
                        and not em_state.get("sent_end")
                        and (prev_start is None or prev_end >= prev_start)
                    ):
                        em_state["last_end"] = end_iso
                        em_state["sent_end"] = True
                        save_state(state)
                        await channel.send("✅ **Выброс закончился.**")

                await sync_live_card(channel, state, snapshot)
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
    storm_state = state["snowstorm"]
    storm_state.setdefault("last_end", None)
    storm_state.setdefault("sent_20m", False)
    storm_state.setdefault("sent_end", False)

    await asyncio.sleep(min(3, POLL_INTERVAL // 2))

    while not client.is_closed():
        try:
            data = await fetch_json(session, SNOWSTORM_URL)
            parsed = parse_snowstorm_ru(data)
            if parsed is None:
                print(f"[snowstorm] Некорректный ответ API: {data}", flush=True)
            else:
                active_start = parsed["active_start"]
                last_start = parsed["last_start"]
                last_end = parsed["last_end"]

                effective_start = active_start or last_start
                now = datetime.now(timezone.utc)

                start_iso = effective_start.isoformat() if effective_start else None
                end_iso = last_end.isoformat() if last_end else None

                snapshot["storm_start"] = start_iso
                snapshot["storm_end"] = end_iso
                snapshot["storm_active"] = active_start is not None

                if not storm_state.get("initialized"):
                    storm_state["initialized"] = True
                    storm_state["last_start"] = start_iso
                    storm_state["last_end"] = end_iso
                    storm_state["sent_20m"] = True
                    storm_state["sent_end"] = True
                    save_state(state)
                    print(
                        f"[snowstorm] Инициализация RU: start={start_iso}, end={end_iso}",
                        flush=True,
                    )
                else:
                    prev_start = parse_dt(storm_state.get("last_start"))
                    is_real_new_start = False

                    if effective_start is not None and start_iso != storm_state.get("last_start"):
                        if prev_start is None:
                            is_real_new_start = True
                        else:
                            delta = abs((effective_start - prev_start).total_seconds())
                            is_real_new_start = (
                                delta >= SNOWSTORM_JITTER_THRESHOLD.total_seconds()
                            )

                        storm_state["last_start"] = start_iso

                        if is_real_new_start:
                            storm_state["sent_20m"] = False
                            storm_state["sent_end"] = False
                            save_state(state)
                            msk_time = effective_start.astimezone(MSK).strftime("%H:%M:%S")
                            await channel.send(
                                f"❄️ **Снежная буря началась.** (время начала: {msk_time} МСК)"
                            )
                        else:
                            save_state(state)
                            print(
                                f"[snowstorm] Игнор мелкого сдвига старта: {prev_start.isoformat()} -> {start_iso}",
                                flush=True,
                            )

                    if (
                        effective_start is not None
                        and not storm_state.get("sent_20m")
                        and now >= effective_start + timedelta(minutes=20)
                    ):
                        storm_state["sent_20m"] = True
                        save_state(state)
                        await channel.send("⏳ **До конца снежной бури осталось ~10 минут.**")

                    if (
                        last_end is not None
                        and end_iso != storm_state.get("last_end")
                        and not storm_state.get("sent_end")
                        and (effective_start is None or last_end >= effective_start)
                    ):
                        storm_state["last_end"] = end_iso
                        storm_state["sent_end"] = True
                        save_state(state)
                        msk_end = last_end.astimezone(MSK).strftime("%H:%M:%S")
                        await channel.send(
                            f"✅ **Снежная буря закончилась.** (окончание: {msk_end} МСК)"
                        )

                await sync_live_card(channel, state, snapshot)
        except Exception as exc:
            print(
                f"[snowstorm] Ошибка опроса: {type(exc).__name__}: {exc}", flush=True
            )

        await asyncio.sleep(POLL_INTERVAL)


async def watcher_loop() -> None:
    await client.wait_until_ready()
    channel = client.get_channel(CHANNEL_ID) or await client.fetch_channel(CHANNEL_ID)
    state = load_state()

    snapshot = {
        "emission_start": state["emission"].get("last_start"),
        "emission_end": state["emission"].get("last_end"),
        "emission_next_start": state["emission"].get("next_start"),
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
async def on_ready() -> None:
    print(f"Бот запущен как {client.user} (ID: {client.user.id})", flush=True)
    if not getattr(client, "_watcher_started", False):
        client._watcher_started = True
        client.loop.create_task(watcher_loop())


if not TOKEN or not CHANNEL_ID:
    raise RuntimeError("Не заданы DISCORD_TOKEN или CHANNEL_ID.")

client.run(TOKEN)
