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
LIVE_REFRESH_SECONDS = int(os.getenv("LIVE_REFRESH_SECONDS", "300"))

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


def parse_emission(payload: object) -> tuple[datetime | None, datetime | None] | None:
    if not isinstance(payload, dict) or payload.get("success") is not True:
        return None
    data = payload.get("data")
    if not isinstance(data, dict):
        return None
    return parse_dt(data.get("previousStart")), parse_dt(data.get("previousEnd"))


def parse_snowstorm_ru(payload: object) -> dict | None:
    if not isinstance(payload, dict):
        return None

    regions = payload.get("regions")
    region_data = regions.get("RU") if isinstance(regions, dict) else None
    source = region_data if isinstance(region_data, dict) else payload

    active_start = parse_dt(source.get("started_at"))
    last_start = parse_dt(source.get("last_started_at"))
    last_end = parse_dt(source.get("last_ended_at"))
    countdown_at = parse_dt(
        source.get("countdown_at")
        or source.get("forecast_at")
        or payload.get("countdown_at")
        or payload.get("forecast_at")
    )

    return {
        "active_start": active_start,
        "last_start": last_start,
        "last_end": last_end,
        "countdown_at": countdown_at,
        "fresh": bool(source.get("fresh", payload.get("fresh", False))),
    }


def format_discord_ts(dt: datetime | None, style: str = "R") -> str:
    if dt is None:
        return "—"
    return f"<t:{int(dt.timestamp())}:{style}>"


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
                    if "Live-статус" in title:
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
            title="📡 STALZONE / RU — Live-статус",
            description="Инициализация телеметрии...",
            color=discord.Color.blurple(),
            timestamp=datetime.now(timezone.utc),
        )
        msg = await channel.send(embed=embed, silent=True)
        live_state["message_id"] = msg.id
        save_state(state)

        try:
            await msg.pin(reason="Live-статус выбросов и бури")
        except discord.Forbidden:
            print(
                "[live] Нет права Manage Messages для закрепления карточки",
                flush=True,
            )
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
    live_state = state["live_status"]
    signature = json.dumps(snapshot, sort_keys=True, ensure_ascii=False)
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

    em_start = parse_dt(snapshot.get("emission_start"))
    em_end = parse_dt(snapshot.get("emission_end"))
    storm_start = parse_dt(snapshot.get("storm_start"))
    storm_end = parse_dt(snapshot.get("storm_end"))
    storm_countdown = parse_dt(snapshot.get("storm_countdown_at"))
    storm_active = bool(snapshot.get("storm_active"))
    storm_fresh = bool(snapshot.get("storm_fresh"))

    embed = discord.Embed(
        title="📡 STALZONE / RU — Live-статус",
        color=discord.Color.teal() if storm_active else discord.Color.blurple(),
        timestamp=datetime.now(timezone.utc),
    )

    embed.add_field(
        name="☢️ Выброс",
        value=(
            f"Последний старт: {format_discord_ts(em_start, 't')} ({format_discord_ts(em_start, 'R')})\n"
            f"Последний конец: {format_discord_ts(em_end, 't')}"
        ),
        inline=False,
    )

    storm_status_line = "Статус: активна" if storm_active else "Статус: ожидание"
    storm_forecast_line = (
        f"Прогноз / окно: {format_discord_ts(storm_countdown, 'R')} ({format_discord_ts(storm_countdown, 't')})"
        if storm_countdown
        else "Прогноз / окно: —"
    )
    fresh_label = "свежий" if storm_fresh else "кэш"

    embed.add_field(
        name="❄️ Снежная буря",
        value=(
            f"{storm_status_line} • данные: {fresh_label}\n"
            f"Последний старт: {format_discord_ts(storm_start, 't')} ({format_discord_ts(storm_start, 'R')})\n"
            f"Последний конец: {format_discord_ts(storm_end, 't')}\n"
            f"{storm_forecast_line}"
        ),
        inline=False,
    )

    embed.set_footer(text="Уведомления ниже в ленте • карточка обновляется автоматически")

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

    while not client.is_closed():
        try:
            data = await fetch_json(session, SOURCE_URL)
            parsed = parse_emission(data)
            if parsed is None:
                print(f"[emission] Некорректный ответ API: {data}", flush=True)
            else:
                prev_start, prev_end = parsed
                now = datetime.now(timezone.utc)
                start_iso = prev_start.isoformat() if prev_start else None
                end_iso = prev_end.isoformat() if prev_end else None

                snapshot["emission_start"] = start_iso
                snapshot["emission_end"] = end_iso

                if not em_state.get("initialized"):
                    em_state["initialized"] = True
                    em_state["last_start"] = start_iso
                    em_state["last_end"] = end_iso
                    em_state["sent_20m"] = True
                    em_state["sent_end"] = True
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
                countdown_at = parsed["countdown_at"]

                effective_start = active_start or last_start
                now = datetime.now(timezone.utc)

                start_iso = effective_start.isoformat() if effective_start else None
                end_iso = last_end.isoformat() if last_end else None

                snapshot["storm_start"] = start_iso
                snapshot["storm_end"] = end_iso
                snapshot["storm_countdown_at"] = (
                    countdown_at.isoformat() if countdown_at else None
                )
                snapshot["storm_active"] = active_start is not None
                snapshot["storm_fresh"] = parsed["fresh"]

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
        "storm_start": state["snowstorm"].get("last_start"),
        "storm_end": state["snowstorm"].get("last_end"),
        "storm_countdown_at": None,
        "storm_active": False,
        "storm_fresh": False,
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
