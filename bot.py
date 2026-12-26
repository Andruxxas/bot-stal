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


def parse_snowstorm_ru(
    payload: object,
) -> tuple[datetime | None, datetime | None, datetime | None] | None:
    if not isinstance(payload, dict):
        return None

    regions = payload.get("regions")
    region_data = regions.get("RU") if isinstance(regions, dict) else None
    source = region_data if isinstance(region_data, dict) else payload

    active_start = parse_dt(source.get("started_at"))
    last_start = parse_dt(source.get("last_started_at"))
    last_end = parse_dt(source.get("last_ended_at"))
    return active_start, last_start, last_end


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


async def emission_loop(
    session: aiohttp.ClientSession, channel: discord.abc.Messageable, state: dict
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
        except Exception as exc:
            print(f"[emission] Ошибка опроса: {type(exc).__name__}: {exc}", flush=True)

        await asyncio.sleep(POLL_INTERVAL)


async def snowstorm_loop(
    session: aiohttp.ClientSession, channel: discord.abc.Messageable, state: dict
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

    while not client.is_closed():
        try:
            data = await fetch_json(session, SNOWSTORM_URL)
            parsed = parse_snowstorm_ru(data)
            if parsed is None:
                print(f"[snowstorm] Некорректный ответ API: {data}", flush=True)
            else:
                active_start, last_start, last_end = parsed
                effective_start = active_start or last_start
                now = datetime.now(timezone.utc)

                start_iso = effective_start.isoformat() if effective_start else None
                end_iso = last_end.isoformat() if last_end else None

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
                            is_real_new_start = delta >= SNOWSTORM_JITTER_THRESHOLD.total_seconds()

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
                        await channel.send("⏱️ **20-я минута снежной бури.**")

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
        except Exception as exc:
            print(
                f"[snowstorm] Ошибка опроса: {type(exc).__name__}: {exc}", flush=True
            )

        await asyncio.sleep(POLL_INTERVAL)


async def watcher_loop() -> None:
    await client.wait_until_ready()
    channel = client.get_channel(CHANNEL_ID) or await client.fetch_channel(CHANNEL_ID)
    state = load_state()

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
            emission_loop(session, channel, state),
            snowstorm_loop(session, channel, state),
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
