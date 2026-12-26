import asyncio
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import aiohttp
import discord

TOKEN = os.getenv("DISCORD_TOKEN", "").strip()
CHANNEL_ID = int(os.getenv("CHANNEL_ID", "0"))
SOURCE_URL = os.getenv("SOURCE_URL", "").strip()
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "15"))

STATE_FILE = Path("state.json")

intents = discord.Intents.default()
client = discord.Client(intents=intents)


def load_state() -> dict:
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    return {
        "initialized": False,
        "last_start": None,
        "last_end": None,
        "sent_20m": False,
        "sent_end": False,
    }


def save_state(state: dict) -> None:
    STATE_FILE.write_text(
        json.dumps(state, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def parse_dt(value: object) -> datetime | None:
    if not value:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, tz=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(
        timezone.utc
    )


def parse_emission(payload: object) -> tuple[datetime | None, datetime | None] | None:
    if not isinstance(payload, dict) or payload.get("success") is not True:
        return None
    data = payload.get("data")
    if not isinstance(data, dict):
        return None

    prev_start = parse_dt(data.get("previousStart"))
    prev_end = parse_dt(data.get("previousEnd"))
    return prev_start, prev_end


async def watcher_loop() -> None:
    await client.wait_until_ready()
    channel = client.get_channel(CHANNEL_ID) or await client.fetch_channel(CHANNEL_ID)
    state = load_state()

    if not SOURCE_URL:
        print("[watcher] SOURCE_URL не задан — опрос выключен", flush=True)
        return

    print(f"[watcher] Опрос запущен: {SOURCE_URL} (каждые {POLL_INTERVAL}с)", flush=True)

    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://lunar-zone.ru/emissions/tracking",
        "Accept": "application/json, text/plain, */*",
    }

    async with aiohttp.ClientSession(headers=headers) as session:
        while not client.is_closed():
            try:
                async with session.get(
                    SOURCE_URL, timeout=aiohttp.ClientTimeout(total=10)
                ) as resp:
                    resp.raise_for_status()
                    data = await resp.json(content_type=None)

                parsed = parse_emission(data)
                if parsed is None:
                    print(f"[watcher] Некорректный ответ API: {data}", flush=True)
                    await asyncio.sleep(POLL_INTERVAL)
                    continue

                prev_start, prev_end = parsed
                now = datetime.now(timezone.utc)

                start_iso = prev_start.isoformat() if prev_start else None
                end_iso = prev_end.isoformat() if prev_end else None

                # Первый запуск: фиксируем текущее состояние без ложных уведомлений
                if not state.get("initialized"):
                    state["initialized"] = True
                    state["last_start"] = start_iso
                    state["last_end"] = end_iso
                    state["sent_20m"] = True
                    state["sent_end"] = True
                    save_state(state)
                    print(
                        f"[watcher] Инициализация: start={start_iso}, end={end_iso}",
                        flush=True,
                    )
                    await asyncio.sleep(POLL_INTERVAL)
                    continue

                # 1. Начало нового выброса
                if prev_start is not None and start_iso != state.get("last_start"):
                    state["last_start"] = start_iso
                    state["sent_20m"] = False
                    state["sent_end"] = False
                    save_state(state)
                    await channel.send("☢️ **Выброс начался.**")

                # 2. 20-я минута выброса
                if (
                    prev_start is not None
                    and not state.get("sent_20m")
                    and now >= prev_start + timedelta(minutes=20)
                ):
                    state["sent_20m"] = True
                    save_state(state)
                    await channel.send("⏱️ **20-я минута выброса.**")

                # 3. Окончание выброса
                if (
                    prev_end is not None
                    and end_iso != state.get("last_end")
                    and not state.get("sent_end")
                    and (prev_start is None or prev_end >= prev_start)
                ):
                    state["last_end"] = end_iso
                    state["sent_end"] = True
                    save_state(state)
                    await channel.send("✅ **Выброс закончился.**")

            except Exception as exc:
                print(
                    f"[watcher] Ошибка опроса: {type(exc).__name__}: {exc}",
                    flush=True,
                )

            await asyncio.sleep(POLL_INTERVAL)


@client.event
async def on_ready() -> None:
    print(f"Бот запущен как {client.user} (ID: {client.user.id})", flush=True)
    if not getattr(client, "_watcher_started", False):
        client._watcher_started = True
        client.loop.create_task(watcher_loop())


if not TOKEN or not CHANNEL_ID:
    raise RuntimeError("Не заданы DISCORD_TOKEN или CHANNEL_ID.")

client.run(TOKEN)
