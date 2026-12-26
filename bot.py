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
    return {"started_at": None, "sent_20m": False}


def save_state(state: dict) -> None:
    STATE_FILE.write_text(
        json.dumps(state, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def parse_emission(payload: object) -> tuple[bool, datetime | None]:
    """
    Преобразует ответ сайта/API в (идёт_ли_выброс, время_старта_в_UTC).
    Замени этот блок под реальный JSON/ответ выбранного источника Stalzone.
    """
    if not isinstance(payload, dict):
        return False, None

    active = bool(payload.get("active"))
    raw_start = payload.get("started_at")
    started_at = None
    if raw_start:
        started_at = datetime.fromisoformat(str(raw_start).replace("Z", "+00:00")).astimezone(timezone.utc)
    return active, started_at


async def fetch_emission(session: aiohttp.ClientSession) -> tuple[bool, datetime | None]:
    headers = {"User-Agent": "Mozilla/5.0"}
    async with session.get(SOURCE_URL, headers=headers, timeout=aiohttp.ClientTimeout(total=10)) as resp:
        resp.raise_for_status()
        data = await resp.json(content_type=None)
        return parse_emission(data)


async def watcher_loop() -> None:
    await client.wait_until_ready()
    channel = client.get_channel(CHANNEL_ID) or await client.fetch_channel(CHANNEL_ID)
    state = load_state()

    if not SOURCE_URL:
        print("[watcher] SOURCE_URL не задан — бот в сети, опрос остановлен.")
        return

    async with aiohttp.ClientSession() as session:
        while not client.is_closed():
            try:
                is_active, site_start = await fetch_emission(session)
                now = datetime.now(timezone.utc)

                started_raw = state.get("started_at")
                started_at = (
                    datetime.fromisoformat(started_raw).astimezone(timezone.utc)
                    if started_raw
                    else None
                )

                # 1. Начало выброса
                if is_active and started_at is None:
                    started_at = site_start or now
                    state["started_at"] = started_at.isoformat()
                    state["sent_20m"] = False
                    save_state(state)
                    await channel.send("☢️ **Выброс начался.**")

                # 2. 20-я минута выброса
                elif is_active and started_at is not None:
                    if not state.get("sent_20m") and now >= started_at + timedelta(minutes=20):
                        state["sent_20m"] = True
                        save_state(state)
                        await channel.send("⏱️ **20-я минута выброса.**")

                # 3. Окончание выброса
                elif not is_active and started_at is not None:
                    state["started_at"] = None
                    state["sent_20m"] = False
                    save_state(state)
                    await channel.send("✅ **Выброс закончился.**")

            except Exception as exc:
                print(f"[watcher] Ошибка опроса: {exc}")

            await asyncio.sleep(POLL_INTERVAL)


@client.event
async def on_ready() -> None:
    print(f"Бот запущен как {client.user} (ID: {client.user.id})")
    if not getattr(client, "_watcher_started", False):
        client._watcher_started = True
        client.loop.create_task(watcher_loop())


if not TOKEN or not CHANNEL_ID:
    raise RuntimeError("Не заданы DISCORD_TOKEN или CHANNEL_ID.")

client.run(TOKEN)
