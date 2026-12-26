import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import aiohttp
import discord

TOKEN = os.getenv("DISCORD_TOKEN", "").strip()
CHANNEL_ID = int(os.getenv("CHANNEL_ID", "0"))
SOURCE_URL = os.getenv("SOURCE_URL", "").strip()
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "30"))

STATE_FILE = Path("state.json")

intents = discord.Intents.default()
client = discord.Client(intents=intents)


def load_state() -> dict:
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    return {"last_value": None}


def save_state(state: dict) -> None:
    STATE_FILE.write_text(
        json.dumps(state, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


async def fetch_status(session: aiohttp.ClientSession):
    async with session.get(SOURCE_URL, timeout=aiohttp.ClientTimeout(total=10)) as resp:
        resp.raise_for_status()
        return await resp.json()


async def poll_loop() -> None:
    await client.wait_until_ready()
    channel = client.get_channel(CHANNEL_ID) or await client.fetch_channel(CHANNEL_ID)
    state = load_state()

    if not SOURCE_URL:
        print("[poll] SOURCE_URL не задан — бот в сети, опрос выключен.")
        return

    async with aiohttp.ClientSession() as session:
        while not client.is_closed():
            try:
                data = await fetch_status(session)
                current = json.dumps(data, sort_keys=True, ensure_ascii=False)
                if current != state.get("last_value"):
                    state["last_value"] = current
                    save_state(state)
                    ts = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
                    await channel.send(f"Обновление ({ts}): `{current[:1800]}`")
            except Exception as exc:
                print(f"[poll] Ошибка: {exc}")

            await asyncio.sleep(POLL_INTERVAL)


@client.event
async def on_ready() -> None:
    print(f"Вошёл как {client.user} (ID: {client.user.id})")
    if not getattr(client, "_loop_started", False):
        client._loop_started = True
        client.loop.create_task(poll_loop())


if not TOKEN or not CHANNEL_ID:
    raise RuntimeError("Задай DISCORD_TOKEN и CHANNEL_ID в переменных окружения.")

client.run(TOKEN)
