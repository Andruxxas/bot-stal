import asyncio
import json
import os
import random
import signal
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import aiohttp
import discord

try:
    from dotenv import load_dotenv

    load_dotenv()
except Exception:
    pass


MSK = timezone(timedelta(hours=3))
NO_MENTIONS = discord.AllowedMentions.none()


def _clean_url(env_name: str) -> str:
    raw = os.getenv(env_name, "").strip()
    if "](http" in raw:
        raw = raw.split("](http", 1)[0]
    return raw.strip().strip('"').strip("'")


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


@dataclass(frozen=True)
class Config:
    token: str
    channel_id: int
    emission_url: str
    snowstorm_url: str
    snowstorm_fallback_url: str
    data_dir: Path
    poll_interval: int
    snowstorm_poll_interval: int
    emission_timeout: float
    snowstorm_timeout: float
    max_retries: int
    live_refresh_seconds: int
    stale_telemetry_minutes: int
    emission_interval_min: int
    emission_window_start_min: int
    emission_window_end_min: int
    loot_window_min: int
    loot_reminder_min: int
    storm_reminder_min: int
    storm_jitter_min: int
    pin_mode: str
    keep_pinned: bool

    @classmethod
    def from_env(cls) -> "Config":
        data_dir = Path(os.getenv("DATA_DIR", "/app/data"))
        poll_interval = max(5, int(os.getenv("POLL_INTERVAL", "15")))
        return cls(
            token=os.getenv("DISCORD_TOKEN", "").strip(),
            channel_id=int(os.getenv("CHANNEL_ID", "0")),
            emission_url=_clean_url("SOURCE_URL"),
            snowstorm_url=_clean_url("SNOWSTORM_URL"),
            snowstorm_fallback_url=_clean_url("SNOWSTORM_FALLBACK_URL"),
            data_dir=data_dir,
            poll_interval=poll_interval,
            snowstorm_poll_interval=max(
                poll_interval, int(os.getenv("SNOWSTORM_POLL_SEC", "30"))
            ),
            emission_timeout=max(10.0, float(os.getenv("EMISSION_TIMEOUT_SEC", "40"))),
            snowstorm_timeout=max(5.0, float(os.getenv("SNOWSTORM_TIMEOUT_SEC", "20"))),
            max_retries=max(0, int(os.getenv("FETCH_RETRIES", "2"))),
            live_refresh_seconds=max(15, int(os.getenv("LIVE_REFRESH_SECONDS", "60"))),
            stale_telemetry_minutes=max(2, int(os.getenv("STALE_TELEMETRY_MIN", "5"))),
            emission_interval_min=int(os.getenv("EMISSION_INTERVAL_MIN", "180")),
            emission_window_start_min=int(os.getenv("EMISSION_WINDOW_START_MIN", "120")),
            emission_window_end_min=int(os.getenv("EMISSION_WINDOW_END_MIN", "240")),
            loot_window_min=int(os.getenv("LOOT_WINDOW_MIN", "30")),
            loot_reminder_min=int(os.getenv("LOOT_REMINDER_MIN", "20")),
            storm_reminder_min=int(os.getenv("STORM_REMINDER_MIN", "20")),
            storm_jitter_min=max(1, int(os.getenv("STORM_JITTER_MIN", "3"))),
            pin_mode=os.getenv("PIN_MODE", "keep_bottom").strip().lower(),
            keep_pinned=_env_bool("KEEP_PINNED", True),
        )

    @property
    def state_file(self) -> Path:
        return self.data_dir / "state.json"


def parse_dt(value: Any) -> datetime | None:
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


def fmt_msk_hm(dt: datetime | None) -> str:
    return dt.astimezone(MSK).strftime("%H:%M") if dt else "—"


def fmt_msk_hms(dt: datetime | None) -> str:
    return dt.astimezone(MSK).strftime("%H:%M:%S") if dt else "—"


def fmt_discord_ts(dt: datetime | None, style: str = "R") -> str:
    return f"<t:{int(dt.timestamp())}:{style}>" if dt else "—"


def default_state() -> dict[str, Any]:
    return {
        "emission": {
            "initialized": False,
            "last_start": None,
            "last_end": None,
            "next_start": None,
            "loot_since": None,
            "history_starts": [],
            "sent_loot": False,
            "sent_loot_20m": False,
            "sent_end": False,
            "last_ok_ts": None,
        },
        "snowstorm": {
            "initialized": False,
            "last_start": None,
            "last_end": None,
            "storm_timer_since": None,
            "history_starts": [],
            "sent_20m": False,
            "sent_end": False,
            "last_ok_ts": None,
        },
        "live_status": {
            "message_id": None,
            "last_signature": None,
            "last_edit_ts": 0.0,
            "needs_reanchor": False,
            "pin_denied": False,
        },
    }


def normalize_state(raw: Any) -> dict[str, Any]:
    base = default_state()
    if not isinstance(raw, dict):
        return base
    for section in ("emission", "snowstorm", "live_status"):
        part = raw.get(section)
        if isinstance(part, dict):
            base[section].update(part)
    base["emission"]["history_starts"] = list(
        base["emission"].get("history_starts") or []
    )[-20:]
    base["snowstorm"]["history_starts"] = list(
        base["snowstorm"].get("history_starts") or []
    )[-25:]
    return base


class StateStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.lock = asyncio.Lock()
        self.data: dict[str, Any] = default_state()

    def load_sync(self) -> dict[str, Any]:
        if not self.path.exists():
            self.data = default_state()
            return self.data
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            self.data = normalize_state(raw)
        except Exception as exc:
            corrupt = self.path.with_suffix(
                f".json.corrupt.{int(datetime.now(timezone.utc).timestamp())}"
            )
            try:
                self.path.replace(corrupt)
            except Exception:
                pass
            print(
                f"[state] Повреждён {self.path}, бэкап -> {corrupt.name} ({type(exc).__name__}: {exc})",
                flush=True,
            )
            self.data = default_state()
        return self.data

    def save_sync(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(f".{self.path.name}.tmp.{os.getpid()}")
        payload = json.dumps(self.data, ensure_ascii=False, indent=2)
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.path)


class HttpForbiddenError(RuntimeError):
    pass


class TelemetryClient:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.session: aiohttp.ClientSession | None = None
        self._error_streaks: dict[str, int] = {}
        self._cooldown_until: dict[str, float] = {}

    async def start(self) -> None:
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            ),
            "Referer": "https://lunar-zone.ru/",
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
        }
        connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300)
        self.session = aiohttp.ClientSession(headers=headers, connector=connector)

    async def close(self) -> None:
        if self.session and not self.session.closed:
            await self.session.close()

    def is_in_cooldown(self, name: str) -> bool:
        loop_now = asyncio.get_running_loop().time()
        return loop_now < self._cooldown_until.get(name, 0.0)

    async def _request_once(
        self, url: str, timeout_sec: float, extra_headers: dict[str, str] | None = None
    ) -> Any:
        assert self.session is not None
        timeout = aiohttp.ClientTimeout(
            total=timeout_sec, connect=10.0, sock_read=timeout_sec
        )
        async with self.session.get(url, timeout=timeout, headers=extra_headers) as resp:
            text = await resp.text()
            if resp.status == 403:
                raise HttpForbiddenError(f"HTTP 403 Forbidden для {url}")
            if resp.status >= 400:
                raise RuntimeError(
                    f"HTTP {resp.status} (CF-RAY={resp.headers.get('CF-RAY', '')}): {text[:160]!r}"
                )
            return json.loads(text)

    async def fetch_json(
        self,
        name: str,
        url: str,
        timeout_sec: float,
        fallback_url: str = "",
    ) -> Any:
        if self.session is None:
            raise RuntimeError("HTTP-сессия не инициализирована")

        loop_now = asyncio.get_running_loop().time()
        if loop_now < self._cooldown_until.get(name, 0.0):
            raise RuntimeError(f"{name} на паузе после блокировки")

        last_exc: Exception | None = None
        urls = [u for u in (url, fallback_url) if u]

        for target_url in urls:
            for attempt in range(self.config.max_retries + 1):
                try:
                    extra = (
                        {"User-Agent": "curl/8.5.0", "Referer": None}
                        if attempt == 1
                        else None
                    )
                    payload = await self._request_once(target_url, timeout_sec, extra)
                    if self._error_streaks.get(name, 0) > 0:
                        print(
                            f"[{name}] Связь восстановлена после {self._error_streaks[name]} ошибок",
                            flush=True,
                        )
                        self._error_streaks[name] = 0
                    self._cooldown_until.pop(name, None)
                    return payload
                except HttpForbiddenError as exc:
                    last_exc = exc
                    break
                except Exception as exc:
                    last_exc = exc
                    if attempt < self.config.max_retries:
                        delay = (1.5 * (2**attempt)) + random.uniform(0.1, 0.7)
                        await asyncio.sleep(delay)

        streak = self._error_streaks.get(name, 0) + 1
        self._error_streaks[name] = streak

        if isinstance(last_exc, HttpForbiddenError):
            cooldown = min(300.0, 60.0 * (2 ** min(streak - 1, 2)))
            self._cooldown_until[name] = loop_now + cooldown
            if streak == 1 or streak % 5 == 0:
                print(
                    f"[{name}] 403 Forbidden — пауза {int(cooldown)}с (подряд {streak})",
                    flush=True,
                )
        elif streak == 1 or streak % 12 == 0:
            detail = f"{type(last_exc).__name__}: {last_exc}" if last_exc else "unknown"
            print(f"[{name}] Ошибка опроса (подряд {streak}): {detail}", flush=True)

        raise last_exc or RuntimeError("Неизвестная ошибка запроса")


def parse_emission(payload: Any) -> dict[str, Any] | None:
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
    return {
        "start": active_start or prev_start,
        "end": prev_end,
        "next_start": next_start,
        "is_active": is_active,
        "api_phase": str(api_phase).strip() if api_phase else None,
    }


def parse_snowstorm_ru(payload: Any) -> dict[str, Any] | None:
    if not isinstance(payload, dict):
        return None
    regions = payload.get("regions")
    src = (
        regions.get("RU")
        if isinstance(regions, dict) and isinstance(regions.get("RU"), dict)
        else payload
    )
    if not isinstance(src, dict):
        return None
    return {
        "active_start": parse_dt(src.get("started_at")),
        "last_start": parse_dt(src.get("last_started_at")),
        "last_end": parse_dt(src.get("last_ended_at")),
    }


def map_api_phase(api_phase: str | None) -> tuple[str, discord.Color] | None:
    if not api_phase:
        return None
    norm = api_phase.strip().lower()
    mapping = {
        "start": ("Начало", discord.Color.gold()),
        "начало": ("Начало", discord.Color.gold()),
        "starting": ("Начало", discord.Color.gold()),
        "danger": ("Опасно", discord.Color.orange()),
        "опасно": ("Опасно", discord.Color.orange()),
        "warning": ("Опасно", discord.Color.orange()),
        "deadly": ("Смертельно", discord.Color.red()),
        "смертельно": ("Смертельно", discord.Color.red()),
        "lethal": ("Смертельно", discord.Color.red()),
        "loot": ("Можно лутать", discord.Color.green()),
        "можно лутать": ("Можно лутать", discord.Color.green()),
        "aftermath": ("Можно лутать", discord.Color.green()),
        "cooldown": ("Можно лутать", discord.Color.green()),
        "safe": ("Выброс закончился, можно передохнуть", discord.Color.blurple()),
        "безопасно": ("Выброс закончился, можно передохнуть", discord.Color.blurple()),
        "none": ("Выброс закончился, можно передохнуть", discord.Color.blurple()),
        "idle": ("Выброс закончился, можно передохнуть", discord.Color.blurple()),
    }
    return mapping.get(norm)


class LiveCardManager:
    def __init__(self, config: Config, store: StateStore, client: discord.Client) -> None:
        self.config = config
        self.store = store
        self.client = client
        self.card_lock = asyncio.Lock()

    async def send_alert(self, channel: discord.abc.Messageable, text: str) -> None:
        await channel.send(text, allowed_mentions=NO_MENTIONS)
        if self.config.pin_mode == "keep_bottom":
            async with self.store.lock:
                self.store.data["live_status"]["needs_reanchor"] = True
                await asyncio.to_thread(self.store.save_sync)

    async def delete_pin_notice(self, channel: discord.abc.Messageable) -> None:
        if not hasattr(channel, "history"):
            return
        for _ in range(3):
            try:
                async for msg in channel.history(limit=10):
                    if msg.type == discord.MessageType.pins_add:
                        await msg.delete()
                        return
            except discord.Forbidden:
                return
            except Exception:
                return
            await asyncio.sleep(1.0)

    async def ensure_pinned(self, msg: discord.Message) -> None:
        if not self.config.keep_pinned:
            return
        live = self.store.data["live_status"]
        if live.get("pin_denied"):
            return
        if not getattr(msg, "pinned", False) and hasattr(msg, "pin"):
            try:
                await msg.pin(reason="Live-статус выбросов и бури")
                await asyncio.sleep(0.5)
                await self.delete_pin_notice(msg.channel)
            except discord.Forbidden:
                async with self.store.lock:
                    live["pin_denied"] = True
                    await asyncio.to_thread(self.store.save_sync)
            except Exception:
                pass

    async def _delete_quietly(self, channel: discord.abc.Messageable, msg_id: int) -> None:
        try:
            old = await channel.fetch_message(int(msg_id))
            await old.delete()
        except Exception:
            pass

    async def _create_card(
        self, channel: discord.abc.Messageable, embed: discord.Embed
    ) -> discord.Message | None:
        live = self.store.data["live_status"]
        old_id = live.get("message_id")
        try:
            msg = await channel.send(embed=embed, silent=True, allowed_mentions=NO_MENTIONS)
            async with self.store.lock:
                live["message_id"] = msg.id
                live["needs_reanchor"] = False
                await asyncio.to_thread(self.store.save_sync)
            await self.ensure_pinned(msg)
            if old_id and int(old_id) != msg.id:
                await self._delete_quietly(channel, int(old_id))
            return msg
        except Exception as exc:
            print(f"[live] Ошибка создания карточки: {type(exc).__name__}: {exc}", flush=True)
            return None

    async def _get_or_create_card(
        self, channel: discord.abc.Messageable, embed: discord.Embed
    ) -> discord.Message | None:
        live = self.store.data["live_status"]
        if self.config.pin_mode == "keep_bottom" and live.get("needs_reanchor"):
            return await self._create_card(channel, embed)

        msg_id = live.get("message_id")
        if msg_id:
            try:
                msg = await channel.fetch_message(int(msg_id))
                await self.ensure_pinned(msg)
                return msg
            except Exception:
                pass

        if self.client.user is not None and hasattr(channel, "history"):
            try:
                async for msg in channel.history(limit=15):
                    if msg.author.id == self.client.user.id and msg.embeds:
                        title = msg.embeds[0].title or ""
                        if "Live-статус" in title or "505 • Зона RU" in title:
                            async with self.store.lock:
                                live["message_id"] = msg.id
                                await asyncio.to_thread(self.store.save_sync)
                            await self.ensure_pinned(msg)
                            return msg
            except Exception:
                pass

        return await self._create_card(channel, embed)

    def _compute_emission_phase(
        self,
        now: datetime,
        start: datetime | None,
        end: datetime | None,
        em: dict[str, Any],
        api_phase: str | None,
        is_active: bool,
    ) -> tuple[str, discord.Color]:
        loot_since = parse_dt(em.get("loot_since"))
        loot_window = timedelta(minutes=self.config.loot_window_min)
        if loot_since is not None and now < loot_since + loot_window:
            return "Можно лутать", discord.Color.green()
        if start is not None and now - start > timedelta(hours=2):
            return "Выброс закончился, можно передохнуть", discord.Color.blurple()
        mapped = map_api_phase(api_phase)
        if mapped:
            name, color = mapped
            if name == "Можно лутать" and em.get("sent_end"):
                return "Выброс закончился, можно передохнуть", discord.Color.blurple()
            return name, color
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
        if not em.get("sent_end") and (
            is_active or (end and now >= end and now < end + loot_window)
        ):
            return "Можно лутать", discord.Color.green()
        return "Выброс закончился, можно передохнуть", discord.Color.blurple()

    def _compute_expected_window(
        self,
        now: datetime,
        api_next: datetime | None,
        last_start: datetime | None,
        last_end: datetime | None,
    ) -> tuple[datetime | None, datetime | None]:
        if api_next is not None and api_next > now - timedelta(minutes=15):
            return api_next - timedelta(minutes=10), api_next + timedelta(minutes=20)
        base = last_end or last_start
        if base is None:
            return None, None
        win_start = base + timedelta(minutes=self.config.emission_window_start_min)
        win_end = base + timedelta(minutes=self.config.emission_window_end_min)
        step = timedelta(
            minutes=max(
                self.config.emission_window_end_min,
                self.config.emission_interval_min,
                60,
            )
        )
        while win_end < now - timedelta(minutes=15):
            win_start += step
            win_end += step
        return win_start, win_end

    async def sync(self, channel: discord.abc.Messageable, snapshot: dict[str, Any]) -> None:
        async with self.card_lock:
            now = datetime.now(timezone.utc)
            em = self.store.data["emission"]
            storm = self.store.data["snowstorm"]
            live = self.store.data["live_status"]

            em_start = parse_dt(snapshot.get("emission_start")) or parse_dt(em.get("last_start"))
            em_end = parse_dt(snapshot.get("emission_end")) or parse_dt(em.get("last_end"))
            em_next = parse_dt(snapshot.get("emission_next_start")) or parse_dt(em.get("next_start"))
            em_phase, em_color = self._compute_emission_phase(
                now,
                em_start,
                em_end,
                em,
                snapshot.get("emission_api_phase"),
                bool(snapshot.get("emission_active")),
            )
            exp_from, exp_to = self._compute_expected_window(now, em_next, em_start, em_end)

            storm_start = parse_dt(snapshot.get("storm_start")) or parse_dt(storm.get("last_start"))
            storm_end = parse_dt(snapshot.get("storm_end")) or parse_dt(storm.get("last_end"))
            storm_active = bool(snapshot.get("storm_active"))
            storm_status = "Идёт" if storm_active else "Бури нет"

            notes: list[str] = []
            em_last_ok = parse_dt(em.get("last_ok_ts"))
            if em_last_ok and (now - em_last_ok) > timedelta(minutes=self.config.stale_telemetry_minutes):
                notes.append(f"выброс ок {fmt_discord_ts(em_last_ok, 'R')}")
            storm_last_ok = parse_dt(storm.get("last_ok_ts"))
            if storm_last_ok and (now - storm_last_ok) > timedelta(minutes=self.config.stale_telemetry_minutes):
                notes.append(f"буря ок {fmt_discord_ts(storm_last_ok, 'R')}")
            stale_note = f" • {' / '.join(notes)}" if notes else ""

            view = {
                "em_phase": em_phase,
                "em_start": em_start.isoformat() if em_start else None,
                "exp_from": exp_from.isoformat() if exp_from else None,
                "exp_to": exp_to.isoformat() if exp_to else None,
                "storm_status": storm_status,
                "storm_start": storm_start.isoformat() if storm_start else None,
                "storm_end": storm_end.isoformat() if storm_end else None,
                "stale_note": stale_note,
            }
            signature = json.dumps(view, sort_keys=True, ensure_ascii=False)
            now_ts = asyncio.get_running_loop().time()
            changed = signature != live.get("last_signature")
            stale_refresh = (now_ts - float(live.get("last_edit_ts", 0.0))) >= self.config.live_refresh_seconds
            needs_reanchor = self.config.pin_mode == "keep_bottom" and bool(live.get("needs_reanchor"))

            if not changed and not stale_refresh and not needs_reanchor:
                return

            expected_line = (
                f"{fmt_msk_hm(exp_from)}–{fmt_msk_hm(exp_to)} МСК"
                if (exp_from and exp_to)
                else "—"
            )
            embed = discord.Embed(
                title="📡 505 • Зона RU — Live-статус",
                color=discord.Color.teal() if storm_active else em_color,
                timestamp=now,
            )
            embed.add_field(
                name="☢️ Выброс",
                value=(
                    f"**Статус:** {em_phase}\n"
                    f"**Последний выброс:** {fmt_msk_hm(em_start)} МСК ({fmt_discord_ts(em_start, 'R')})\n"
                    f"**Ожидается:** {expected_line}"
                ),
                inline=False,
            )
            embed.add_field(
                name="❄️ Снежная буря",
                value=(
                    f"**Статус:** {storm_status}\n"
                    f"**Последняя буря:** {fmt_msk_hm(storm_start)} МСК ({fmt_discord_ts(storm_end or storm_start, 'R')})\n"
                    f"**Интервал:** между бурями 70–71 минута"
                ),
                inline=False,
            )
            embed.set_footer(
                text=f"Окно выброса: +2–4 ч от конца прошлого • алерты в ленте{stale_note}"
            )

            msg = await self._get_or_create_card(channel, embed)
            if msg is None:
                return

            try:
                await msg.edit(embed=embed, allowed_mentions=NO_MENTIONS)
                async with self.store.lock:
                    live["last_signature"] = signature
                    live["last_edit_ts"] = now_ts
                    live["needs_reanchor"] = False
                    await asyncio.to_thread(self.store.save_sync)
            except discord.NotFound:
                async with self.store.lock:
                    live["message_id"] = None
                    await asyncio.to_thread(self.store.save_sync)
            except Exception as exc:
                print(f"[live] Ошибка обновления карточки: {type(exc).__name__}: {exc}", flush=True)


class BotApp:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.store = StateStore(config.state_file)
        self.telemetry = TelemetryClient(config)
        intents = discord.Intents.default()
        self.client = discord.Client(intents=intents)
        self.cards = LiveCardManager(config, self.store, self.client)
        self.snapshot: dict[str, Any] = {}
        self._tasks_started = False
        self._stop_event = asyncio.Event()

        self.client.event(self.on_ready)
        self.client.event(self.on_message)

    async def on_message(self, message: discord.Message) -> None:
        if (
            message.channel.id == self.config.channel_id
            and message.type == discord.MessageType.pins_add
        ):
            try:
                await message.delete()
            except Exception as exc:
                print(f"[live] Не удалось удалить pins_add: {type(exc).__name__}: {exc}", flush=True)

    async def on_ready(self) -> None:
        print(f"Бот запущен как {self.client.user} (ID: {self.client.user.id})", flush=True)
        if not self._tasks_started:
            self._tasks_started = True
            self.client.loop.create_task(self.watcher_loop())

    async def step_emission(
        self, channel: discord.abc.Messageable, payload: Any, now: datetime
    ) -> None:
        parsed = parse_emission(payload)
        if parsed is None:
            return

        em = self.store.data["emission"]
        start = parsed["start"]
        end = parsed["end"]
        start_iso = start.isoformat() if start else None
        end_iso = end.isoformat() if end else None

        self.snapshot.update(
            {
                "emission_start": start_iso,
                "emission_end": end_iso,
                "emission_next_start": parsed["next_start"].isoformat() if parsed["next_start"] else None,
                "emission_api_phase": parsed["api_phase"],
                "emission_active": parsed["is_active"],
            }
        )

        loot_window = timedelta(minutes=self.config.loot_window_min)
        loot_reminder = timedelta(minutes=self.config.loot_reminder_min)
        alerts: list[str] = []

        async with self.store.lock:
            em["last_ok_ts"] = now.isoformat()
            if parsed["next_start"] is not None:
                em["next_start"] = parsed["next_start"].isoformat()

            if not em.get("initialized"):
                em["initialized"] = True
                em["last_start"] = start_iso
                em["last_end"] = end_iso
                em["sent_loot"] = True
                em["sent_loot_20m"] = True
                em["sent_end"] = True
                em["loot_since"] = end.isoformat() if (end and now < end + loot_window) else None
                if start_iso and start_iso not in em["history_starts"]:
                    em["history_starts"].append(start_iso)
                await asyncio.to_thread(self.store.save_sync)
                print(f"[emission] Инициализация: start={start_iso}, end={end_iso}", flush=True)
            else:
                start_changed = start is not None and start_iso != em.get("last_start")
                end_changed = end is not None and end_iso != em.get("last_end")

                if start_changed:
                    em["last_start"] = start_iso
                    em["loot_since"] = None
                    em["sent_loot"] = False
                    em["sent_loot_20m"] = False
                    em["sent_end"] = False
                    if start_iso and start_iso not in em["history_starts"]:
                        em["history_starts"].append(start_iso)
                        em["history_starts"] = em["history_starts"][-20:]
                    if end_changed:
                        em["last_end"] = end_iso
                    await asyncio.to_thread(self.store.save_sync)
                    alerts.append("☢️ **Выброс начался**")

                loot_since = parse_dt(em.get("loot_since"))
                entered_loot = (parsed["api_phase"] or "").strip().lower() in {
                    "loot",
                    "можно лутать",
                    "aftermath",
                    "cooldown",
                } or (end is not None and now >= end and now < end + loot_window)

                if loot_since is None and entered_loot and not em.get("sent_end"):
                    loot_since = end if (end is not None and now >= end) else now
                    em["loot_since"] = loot_since.isoformat()
                    await asyncio.to_thread(self.store.save_sync)

                if loot_since is not None and not em.get("sent_loot"):
                    em["sent_loot"] = True
                    await asyncio.to_thread(self.store.save_sync)
                    alerts.append("🏃 **Бегом за артефактами**")

                if (
                    loot_since is not None
                    and not em.get("sent_loot_20m")
                    and not em.get("sent_end")
                    and now >= loot_since + loot_reminder
                ):
                    em["sent_loot_20m"] = True
                    await asyncio.to_thread(self.store.save_sync)
                    alerts.append("⏱️ **20 минут с начала окна лута**")

                if loot_since is not None and now >= loot_since + loot_window:
                    should_send_end = not em.get("sent_end")
                    if end_changed:
                        em["last_end"] = end_iso
                    em["loot_since"] = None
                    em["sent_end"] = True
                    await asyncio.to_thread(self.store.save_sync)
                    if should_send_end:
                        alerts.append("✅ **Выброс закончился, можно передохнуть**")

        for text in alerts:
            await self.cards.send_alert(channel, text)
        await self.cards.sync(channel, self.snapshot)

    async def step_snowstorm(
        self, channel: discord.abc.Messageable, payload: Any, now: datetime
    ) -> None:
        parsed = parse_snowstorm_ru(payload)
        if parsed is None:
            return

        storm = self.store.data["snowstorm"]
        active_start = parsed["active_start"]
        last_start = parsed["last_start"]
        last_end = parsed["last_end"]
        effective_start = active_start or last_start

        start_iso = effective_start.isoformat() if effective_start else None
        end_iso = last_end.isoformat() if last_end else None

        self.snapshot.update(
            {
                "storm_start": start_iso,
                "storm_end": end_iso,
                "storm_active": active_start is not None,
            }
        )

        jitter = timedelta(minutes=self.config.storm_jitter_min)
        reminder = timedelta(minutes=self.config.storm_reminder_min)
        alerts: list[str] = []

        async with self.store.lock:
            storm["last_ok_ts"] = now.isoformat()
            if not storm.get("initialized"):
                storm["initialized"] = True
                storm["last_start"] = start_iso
                storm["last_end"] = end_iso
                storm["storm_timer_since"] = now.isoformat() if active_start else None
                storm["sent_20m"] = True
                storm["sent_end"] = True
                if start_iso and start_iso not in storm["history_starts"]:
                    storm["history_starts"].append(start_iso)
                await asyncio.to_thread(self.store.save_sync)
                print(f"[snowstorm] Инициализация RU: start={start_iso}, end={end_iso}", flush=True)
            else:
                prev_start = parse_dt(storm.get("last_start"))
                if effective_start is not None and start_iso != storm.get("last_start"):
                    is_forward = prev_start is None or (effective_start - prev_start) >= jitter
                    is_unseen = start_iso not in storm["history_starts"]
                    already_finished = last_end is not None and last_end >= effective_start
                    is_fresh = (now - effective_start) < timedelta(minutes=25)

                    if is_forward and is_unseen and not already_finished and is_fresh:
                        storm["last_start"] = start_iso
                        storm["storm_timer_since"] = now.isoformat()
                        storm["sent_20m"] = False
                        storm["sent_end"] = False
                        storm["history_starts"].append(start_iso)
                        storm["history_starts"] = storm["history_starts"][-25:]
                        await asyncio.to_thread(self.store.save_sync)
                        alerts.append(
                            f"❄️ **Снежная буря началась.** (время начала: {fmt_msk_hms(effective_start)} МСК)"
                        )
                    elif (
                        prev_start is not None
                        and effective_start > prev_start
                        and (effective_start - prev_start) < jitter
                    ):
                        storm["last_start"] = start_iso
                        await asyncio.to_thread(self.store.save_sync)

                timer_since = parse_dt(storm.get("storm_timer_since"))
                if (
                    timer_since is not None
                    and not storm.get("sent_20m")
                    and not storm.get("sent_end")
                    and now >= timer_since + reminder
                ):
                    storm["sent_20m"] = True
                    await asyncio.to_thread(self.store.save_sync)
                    alerts.append("⏳ **До конца снежной бури осталось ~10 минут.**")

                if (
                    last_end is not None
                    and end_iso != storm.get("last_end")
                    and not storm.get("sent_end")
                    and (effective_start is None or last_end >= effective_start)
                ):
                    storm["last_end"] = end_iso
                    storm["storm_timer_since"] = None
                    storm["sent_end"] = True
                    await asyncio.to_thread(self.store.save_sync)
                    alerts.append(
                        f"✅ **Снежная буря закончилась.** (окончание: {fmt_msk_hms(last_end)} МСК)"
                    )

        for text in alerts:
            await self.cards.send_alert(channel, text)
        await self.cards.sync(channel, self.snapshot)

    async def _poll_loop(
        self,
        name: str,
        url: str,
        interval: int,
        timeout: float,
        step_fn: Any,
        fallback_url: str = "",
        initial_delay: float = 0.0,
    ) -> None:
        if not url:
            print(f"[{name}] URL не задан — опрос выключен", flush=True)
            return
        print(
            f"[{name}] Опрос запущен: {url} (интервал {interval}с, таймаут {timeout}с)",
            flush=True,
        )
        if initial_delay > 0:
            await asyncio.sleep(initial_delay)

        channel = self.client.get_channel(self.config.channel_id) or await self.client.fetch_channel(
            self.config.channel_id
        )
        while not self.client.is_closed() and not self._stop_event.is_set():
            try:
                payload = await self.telemetry.fetch_json(
                    name, url, timeout, fallback_url=fallback_url
                )
                await step_fn(channel, payload, datetime.now(timezone.utc))
            except Exception:
                await self.cards.sync(channel, self.snapshot)
            await asyncio.sleep(interval)

    async def watcher_loop(self) -> None:
        await self.client.wait_until_ready()
        self.store.load_sync()
        self.snapshot = {
            "emission_start": self.store.data["emission"].get("last_start"),
            "emission_end": self.store.data["emission"].get("last_end"),
            "emission_next_start": self.store.data["emission"].get("next_start"),
            "emission_api_phase": None,
            "emission_active": False,
            "storm_start": self.store.data["snowstorm"].get("last_start"),
            "storm_end": self.store.data["snowstorm"].get("last_end"),
            "storm_active": False,
        }
        await self.telemetry.start()
        try:
            await asyncio.gather(
                self._poll_loop(
                    "emission",
                    self.config.emission_url,
                    self.config.poll_interval,
                    self.config.emission_timeout,
                    self.step_emission,
                    initial_delay=0.0,
                ),
                self._poll_loop(
                    "snowstorm",
                    self.config.snowstorm_url,
                    self.config.snowstorm_poll_interval,
                    self.config.snowstorm_timeout,
                    self.step_snowstorm,
                    fallback_url=self.config.snowstorm_fallback_url,
                    initial_delay=2.0,
                ),
            )
        finally:
            await self.telemetry.close()

    def run(self) -> None:
        if not self.config.token or not self.config.channel_id:
            raise RuntimeError("Не заданы DISCORD_TOKEN или CHANNEL_ID.")

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._stop_event.set)
            except NotImplementedError:
                pass

        try:
            loop.run_until_complete(self.client.start(self.config.token))
        finally:
            loop.run_until_complete(self.telemetry.close())
            if not self.client.is_closed():
                loop.run_until_complete(self.client.close())
            loop.close()


if __name__ == "__main__":
    BotApp(Config.from_env()).run()
