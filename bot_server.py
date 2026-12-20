"""TradingView RSI touch and legacy SMT alerts to Telegram. No trade execution."""
from __future__ import annotations

import asyncio
import hmac
import hashlib
import json
import logging
import os
import re
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager, closing
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

import httpx
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, ValidationError

LOG = logging.getLogger("m15_mss_monitor")
logging.basicConfig(level=logging.INFO)
# The HTTP client logs the complete Telegram API URL at INFO level,
# which would expose the bot token in hosting logs.
logging.getLogger("httpx").setLevel(logging.WARNING)
PAIRS = ("XAUUSD", "NASDAQ", "BTCUSD", "EURUSD", "USDJPY", "EURJPY")
NEW_YORK_TZ = ZoneInfo("America/New_York")
STATUS_BUTTON = "📊 RSI Status"
AUDIT_BUTTON = "📋 RSI Event Audit"
BOT_USERNAME = "rsi_signaller_bot"
SIGNAL_RETENTION_MS = 24 * 60 * 60 * 1000
STATUS_KEYBOARD = {
    "keyboard": [[{"text": STATUS_BUTTON}], [{"text": AUDIT_BUTTON}]],
    "resize_keyboard": True,
    "one_time_keyboard": False,
    "is_persistent": True,
}



class SweepEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event: Literal["M15_MSS_LIQUIDITY_SWEEP"]
    event_id: str = Field(min_length=10, max_length=512)
    main: str = Field(min_length=3, max_length=90, pattern=r"^[A-Za-z0-9_.!:/-]+$")
    follower: str = Field(min_length=3, max_length=90, pattern=r"^[A-Za-z0-9_.!:/-]+$")
    side: Literal["BSL", "SSL"]
    status: Literal["A_ONLY", "B_ONLY", "BOTH", "A_PEER_UNKNOWN", "B_PEER_UNKNOWN"]
    event_time: int = Field(gt=1500000000000)
    time_et: str = Field(min_length=19, max_length=19)
    main_level: float = Field(gt=0, allow_inf_nan=False)
    follower_level: float = Field(gt=0, allow_inf_nan=False)

    def check_logic(self) -> None:
        now = int(time.time() * 1000)
        if not now - SIGNAL_RETENTION_MS < self.event_time <= now + 120000:
            raise ValueError("event timestamp outside live window")
        if self.main == self.follower or ":" not in self.main or ":" not in self.follower:
            raise ValueError("invalid pair")
        bits = self.event_id.split("|")
        if len(bits) != 5 or bits[:3] != [self.main, self.follower, self.side]:
            raise ValueError("invalid event identity")
        if not all(x.isdigit() and 1500000000000 < int(x) <= self.event_time for x in bits[3:]):
            raise ValueError("invalid liquidity timestamps")
        dt = datetime.fromtimestamp(self.event_time / 1000, tz=timezone.utc).astimezone(NEW_YORK_TZ)
        if self.time_et != dt.strftime("%Y-%m-%d %H:%M:%S"):
            raise ValueError("inconsistent Eastern timestamp")


def env_required(name: str, min_len: int) -> str:
    value = os.getenv(name, "").strip()
    if len(value) < min_len or "REPLACE" in value:
        raise RuntimeError(f"Set {name} to a genuine value (min {min_len} characters)")
    return value


class Config:
    def __init__(self) -> None:
        self.telegram_token = (os.getenv("TELEGRAM_BOT_TOKEN") or os.getenv("token", "")).strip()
        self.telegram_webhook_secret = env_required("TELEGRAM_WEBHOOK_SECRET", 16)
        self.tradingview_webhook_secret = env_required("TRADINGVIEW_WEBHOOK_SECRET", 24)
        self.pairing_code = env_required("PAIRING_CODE", 16)
        self.database_path = Path(os.getenv("DATABASE_PATH", "./fx_rsi.sqlite3"))
        self.stale_after_minutes = max(10, int(os.getenv("STALE_AFTER_MINUTES", "20")))


config: Config | None = None
telegram_ready = False


def db_connect() -> sqlite3.Connection:
    assert config is not None
    config.database_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(config.database_path), timeout=10)
    connection.row_factory = sqlite3.Row
    return connection


def initialize_db() -> None:
    with closing(db_connect()) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS authorized_chats (
                chat_id INTEGER PRIMARY KEY,
                paired_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS outbox (
                id TEXT PRIMARY KEY,
                chat_id INTEGER NOT NULL,
                body TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                available_at REAL NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS smt_events (
                event_id TEXT PRIMARY KEY,
                event_time INTEGER NOT NULL,
                main TEXT NOT NULL,
                follower TEXT NOT NULL,
                side TEXT NOT NULL,
                status TEXT NOT NULL,
                main_level REAL NOT NULL,
                follower_level REAL NOT NULL,
                body TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS smt_event_time_idx ON smt_events(event_time);
            CREATE TABLE IF NOT EXISTS rsi_touch_events_v3 (
                event_id TEXT PRIMARY KEY,
                event_time INTEGER NOT NULL,
                body TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS rsi_touch_time_idx ON rsi_touch_events_v3(event_time);
            """
        )
        # Retire pending old-model events; keep delivered messages and pairing records.
        conn.execute("DELETE FROM outbox WHERE id LIKE 'adx:%' OR id LIKE 'maer:%' OR id LIKE 'rsi:%' OR id LIKE 'h1double:%' OR id LIKE 'replay:%' OR id LIKE 'delete_signal:%' OR id LIKE 'status:%'")
        # Keep previously paired users, including upgraded legacy accounts.
        old_owner = conn.execute(
            "SELECT value FROM settings WHERE key='paired_chat'"
        ).fetchone()
        if old_owner:
            conn.execute(
                "INSERT OR IGNORE INTO authorized_chats(chat_id,paired_at) VALUES(?,?)",
                (int(old_owner["value"]), int(time.time())),
            )
        conn.commit()


def authorized_chats(conn: sqlite3.Connection) -> list[int]:
    return [int(row["chat_id"]) for row in conn.execute(
        "SELECT chat_id FROM authorized_chats ORDER BY paired_at,chat_id"
    ).fetchall()]


def is_authorized(conn: sqlite3.Connection, chat_id: int) -> bool:
    return conn.execute(
        "SELECT 1 FROM authorized_chats WHERE chat_id=?", (chat_id,)
    ).fetchone() is not None


def paired_chat(conn: sqlite3.Connection) -> int | None:
    chats = authorized_chats(conn)
    return chats[0] if chats else None


def enqueue(conn: sqlite3.Connection, unique_id: str, chat_id: int, body: str) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO outbox(id,chat_id,body,available_at) VALUES(?,?,?,?)",
        (unique_id, chat_id, body, time.time()),
    )


def format_sweep(item: SweepEvent) -> str:
    a, b = item.main.split(":")[-1], item.follower.split(":")[-1]
    dt = datetime.fromtimestamp(item.event_time / 1000, tz=timezone.utc).astimezone(NEW_YORK_TZ)
    states = {
        "A_ONLY": f"{a} swept | {b} untouched",
        "B_ONLY": f"{b} swept | {a} untouched",
        "BOTH": f"{a} & {b} swept — no SMT",
        "A_PEER_UNKNOWN": f"{a} swept | {b} data unavailable",
        "B_PEER_UNKNOWN": f"{b} swept | {a} data unavailable",
    }
    tag = "Potential SMT" if item.status in ("A_ONLY", "B_ONLY") else "Liquidity sweep"
    return f"{a} / {b} — {item.side} | M15\n{states[item.status]}\n{tag} — {dt:%Y-%m-%d %H:%M} ET"


def accept_sweep(item: SweepEvent) -> bool:
    item.check_logic()
    body = format_sweep(item)
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        inserted = conn.execute(
            "INSERT OR IGNORE INTO smt_events VALUES (?,?,?,?,?,?,?,?,?)",
            (item.event_id, item.event_time, item.main, item.follower, item.side,
             item.status, item.main_level, item.follower_level, body),
        ).rowcount
        if inserted:
            for chat_id in authorized_chats(conn):
                enqueue(conn, f"smt:{item.event_time}:{item.event_id}:{chat_id}", chat_id, body)
        conn.commit()
    if inserted:
        LOG.info("M15 sweep accepted side=%s status=%s", item.side, item.status)
    return bool(inserted)


RSI_TEXT_PATTERN = re.compile(
    r"(?P<ticker>[A-Za-z0-9_.!:/&+\-]{1,90}),\s*"
    r"(?P<tf>1|2|3|4|5|15|60),\s*"
    r"(?P<event>RSI 70 OVERBOUGHT|RSI 30 OVERSOLD),\s*"
    r"(?P<time>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d{1,3})?) ET"
)


def parse_rsi_alert(raw: str) -> tuple[str, int, str]:
    match = RSI_TEXT_PATTERN.fullmatch(raw.strip())
    if match is None:
        raise ValueError("Invalid RSI touch alert")
    timestamp = datetime.fromisoformat(match["time"])
    now = int(time.time() * 1000)
    # Resolve the fall-back hour with the live window; reject nonexistent times.
    possible = []
    for fold in (0, 1):
        candidate = timestamp.replace(tzinfo=NEW_YORK_TZ, fold=fold)
        if candidate.astimezone(timezone.utc).astimezone(NEW_YORK_TZ).replace(tzinfo=None) == timestamp:
            possible.append(int(candidate.timestamp() * 1000))
    valid = [ms for ms in possible if now - SIGNAL_RETENTION_MS < ms <= now + 120000]
    if not valid:
        raise ValueError("RSI timestamp outside live window")
    event_time = min(valid, key=lambda ms: abs(ms - now))
    body = f'{match["ticker"]}, {match["tf"]}, {match["event"]}, {match["time"]} ET'
    event_id = hashlib.sha256(body.encode("utf-8")).hexdigest()
    return event_id, event_time, body


def record_rsi_event(event_id: str, event_time: int, body: str) -> bool:
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        inserted = conn.execute(
            "INSERT OR IGNORE INTO rsi_touch_events_v3(event_id,event_time,body) VALUES(?,?,?)",
            (event_id, event_time, body),
        ).rowcount
        if inserted:
            for chat_id in authorized_chats(conn):
                enqueue(conn, f"rsi3:{event_time}:{event_id}:{chat_id}", chat_id, body)
        conn.commit()
    if inserted:
        LOG.info("RSI alert accepted")
    return bool(inserted)


SCANNER_SYMBOLS = {"EURUSD", "USDJPY", "EURJPY", "USDCAD", "EURGBP", "XAUUSD"}
SCANNER_TEXT_PATTERN = re.compile(
    r"(?P<symbol>[A-Z]{6}),\s*(?P<side>BUY|SELL),\s*(?P<time>(?:[01]\d|2[0-3]):[0-5]\d) ET"
)


class TurtleSoupEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    symbol: str
    side: Literal["BUY", "SELL"]
    time: str = Field(pattern=r"^(?:[01]\d|2[0-3]):[0-5]\d$")
    timezone: Literal["ET"]
    timestamp: int = Field(gt=1500000000000)
    event_id: str = Field(min_length=10, max_length=120)

    def parsed(self) -> tuple[str, int, str]:
        now = int(time.time_ns() / 1_000_000)
        if self.symbol not in SCANNER_SYMBOLS:
            raise ValueError("Unknown scanner instrument")
        if not now - SIGNAL_RETENTION_MS < self.timestamp <= now + 120000:
            raise ValueError("Scanner timestamp outside live window")
        dt = datetime.fromtimestamp(self.timestamp / 1000, tz=timezone.utc).astimezone(NEW_YORK_TZ)
        if dt.strftime("%H:%M") != self.time:
            raise ValueError("Inconsistent scanner Eastern timestamp")
        parts = self.event_id.split(":")
        if len(parts) != 3 or parts[0] != self.symbol or parts[1] != str(self.timestamp) or not parts[2].isdigit():
            raise ValueError("Invalid scanner event identity")
        event_id = hashlib.sha256(("turtle-soup:" + self.event_id).encode("utf-8")).hexdigest()
        body = f"{self.symbol}, {self.side}, {self.time} ET"
        return event_id, self.timestamp, body


def accept_rsi_alert(raw: str) -> bool:
    match = SCANNER_TEXT_PATTERN.fullmatch(raw.strip())
    if match is None:
        return record_rsi_event(*parse_rsi_alert(raw))
    if match["symbol"] not in SCANNER_SYMBOLS:
        raise ValueError("Unknown scanner instrument")
    # Text mode deliberately has no event ID and includes only HH:mm.
    # Assign a fresh delivery ID for each received alert so that legitimate
    # repeated signals within one minute are preserved. JSON mode is the
    # recommended interface for retry-safe deduplication.
    now = datetime.now(NEW_YORK_TZ)
    minute = datetime.strptime(match["time"], "%H:%M")
    dt = now.replace(hour=minute.hour, minute=minute.minute, second=0, microsecond=0)
    if dt > now + timedelta(minutes=2):
        dt -= timedelta(days=1)
    event_time = int(dt.timestamp() * 1000)
    body = f'{match["symbol"]}, {match["side"]}, {match["time"]} ET'
    return record_rsi_event(uuid.uuid4().hex, event_time, body)


def signal_audit() -> str:
    cutoff = int(time.time() * 1000) - SIGNAL_RETENTION_MS
    with closing(db_connect()) as conn:
        rows = conn.execute("SELECT body FROM rsi_touch_events_v3 WHERE event_time >= ? ORDER BY event_time DESC LIMIT 12", (cutoff,)).fetchall()
    return "\n\n".join(row["body"] for row in rows) if rows else "No RSI alerts in the last 24h."


def current_status() -> str:
    with closing(db_connect()) as conn:
        row = conn.execute("SELECT body FROM rsi_touch_events_v3 ORDER BY event_time DESC LIMIT 1").fetchone()
    return "RSI Signaller\nLast received event:\n" + (row["body"] if row else "None yet. Enable the new TradingView alert.")


def handle_telegram_update(data: dict) -> None:
    """Every private-chat request yields one replaceable status and hides the request."""
    update_id = data.get("update_id")
    msg = data.get("message")
    if not isinstance(update_id, int) or not isinstance(msg, dict):
        return
    chat = msg.get("chat") or {}
    if chat.get("type") not in ("private", None):
        return
    chat_id = chat.get("id")
    message_id = msg.get("message_id")
    text = msg.get("text")
    if not isinstance(chat_id, int) or not isinstance(message_id, int):
        return
    if not isinstance(text, str) or not text.strip():
        return
    parts = text.strip().split(maxsplit=1)
    command = parts[0].split("@")[0].lower()
    arg = parts[1].strip() if len(parts) > 1 else ""
    assert config is not None

    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        authorized = is_authorized(conn, chat_id)
        category = command if command in ("/start", "/ping", "/status", "/help") else "other"
        LOG.info("Telegram command=%s authorized=%s", category, authorized)

        if command == "/start" and hmac.compare_digest(arg, config.pairing_code):
            if not authorized:
                count = conn.execute("SELECT COUNT(*) FROM authorized_chats").fetchone()[0]
                if count >= 7:
                    body = "All seven authorized user slots are occupied. Contact the bot administrator."
                else:
                    conn.execute(
                        "INSERT INTO authorized_chats(chat_id,paired_at) VALUES(?,?)",
                        (chat_id, int(time.time())),
                    )
                    authorized = True
                    body = "Connected. You are an authorized user.\\n" + current_status()
                    LOG.info("Telegram pairing accepted; authorized_users=%d", count + 1)
            else:
                body = "Already connected.\\n" + current_status()
        elif not authorized:
            body = ("This Telegram chat is not paired. Send your private "
                    "pairing command: /start YOUR_PRIVATE_CODE")
        elif command == "/audit" or text.strip() in (AUDIT_BUTTON, "📋 RSI Event Audit", "📋 ADX Event Audit"):
            body = signal_audit()
        elif command == "/scan" or text.strip() == "🔎 Scan Last 24h":
            body = "Historical scanning is unavailable. Use the RSI Event Audit for recent received signals."
        else:
            # The Current Status button and /status preserve existing behavior.
            body = current_status()

        # The worker sends this report first; only then it deletes the
        # incoming user message, so no request remains visible in chat.
        enqueue(conn, f"status:{update_id}:req:{message_id}", chat_id, body)
        conn.commit()


async def delivery_worker() -> None:
    """Send replaceable status reports and retain delivered trading signals."""
    assert config is not None
    endpoint = f"https://api.telegram.org/bot{config.telegram_token}"
    async with httpx.AsyncClient(timeout=8) as client:
        while True:
            try:
                with closing(db_connect()) as conn:
                    rows = conn.execute(
                        "SELECT id,chat_id,body,attempts FROM outbox "
                        "WHERE available_at <= ? ORDER BY available_at,id LIMIT 20",
                        (time.time(),),
                    ).fetchall()
                for row in rows:
                    task_id = row["id"]
                    is_delete = task_id.startswith(
                        ("delete:", "delete_request:", "delete_replay:")
                    )
                    is_status = task_id.startswith("status:")
                    is_signal = task_id.startswith(("smt:", "rsi3:"))
                    try:
                        if is_delete:
                            response = await client.post(
                                endpoint + "/deleteMessage",
                                json={"chat_id": row["chat_id"],
                                      "message_id": int(row["body"])},
                            )
                            if response.status_code == 400:
                                # Telegram disallows deletion in certain situations
                                # (e.g. messages >48h). Avoid infinite retry loops.
                                LOG.warning("Telegram cannot delete this tracked message (400).")
                            else:
                                response.raise_for_status()
                                if not response.json().get("ok"):
                                    raise RuntimeError("Telegram deletion returned not-ok")
                            with closing(db_connect()) as conn:
                                conn.execute("DELETE FROM outbox WHERE id=?", (task_id,))
                                conn.commit()
                            continue

                        event_time_ms = None
                        if is_signal:
                            # Older queued events should never be delivered as
                            # fresh signals once their 24-hour window is over.
                            event_time_ms = int(task_id.split(":")[1])
                            if event_time_ms + SIGNAL_RETENTION_MS <= int(time.time() * 1000):
                                with closing(db_connect()) as conn:
                                    conn.execute("DELETE FROM outbox WHERE id=?", (task_id,))
                                    conn.commit()
                                continue

                        payload = {"chat_id": row["chat_id"], "text": row["body"]}
                        if is_status:
                            with closing(db_connect()) as conn:
                                if is_authorized(conn, row["chat_id"]):
                                    payload["reply_markup"] = STATUS_KEYBOARD

                        response = await client.post(endpoint + "/sendMessage", json=payload)
                        response.raise_for_status()
                        result = response.json()
                        if not result.get("ok"):
                            raise RuntimeError("Telegram send returned not-ok")

                        message_id = result.get("result", {}).get("message_id")
                        if not isinstance(message_id, int):
                            raise RuntimeError("Telegram response missing message_id")

                        with closing(db_connect()) as conn:
                            conn.execute("BEGIN IMMEDIATE")
                            if is_status:
                                key = "last_status_message:" + str(row["chat_id"])
                                old = conn.execute(
                                    "SELECT value FROM settings WHERE key=?", (key,)
                                ).fetchone()
                                conn.execute(
                                    """INSERT INTO settings(key,value) VALUES(?,?)
                                       ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
                                    (key, str(message_id)),
                                )
                                if old and old["value"] != str(message_id):
                                    old_id = int(old["value"])
                                    enqueue(conn, f"delete:{row['chat_id']}:{old_id}",
                                            row["chat_id"], str(old_id))
                                # Only delete a user request after the bot's
                                # replacement status has been sent successfully.
                                fields = task_id.split(":")
                                if len(fields) == 4 and fields[2] == "req":
                                    req_message_id = int(fields[3])
                                    enqueue(conn,
                                            f"delete_request:{row['chat_id']}:{req_message_id}",
                                            row["chat_id"], str(req_message_id))
                            # Legacy 'reply:' messages, if any, are not
                            # deleted automatically because their purpose is unknown.
                            conn.execute("DELETE FROM outbox WHERE id=?", (task_id,))
                            conn.commit()
                    except Exception as ex:
                        # Never print the HTTP URL; it contains the bot token.
                        LOG.warning("Telegram task deferred category=%s type=%s",
                                    "delete" if is_delete else
                                    "signal" if is_signal else "status",
                                    type(ex).__name__)
                        backoff = min(300, 2 ** min(int(row["attempts"]) + 1, 8))
                        with closing(db_connect()) as conn:
                            conn.execute(
                                "UPDATE outbox SET attempts=attempts+1, available_at=? WHERE id=?",
                                (time.time() + backoff, task_id),
                            )
                            conn.commit()
                await asyncio.sleep(1.5)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception("Unexpected worker error")
                await asyncio.sleep(5)


async def configure_telegram() -> bool:
    """Do not change a different bot's webhook if a wrong token is entered."""
    assert config is not None
    if len(config.telegram_token) < 16:
        LOG.warning("TELEGRAM_BOT_TOKEN not configured; delivery disabled")
        return False
    base = os.getenv("PUBLIC_BASE_URL", "").rstrip("/")
    if not base.startswith("https://"):
        LOG.warning("PUBLIC_BASE_URL missing or invalid; delivery disabled")
        return False
    endpoint = f"https://api.telegram.org/bot{config.telegram_token}"
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            identity = await client.get(endpoint + "/getMe")
            identity.raise_for_status()
            user = identity.json()
            if not user.get("ok") or user.get("result", {}).get("username", "").lower() != BOT_USERNAME:
                LOG.error("Telegram token does not belong to the configured bot; delivery disabled")
                return False
            registration = await client.post(endpoint + "/setWebhook", json={
                "url": base + "/telegram",
                "secret_token": config.telegram_webhook_secret,
                "allowed_updates": ["message"],
                "drop_pending_updates": False,
            })
            registration.raise_for_status()
            if not registration.json().get("ok"):
                LOG.error("Telegram webhook registration rejected")
                return False
            LOG.info("Telegram identity verified and webhook registered")
            return True
    except Exception as ex:
        LOG.warning("Telegram setup failed (%s); delivery disabled", type(ex).__name__)
        return False


@asynccontextmanager
async def lifespan(app: FastAPI):
    global config, telegram_ready
    config = Config()
    initialize_db()
    telegram_ready = await configure_telegram()
    worker = asyncio.create_task(delivery_worker()) if telegram_ready else None
    try:
        yield
    finally:
        if worker is not None:
            worker.cancel()
            try:
                await worker
            except asyncio.CancelledError:
                pass
        telegram_ready = False


app = FastAPI(title="RSI Signaller", docs_url=None, redoc_url=None, lifespan=lifespan)


@app.get("/health")
async def health():
    with closing(db_connect()) as conn:
        count = conn.execute("SELECT COUNT(*) FROM authorized_chats").fetchone()[0]
    return {"ok": True, "model": "RSI_TOUCH_V3", "telegram_ready": telegram_ready, "paired_chats": count}


@app.post("/tradingview/{secret}")
async def tradingview_webhook(secret: str, request: Request):
    assert config is not None
    if not hmac.compare_digest(secret, config.tradingview_webhook_secret):
        raise HTTPException(status_code=403, detail="Forbidden")
    if int(request.headers.get("content-length", "0")) > 8000:
        raise HTTPException(status_code=413, detail="Payload too large")
    if not telegram_ready:
        raise HTTPException(status_code=503, detail="Telegram delivery is not configured")
    try:
        raw = await request.body()
        if len(raw) > 8000:
            raise HTTPException(status_code=413, detail="Payload too large")
        if not raw.lstrip().startswith(b"{"):
            return {"ok": True, "accepted": accept_rsi_alert(raw.decode("utf-8"))}
        payload = json.loads(raw)
        if isinstance(payload, dict) and isinstance(payload.get("message"), str):
            return {"ok": True, "accepted": accept_rsi_alert(payload["message"])}
        if isinstance(payload, dict) and "symbol" in payload and "side" in payload:
            event = TurtleSoupEvent.model_validate(payload)
            return {"ok": True, "accepted": record_rsi_event(*event.parsed())}
        if not isinstance(payload, dict):
            raise ValueError("Expected JSON object")
        if payload.get("version") in (3, 4):
            return {"ok": True, "ignored_legacy": True}
        item = SweepEvent.model_validate(payload)
        return {"ok": True, "accepted": accept_sweep(item)}
    except (ValidationError, ValueError) as ex:
        LOG.warning("TradingView alert rejected: %s", type(ex).__name__)
        raise HTTPException(status_code=422, detail="Invalid TradingView alert") from ex


@app.post("/telegram")
async def telegram_webhook(request: Request):
    assert config is not None
    sent_secret = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
    if not hmac.compare_digest(sent_secret, config.telegram_webhook_secret):
        raise HTTPException(status_code=403, detail="Forbidden")
    if int(request.headers.get("content-length", "0")) > 8000:
        raise HTTPException(status_code=413, detail="Payload too large")
    if not telegram_ready:
        raise HTTPException(status_code=503, detail="Telegram delivery is not configured")
    content = await request.json()
    if isinstance(content, dict):
        handle_telegram_update(content)
    return {"ok": True}