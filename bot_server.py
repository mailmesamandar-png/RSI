"""TradingView RSI touch and legacy SMT alerts to Telegram. No trade execution."""
from __future__ import annotations

import asyncio
import hmac
import io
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
from openpyxl import Workbook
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
SCANNER_SYMBOLS = frozenset({"EURUSD", "EURJPY", "USDJPY", "XAUUSD"})


def allowed_symbol(value: str) -> bool:
    # Accept a single TradingView exchange prefix, never synthetic expressions.
    return bool(re.fullmatch(r"(?:[A-Z0-9_.-]+:)?[A-Z]{6}", value.upper())) and value.upper().split(":")[-1] in SCANNER_SYMBOLS


def allowed_body(body: str) -> bool:
    return allowed_symbol(body.partition(",")[0])


def allowed_delivery(task_id: str, body: str) -> bool:
    if task_id.startswith("smt:"):
        pair = body.partition(" — ")[0].split(" / ")
        return len(pair) == 2 and all(map(allowed_symbol, pair))
    return allowed_body(body)


NEW_YORK_TZ = ZoneInfo("America/New_York")
STATUS_BUTTON = "📊 RSI Status"
AUDIT_BUTTON = "📋 RSI Event Audit"
HISTORY_BUTTON = "📥 Excel History"
BOT_USERNAME = "rsi_signaller_bot"
SIGNAL_RETENTION_MS = 24 * 60 * 60 * 1000
STATUS_KEYBOARD = {
    "keyboard": [[{"text": HISTORY_BUTTON}]],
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
    connection.create_function("allowed_body", 1, allowed_body)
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
            CREATE TABLE IF NOT EXISTS scanner_cycles (
                symbol TEXT PRIMARY KEY, cycle INTEGER NOT NULL,
                stage TEXT NOT NULL, setup_event TEXT, setup_side TEXT,
                last_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS scanner_events (
                event_id TEXT PRIMARY KEY,
                event_time INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                kind TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS scanner_time_idx ON scanner_events(event_time);
            CREATE TABLE IF NOT EXISTS scanner_setups (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                event_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                event_time INTEGER NOT NULL,
                state TEXT NOT NULL DEFAULT 'pending',
                message_id INTEGER,
                selected_at INTEGER,
                reversal_event_id TEXT,
                reversal_time INTEGER,
                reversal_message_id INTEGER,
                UNIQUE(chat_id,event_id)
            );
            CREATE INDEX IF NOT EXISTS scanner_wait_idx ON scanner_setups(state,symbol,side,selected_at);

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
        # Refresh the persistent Telegram keyboard for existing chats once.
        for chat_id in authorized_chats(conn):
            key = f"history_only_menu:{chat_id}"
            if not conn.execute("SELECT 1 FROM settings WHERE key=?", (key,)).fetchone():
                enqueue(conn, f"status:history-only-menu:{chat_id}", chat_id,
                        "📥 Excel History — complete saved signal history.")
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
    if not (allowed_symbol(item.main) and allowed_symbol(item.follower)):
        return False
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
    if not allowed_body(body):
        return False
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        ticker = body.partition(",")[0].split(":")[-1].upper()
        if conn.execute("SELECT 1 FROM scanner_cycles WHERE symbol=?", (ticker,)).fetchone():
            return False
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


SCANNER_TEXT_PATTERN = re.compile(
    r"(?P<symbol>[A-Z0-9_.!:/&+\-]{1,90}),\s*(?P<side>BUY|SELL),\s*(?P<time>(?:[01]\d|2[0-3]):[0-5]\d) ET"
)


class TurtleSoupEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    symbol: str
    side: Literal["BUY", "SELL"]
    time: str = Field(pattern=r"^(?:[01]\d|2[0-3]):[0-5]\d$")
    timezone: Literal["ET"]
    timestamp: int = Field(gt=1500000000000)
    event_id: str = Field(min_length=10, max_length=120)
    kind: Literal["arm", "setup", "touch"] = "setup"
    cycle: int | None = Field(default=None, gt=1500000000000)

    def parsed(self) -> tuple[str, int, str]:
        now = int(time.time_ns() / 1_000_000)
        if self.kind == "arm" and self.cycle != self.timestamp:
            raise ValueError("Missing M5 timestamp")
        if self.cycle is not None and not self.timestamp - SIGNAL_RETENTION_MS < self.cycle <= self.timestamp:
            raise ValueError("Invalid M5 timestamp")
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


def close_choices(conn, symbol):
    rows = conn.execute(
        "SELECT id,chat_id,message_id FROM scanner_setups WHERE symbol=? AND state IN ('pending','waiting')",
        (symbol,),
    ).fetchall()
    for row in rows:
        conn.execute("UPDATE scanner_setups SET state='closed' WHERE id=?", (row["id"],))
        if row["message_id"] is not None:
            enqueue(conn, f"tsedit:{row['id']}:closed", row["chat_id"], "")


def accept_scanner_event(event_id: str, event_time: int, symbol: str, side: str,
                         kind: str, cycle: int | None = None) -> bool:
    """Serialize transitions per ticker. Returning before commit rolls back rejected events."""
    if symbol not in SCANNER_SYMBOLS:
        return False
    body = f"{symbol}, {side}"
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        inserted = conn.execute(
            "INSERT OR IGNORE INTO scanner_events VALUES(?,?,?,?,?)",
            (event_id, event_time, symbol, side, kind),
        ).rowcount
        if not inserted:
            conn.commit()
            return False
        current = conn.execute("SELECT * FROM scanner_cycles WHERE symbol=?", (symbol,)).fetchone()
        waits = []
        if cycle is None:
            # V4 has no M5 IDs. Stop accepting its messages as each ticker switches to V5.
            if current or kind == "arm":
                return False
            if kind == "touch":
                waits = conn.execute(
                    """SELECT id,chat_id FROM scanner_setups WHERE state='waiting'
                       AND symbol=? AND side<>? AND selected_at < ? AND event_time < ?""",
                    (symbol, side, event_time, event_time),
                ).fetchall()
            else:
                close_choices(conn, symbol)
        else:
            if current and cycle < current["cycle"]:
                return False
            if not current or cycle > current["cycle"]:
                # A setup can beat its arm over HTTP. A terminal touch arriving
                # first seals the cycle so a delayed setup cannot reopen it.
                close_choices(conn, symbol)
                conn.execute("INSERT OR REPLACE INTO scanner_cycles VALUES(?,?,'armed',NULL,NULL,?)",
                             (symbol, cycle, cycle))
            elif kind == "arm" or event_time < current["last_ms"]:
                return False
            if kind == "setup":
                if current and cycle == current["cycle"] and current["stage"] != "armed":
                    return False
                conn.execute("UPDATE scanner_cycles SET stage='sent',setup_event=?,setup_side=?,last_ms=? WHERE symbol=?",
                             (event_id, side, event_time, symbol))
            elif kind == "touch":
                if current and cycle == current["cycle"]:
                    if current["stage"] == "closed" or current["setup_side"] == side:
                        return False
                    waits = conn.execute(
                        """SELECT id,chat_id FROM scanner_setups WHERE event_id=? AND state='waiting'
                           AND selected_at < ? AND chat_id IN (SELECT chat_id FROM authorized_chats)""",
                        (current["setup_event"], event_time),
                    ).fetchall()
                conn.execute("UPDATE scanner_cycles SET stage='closed',last_ms=? WHERE symbol=?", (event_time, symbol))
        for wait in waits:
            setup_id = int(wait["id"])
            conn.execute(
                """UPDATE scanner_setups SET state='reversal_ready',
                   reversal_event_id=?,reversal_time=? WHERE id=?""",
                (event_id,event_time,setup_id),
            )
            enqueue(conn, f"tsreversal:{setup_id}", wait["chat_id"], body)
        if cycle is not None and kind == "touch":
            close_choices(conn, symbol)
        if kind == "setup":
            # Keep legacy audit/status readable. Avoid re-posting a prior
            # scanner event that was already logged before this upgrade.
            legacy_body = f"{body}, {datetime.fromtimestamp(event_time/1000,timezone.utc).astimezone(NEW_YORK_TZ):%H:%M} ET"
            new_legacy = conn.execute(
                "INSERT OR IGNORE INTO rsi_touch_events_v3 VALUES(?,?,?)",
                (event_id,event_time,legacy_body),
            ).rowcount
            if new_legacy:
                for chat_id in authorized_chats(conn):
                    cur = conn.execute(
                        "INSERT INTO scanner_setups(chat_id,event_id,symbol,side,event_time) VALUES(?,?,?,?,?)",
                        (chat_id,event_id,symbol,side,event_time),
                    )
                    enqueue(conn,f"tssetup:{cur.lastrowid}",chat_id,body)
        conn.commit()
    return True


def setup_keyboard(setup_id: int, state: str) -> dict:
    if state == "pending":
        return {"inline_keyboard": [[
            {"text":"Continuation", "callback_data":f"ts:C:{setup_id}"},
            {"text":"Reversal", "callback_data":f"ts:R:{setup_id}"},
        ]]}
    if state == "waiting":
        return {"inline_keyboard":[[{"text":"Waiting…","callback_data":f"ts:W:{setup_id}"}]]}
    return {"inline_keyboard":[]}


async def handle_callback(data: dict) -> None:
    callback = data.get("callback_query") or {}
    callback_id = callback.get("id")
    message = callback.get("message") or {}
    chat_id = (message.get("chat") or {}).get("id")
    message_id = message.get("message_id")
    action = re.fullmatch(r"ts:([CRW]):([0-9]+)", str(callback.get("data","")))
    if not isinstance(callback_id,str) or not isinstance(chat_id,int) or not isinstance(message_id,int):
        return
    answer = "This signal is unavailable."
    if action:
        with closing(db_connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM scanner_setups WHERE id=? AND chat_id=? AND message_id=?",
                               (int(action[2]),chat_id,message_id)).fetchone()
            if row and row["symbol"] in SCANNER_SYMBOLS and is_authorized(conn,chat_id):
                if row["state"] == "pending" and action[1] in ("C","R"):
                    state = "accepted" if action[1]=="C" else "waiting"
                    selected = time.time_ns()//1_000_000
                    conn.execute("UPDATE scanner_setups SET state=?,selected_at=? WHERE id=?",
                                 (state,selected,row["id"]))
                    enqueue(conn,f"tsedit:{row['id']}:{state}",chat_id,"")
                    answer = "Continuation accepted." if state=="accepted" else "Waiting for the next reversal signal."
                else:
                    answer = "Waiting for reversal." if row["state"]=="waiting" else "This signal is already closed."
            conn.commit()
    assert config is not None
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            await client.post(f"https://api.telegram.org/bot{config.telegram_token}/answerCallbackQuery",
                              json={"callback_query_id":callback_id,"text":answer})
    except Exception:
        LOG.warning("Callback acknowledgement failed")


def excel_history(chat_id: int) -> bytes:
    """All retained signal history, not a rolling 24-hour window."""
    def et(ms):
        return datetime.fromtimestamp(ms/1000, timezone.utc).astimezone(NEW_YORK_TZ).strftime("%Y-%m-%d %H:%M:%S %Z") if ms else ""
    def safe(v):
        return "'"+v if isinstance(v,str) and v[:1] in ("=","+","-","@") else v
    wb = Workbook(write_only=True)
    summary = wb.create_sheet("Summary")
    summary.append(["Metric", "Count"])
    with closing(db_connect()) as conn:
        rows = conn.execute("SELECT state,count(*) AS n FROM scanner_setups WHERE chat_id=? GROUP BY state",(chat_id,)).fetchall()
        summary.append(["Original signals",sum(r["n"] for r in rows)])
        for row in rows: summary.append([row["state"],row["n"]])
        legacy_count = conn.execute("SELECT count(*) FROM rsi_touch_events_v3 r WHERE NOT EXISTS(SELECT 1 FROM scanner_events s WHERE s.event_id=r.event_id)").fetchone()[0]
        summary.append(["Legacy received events", legacy_count])
        def sheets(name, columns, data):
            sheet = wb.create_sheet(name)
            sheet.append(columns)
            index=0
            for row in data:
                if index and index%1_000_000==0:
                    sheet=wb.create_sheet(f"{name} {index//1_000_000+1}")
                    sheet.append(columns)
                sheet.append([safe(v) for v in row])
                index+=1
        rows = conn.execute("SELECT * FROM scanner_setups WHERE chat_id=? ORDER BY event_time,id",(chat_id,))
        sheets("Signals",["Setup ID","Ticker","Direction","Signal time ET","Status","Choice time ET","Reversal time ET","Original message ID","Reply message ID"],
               ((r["id"],r["symbol"],r["side"],et(r["event_time"]),r["state"],et(r["selected_at"]),et(r["reversal_time"]),r["message_id"],r["reversal_message_id"]) for r in rows))
        rows = conn.execute("SELECT * FROM rsi_touch_events_v3 r WHERE NOT EXISTS(SELECT 1 FROM scanner_events s WHERE s.event_id=r.event_id) ORDER BY event_time")
        sheets("Legacy events",["Time ET","Original alert"],((et(r["event_time"]),r["body"]) for r in rows))
        rows = conn.execute("SELECT event_time,symbol,side,kind FROM scanner_events ORDER BY event_time")
        sheets("Market events",["Time ET","Ticker","Direction","Event type"],((et(r["event_time"]),r["symbol"],r["side"],r["kind"]) for r in rows))
    stream=io.BytesIO()
    wb.save(stream)
    return stream.getvalue()


def accept_rsi_alert(raw: str) -> bool:
    match = SCANNER_TEXT_PATTERN.fullmatch(raw.strip())
    if match is None:
        return record_rsi_event(*parse_rsi_alert(raw))
    if match["symbol"] not in SCANNER_SYMBOLS:
        return False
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
    return accept_scanner_event(uuid.uuid4().hex, event_time, match["symbol"], match["side"], "setup")


def signal_audit() -> str:
    cutoff = int(time.time() * 1000) - SIGNAL_RETENTION_MS
    with closing(db_connect()) as conn:
        rows = conn.execute("SELECT body FROM rsi_touch_events_v3 WHERE event_time >= ? AND allowed_body(body) ORDER BY event_time DESC LIMIT 12", (cutoff,)).fetchall()
    return "\n\n".join(row["body"] for row in rows) if rows else "No RSI alerts in the last 24h."


def current_status() -> str:
    with closing(db_connect()) as conn:
        row = conn.execute("SELECT body FROM rsi_touch_events_v3 WHERE allowed_body(body) ORDER BY event_time DESC LIMIT 1").fetchone()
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

        if command == "/start":
            if not authorized:
                conn.execute(
                    "INSERT OR IGNORE INTO authorized_chats(chat_id,paired_at) VALUES(?,?)",
                    (chat_id, int(time.time())),
                )
                authorized = True
                LOG.info("New public subscriber registered")
            body = "Subscribed to RSI Signaller alerts. Send /stop to unsubscribe.\\n" + current_status()
        elif command == "/stop":
            conn.execute("DELETE FROM authorized_chats WHERE chat_id=?", (chat_id,))
            conn.execute("DELETE FROM outbox WHERE chat_id=?", (chat_id,))
            conn.execute("DELETE FROM scanner_setups WHERE chat_id=?", (chat_id,))
            body = "Unsubscribed. Send /start whenever you want signals again."
        elif not authorized:
            body = "Send /start to subscribe to free RSI alerts."
        elif command == "/help":
            body = "RSI Signaller commands: /start subscribe, /stop unsubscribe, /status latest signal, /history Excel history."
        elif command == "/history" or text.strip() == HISTORY_BUTTON:
            enqueue(conn, f"history:{update_id}", chat_id, str(message_id))
            conn.commit()
            return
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


async def deliver_special(client: httpx.AsyncClient, endpoint: str, row: sqlite3.Row) -> None:
    task_id = row["id"]
    chat_id = row["chat_id"]
    if task_id.startswith("history:"):
        with closing(db_connect()) as conn:
            allowed = is_authorized(conn,chat_id)
        if not allowed:
            with closing(db_connect()) as conn:
                conn.execute("DELETE FROM outbox WHERE id=?",(task_id,));conn.commit()
            return
        content = await asyncio.to_thread(excel_history,chat_id)
        filename = f"RSI_History_{datetime.now(NEW_YORK_TZ):%Y-%m-%d}.xlsx"
        response = await client.post(endpoint+"/sendDocument",
                                     data={"chat_id":str(chat_id),"reply_markup":json.dumps(STATUS_KEYBOARD)},
                                     files={"document":(filename,content,"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")},
                                     timeout=120)
    else:
        setup_id = int(task_id.split(":")[1])
        with closing(db_connect()) as conn:
            setup = conn.execute("SELECT * FROM scanner_setups WHERE id=? AND chat_id=?",(setup_id,chat_id)).fetchone()
            active = is_authorized(conn, chat_id) and conn.execute(
                "SELECT 1 FROM outbox WHERE id=? AND chat_id=?", (task_id, chat_id)
            ).fetchone()
        if not active or setup is None or setup["symbol"] not in SCANNER_SYMBOLS:
            with closing(db_connect()) as conn:
                conn.execute("DELETE FROM outbox WHERE id=?",(task_id,));conn.commit()
            return
        if task_id.startswith("tsedit:"):
            if setup["message_id"] is None:
                raise RuntimeError("Missing original message ID")
            response = await client.post(endpoint+"/editMessageReplyMarkup",json={
                "chat_id":chat_id,"message_id":setup["message_id"],"reply_markup":setup_keyboard(setup_id,setup["state"]),
            })
            # An already unchanged or removed keyboard is harmless.
            if response.status_code==400 and ("message is not modified" in response.text.lower() or "message to edit not found" in response.text.lower()):
                with closing(db_connect()) as conn:
                    conn.execute("DELETE FROM outbox WHERE id=?",(task_id,));conn.commit()
                return
        elif task_id.startswith("tssetup:"):
            if setup["message_id"] is not None:
                with closing(db_connect()) as conn:
                    conn.execute("DELETE FROM outbox WHERE id=?",(task_id,));conn.commit()
                return
            response = await client.post(endpoint+"/sendMessage",json={
                "chat_id":chat_id,"text":row["body"],"reply_markup":setup_keyboard(setup_id,setup["state"]),
            })
        else:
            if setup["reversal_message_id"] is not None:
                with closing(db_connect()) as conn:
                    conn.execute("DELETE FROM outbox WHERE id=?",(task_id,));conn.commit()
                return
            if setup["message_id"] is None:
                raise RuntimeError("Original message not delivered yet")
            response = await client.post(endpoint+"/sendMessage",json={
                "chat_id":chat_id,"text":row["body"],
                "reply_parameters":{"message_id":setup["message_id"],"allow_sending_without_reply":True},
            })
    response.raise_for_status()
    result=response.json()
    if not result.get("ok"):
        raise RuntimeError("Telegram special task returned not-ok")
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        if task_id.startswith("tssetup:"):
            msg_id = result.get("result",{}).get("message_id")
            if not isinstance(msg_id,int): raise RuntimeError("Missing Telegram message ID")
            conn.execute("UPDATE scanner_setups SET message_id=? WHERE id=?",(msg_id,setup_id))
            if conn.execute("SELECT 1 FROM scanner_setups WHERE id=? AND state='closed'", (setup_id,)).fetchone():
                enqueue(conn, f"tsedit:{setup_id}:closed", chat_id, "")
        elif task_id.startswith("tsreversal:"):
            msg_id=result.get("result",{}).get("message_id")
            if not isinstance(msg_id,int): raise RuntimeError("Missing reply message ID")
            conn.execute("UPDATE scanner_setups SET reversal_message_id=?,state='completed' WHERE id=?",(msg_id,setup_id))
            enqueue(conn,f"tsedit:{setup_id}:completed",chat_id,"")
        elif task_id.startswith("history:"):
            enqueue(conn,f"delete_request:{chat_id}:{row['body']}",chat_id,row["body"])
        conn.execute("DELETE FROM outbox WHERE id=?",(task_id,))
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
                        # Apply the same filter to retries queued before deployment.
                        if (is_signal or task_id.startswith(("tssetup:", "tsreversal:"))) and not allowed_delivery(task_id, row["body"]):
                            with closing(db_connect()) as conn:
                                conn.execute("DELETE FROM outbox WHERE id=?", (task_id,))
                                conn.commit()
                            continue
                        if task_id.startswith(("tssetup:", "tsreversal:", "tsedit:", "history:")):
                            await deliver_special(client, endpoint, row)
                            continue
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

                        # Never deliver queued alerts after a subscriber opts out.
                        if not is_status:
                            with closing(db_connect()) as conn:
                                active = is_authorized(conn, row["chat_id"])
                            if not active:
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
                                if task_id.startswith("status:history-only-menu:"):
                                    conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)",
                                                 (f"history_only_menu:{row['chat_id']}", "1"))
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
                "allowed_updates": ["message", "callback_query"],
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
    return {"ok": True, "model": "RSI_TURTLE_SOUP_V4", "telegram_ready": telegram_ready, "paired_chats": count, "persistent_volume": config.database_path.resolve().is_relative_to(Path("/data")) if config else False}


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
            if event.symbol not in SCANNER_SYMBOLS:
                return {"ok": True, "accepted": False}
            event_id,event_time,_ = event.parsed()
            return {"ok": True, "accepted": accept_scanner_event(event_id,event_time,event.symbol,event.side,event.kind,event.cycle)}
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
        if "callback_query" in content:
            await handle_callback(content)
        else:
            handle_telegram_update(content)
    return {"ok": True}

