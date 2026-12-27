"""TradingView True Reversal M1 Triangle v3 alerts to Telegram. No trade execution."""
from __future__ import annotations

import fvg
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
from contextlib import asynccontextmanager, closing
from datetime import datetime
from pathlib import Path
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment
from openpyxl.utils import get_column_letter
from zoneinfo import ZoneInfo

import httpx
from fastapi import FastAPI, HTTPException, Request

LOG = logging.getLogger("true_reversal")
logging.basicConfig(level=logging.INFO)
# The HTTP client logs the complete Telegram API URL at INFO level,
# which would expose the bot token in hosting logs.
logging.getLogger("httpx").setLevel(logging.WARNING)
NEW_YORK_TZ = ZoneInfo("America/New_York")
HISTORY_BUTTON = "📥 Excel History"
BOT_USERNAME = "rsi_signaller_bot"
RESET_BUTTON = "🔄 Reset"
STATUS_KEYBOARD = {
    "keyboard": [[{"text": HISTORY_BUTTON}, {"text": RESET_BUTTON}]],
    "resize_keyboard": True,
    "one_time_keyboard": False,
    "is_persistent": True,
}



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
            CREATE TABLE IF NOT EXISTS triangle (
                id TEXT PRIMARY KEY, start_ms INTEGER NOT NULL,
                opening TEXT, ending TEXT, end_ms INTEGER, duration INTEGER
            );
            CREATE TABLE IF NOT EXISTS triangle_posts (
                id TEXT NOT NULL, chat_id INTEGER NOT NULL,
                original INTEGER, reply INTEGER, stopped INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(id,chat_id)
            );
            """
        )
        conn.execute("BEGIN IMMEDIATE")
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(triangle_posts)")}
        if "decision" not in columns:
            conn.execute("ALTER TABLE triangle_posts ADD COLUMN decision TEXT NOT NULL DEFAULT 'Pending'")
            conn.execute("ALTER TABLE triangle_posts ADD COLUMN decided_ms INTEGER")
            conn.execute("CREATE UNIQUE INDEX triangle_message ON triangle_posts(chat_id,original)")
            # Add controls to prior opening posts once, without sending duplicates.
            for row in conn.execute("""SELECT id,chat_id FROM triangle_posts JOIN authorized_chats USING(chat_id)
                                       WHERE original IS NOT NULL""").fetchall():
                enqueue(conn, f"tri:edit:{row['id']}:{row['chat_id']}", row["chat_id"], "")
            conn.execute("DELETE FROM outbox WHERE id LIKE 'status:%' AND body LIKE '% FINISHED,%'")
        # Drain only obsolete tasks. Keep previous signal history and opt-ins.
        conn.execute("""DELETE FROM outbox WHERE id NOT LIKE 'tri:%'
                     AND id NOT LIKE 'f5:%' AND id NOT LIKE 'history:%' AND id NOT LIKE 'status:%'
                     AND id NOT LIKE 'delete:%' AND id NOT LIKE 'delete_request:%'""")
        conn.execute("UPDATE scanner_setups SET state='retired' WHERE state IN ('waiting','pending','reversal_ready')")
        if not conn.execute("SELECT 1 FROM settings WHERE key='triangle_v3'").fetchone():
            conn.execute("DELETE FROM outbox WHERE id LIKE 'status:%'")
            conn.execute("INSERT INTO settings VALUES('triangle_v3','1')")
        conn.commit()
        fvg.init(conn)


def authorized_chats(conn: sqlite3.Connection) -> list[int]:
    return [int(row["chat_id"]) for row in conn.execute(
        "SELECT chat_id FROM authorized_chats ORDER BY paired_at,chat_id"
    ).fetchall()]


def is_authorized(conn: sqlite3.Connection, chat_id: int) -> bool:
    return conn.execute(
        "SELECT 1 FROM authorized_chats WHERE chat_id=?", (chat_id,)
    ).fetchone() is not None


def enqueue(conn: sqlite3.Connection, unique_id: str, chat_id: int, body: str) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO outbox(id,chat_id,body,available_at) VALUES(?,?,?,?)",
        (unique_id, chat_id, body, time.time()),
    )


# Only the original True Reversal opening format creates a signal.
CLOCK = r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}"
TRIANGLE = re.compile(rf"(EURUSD|EURJPY|USDJPY), (BUY|SELL), ({CLOCK}) ET")
FINISH = re.compile(rf"(EURUSD|EURJPY|USDJPY), (BUY|SELL) FINISHED, ({CLOCK}) ET, start ({CLOCK}) ET, ([0-9]{{1,10}})s")
CHOICES = {"tr:a": "Accepted", "tr:c": "Canceled"}
MARKS = {"Accepted": " ✅", "Canceled": " ❌", "Pending": "", "Sent": ""}


def eastern_ms(clock: str) -> int:
    dt = datetime.strptime(clock, "%Y-%m-%d %H:%M:%S")
    # Select the nearest valid instant on New York's DST transition.
    candidates = [dt.replace(tzinfo=NEW_YORK_TZ, fold=f).timestamp() for f in (0, 1)]
    valid = [t for t in candidates if datetime.fromtimestamp(t, NEW_YORK_TZ).replace(tzinfo=None) == dt]
    if not valid:
        raise ValueError("Invalid Eastern time")
    return int(min(valid, key=lambda t: abs(time.time()-t)) * 1000)


def queue_end(conn, key, chat):
    # Only queue a reply once both the opening message ID and END are durable.
    row = conn.execute("""SELECT t.ending FROM triangle t JOIN triangle_posts p USING(id)
        JOIN authorized_chats USING(chat_id) WHERE t.id=? AND p.chat_id=?
        AND p.original IS NOT NULL AND p.reply IS NULL AND p.stopped=0
        AND t.ending IS NOT NULL""", (key, chat)).fetchone()
    if row:
        enqueue(conn, f"tri:end:{key}:{chat}", chat, row["ending"])


def accept_finish(match):
    symbol, side, ending, opening, seconds = match.groups()
    end = eastern_ms(ending)
    if not -120000 <= time.time()*1000 - end <= config.stale_after_minutes*60000:
        raise ValueError("Stale or future END")
    start = eastern_ms(opening)
    duration = int(seconds)
    # V3 truncates its live stamps and elapsed seconds independently.
    if end < start or (end-start)//1000 - duration not in (0, 1):
        raise ValueError("Inconsistent END time")
    key = hashlib.sha256(f"{symbol}:{side}:{start}".encode()).hexdigest()
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        # An END can arrive before START. An empty opening is never broadcast.
        conn.execute("INSERT OR IGNORE INTO triangle(id,start_ms) VALUES(?,?)", (key,start))
        if not conn.execute("""UPDATE triangle SET ending=?,end_ms=?,duration=?
                WHERE id=? AND ending IS NULL""",(match[0],end,duration,key)).rowcount:
            return False
        for chat in authorized_chats(conn):
            queue_end(conn, key, chat)
        conn.commit()
    LOG.info("Triangle %s %s END recorded", symbol, side)
    return True


# The clock is only for reminders. Pine controls every entry window and pair rule.
TOKYO_TZ = ZoneInfo("Asia/Tokyo")
FRANKFURT_TZ = ZoneInfo("Europe/Berlin")


# Private, clock-driven reminders. They never enter the trade or Excel tables.
SESSION_OPENS = (
    ("Tokyo", TOKYO_TZ, 9, "EURJPY • USDJPY"),
    ("Frankfurt + London", FRANKFURT_TZ, 8, "EURUSD • EURJPY"),
    ("New York", NEW_YORK_TZ, 8, "EURUSD • USDJPY"),
)


def due_alarm(now):
    for name, zone, hour, pairs in SESSION_OPENS:
        local = datetime.fromtimestamp(now, zone)
        if local.weekday() >= 5:
            continue
        opening = local.replace(hour=hour, minute=0, second=0, microsecond=0)
        due = int(opening.timestamp()) - 600
        # A restart can catch up within the reminder minute only.
        if due <= now < due + 60:
            et = opening.astimezone(NEW_YORK_TZ)
            return name, due, f"⏰ {name} in 10 min • {et:%H:%M} ET\n{pairs}"
    return None


async def send_due_alarm(client, endpoint, chat):
    now = time.time()
    alarm = due_alarm(now)
    if alarm is None:
        return
    name, due, body = alarm
    key = f"session_alarm:{chat}:{name}"
    # Claim once per opening, including across concurrent workers and restarts.
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        if not is_authorized(conn, chat) or time.time() >= due + 60:
            return
        if not conn.execute("""INSERT INTO settings(key,value) VALUES(?,?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    WHERE CAST(settings.value AS INTEGER) < CAST(excluded.value AS INTEGER)""",
                    (key, str(due))).rowcount:
            return
        conn.commit()
    try:
        response = await client.post(endpoint + "/sendMessage", json={
            "chat_id": chat, "text": body, "disable_notification": False,
        })
        if response.status_code == 429 or response.status_code >= 500:
            delay = 5
            if response.status_code == 429:
                delay = max(5, int(response.json().get("parameters", {}).get("retry_after", 5)))
            if time.time() + delay < due + 60:
                await asyncio.sleep(delay)
                with closing(db_connect()) as conn:
                    conn.execute("DELETE FROM settings WHERE key=? AND value=?", (key, str(due)))
                    conn.commit()
            LOG.warning("Session alarm deferred: %s", name)
            return
        response.raise_for_status()
        if not response.json().get("ok"):
            raise RuntimeError("Alarm delivery unconfirmed")
        LOG.info("Session alarm delivered: %s", name)
    except (httpx.ConnectError, httpx.ConnectTimeout):
        # Connection failed before sending. Allow another attempt this minute.
        with closing(db_connect()) as conn:
            conn.execute("DELETE FROM settings WHERE key=? AND value=?", (key, str(due)))
            conn.commit()
        raise


async def session_alarm_worker(chat):
    endpoint = f"https://api.telegram.org/bot{config.telegram_token}"
    async with httpx.AsyncClient(timeout=8) as client:
        while True:
            try:
                await send_due_alarm(client, endpoint, chat)
            except Exception as exc:
                # An uncertain POST may already have reached Telegram.
                LOG.warning("Session alarm unconfirmed (%s)", type(exc).__name__)
            await asyncio.sleep(min(5.0, 60.0 - time.time() % 60))


def accept_triangle(body: str) -> bool:
    assert config is not None
    finish = FINISH.fullmatch(body)
    if finish:
        return accept_finish(finish)
    match = TRIANGLE.fullmatch(body)
    if not match:
        LOG.info("Ignored non-Triangle alert")
        return False
    symbol, side, opening = match.groups()
    start = eastern_ms(opening)
    # Pine has already checked the configured window. Validate event age only.
    if not -120000 <= time.time()*1000 - start <= config.stale_after_minutes*60000:
        raise ValueError("Stale or future event")
    key = hashlib.sha256(f"{symbol}:{side}:{start}".encode()).hexdigest()
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("INSERT OR IGNORE INTO triangle(id,start_ms) VALUES(?,?)", (key,start))
        if not conn.execute("UPDATE triangle SET opening=? WHERE id=? AND opening IS NULL",
                            (body,key)).rowcount:
            return False
        conn.execute("INSERT INTO triangle_posts(id,chat_id) SELECT ?,chat_id FROM authorized_chats WHERE chat_id NOT IN (SELECT chat FROM fvg_users)", (key,))
        for chat, in conn.execute("SELECT chat_id FROM triangle_posts WHERE id=?", (key,)):
            enqueue(conn, f"tri:start:{key}:{chat}", chat, body)
        conn.commit()
    LOG.info("Triangle %s %s start",symbol,side)
    return True


def queue_private_demo():
    # One-shot deployment request. Never send a demo through the broadcast path.
    target, _, batch = os.environ.get("PRIVATE_TRIANGLE_DEMO_ONCE", "").partition(":")
    if batch and not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", batch):
        return
    if not target.isdecimal() or not 0 < int(target) < 2**52:
        return
    chat = int(target)
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        marker = f"triangle_demo_once:{chat}" + (f":{batch}" if batch else "")
        if not conn.execute("INSERT OR IGNORE INTO settings VALUES(?, '1')", (marker,)).rowcount:
            return
        if not is_authorized(conn, chat):
            LOG.warning("Triangle demo recipient is not subscribed")
            conn.commit()
            return
        now = datetime.now(NEW_YORK_TZ)
        for i, signal in enumerate(("EURUSD, BUY", "USDJPY, SELL", "EURJPY, BUY")):
            key = "demo-" + hashlib.sha256(f"{marker}-{i}".encode()).hexdigest()
            body = f"{signal}, {now:%Y-%m-%d %H:%M:%S} ET"
            conn.execute("INSERT INTO triangle(id,start_ms,opening) VALUES(?,?,?)",
                         (key,int(now.timestamp()*1000),body))
            conn.execute("INSERT INTO triangle_posts(id,chat_id) VALUES(?,?)", (key,chat))
            enqueue(conn, f"tri:start:{key}:{chat}", chat, body)
        conn.commit()
    LOG.info("Triangle private demo queued")


def post_text(opening, decision):
    ticker, side, stamp = TRIANGLE.fullmatch(opening).groups()
    return f"{ticker}  •  {side}  •  {stamp[-8:]} ET{MARKS[decision]}"


def decide(callback):
    chat = (callback.get("message") or {}).get("chat") or {}
    user = (callback.get("from") or {}).get("id")
    mid = (callback.get("message") or {}).get("message_id")
    choice = CHOICES.get(callback.get("data"))
    if not (choice and isinstance(user,int) and isinstance(mid,int)
            and chat.get("type") == "private" and chat.get("id") == user):
        return "Unavailable"
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        post = conn.execute("SELECT id,decision FROM triangle_posts WHERE chat_id=? AND original=?",
                            (user,mid)).fetchone()
        if not post or not is_authorized(conn,user):
            return "Unavailable"
        if post["decision"] != "Pending":
            return post["decision"]
        conn.execute("UPDATE triangle_posts SET decision=?,decided_ms=? WHERE chat_id=? AND original=?",
                     (choice,time.time_ns()//1_000_000,user,mid))
        enqueue(conn, f"tri:edit:{post['id']}:{user}", user, "")
        conn.commit()
    return choice


async def deliver_triangle(client, endpoint, row):
    task, chat = row["id"], row["chat_id"]
    _, phase, key, _ = task.split(":")
    edit = phase == "edit"
    ending = phase == "end"
    with closing(db_connect()) as conn:
        post = conn.execute("""SELECT p.*,t.opening,t.ending,t.end_ms FROM triangle_posts p JOIN triangle t USING(id)
            JOIN authorized_chats USING(chat_id) JOIN outbox o ON o.chat_id=p.chat_id
            WHERE p.id=? AND p.chat_id=? AND o.id=?""", (key,chat,task)).fetchone()
        if (not post or phase not in ("start","edit","end")
                or (edit or ending) != (post["original"] is not None)
                or (not edit and post["stopped"])
                or (ending and (post["reply"] is not None or not post["ending"] or key.startswith("demo-")))):
            conn.execute("DELETE FROM outbox WHERE id=?", (task,))
            conn.commit()
            return
    payload = {"chat_id":chat, "text":post_text(post["opening"],post["decision"])}
    # Manual M15 trend review is per recipient. Keep older Sent records unchanged.
    if phase == "start" and post["decision"] == "Pending":
        payload["reply_markup"] = {"inline_keyboard": [[
            {"text": "Accept", "callback_data": "tr:a"},
            {"text": "Cancel", "callback_data": "tr:c"},
        ]]}
    if key.startswith("demo-"):
        payload["text"] = "🧪 TEST ONLY  •  " + payload["text"]
    if edit:
        payload["message_id"] = post["original"]
        payload["reply_markup"] = {"inline_keyboard": []}
    if ending:
        stamp = datetime.fromtimestamp(post["end_ms"]/1000, NEW_YORK_TZ)
        payload = {"chat_id":chat, "text":f"END  •  {stamp:%H:%M:%S} ET\ncurrency confirmation lost",
                   "reply_parameters":{"message_id":post["original"], "allow_sending_without_reply":False}}
    response = await client.post(endpoint+("/editMessageText" if edit else "/sendMessage"),json=payload)
    if response.status_code == 403:
        with closing(db_connect()) as conn:
            conn.execute("DELETE FROM authorized_chats WHERE chat_id=?", (chat,))
            conn.execute("DELETE FROM outbox WHERE chat_id=?", (chat,))
            conn.commit()
        return
    if ending and response.status_code == 400 and "reply" in response.text.lower() and "not found" in response.text.lower():
        # Do not turn a deleted original into a standalone message.
        LOG.warning("END reply unavailable: original Telegram post missing")
        with closing(db_connect()) as conn:
            conn.execute("DELETE FROM outbox WHERE id=?", (task,))
            conn.commit()
        return
    noop = edit and response.status_code == 400 and any(msg in response.text.lower() for msg in
        ("message is not modified","message to edit not found","message can't be edited"))
    if not noop:
        response.raise_for_status()
        data = response.json()
        mid = data.get("result",{}).get("message_id")
        if not data.get("ok") or not isinstance(mid,int):
            raise RuntimeError("Telegram delivery unconfirmed")
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        if ending:
            conn.execute("UPDATE triangle_posts SET reply=? WHERE id=? AND chat_id=?", (mid,key,chat))
            conn.execute("DELETE FROM outbox WHERE id=?", (task,))
        elif not edit:
            conn.execute("UPDATE triangle_posts SET original=? WHERE id=? AND chat_id=?", (mid,key,chat))
            queue_end(conn,key,chat)
            conn.execute("DELETE FROM outbox WHERE id=?", (task,))
        else:
            # Preserve decisions made on pre-upgrade messages during an edit.
            conn.execute("""DELETE FROM outbox WHERE id=? AND EXISTS(
                SELECT 1 FROM triangle_posts WHERE id=? AND chat_id=? AND decision=?)""",
                (task,key,chat,post["decision"]))
        conn.commit()
    LOG.info("Telegram Triangle %s %s", ("demo " if key.startswith("demo-") else "") + phase,"unchanged or unavailable" if noop else "delivered")


def excel_history(chat_id: int) -> bytes:
    def eastern(ms):
        return datetime.fromtimestamp(ms/1000,NEW_YORK_TZ).replace(tzinfo=None,microsecond=0)
    with closing(db_connect()) as conn:
        rows = conn.execute("""SELECT opening,start_ms,decision,decided_ms FROM triangle
            JOIN triangle_posts USING(id) WHERE chat_id=? AND original IS NOT NULL AND id NOT LIKE 'demo-%'
            ORDER BY start_ms,original""",(chat_id,)).fetchall()
    wb = Workbook()
    ws = wb.active
    ws.title = "True Reversal"
    ws.freeze_panes = "A2"
    ws.sheet_view.showGridLines = False
    ws.append(["Date (ET)", "Time (ET)", "Ticker", "Direction", "Status", "Decision time (ET)"])
    colors = {"Accepted":("DCFCE7","166534"),"Canceled":("FEE2E2","991B1B"),"Pending":("FEF3C7","92400E"),
              "Sent":("DBEAFE","1E40AF")}
    for idx,r in enumerate(rows,2):
        dt = eastern(r["start_ms"])
        ticker,side,_ = TRIANGLE.fullmatch(r["opening"]).groups()
        ws.append([dt.date(),dt.time(),ticker,side,r["decision"],
                   eastern(r["decided_ms"]) if r["decided_ms"] else None])
        cells = [ws.cell(idx,j) for j in range(1,7)]
        for cell,fmt in zip((cells[0],cells[1],cells[5]),("yyyy-mm-dd","hh:mm:ss","yyyy-mm-dd hh:mm:ss")):
            cell.number_format = fmt
        bg,fg = colors[r["decision"]]
        cells[4].fill = PatternFill("solid",fgColor=bg)
        cells[4].font = Font(bold=True,color=fg)
        cells[3].font = Font(bold=True,color="166534" if side=="BUY" else "991B1B")
    ws.auto_filter.ref = ws.dimensions
    for i,width in enumerate([17,16,16,17,18,27],1):
        ws.column_dimensions[get_column_letter(i)].width = width
        header = ws.cell(1,i)
        header.fill = PatternFill("solid",fgColor="153550")
        header.font = Font(bold=True,color="FFFFFF")
        header.alignment = Alignment(vertical="center")
    ws.row_dimensions[1].height = 24
    with closing(db_connect()) as db:
        fvg.export(db, wb, chat_id)
    stream = io.BytesIO()
    wb.save(stream)
    return stream.getvalue()


def current_status() -> str:
    with closing(db_connect()) as conn:
        row = conn.execute("SELECT opening FROM triangle WHERE opening IS NOT NULL AND id NOT LIKE 'demo-%' ORDER BY start_ms DESC LIMIT 1").fetchone()
    return "True Reversal M1 v3\n" + ("Latest signal: " + row[0] if row else "Waiting for the first TradingView signal.")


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
            body = "M5 • Alarm 01:45 ET • /status for selection • /stop to unsubscribe."
            fvg.menu(conn, chat_id, int(time.time()*1000))
        elif command == "/stop":
            conn.execute("DELETE FROM authorized_chats WHERE chat_id=?", (chat_id,))
            conn.execute("DELETE FROM outbox WHERE chat_id=? AND id NOT LIKE 'tri:edit:%'", (chat_id,))
            conn.execute("UPDATE triangle_posts SET stopped=1 WHERE chat_id=? AND reply IS NULL", (chat_id,))
            body = "Unsubscribed. Send /start whenever you want signals again."
        elif not authorized:
            body = "Send /start to subscribe to free RSI alerts."
        elif command == "/reset" or text.strip() == RESET_BUTTON:
            if conn.execute("INSERT OR IGNORE INTO settings VALUES(?, '1')", (f"f5_reset_update:{update_id}",)).rowcount:
                fvg.reset(conn, chat_id, int(time.time()*1000))
            conn.commit()
            return
        elif command == "/help":
            body = "M5 • /start subscribe • /reset clear selection • /status select or report • /history Excel • /stop unsubscribe. Wait for the next opportunity records a 1R loss."
        elif command == "/history" or text.strip() == HISTORY_BUTTON:
            enqueue(conn, f"history:{update_id}", chat_id, str(message_id))
            conn.commit()
            return
        else:
            if command in ("/status", "/m5") or conn.execute("SELECT 1 FROM fvg_users WHERE chat=?", (chat_id,)).fetchone():
                fvg.menu(conn, chat_id, int(time.time()*1000))
                conn.commit()
                return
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
    response.raise_for_status()
    result=response.json()
    if not result.get("ok"):
        raise RuntimeError("Telegram special task returned not-ok")
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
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
                    is_signal = task_id.startswith("tri:")
                    try:
                        if is_signal:
                            await deliver_triangle(client, endpoint, row)
                            continue
                        if task_id.startswith("history:"):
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

                        payload = {"chat_id": row["chat_id"], "text": row["body"]}
                        if task_id.startswith("f5:"):
                            content = json.loads(row["body"])
                            expiry = content.pop("expires")
                            day, minute = fvg.window(int(time.time()*1000))
                            with closing(db_connect()) as db, db:
                                if not is_authorized(db,row["chat_id"]) or (expiry and (day != expiry or minute >= 660)):
                                    db.execute("DELETE FROM outbox WHERE id=?", (task_id,))
                                    continue
                            payload.update(content)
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
                await asyncio.sleep(0.25 if not rows else 0.05)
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
    alarm_worker = asyncio.create_task(fvg.alarms(db_connect, LOG)) if telegram_ready else None
    try:
        yield
    finally:
        if alarm_worker is not None:
            alarm_worker.cancel()
            try:
                await alarm_worker
            except asyncio.CancelledError:
                pass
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
    return {"ok": True, "model": "FVG5", "telegram_ready": telegram_ready, "paired_chats": count, "persistent_volume": config.database_path.resolve().is_relative_to(Path("/data")) if config else False}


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
        if raw.lstrip().startswith(b"{"):
            with closing(db_connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                accepted = fvg.accept(db,json.loads(raw),int(time.time()*1000))
            return {"ok":True, "accepted":accepted}
        return {"ok":True, "accepted":accept_triangle(raw.decode("utf-8").strip())}
    except ValueError as ex:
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
            callback = content["callback_query"] or {}
            callback_id = callback.get("id")
            if isinstance(callback_id, str):
                if str(callback.get("data","")).startswith("f5:"):
                    with closing(db_connect()) as db, db:
                        db.execute("BEGIN IMMEDIATE")
                        answer = fvg.action(db, callback, int(time.time()*1000))
                else:
                    answer = decide(callback)
                try:
                    async with httpx.AsyncClient(timeout=4) as client:
                        await client.post(f"https://api.telegram.org/bot{config.telegram_token}/answerCallbackQuery",
                                          json={"callback_query_id":callback_id,"text":answer})
                except httpx.HTTPError:
                    LOG.warning("Callback acknowledgement failed")
        else:
            handle_telegram_update(content)
    return {"ok": True}
