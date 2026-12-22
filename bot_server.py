"""TradingView True Reversal M1 Triangle v3 alerts to Telegram. No trade execution."""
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
from contextlib import asynccontextmanager, closing
from datetime import datetime, timezone
from pathlib import Path
from openpyxl import Workbook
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
STATUS_KEYBOARD = {
    "keyboard": [[{"text": HISTORY_BUTTON}]],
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
        # Drain only obsolete tasks. Keep previous signal history and opt-ins.
        conn.execute("""DELETE FROM outbox WHERE id NOT LIKE 'tri:%'
                     AND id NOT LIKE 'history:%' AND id NOT LIKE 'status:%'
                     AND id NOT LIKE 'delete:%' AND id NOT LIKE 'delete_request:%'""")
        conn.execute("UPDATE scanner_setups SET state='retired' WHERE state IN ('waiting','pending','reversal_ready')")
        if not conn.execute("SELECT 1 FROM settings WHERE key='triangle_v3'").fetchone():
            conn.execute("DELETE FROM outbox WHERE id LIKE 'status:%'")
            conn.execute("INSERT INTO settings VALUES('triangle_v3','1')")
        conn.commit()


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


# Match only the two literal alert() formats in True_Reversal_M1_v3.pine.
CLOCK = r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}"
TRIANGLE = re.compile(
    rf"(EURUSD|EURJPY|USDJPY), (BUY|SELL)(?:, ({CLOCK}) ET"
    rf"| FINISHED, ({CLOCK}) ET, start ({CLOCK}) ET, ([0-9]{{1,8}})s)"
)


def eastern_ms(clock: str) -> int:
    dt = datetime.strptime(clock, "%Y-%m-%d %H:%M:%S")
    # Select the nearest valid instant on New York's DST transition.
    candidates = [dt.replace(tzinfo=NEW_YORK_TZ, fold=f).timestamp() for f in (0, 1)]
    valid = [t for t in candidates if datetime.fromtimestamp(t, NEW_YORK_TZ).replace(tzinfo=None) == dt]
    if not valid:
        raise ValueError("Invalid Eastern time")
    return int(min(valid, key=lambda t: abs(time.time()-t)) * 1000)


def accept_triangle(body: str) -> bool:
    assert config is not None
    match = TRIANGLE.fullmatch(body)
    if not match:
        LOG.info("Ignored non-Triangle alert")
        return False
    symbol, side, opening, ending, origin, duration = match.groups()
    stamp = eastern_ms(opening or ending)
    if not -120000 <= time.time()*1000 - stamp <= config.stale_after_minutes*60000:
        raise ValueError("Stale or future event")
    start = stamp if opening else eastern_ms(origin)
    if ending and (start > stamp or abs((stamp-start)//1000-int(duration)) > 1):
        raise ValueError("Inconsistent duration")
    key = hashlib.sha256(f"{symbol}:{side}:{start}".encode()).hexdigest()
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("INSERT OR IGNORE INTO triangle(id,start_ms) VALUES(?,?)", (key,start))
        if opening:
            changed = conn.execute("UPDATE triangle SET opening=? WHERE id=? AND opening IS NULL",
                                   (body,key)).rowcount
            if changed:
                conn.execute("INSERT INTO triangle_posts(id,chat_id) SELECT ?,chat_id FROM authorized_chats", (key,))
        else:
            changed = conn.execute("UPDATE triangle SET ending=?,end_ms=?,duration=? WHERE id=? AND ending IS NULL",
                                   (body,stamp,int(duration),key)).rowcount
        if not changed:
            return False
        # A finish can arrive first. Queue replies only after the opening
        # message has its own Telegram ID in the recipient's private chat.
        if opening:
            for chat in authorized_chats(conn):
                enqueue(conn, f"tri:start:{key}:{chat}", chat, body)
        else:
            for row in conn.execute("SELECT chat_id FROM triangle_posts WHERE id=? AND original IS NOT NULL AND stopped=0", (key,)):
                chat = row["chat_id"]
                enqueue(conn, f"tri:end:{key}:{chat}", chat, body)
        conn.commit()
    LOG.info("Triangle %s %s %s", symbol, side, "start" if opening else "finish")
    return True


async def deliver_triangle(client, endpoint, row):
    task, chat = row["id"], row["chat_id"]
    _, phase, key, _ = task.split(":")
    with closing(db_connect()) as conn:
        post = conn.execute("""SELECT p.* FROM triangle_posts p JOIN authorized_chats USING(chat_id)
            JOIN outbox o ON o.chat_id=p.chat_id WHERE p.id=? AND p.chat_id=? AND o.id=? AND p.stopped=0""",
            (key, chat, task)).fetchone()
        if not post or post["original" if phase=="start" else "reply"] is not None:
            conn.execute("DELETE FROM outbox WHERE id=?", (task,))
            conn.commit()
            return
    payload = {"chat_id":chat, "text":row["body"]}
    if phase == "end":
        payload["reply_parameters"] = {"message_id":post["original"],"allow_sending_without_reply":True}
    response = await client.post(endpoint+"/sendMessage", json=payload)
    if response.status_code == 403:
        with closing(db_connect()) as conn:
            conn.execute("DELETE FROM authorized_chats WHERE chat_id=?", (chat,))
            conn.execute("UPDATE triangle_posts SET stopped=1 WHERE chat_id=? AND reply IS NULL", (chat,))
            conn.execute("DELETE FROM outbox WHERE chat_id=?", (chat,))
            conn.commit()
        return
    response.raise_for_status()
    data = response.json()
    mid = data.get("result",{}).get("message_id")
    if not data.get("ok") or not isinstance(mid,int):
        raise RuntimeError("Telegram delivery unconfirmed")
    with closing(db_connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        if phase == "start":
            conn.execute("UPDATE triangle_posts SET original=? WHERE id=? AND chat_id=?", (mid,key,chat))
            end = conn.execute("""SELECT ending FROM triangle JOIN triangle_posts USING(id)
                WHERE id=? AND chat_id=? AND stopped=0""", (key,chat)).fetchone()
            if end and end["ending"]:
                enqueue(conn, f"tri:end:{key}:{chat}", chat, end["ending"])
        else:
            conn.execute("UPDATE triangle_posts SET reply=? WHERE id=? AND chat_id=?", (mid,key,chat))
        conn.execute("DELETE FROM outbox WHERE id=?", (task,))
        conn.commit()
    LOG.info("Telegram Triangle %s delivered",phase)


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
        rows = conn.execute("""SELECT opening,ending,duration,original,reply FROM triangle
            JOIN triangle_posts USING(id) WHERE chat_id=? AND original IS NOT NULL ORDER BY start_ms""", (chat_id,)).fetchall()
        summary.append(["True Reversal signals",len(rows)])
        sheets("True Reversal", ["Start ET","Finish ET","Seconds","Original message ID","Reply message ID"], rows)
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


def current_status() -> str:
    with closing(db_connect()) as conn:
        row = conn.execute("""SELECT COALESCE(ending,opening) FROM triangle
            WHERE opening IS NOT NULL ORDER BY COALESCE(end_ms,start_ms) DESC,start_ms DESC LIMIT 1""").fetchone()
    return "True Reversal M1 v3\n" + ("Latest event: " + row[0] if row else "Waiting for the first TradingView signal.")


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
            body = "Subscribed to True Reversal M1 alerts. Send /stop to unsubscribe.\n" + current_status()
        elif command == "/stop":
            conn.execute("DELETE FROM authorized_chats WHERE chat_id=?", (chat_id,))
            conn.execute("DELETE FROM outbox WHERE chat_id=?", (chat_id,))
            conn.execute("UPDATE triangle_posts SET stopped=1 WHERE chat_id=? AND reply IS NULL", (chat_id,))
            body = "Unsubscribed. Send /start whenever you want signals again."
        elif not authorized:
            body = "Send /start to subscribe to free RSI alerts."
        elif command == "/help":
            body = "RSI Signaller commands: /start subscribe, /stop unsubscribe, /status latest signal, /history Excel history."
        elif command == "/history" or text.strip() == HISTORY_BUTTON:
            enqueue(conn, f"history:{update_id}", chat_id, str(message_id))
            conn.commit()
            return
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
    return {"ok": True, "model": "TRUE_REVERSAL_M1_V3", "telegram_ready": telegram_ready, "paired_chats": count, "persistent_volume": config.database_path.resolve().is_relative_to(Path("/data")) if config else False}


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
            callback_id = (content["callback_query"] or {}).get("id")
            if isinstance(callback_id, str):
                async with httpx.AsyncClient(timeout=4) as client:
                    await client.post(f"https://api.telegram.org/bot{config.telegram_token}/answerCallbackQuery",
                                      json={"callback_query_id":callback_id,"text":"This setup has ended."})
        else:
            handle_telegram_update(content)
    return {"ok": True}

