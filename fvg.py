"""Private, per-subscriber five-minute setup and R journal."""
import asyncio
import json
import math
import os
import time
from collections import defaultdict
from contextlib import closing
from datetime import datetime
from zoneinfo import ZoneInfo

from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter

ET = ZoneInfo("America/New_York")
PAIRS = ("EURUSD", "EURJPY", "USDJPY")
SIDES = ("BUY", "SELL")
SCHEMA = """
CREATE TABLE IF NOT EXISTS fvg_users(chat INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS fvg_days(
 chat INTEGER, day TEXT, pair TEXT, side TEXT, phase TEXT, attempt INTEGER,
 armed INTEGER, PRIMARY KEY(chat,day));
CREATE TABLE IF NOT EXISTS fvg_log(
 chat INTEGER, day TEXT, attempt INTEGER, pair TEXT, side TEXT, origin INTEGER,
 level REAL, ms INTEGER, price REAL, result TEXT, decided INTEGER,
 PRIMARY KEY(chat,day,attempt), UNIQUE(chat,pair,side,ms));
"""


def init(db):
    db.executescript(SCHEMA)
    owner = os.getenv("SESSION_ALARM_CHAT_ID", "")
    if owner.isdigit():
        db.execute("INSERT OR IGNORE INTO fvg_users SELECT chat_id FROM authorized_chats WHERE chat_id=?", (owner,))
    db.commit()


def clock(ms):
    return datetime.fromtimestamp(ms / 1000, ET)


def window(ms):
    now = clock(ms)
    return now.date().isoformat(), now.hour * 60 + now.minute


def send(db, chat, text, buttons=(), key=None, expires=None):
    body = {"text": text, "expires": expires}
    if buttons:
        body["reply_markup"] = {"inline_keyboard": [
            [{"text": label, "callback_data": "f5:" + action} for label, action in row]
            for row in buttons]}
    db.execute("INSERT OR IGNORE INTO outbox(id,chat_id,body,available_at) VALUES(?,?,?,?)",
               ("f5:" + str(chat) + ":" + (key or str(time.time_ns())), chat, json.dumps(body), time.time()))


def state(db, chat, day):
    return db.execute("SELECT * FROM fvg_days WHERE chat=? AND day=?", (chat, day)).fetchone()


def outcomes(day, attempt):
    return [[("✅ We got take profit", f"{day}:tp:{attempt}")],
            [("🔄 Wait for the next opportunity", f"{day}:sl:{attempt}")]]


def revision(db, chat, day):
    row = db.execute("SELECT value FROM settings WHERE key=?", (f"f5_rev:{chat}:{day}",)).fetchone()
    return row[0] if row else "0"


def reset(db, chat, ms):
    day, minute = window(ms)
    r = state(db, chat, day)
    if r and r["phase"] == "reported":
        send(db, chat, "An entry is pending. Report its outcome first. Your history is unchanged.")
    elif r and r["phase"] == "done":
        send(db, chat, "Session complete. The next 01:45 ET alarm is still on.")
    else:
        db.execute("DELETE FROM fvg_days WHERE chat=? AND day=?", (chat, day))
        db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (f"f5_rev:{chat}:{day}", str(time.time_ns())))
        db.execute("DELETE FROM outbox WHERE chat_id=? AND id LIKE 'f5:%' AND json_extract(body,'$.expires')=?", (chat, day))
        send(db, chat, "✅ Setup reset • Daily alarm on at 01:45 ET • History preserved.")
    menu(db, chat, ms)


def menu(db, chat, ms, alarm=False):
    day, minute = window(ms)
    db.execute("INSERT OR IGNORE INTO fvg_users VALUES(?)", (chat,))
    rev = revision(db, chat, day)
    reset_row = [("🔄 Reset", f"{day}:reset:now:{rev}")]
    if not 105 <= minute < 660:
        send(db, chat, "M5 • Selection opens at 01:45 ET. Entries 02:00–11:00 ET.")
    else:
        r = state(db, chat, day)
        if not r:
            title = "⏰ Session opens at 02:00 ET. Choose one pair." if alarm else "M5 • Choose one pair"
            send(db, chat, title, [[(p, f"{day}:pair:{p}:{rev}") for p in PAIRS]],
                 "alarm:" + day if alarm else None, day)
        elif not r["side"]:
            send(db, chat, r["pair"] + " • Choose direction",
                 [[(s, f"{day}:side:{s}:{rev}") for s in SIDES], reset_row], expires=day)
        elif r["phase"] == "waiting":
            send(db, chat, f"{r['pair']} {r['side']} • Waiting for M5 confirmation • 1:{r['attempt']+1}",
                 outcomes(day,r["attempt"]) + [reset_row], expires=day)
        elif r["phase"] == "done":
            send(db, chat, "Today’s session is complete.")
    if not alarm:
        for row in db.execute("SELECT * FROM fvg_log WHERE chat=? AND result IS NULL ORDER BY day", (chat,)):
            send(db, chat, f"{row['day']} • {row['pair']} {row['side']} • Attempt {row['attempt']} • Report outcome",
                 outcomes(row["day"], row["attempt"]))


def action(db, callback, ms):
    msg = callback.get("message") or {}
    info = msg.get("chat") or {}
    chat = info.get("id")
    if info.get("type") != "private" or chat != callback.get("from", {}).get("id"):
        return "Private chat only."
    if not db.execute("SELECT 1 FROM authorized_chats WHERE chat_id=?", (chat,)).fetchone():
        return "Use /start first."
    parts = callback["data"].split(":")
    if len(parts) not in (4,5):
        return "Invalid button."
    _, day, op, arg = parts[:4]
    today, minute = window(ms)
    active = day == today and 105 <= minute < 660
    r = state(db, chat, day)
    if op in ("tp", "sl"):
        if r and r["phase"] == "waiting" and str(r["attempt"]) == arg:
            return "Wait for a confirmed entry first."
        if not r or r["phase"] != "reported" or str(r["attempt"]) != arg:
            return "Already handled."
        won = op == "tp"
        retry = active and not won
        db.execute("UPDATE fvg_log SET result=?,decided=? WHERE chat=? AND day=? AND attempt=? AND result IS NULL",
                   (op.upper(), ms, chat, day, arg))
        db.execute("UPDATE fvg_days SET phase=?,attempt=attempt+?,armed=? WHERE chat=? AND day=?",
                   ("waiting" if retry else "done", int(retry), ms, chat, day))
        result = f"TP +{int(arg)+1}R • Day +2R" if won else f"SL −1R • Day −{arg}R"
        if retry:
            result += f"\nWaiting for {r['pair']} {r['side']} • 1:{int(arg)+2}"
        send(db, chat, day + " • " + result)
        return "Outcome recorded."
    if day != today or (parts[4] if len(parts) == 5 else "0") != revision(db, chat, day):
        return "Old setup. Use /status."
    if op == "reset":
        reset(db, chat, ms)
        return "See current session."
    if not active:
        return "Selection closed."
    if op == "pair" and arg in PAIRS and not r:
        n = db.execute("SELECT COALESCE(MAX(attempt),0)+1 FROM fvg_log WHERE chat=? AND day=?", (chat, day)).fetchone()[0]
        db.execute("INSERT INTO fvg_days VALUES(?,?,?,NULL,'choosing',?,0)", (chat, day, arg, n))
    elif op == "side" and arg in SIDES and r and not r["side"]:
        db.execute("UPDATE fvg_days SET side=?,phase='waiting',armed=? WHERE chat=? AND day=?",
                   (arg, ms, chat, day))
    else:
        return "Use /status for the current setup."
    menu(db, chat, ms)
    return "Selected."


def accept(db, event, now):
    if not isinstance(event, dict) or event.get("model") != "FVG5":
        raise ValueError()
    pair, side, ms, origin, p, o, c = (event.get(k) for k in
                                       ("pair","side","ms","origin","level","open","close"))
    if pair not in PAIRS or side not in SIDES or type(ms) != int or type(origin) != int:
        raise ValueError()
    if ms % 300000 or not 0 <= now-ms < 300000 or not 0 < ms-origin <= 168*3600000:
        return False
    if not all(type(v) in (int,float) and 0 < v < 1e6 and math.isfinite(v) for v in (o,p,c)):
        raise ValueError()
    day, minute = window(ms)
    if not (120 <= minute < 660 and window(now)[0] == day and window(now)[1] < 660):
        return False
    if not (o <= p < c if side == "BUY" else o >= p > c):
        return False
    rows = db.execute("""SELECT d.* FROM fvg_days d JOIN authorized_chats a ON a.chat_id=d.chat
        WHERE day=? AND pair=? AND side=? AND phase='waiting' AND armed<?""", (day,pair,side,ms)).fetchall()
    for row in rows:
        chat, n = row["chat"], row["attempt"]
        db.execute("INSERT INTO fvg_log VALUES(?,?,?,?,?,?,?,?,?,NULL,NULL)",
                   (chat,day,n,pair,side,origin,p,ms,c))
        db.execute("UPDATE fvg_days SET phase='reported' WHERE chat=? AND day=?", (chat,day))
        send(db, chat, f"{pair} {side} • {clock(ms):%H:%M} ET\nM5 level {p} • Close {c}\nAttempt {n} • 1:{n+1}",
             outcomes(day,n), f"signal:{day}:{n}", day)
    return bool(rows)


def alarm_tick(db, ms):
    day, minute = window(ms)
    if minute != 105:
        return
    if db.execute("INSERT OR IGNORE INTO settings VALUES(?,'1')", ("fvg_alarm:"+day,)).rowcount:
        for row in db.execute("SELECT chat FROM fvg_users JOIN authorized_chats ON chat=chat_id").fetchall():
            menu(db,row[0],ms,True)


async def alarms(connect, log):
    while True:
        try:
            with closing(connect()) as db, db:
                alarm_tick(db, int(time.time()*1000))
        except Exception:
            log.exception("M5 alarm failed")
        await asyncio.sleep(10)


def export(db, wb, chat):
    trades = wb.create_sheet("M5 Trades", 0)
    trades.append(["Day ET","Time ET","Pair","Side","Attempt","Origin ET","Level","Close",
                   "Risk R","Target R","Outcome","Net R","Reported ET"])
    groups = [defaultdict(list) for _ in range(3)]
    for r in db.execute("SELECT * FROM fvg_log WHERE chat=? ORDER BY ms",(chat,)):
        dt = clock(r["ms"])
        n = r["attempt"]
        value = {"TP":n+1, "SL":-1, None:None}[r["result"]]
        trades.append([dt.date(),dt.time(),r["pair"],r["side"],n,clock(r["origin"]).replace(tzinfo=None),
                       r["level"],r["price"],1,n+1,r["result"] or "Pending",value,
                       clock(r["decided"]).replace(tzinfo=None) if r["decided"] else None])
        for g,k in zip(groups,[r["day"],dt.strftime("%G-W%V"),dt.strftime("%Y-%m")]):
            g[k].append(value)
    for i,(name,g) in enumerate(zip(["Daily","Weekly","Monthly"],groups),1):
        ws = wb.create_sheet(name,i)
        ws.append(["Period ET","Signals","Wins","Losses","Pending","Win rate","Gross R","Lost R","Net R"])
        for k,values in g.items():
            wins = [v for v in values if v and v>0]
            losses = values.count(-1)
            count = len(wins)+losses
            ws.append([k,len(values),len(wins),losses,len(values)-count,len(wins)/count if count else None,
                       sum(wins),losses,sum(wins)-losses if count else None])
            ws.cell(ws.max_row,6).number_format = "0.0%"
    for ws in wb.worksheets[:4]:
        ws.freeze_panes = "A2"
        ws.auto_filter.ref = ws.dimensions
        ws.sheet_view.showGridLines = False
        ws.row_dimensions[1].height = 24
        for cell in ws[1]:
            ws.column_dimensions[get_column_letter(cell.column)].width = 23 if cell.value in ("Origin ET","Reported ET") else 16
            cell.font = Font(bold=True,color="FFFFFF")
            cell.fill = PatternFill("solid",fgColor="125968")
    wb.active = 0

