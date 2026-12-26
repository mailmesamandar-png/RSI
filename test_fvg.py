import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from datetime import datetime
from io import BytesIO
from openpyxl import load_workbook
import bot_server as b
import fvg


def at(h, m, month=12):
    return int(datetime(2026,month,21,h,m,tzinfo=fvg.ET).timestamp()*1000)


class Model(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        b.config = SimpleNamespace(database_path=Path(tmp.name)/"test.db")
        b.initialize_db()
        b.initialize_db()
        self.db = b.db_connect()
        self.addCleanup(self.db.close)
        self.db.execute("INSERT INTO authorized_chats VALUES(42,0)")
        self.db.execute("INSERT OR IGNORE INTO fvg_users VALUES(42)")
        self.event = dict(model="FVG5",pair="USDJPY",side="SELL",origin=at(1,0),
                          level=160.880,open=161,close=160.850,ms=at(2,5))

    def click(self, button, now=at(1,55)):
        return fvg.action(self.db, dict(message={"chat":{"id":42,"type":"private"}},
            **{"from":{"id":42},"data":"f5:2026-12-21:"+button}), now)

    def test_outcomes(self):
        db = self.db
        for month in [6,12]:
            for _ in range(2):
                fvg.alarm_tick(db,at(1,45,month))
        self.assertEqual(db.execute("SELECT count(*) FROM outbox").fetchone()[0],2)
        self.assertFalse(fvg.accept(db,self.event,at(2,5)))
        self.click("pair:USDJPY")
        self.click("side:SELL")
        for change in ({"pair":"EURJPY"},{"side":"BUY"},{"open":160.81},{"close":160.88},
                       {"ms":at(1,55)},{"ms":at(11,0)}):
            data = self.event | change
            self.assertFalse(fvg.accept(db,data,data["ms"]))
        for n in range(1,5):
            t = at(2,n*5)
            data = self.event | {"ms":t,"origin":at(1,n*5)}
            self.assertTrue(fvg.accept(db,data,t))
            self.assertFalse(fvg.accept(db,data,t))
            button = ("sl:" if n<4 else "tp:")+str(n)
            self.assertEqual(self.click(button,t+1),"Outcome recorded.")
            self.assertEqual(self.click(button,t+2),"Already handled.")
            self.assertFalse(fvg.accept(db,data,t+3))
        self.assertFalse(fvg.accept(db,self.event | {"ms":at(3,0)},at(3,0)))
        db.commit()
        book = load_workbook(BytesIO(b.excel_history(42)))
        for tab in ["Daily","Weekly","Monthly"]:
            self.assertEqual(book[tab]["I2"].value,2)
        self.assertEqual([c.value for c in book["M5 Trades"]["J"][1:]],[2,3,4,5])
        self.assertIn("True Reversal",book.sheetnames)
        self.assertEqual(load_workbook(BytesIO(b.excel_history(43)))["M5 Trades"].max_row,1)

    def test_late(self):
        self.click("pair:USDJPY")
        self.click("side:BUY")
        event = self.event | {"side":"BUY","open":160.8,"close":161}
        self.assertTrue(fvg.accept(self.db,event,at(2,5)))
        self.click("sl:1",at(11,10))
        self.assertEqual(fvg.state(self.db,42,"2026-12-21")["phase"],"done")
