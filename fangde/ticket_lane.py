"""Bounded, durable ownership of broker-acknowledged tickets and their exposure."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from contextvars import ContextVar
from decimal import Decimal
import logging
from pathlib import Path
import sqlite3
import threading

LOG = logging.getLogger(__name__)


_admission_expired = ContextVar("submission_admission_expired", default=None)


@contextmanager
def submission_window(expired):
    token = _admission_expired.set(expired)
    try:
        yield
    finally:
        _admission_expired.reset(token)


def check_submission_window():
    expired = _admission_expired.get()
    if expired is not None and expired():
        raise ValueError("Command expired or worker stopped before broker submission")


class AlreadyCancelling(Exception):
    """A competing exact-ticket cancellation already owns the durable send marker."""


class TicketLane:
    def __init__(self, path, account, settle, *, capacity=10, on_failure=None, blocked_error=RuntimeError):
        self.path = Path(path)
        self.account = account
        self.settle = settle
        self.capacity = capacity
        self.on_failure = on_failure
        self.blocked_error = blocked_error
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with self.db() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS ticket_work (
                account TEXT NOT NULL, command TEXT NOT NULL, ticket TEXT NOT NULL,
                symbol TEXT NOT NULL, side TEXT NOT NULL, qty TEXT NOT NULL, price TEXT NOT NULL,
                filled TEXT NOT NULL DEFAULT '0', state TEXT NOT NULL, sent INTEGER NOT NULL DEFAULT 0,
                terminal_seen INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(account,command), UNIQUE(account,ticket))""")
            db.execute("CREATE INDEX IF NOT EXISTS active_ticket_work ON ticket_work(account,state)")
        self.cv = threading.Condition()
        self.running = {}
        self.executor = ThreadPoolExecutor(max_workers=capacity, thread_name_prefix="ticket-followup")
        self.closing = False

    @contextmanager
    def db(self):
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA synchronous=FULL")
            with db:
                yield db

    def pending(self):
        with self.db() as db:
            return [dict(r) for r in db.execute("SELECT * FROM ticket_work WHERE account=? AND state IN ('active','blocked')",
                                                (self.account,))]

    def reservations(self, side, symbol=None):
        with self.db() as db:
            rows = db.execute("""SELECT ticket,symbol,qty,price,filled,state FROM ticket_work WHERE account=?
                AND side=? AND state IN ('active','resting','blocked')""", (self.account,side))
            return {r["ticket"]: (Decimal(r["qty"])-(Decimal(r["filled"]) if r["state"]=="resting" else 0), Decimal(r["price"]))
                    for r in rows if symbol is None or r["symbol"] == symbol}

    def check_writable(self):
        if self.closing:
            raise RuntimeError("Worker is shutting down before new submission")
        if any(r["state"]=="blocked" for r in self.pending()):
            raise self.blocked_error("Account has an unresolved ticket; reconciliation required")
        with self.db() as db:
            unpriced_buy = db.execute("""SELECT 1 FROM ticket_work WHERE account=? AND side='BUY'
                AND price='0' AND state IN ('active','resting') LIMIT 1""", (self.account,)).fetchone()
        if unpriced_buy:
            raise ValueError("An open market buy has no verified price cap for overlapping orders")
        check_submission_window()

    def block_ticket(self, ticket):
        with self.db() as db:
            db.execute("UPDATE ticket_work SET state='blocked' WHERE account=? AND ticket=? AND state='active'",
                       (self.account,ticket))
        with self.cv:
            self.cv.notify_all()

    def await_capacity(self, *, exclusive=False):
        with self.cv:
            waited = False
            while True:
                outstanding = self.pending()
                if self.closing:
                    raise RuntimeError("Worker is shutting down before new submission")
                if any(r["state"] == "blocked" for r in outstanding):
                    raise self.blocked_error("Earlier exact ticket needs reconciliation before another submission")
                check_submission_window()
                if len(outstanding) < (1 if exclusive else self.capacity):
                    return waited
                waited = True
                self.cv.wait(.15)

    def register(self, key, ticket, symbol, side, qty, price, *, resting_fill=None):
        quantity = Decimal(str(qty))
        limit = Decimal(0) if price is None else Decimal(str(price))
        filled = Decimal(0) if resting_fill is None else Decimal(str(resting_fill))
        if (not key or not ticket or not symbol or side not in {"BUY","SELL"} or
                not quantity.is_finite() or not limit.is_finite() or quantity<=0 or (price is not None and limit<=0)
                or not filled.is_finite() or not 0 <= filled <= quantity):
            raise ValueError("Invalid exact-ticket reservation")
        with self.db() as db:
            db.execute("""INSERT OR IGNORE INTO ticket_work(account,command,ticket,symbol,side,qty,price,state,filled)
                VALUES(?,?,?,?,?,?,?,?,?)""",(self.account,key,ticket,symbol,side,str(quantity),str(limit),
                "active" if resting_fill is None else "resting",str(filled)))
            row = db.execute("SELECT ticket,symbol,side,qty,price FROM ticket_work WHERE account=? AND command=?",
                             (self.account,key)).fetchone()
            if (row is None or tuple(row)[:3] != (ticket,symbol,side) or
                    Decimal(row["qty"]) != quantity or Decimal(row["price"]) != limit):
                raise RuntimeError("Conflicting ticket identity in durable follow-up")

    def owner(self, ticket):
        with self.db() as db:
            row = db.execute("SELECT command,state FROM ticket_work WHERE account=? AND ticket=?",
                             (self.account,ticket)).fetchone()
            return (row["command"],row["state"]) if row else None

    def wait_ticket(self, key):
        with self.cv:
            while key in self.running:
                self.cv.wait()

    def owns(self, key):
        with self.cv:
            return key in self.running

    def submit(self, key):
        with self.cv:
            if self.closing:
                raise RuntimeError("Cannot schedule a ticket during shutdown")
            if key not in self.running:
                task = self.executor.submit(self._drive, key)
                self.running[key] = task
                task.add_done_callback(lambda _: self._completed(key))

    def _completed(self, key):
        with self.cv:
            self.running.pop(key, None)
            self.cv.notify_all()

    def _drive(self, key):
        try:
            self.settle(key)
        except Exception as exc:
            with self.db() as db:
                db.execute("UPDATE ticket_work SET state='blocked' WHERE account=? AND command=? AND state='active'",
                           (self.account,key))
            LOG.error("Exact ticket follow-up needs reconciliation command=%s error=%s", key, type(exc).__name__)
            if self.on_failure is not None:
                self.on_failure(key,exc)

    def finish(self, key, *, terminal, filled):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT qty,filled,terminal_seen FROM ticket_work WHERE account=? AND command=?", (self.account,key)).fetchone()
            if row is None:
                return
            quantity = Decimal(str(filled))
            if not 0 <= quantity <= Decimal(row["qty"]):
                raise ValueError("Inconsistent cumulative broker fill")
            db.execute("UPDATE ticket_work SET state=?,filled=?,terminal_seen=MAX(terminal_seen,?) WHERE account=? AND command=?",
                       ("done" if terminal or row["terminal_seen"] else "resting",
                        str(max(quantity, Decimal(row["filled"]))), int(terminal), self.account, key))

    def observe(self, snapshots):
        """Only confirmed broker status can release a resting DAY reservation."""
        if not snapshots:
            return
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            known = {r["ticket"]:dict(r) for r in db.execute("""SELECT command,ticket,symbol,side,qty,price,filled,state FROM ticket_work
                WHERE account=? AND state IN ('active','resting','blocked')""", (self.account,))}
            if not known:
                return
            for v in snapshots:
                row = known.get(str(v.get("order_id","")))
                if row is None or v.get("account_id") != self.account:
                    continue
                try:
                    filled = Decimal(str(v.get("filled_quantity")))
                    quantity = Decimal(str(v.get("quantity")))
                    matches = (v.get("symbol")==row["symbol"] and str(v.get("side","")).upper()==row["side"]
                               and quantity==Decimal(row["qty"]) and Decimal(row["filled"])<=filled<=quantity)
                    if v.get("limit_price") is not None and Decimal(row["price"]) > 0:
                        matches = matches and Decimal(str(v["limit_price"])) == Decimal(row["price"])
                    if v.get("status") == "FILLED":
                        matches = matches and filled == quantity
                except ArithmeticError:
                    matches = False
                if not matches:
                    continue
                terminal = v.get("status") in {"FILLED","CANCELED","REJECTED","EXPIRED"}
                row["filled"] = str(filled)
                db.execute("""UPDATE ticket_work SET state=CASE WHEN state IN ('resting','blocked') AND ? THEN 'done' ELSE state END,
                    filled=?,terminal_seen=MAX(terminal_seen,?) WHERE account=? AND command=?""",
                    (terminal,str(filled),int(terminal),self.account,row["command"]))

    def close(self):
        with self.cv:
            self.closing = True
            self.cv.notify_all()
        self.executor.shutdown(wait=True)


def claim_managed_cancel(path, account, ticket, *, retry=False):
    """Called at the last pre-wire callback under the existing broker send guard."""
    if not Path(path).is_file():
        return
    with closing(sqlite3.connect(path,timeout=10)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT sent FROM ticket_work WHERE account=? AND ticket=?", (account,ticket)).fetchone()
        if row is None:
            return
        if (not retry and row[0]) or (retry and row[0] != 1):
            raise AlreadyCancelling()
        db.execute("UPDATE ticket_work SET sent=? WHERE account=? AND ticket=?", (2 if retry else 1,account,ticket))
