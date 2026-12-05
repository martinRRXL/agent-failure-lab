"""Local, synthetic failure-injection lab; no network or credentials required."""
import argparse
import json
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor


class LostAcknowledgement(TimeoutError):
    """The simulated service committed, but the response was lost."""


class Conflict(ValueError):
    """An operation key was reused with a different request."""


class Ledger:
    def __init__(self, path):
        self.path = path
        with closing(self.connect()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS operations (
                key TEXT PRIMARY KEY, payload TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('PENDING','IN_PROGRESS','UNKNOWN','SUCCEEDED')),
                result INTEGER
            )""")

    def connect(self):
        return sqlite3.connect(self.path, timeout=10)

    def register(self, key, payload):
        with closing(self.connect()) as db, db:
            db.execute("INSERT OR IGNORE INTO operations VALUES (?, ?, 'PENDING', NULL)", (key, payload))
            previous = db.execute("SELECT payload FROM operations WHERE key=?", (key,)).fetchone()[0]
            if previous != payload:
                raise Conflict("same operation key, different payload")

    def claim(self, key):
        with closing(self.connect()) as db, db:
            return db.execute("UPDATE operations SET state='IN_PROGRESS' WHERE key=? AND state='PENDING'",
                              (key,)).rowcount == 1

    def unknown(self, key):
        with closing(self.connect()) as db, db:
            db.execute("UPDATE operations SET state='UNKNOWN' WHERE key=? AND state!='SUCCEEDED'", (key,))

    def succeed(self, key, result):
        with closing(self.connect()) as db, db:
            db.execute("UPDATE operations SET state='SUCCEEDED', result=? WHERE key=?", (result, key))

    def get(self, key):
        with closing(self.connect()) as db:
            state, result = db.execute("SELECT state, result FROM operations WHERE key=?", (key,)).fetchone()
        return {"state": state, "invoice_id": result}


class InvoiceService:
    """Separate SQLite database models a destination outside the ledger transaction."""
    def __init__(self, path, *, idempotent=True):
        self.path = path
        self.idempotent = idempotent
        with closing(self.connect()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS invoices (
                id INTEGER PRIMARY KEY, operation_key TEXT UNIQUE,
                reference TEXT NOT NULL, payload TEXT NOT NULL
            )""")

    def connect(self):
        return sqlite3.connect(self.path, timeout=10)

    def create(self, key, reference, payload, fault=None):
        if fault == "before_commit":
            raise TimeoutError("simulated connection failure before commit")
        with closing(self.connect()) as db, db:
            dedupe_key = key if self.idempotent else None
            db.execute("INSERT OR IGNORE INTO invoices(operation_key,reference,payload) VALUES (?,?,?)",
                       (dedupe_key, reference, payload))
            if self.idempotent:
                invoice, previous = db.execute("SELECT id,payload FROM invoices WHERE operation_key=?",
                                               (key,)).fetchone()
                if previous != payload:
                    raise Conflict("destination rejected a changed payload")
            else:
                invoice = db.execute("SELECT last_insert_rowid()").fetchone()[0]
        # This executes only after the remote transaction is committed.
        if fault == "lost_ack":
            raise LostAcknowledgement("invoice committed; acknowledgement lost")
        return invoice

    def lookup(self, reference, payload, *, unavailable=False):
        if unavailable:
            raise TimeoutError("reference lookup unavailable")
        with closing(self.connect()) as db:
            rows = db.execute("SELECT id,payload FROM invoices WHERE reference=?", (reference,)).fetchall()
        if len(rows) == 1 and rows[0][1] == payload:
            return rows[0][0]
        return None  # Absence or ambiguity is deliberately not treated as proof of failure.

    def count(self, reference=None):
        with closing(self.connect()) as db:
            if reference is None:
                return db.execute("SELECT COUNT(*) FROM invoices").fetchone()[0]
            return db.execute("SELECT COUNT(*) FROM invoices WHERE reference=?", (reference,)).fetchone()[0]


def request(reference, amount_cents):
    if not reference or not isinstance(amount_cents, int) or isinstance(amount_cents, bool) or amount_cents <= 0:
        raise ValueError("reference and positive integer amount_cents required")
    return json.dumps({"reference": reference, "amount_cents": amount_cents, "currency": "EUR"},
                      sort_keys=True, separators=(",", ":"))


def safe_create(ledger, service, reference, amount_cents, *, fault=None, lookup_unavailable=False):
    key = f"invoice:create:{reference}"
    payload = request(reference, amount_cents)
    ledger.register(key, payload)
    if ledger.get(key)["state"] == "SUCCEEDED":
        return ledger.get(key)
    claimed = ledger.claim(key)
    if not claimed and not service.idempotent:
        # An earlier process might still be running or have committed after losing its response.
        # No new write is authorized by an inconclusive read.
        try:
            existing = service.lookup(reference, payload, unavailable=lookup_unavailable)
        except TimeoutError:
            existing = None
        if existing is not None:
            ledger.succeed(key, existing)
        else:
            ledger.unknown(key)
        return ledger.get(key)
    try:
        invoice = service.create(key, reference, payload, fault)
    except TimeoutError:
        ledger.unknown(key)
        return ledger.get(key)
    ledger.succeed(key, invoice)
    return ledger.get(key)


def run_demo(root):
    root = Path(root)
    naive = InvoiceService(root / "naive.sqlite", idempotent=False)
    key, ref, payload = "invoice:create:order-1", "order-1", request("order-1", 10000)
    try:
        naive.create(key, ref, payload, "lost_ack")
    except TimeoutError:
        naive.create(key, ref, payload)
    safe = InvoiceService(root / "safe-service.sqlite")
    ledger = Ledger(root / "safe-ledger.sqlite")
    first = safe_create(ledger, safe, ref, 10000, fault="lost_ack")
    # New connection wrappers, same durable files: simulate a restarted worker.
    second = safe_create(Ledger(root / "safe-ledger.sqlite"), InvoiceService(root / "safe-service.sqlite"), ref, 10000)
    with ThreadPoolExecutor(max_workers=8) as pool:
        concurrent = list(pool.map(lambda _: safe_create(ledger, safe, "order-2", 20000), range(8)))
    uncertain_service = InvoiceService(root / "uncertain-service.sqlite", idempotent=False)
    uncertain_ledger = Ledger(root / "uncertain-ledger.sqlite")
    safe_create(uncertain_ledger, uncertain_service, "order-3", 30000, fault="lost_ack")
    stopped = safe_create(uncertain_ledger, uncertain_service, "order-3", 30000, lookup_unavailable=True)
    reconciled = safe_create(uncertain_ledger, uncertain_service, "order-3", 30000)
    return {
        "naive_retry": {"invoices": naive.count()},
        "idempotent_restart": {"first": first, "retry": second, "invoices_for_order": safe.count(ref)},
        "concurrent_workers": {"workers": len(concurrent), "distinct_invoice_ids": len({r["invoice_id"] for r in concurrent})},
        "no_idempotency": {"unavailable_lookup": stopped, "reconciled": reconciled, "invoices": uncertain_service.count()},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="emit machine-readable results")
    options = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="agent-failure-lab-") as tmp:
        result = run_demo(tmp)
    print(json.dumps(result, indent=2) if options.json else
          "\n".join(f"{name}: {json.dumps(value)}" for name, value in result.items()))


if __name__ == "__main__":
    main()
