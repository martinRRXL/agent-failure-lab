import tempfile
import subprocess
import sys
import unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from lab import Ledger, InvoiceService, Conflict, safe_create, run_demo


class FailureLabTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.ledger = Ledger(self.root / "ledger.db")
        self.service = InvoiceService(self.root / "service.db")

    def create(self, ref="order-1", amount=1000, **kwargs):
        return safe_create(self.ledger, self.service, ref, amount, **kwargs)

    def test_naive_duplicate(self):
        self.assertEqual(run_demo(self.root)["naive_retry"]["invoices"], 2)

    def test_ack_loss_then_restart(self):
        self.assertEqual(self.create(fault="lost_ack")["state"], "UNKNOWN")
        self.assertEqual(self.service.count(), 1)
        result = safe_create(Ledger(self.root / "ledger.db"), InvoiceService(self.root / "service.db"), "order-1", 1000)
        self.assertEqual(result["state"], "SUCCEEDED")
        self.assertEqual(self.service.count(), 1)

    def test_process_dies_after_remote_commit(self):
        code = """
import os, sys
from lab import Ledger, InvoiceService, request
ledger, service = Ledger(sys.argv[1]), InvoiceService(sys.argv[2])
key, reference, payload = "invoice:create:order-1", "order-1", request("order-1", 1000)
ledger.register(key, payload)
assert ledger.claim(key)
service.create(key, reference, payload)
os._exit(42)
"""
        process = subprocess.run([sys.executable, "-c", code,
                                  str(self.root / "ledger.db"), str(self.root / "service.db")],
                                 cwd=Path(__file__).resolve().parents[1])
        self.assertEqual(process.returncode, 42)
        self.assertEqual(self.ledger.get("invoice:create:order-1")["state"], "IN_PROGRESS")
        self.assertEqual(self.service.count(), 1)
        self.assertEqual(self.create()["state"], "SUCCEEDED")
        self.assertEqual(self.service.count(), 1)

    def test_concurrent_without_idempotency(self):
        self.service = InvoiceService(self.root / "non-idempotent.db", idempotent=False)
        with ThreadPoolExecutor(max_workers=12) as pool:
            list(pool.map(lambda _: self.create(), range(12)))
        self.assertEqual(self.service.count(), 1)
        self.assertEqual(self.create()["state"], "SUCCEEDED")

    def test_failure_before_commit(self):
        self.assertEqual(self.create(fault="before_commit")["state"], "UNKNOWN")
        self.assertEqual(self.service.count(), 0)
        self.assertEqual(self.create()["state"], "SUCCEEDED")
        self.assertEqual(self.service.count(), 1)

    def test_completed_step_is_not_repeated(self):
        first = self.create()
        self.assertEqual(first, self.create(fault="before_commit"))
        self.assertEqual(self.service.count(), 1)

    def test_changed_payload_is_rejected(self):
        self.create()
        with self.assertRaises(Conflict):
            self.create(amount=999)

    def test_concurrent_workers(self):
        with ThreadPoolExecutor(max_workers=12) as pool:
            results = list(pool.map(lambda _: self.create(), range(12)))
        self.assertEqual(len({r["invoice_id"] for r in results}), 1)
        self.assertEqual(self.service.count(), 1)

    def test_no_idempotency_reconciliation(self):
        self.service = InvoiceService(self.root / "non-idempotent.db", idempotent=False)
        self.assertEqual(self.create(fault="lost_ack")["state"], "UNKNOWN")
        self.assertEqual(self.create(lookup_unavailable=True)["state"], "UNKNOWN")
        self.assertEqual(self.service.count(), 1)
        self.assertEqual(self.create()["state"], "SUCCEEDED")
        self.assertEqual(self.service.count(), 1)

    def test_no_idempotency_absence_does_not_authorize_retry(self):
        self.service = InvoiceService(self.root / "non-idempotent.db", idempotent=False)
        self.create(fault="before_commit")
        self.assertEqual(self.create()["state"], "UNKNOWN")
        self.assertEqual(self.service.count(), 0)

    def test_different_references_are_distinct(self):
        self.create("order-a")
        self.create("order-b")
        self.assertEqual(self.service.count(), 2)

    def test_invalid_amount(self):
        with self.assertRaises(ValueError):
            self.create(amount=0)


if __name__ == "__main__":
    unittest.main()
