import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import subscription_refund_scan as scan


class RefundScanTest(unittest.TestCase):
    def setUp(self):
        self.api = MagicMock()
        self.payment = dict(status="paid", amount_paid=24000, payment={"payment_intent": "pi_1"})
        self.invoice = dict(id="in_1", status="paid", amount_paid=24000, currency="eur",
                            parent={"subscription_details": {"subscription": "sub_1"}},
                            customer="cus_1", payments=dict(has_more=False, data=[self.payment]))
        self.refund = dict(charge="ch_1", payment_intent="pi_1", status="succeeded", amount=24000, currency="eur")
        self.page = dict(has_more=False, data=[self.refund])
        self.charge = dict(id="ch_1", customer="cus_1", refunded=True, payment_intent="pi_1",
                           amount_refunded=24000, amount=24000, currency="eur")
        self.api.Invoice.retrieve.return_value = self.invoice
        self.api.Refund.list.return_value = self.page
        self.api.Charge.retrieve.return_value = self.charge
        self.end = datetime.utcnow().replace(microsecond=0) + timedelta(days=100)
        self.sub = dict(id="sub_1", customer="cus_1", status="active", latest_invoice="in_1",
                        cancel_at_period_end=True, current_period_end=int(self.end.replace(tzinfo=timezone.utc).timestamp()))
        self.api.Subscription.retrieve.return_value = self.sub
        self.api.Subscription.list.return_value = dict(data=[self.sub], has_more=False)
        self.api.InvoicePayment.list.return_value = dict(data=[dict(invoice="in_1", status="paid")], has_more=False)

    def proof(self):
        return scan.inspect_invoice(self.api, "in_1")

    def test_webhook_and_scan_use_same_charge_and_proof(self):
        event = dict(charge_id="ch_1", payment_intent_id="pi_1", refund_status="succeeded")
        self.assertEqual(scan.webhook_proof(self.api, event), self.proof())
        self.api.InvoicePayment.list.assert_called_once_with(
            payment={"type": "payment_intent", "payment_intent": "pi_1"}, limit=2)
        for key in ("charge_id", "payment_intent_id"):
            result = scan.webhook_proof(self.api, dict(event, **{key: "wrong"}))
            self.assertIn("review_reason", result)
        self.api.InvoicePayment.list.return_value["has_more"] = True
        self.assertIn("review_reason", scan.webhook_proof(self.api, event))
        for status in ("pending", "failed", "canceled"):
            result = scan.webhook_proof(self.api, dict(event, refund_status=status))
            self.assertNotIn("verified_invoice_scan", result)

    def test_live_renewal_or_another_subscription_is_review_only(self):
        with patch.dict(self.sub, cancel_at_period_end=False):
            self.assertEqual(self.proof()["review_reason"], "check_stripe_auto_renewal")
        with patch.dict(self.sub, latest_invoice="in_later"):
            self.assertIn("review_reason", self.proof())
        self.api.Subscription.list.return_value["data"].append(dict(id="sub_other", status="active"))
        self.assertIn("review_reason", self.proof())
        self.api.Subscription.delete.assert_not_called()
        self.api.Subscription.modify.assert_not_called()

    def test_dashboard_refund_without_charge_invoice(self):
        proof = self.proof()
        self.assertEqual(proof["invoice_id"], "in_1")
        self.assertEqual(proof["subscription_id"], "sub_1")
        self.assertEqual(proof["reconciliation_key"], "charge:ch_1")
        self.assertEqual(proof, self.proof())

    def test_incomplete_or_conflicting_proof(self):
        for obj, key, bad in [
            (self.refund, "status", "pending"), (self.refund, "status", "failed"),
            (self.refund, "amount", 12000), (self.refund, "currency", "usd"),
            (self.charge, "customer", "cus_other"), (self.charge, "invoice", "in_other"),
            (self.charge, "refunded", False), (self.charge, "amount_refunded", 1),
            (self.invoice["payments"], "has_more", True), (self.page, "has_more", True),
            (self.page, "data", []), (self.invoice["payments"], "data", [self.payment]*2),
        ]:
            with self.subTest(key=key, bad=bad), patch.dict(obj, {key: bad}):
                proof = self.proof()
                self.assertFalse(proof and proof.get("verified_invoice_scan"))
                if proof:
                    self.assertIn("review_reason", proof)

    def test_two_successful_parts(self):
        self.page["data"] = [dict(self.refund, amount=a) for a in (14000, 10000)]
        self.assertEqual(self.proof()["amount_refunded"], 24000)

    def test_stripe_failure_isolated(self):
        connect, reconcile = MagicMock(), MagicMock(return_value={"result": "access_revoked"})
        self.api.Invoice.retrieve.side_effect = [TimeoutError(), self.invoice]
        with patch.object(scan, "candidates", return_value=["in_other", "in_1"]):
            with self.assertRaises(RuntimeError):
                asyncio.run(scan.run_scan(self.api, connect, reconcile))
        reconcile.assert_called_once()
        connect.return_value.commit.assert_called_once()

    def test_rollback(self):
        connect = MagicMock()
        with self.assertRaises(ValueError):
            scan.apply_verified(connect, MagicMock(side_effect=ValueError), self.proof())
        connect.return_value.rollback.assert_called_once()
        connect.return_value.commit.assert_not_called()

    def test_existing_reconciler_queues_only_unambiguous_removal(self):
        # Exercise the bot functions without starting Telegram or loading live settings.
        import ast
        from pathlib import Path
        from datetime import datetime, timedelta
        tree = ast.parse((Path(__file__).resolve().parents[1] / "main.py").read_text())
        names = {"apply_subscription_refund_reconciliation", "find_refunded_subscription_payment_event",
                 "normalize_currency", "find_access_revoked_refund_reconciliation"}
        tree.body = [n for n in tree.body if
                     (isinstance(n, ast.FunctionDef) and n.name in names)
                     or (isinstance(n, ast.Assign) and isinstance(n.targets[0], ast.Name)
                         and n.targets[0].id.startswith("SUBSCRIPTION_REFUND_")
                         and isinstance(n.value, ast.Constant))]
        import admin_notices
        ns = dict(ADMIN_IDS=[], datetime=datetime, timedelta=timedelta, notices=admin_notices)
        for name in ("record_access_event_cur safe_delivery_hash safe_log_id enqueue_subscription_refund_review "
                     "cancel_access_restoration_deliveries_after_revoke enqueue_subscription_refund_group_removal "
                     "insert_subscription_refund_reconciliation enqueue_stripe_admin_message safe_admin_context_reference").split():
            ns[name] = MagicMock()
        exec(compile(tree, "main.py", "exec"), ns)
        now = datetime.utcnow()
        end = self.end
        row = (1, 42, 24000, "eur", "cus_1", "sub_1", "adjustment", "succeeded", end, now)
        for idx in (3, 4, 5, 6, None):
            cur = MagicMock()
            cur.fetchall.return_value = [row]
            reads = [None, None, (True, end, None, "cus_1"), None, None, None, None]
            if idx is not None:
                reads[idx] = (1,)
            cur.fetchone.side_effect = reads
            result = ns["apply_subscription_refund_reconciliation"](
                cur, "scan_ch_1", self.proof(), source="stripe_refund_scan")
            self.assertIn("adjustment", cur.execute.call_args_list[2].args[0])
            self.assertEqual(result["result"], "access_revoked" if idx is None else "review_required")
            self.assertEqual(ns["enqueue_subscription_refund_group_removal"].call_count, int(idx is None))
