import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import newme27 as promo
from ops import newme27_test_clock as clocks

NOW = datetime(2026, 12, 14, 8)
END = datetime(2027, 9, 15, 8)


def price(code):
    return dict(
        id="price_" + code,
        active=True,
        currency="eur",
        type="recurring",
        recurring={"interval": "month", "interval_count": int(code[4:])},
        unit_amount={"sub_1": 5000, "sub_6": 24000, "sub_12": 41000}[code],
    )


def subscription(code="sub_1", cancel=False):
    return dict(
        id="sub_test",
        customer="cus_test",
        status="active",
        cancel_at_period_end=cancel,
        collection_method="charge_automatically",
        items={
            "data": [{"price": price(code), "quantity": 1, "current_period_end": promo.seconds(END)}]
        },
        latest_invoice={"status": "paid"},
    )


class PromoTests(unittest.TestCase):
    def test_code_variants_share_deadline_and_kill_switch(self):
        for code in ("NEWME27", "newme_27", "NewMe 27", " newME-27 "):
            with self.subTest(code=code), patch.dict(os.environ, NEWME27_ENABLED="true"):
                self.assertTrue(promo.valid(code, NOW))
                self.assertFalse(promo.valid(code, promo.END))
            with patch.dict(os.environ, NEWME27_ENABLED="false"):
                self.assertFalse(promo.valid(code, NOW))
        for bad in (None, "NEWME--27", "NEWME  27", "NEWME_ 27", "NEWME27!", "N-EWME27"):
            self.assertFalse(promo.matches(bad))

    def test_clock_refuses_enabled_test_endpoint_before_writes(self):
        with patch.object(clocks, "stripe") as sdk:
            endpoint = sdk.WebhookEndpoint.list.return_value
            endpoint.auto_paging_iter.return_value = [SimpleNamespace(livemode=False, status="enabled")]
            with self.assertRaisesRegex(RuntimeError, "isolated sandbox"):
                clocks.check_cycle(None, 1, 180)
            sdk.test_helpers.TestClock.create.assert_not_called()

    def test_deadline_and_kill_switch(self):
        with patch.dict(os.environ, NEWME27_ENABLED="true"):
            vilnius = ZoneInfo("Europe/Vilnius")
            midnight = datetime(2026, 12, 23, tzinfo=vilnius)
            self.assertEqual(promo.END, datetime(2026, 12, 22, 22))
            self.assertTrue(promo.enabled(datetime(2026, 12, 15, 23, 59, tzinfo=vilnius)))
            for day in range(16, 23):
                self.assertTrue(promo.enabled(datetime(2026, 12, day, tzinfo=vilnius)))
            self.assertFalse(promo.enabled(datetime(2026, 12, 31, tzinfo=vilnius)))
            for code in (" NEWME27 ", "newme_27", "NewMe 27", "NEWME-27"):
                self.assertTrue(promo.valid(code, datetime(2026, 12, 22, 21)))
                for cutoff in (midnight, promo.END):
                    self.assertTrue(promo.valid(code, cutoff - timedelta(microseconds=1)))
                    self.assertFalse(promo.valid(code, cutoff))
                    self.assertFalse(promo.valid(code, cutoff + timedelta(seconds=1)))
            self.assertFalse(promo.valid("NEWME", NOW))
        with patch.dict(os.environ, NEWME27_ENABLED="false"):
            self.assertFalse(promo.valid("NEWME27", NOW))

    def test_monthly_price_rounds_half_up_only_for_display(self):
        self.assertEqual(promo.monthly_price(20400, "sub_6"), "34 €")
        self.assertEqual(promo.monthly_price(34850, "sub_12"), "≈ 29,04 €")
        self.assertEqual(promo.monthly_price(12003, "sub_6"), "≈ 20,01 €")
        self.assertEqual(promo.monthly_price(36000, "sub_12"), "30 €")

    def test_new_and_returning(self):
        for code, days, amount in [("sub_6", 180, 20400), ("sub_12", 365, 34850)]:
            self.assertEqual(promo.discounted(price(code), code), amount)
            self.assertEqual(promo.extended(NOW, None, code), NOW + timedelta(days=days))
            self.assertEqual(
                promo.extended(NOW, NOW - timedelta(days=2), code), NOW + timedelta(days=days)
            )

    def test_invalid_tariffs_and_price(self):
        for code in ("sub_trial", "sub_1", "unknown"):
            with self.assertRaises(promo.Unsafe):
                promo.discounted(price("sub_6"), code)
        with self.assertRaises(promo.Unsafe):
            promo.discounted(dict(price("sub_6"), currency="usd"), "sub_6")

    def test_renewal_preserves_old_price_and_moves_anchor(self):
        for old, code, days in [
            ("sub_1", "sub_6", 180),
            ("sub_12", "sub_12", 365),
            ("sub_12", "sub_6", 180),
        ]:
            current = subscription(old)
            args = promo.move_args("order", promo.extended(NOW, END, code), current)
            self.assertEqual(args["trial_end"], promo.seconds(END + timedelta(days=days)))
            self.assertEqual(args["proration_behavior"], "none")
            self.assertNotIn("items", args)
            self.assertNotIn("cancel_at_period_end", args)
            self.assertNotIn("discounts", args)

    def test_cancellation_not_reenabled(self):
        args = promo.move_args("order", END, subscription(cancel=True))
        self.assertTrue(args["cancel_at_period_end"])

    def test_expiry_from_longer_paid_access(self):
        self.assertEqual(promo.extended(NOW, END, "sub_12"), END + timedelta(days=365))
