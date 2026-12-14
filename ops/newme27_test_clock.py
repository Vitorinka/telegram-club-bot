"""Opt-in Stripe sandbox only. Run from repository root: python -m ops.newme27_test_clock."""

import os
import time
from datetime import datetime, timedelta

import stripe

from newme27 import move_args, seconds, val


def check(ok, stage):
    if not ok:
        raise RuntimeError(stage)


def advance(clock, target):
    # Stay below two billing intervals even with the monthly Price.
    while clock.frozen_time < target:
        step = min(target, clock.frozen_time + 40 * 86400)
        stripe.test_helpers.TestClock.advance(clock.id, frozen_time=step)
        for _ in range(120):
            time.sleep(2)
            clock = stripe.test_helpers.TestClock.retrieve(clock.id)
            if clock.status == "ready" and clock.frozen_time == step:
                break
        else:
            raise TimeoutError("test clock did not become ready")
    return clock


def check_cycle(price_id, days):
    price = stripe.Price.retrieve(price_id)
    check(not price.livemode and price.currency == "eur" and price.unit_amount > 0, "test price")
    clock = stripe.test_helpers.TestClock.create(
        frozen_time=int(time.time()), name="NEWME27 anchor test"
    )
    try:
        customer = stripe.Customer.create(
            test_clock=clock.id,
            payment_method="pm_card_visa",
            invoice_settings={"default_payment_method": "pm_card_visa"},
        )
        sub = stripe.Subscription.create(
            customer=customer.id, items=[{"price": price.id}], payment_behavior="error_if_incomplete"
        )
        check(not sub.livemode and sub.status == "active", "initial invoice")
        old = val(sub, "current_period_end") or val(val(sub, "items", "data")[0], "current_period_end")
        until = datetime.utcfromtimestamp(old) + timedelta(days=days)
        moved = stripe.Subscription.modify(sub.id, **move_args(clock.id, until, sub))
        check(moved.billing_cycle_anchor == seconds(until), "anchor")

        def amounts():
            invoices = stripe.Invoice.list(customer=customer.id, limit=100)
            check(not invoices.has_more, "pagination")
            return [inv.amount_paid for inv in invoices.data if inv.amount_paid]

        clock = advance(clock, old + 7200)
        check(amounts() == [price.unit_amount], "unexpected charge at old date")
        clock = advance(clock, seconds(until) - 1)
        check(amounts() == [price.unit_amount], "premature charge")
        clock = advance(clock, seconds(until) + 10800)
        check(amounts() == [price.unit_amount] * 2, "expected one full renewal")
        check(
            len(stripe.Subscription.list(customer=customer.id, status="all").data) == 1,
            "duplicate subscription",
        )
        print("PASS", days, "days; old date: 0; new date: 1 full renewal")
    finally:
        stripe.test_helpers.TestClock.delete(clock.id)


if __name__ == "__main__":
    key = os.environ.get("NEWME27_TEST_KEY", "")
    check(key.startswith("sk_test_"), "A separate Stripe test key is required")
    stripe.api_key = key
    for name, days in [
        ("NEWME27_TEST_PRICE_1M", 180),
        ("NEWME27_TEST_PRICE_12M", 365),
        ("NEWME27_TEST_PRICE_12M", 180),
    ]:
        check_cycle(os.environ[name], days)
