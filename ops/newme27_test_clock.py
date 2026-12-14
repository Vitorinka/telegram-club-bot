"""Opt-in Stripe sandbox only. Run from repository root: python -m ops.newme27_test_clock."""

import os
import time
from datetime import datetime, timedelta

import stripe

from newme27 import amount, move_args, new_subscription_args, seconds, val


def check(ok, stage):
    if not ok:
        raise RuntimeError(stage)


def check_isolation():
    # This account has previously had a test endpoint pointing to the live bot.
    endpoints = stripe.WebhookEndpoint.list(limit=100).auto_paging_iter()
    check(
        all(w.livemode is False and w.status == "disabled" for w in endpoints),
        "Use an isolated sandbox without enabled webhooks for the clock simulation",
    )


def advance(clock, target, months):
    # Keep each jump below two billing intervals.
    while clock.frozen_time < target:
        step = min(target, clock.frozen_time + 40 * months * 86400)
        stripe.test_helpers.TestClock.advance(clock.id, frozen_time=step)
        for _ in range(120):
            time.sleep(2)
            clock = stripe.test_helpers.TestClock.retrieve(clock.id)
            if clock.status == "ready" and clock.frozen_time == step:
                break
        else:
            raise TimeoutError("test clock did not become ready")
    return clock


def sandbox_price(months):
    price = stripe.Price.retrieve(os.environ[f"NEWME27_TEST_PRICE_{months}M"])
    interval = {"month": 1, "year": 12}.get(val(price, "recurring", "interval"), 0)
    check(
        price.livemode is False and price.active and amount(price) > 0
        and interval * val(price, "recurring", "interval_count") == months
        and val(price, "recurring", "usage_type") == "licensed",
        "invalid sandbox price",
    )
    return price


def check_cycle(price, months, days, *, new=False, disabled=False):
    check_isolation()
    clock = stripe.test_helpers.TestClock.create(
        frozen_time=int(time.time()), name="NEWME27 anchor test"
    )
    try:
        customer = stripe.Customer.create(test_clock=clock.id)
        check(customer.livemode is False and customer.test_clock == clock.id, "sandbox customer")
        method = stripe.PaymentMethod.attach("pm_card_visa", customer=customer.id)
        if new:
            until = datetime.utcfromtimestamp(clock.frozen_time) + timedelta(days=days)
            sub = stripe.Subscription.create(
                **new_subscription_args(clock.id, 123, customer.id, price.id, method.id, until)
            )
        else:
            sub = stripe.Subscription.create(
                customer=customer.id, items=[{"price": price.id}], default_payment_method=method.id,
                payment_behavior="error_if_incomplete",
            )
            check(not sub.livemode and sub.status == "active", "initial invoice")
            old = val(sub, "current_period_end") or val(val(sub, "items", "data")[0], "current_period_end")
            if disabled:
                sub = stripe.Subscription.modify(sub.id, cancel_at_period_end=True)
            until = datetime.utcfromtimestamp(old) + timedelta(days=days)
            sub = stripe.Subscription.modify(sub.id, **move_args(clock.id, until, sub))
        check(sub.billing_cycle_anchor == seconds(until) and sub.status == "trialing", "anchor")
        check(sub.cancel_at_period_end == disabled, "renewal preference changed")
        check(sub.cancel_at in (None, seconds(until)), "wrong cancellation date")

        def verify(expected, status):
            invoices = stripe.Invoice.list(customer=customer.id, limit=100)
            charges = stripe.Charge.list(customer=customer.id, limit=100)
            subs = stripe.Subscription.list(customer=customer.id, status="all", limit=100)
            check(not any(page.has_more for page in [invoices, charges, subs]), "pagination")
            check([s.id for s in subs.data] == [sub.id], "duplicate or missing subscription")
            check(subs.data[0].status == status, "unexpected subscription status")
            check(val(subs.data[0], "items", "data")[0].price.id == price.id, "tariff changed")
            check([i.amount_paid for i in invoices.data if i.amount_paid] == expected, "invoice mismatch")
            check([c.amount_captured for c in charges.data] == expected, "charge mismatch")
            check(not any(i.amount_remaining for i in invoices.data), "unexpected unpaid invoice")

        initial = [] if new else [price.unit_amount]
        if not new:
            clock = advance(clock, old + 7200, months)
            verify(initial, "trialing")
        clock = advance(clock, seconds(until) - 1, months)
        verify(initial, "trialing")
        clock = advance(clock, seconds(until) + 10800, months)
        verify(initial if disabled else initial + [price.unit_amount], "canceled" if disabled else "active")
        print("PASS", months, "months;", days, "days; new:", new, "disabled:", disabled, flush=True)
    finally:
        stripe.test_helpers.TestClock.delete(clock.id)


if __name__ == "__main__":
    key = os.environ.get("NEWME27_TEST_KEY", "")
    check(key.startswith(("sk_test_", "rk_test_")), "A separate Stripe test key is required")
    stripe.api_key = key
    prices = {n: sandbox_price(n) for n in (1, 6, 12)}
    for months, days in [(1, 180), (12, 365), (12, 180)]:
        check_cycle(prices[months], months, days)
    check_cycle(prices[6], 6, 180, disabled=True)
    for months, days in [(6, 180), (12, 365)]:
        check_cycle(prices[months], months, days, new=True)
