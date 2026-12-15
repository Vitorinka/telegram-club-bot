"""Read-only Stripe fallback for missed subscription refund events."""
import asyncio
import logging

from stripe_invoice_rules import stripe_value as value, stripe_object_id as object_id


def paid_intent(invoice):
    payments = value(invoice, "payments")
    if payments is None:
        return object_id(value(invoice, "payment_intent"))
    if value(payments, "has_more") is not False:
        return None
    paid = [p for p in value(payments, "data") or [] if value(p, "status") == "paid"]
    if len(paid) != 1 or value(paid[0], "amount_paid") != value(invoice, "amount_paid"):
        return None
    return object_id(value(paid[0], "payment", "payment_intent"))


def verified_refund(api, invoice_id):
    invoice = api.Invoice.retrieve(invoice_id, expand=["payments"])
    customer = object_id(value(invoice, "customer"))
    subscription = object_id(value(invoice, "parent", "subscription_details", "subscription")) or object_id(
        value(invoice, "subscription")
    )
    amount = value(invoice, "amount_paid")
    currency = value(invoice, "currency")
    intent = paid_intent(invoice)
    if (object_id(invoice) != invoice_id or value(invoice, "status") != "paid"
            or not customer or not subscription or not currency or not intent or not amount or amount <= 0):
        return None
    page = api.Refund.list(payment_intent=intent, limit=100)
    refunds = value(page, "data") or []
    if not refunds or value(page, "has_more") is not False:
        return None
    charge_id = object_id(value(refunds[0], "charge"))
    if not charge_id or any(
        value(r, "status") != "succeeded" or value(r, "currency") != currency
        or object_id(value(r, "payment_intent")) != intent or object_id(value(r, "charge")) != charge_id
        for r in refunds
    ):
        return None
    if sum(value(r, "amount") for r in refunds) != amount:
        return None
    charge = api.Charge.retrieve(charge_id)
    if (object_id(charge) != charge_id or value(charge, "refunded") is not True
            or value(charge, "amount") != amount or value(charge, "amount_refunded") != amount
            or value(charge, "currency") != currency or object_id(value(charge, "customer")) != customer
            or object_id(value(charge, "payment_intent")) != intent
            or object_id(value(charge, "invoice")) not in (None, invoice_id)):
        return None
    return dict(reconciliation_key="charge:" + charge_id, proof_model="charge",
                charge_id=charge_id, payment_intent_id=intent, invoice_id=invoice_id,
                customer_id=customer, subscription_id=subscription, amount_refunded=amount,
                currency=currency, refund_status="succeeded", verified_invoice_scan=True)


def candidates(connect):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT DISTINCT p.invoice_id
                FROM payment_events p JOIN users u ON u.telegram_id = p.telegram_id
                WHERE u.paid IS TRUE AND p.payment_status = 'succeeded'
                  AND p.amount_paid > 0 AND p.invoice_id IS NOT NULL
                  AND p.period_end > (NOW() AT TIME ZONE 'UTC')
                  AND (p.payment_kind IN ('initial_subscription', 'recurring')
                       OR (p.payment_kind = 'adjustment' AND p.billing_reason = 'subscription_update'))
                ORDER BY p.invoice_id
            """)
            return [r[0] for r in cur.fetchall()]
    finally:
        conn.close()


def apply_verified(connect, reconcile, proof):
    conn = connect()
    try:
        with conn.cursor() as cur:
            result = reconcile(cur, "scan_" + proof["charge_id"], proof,
                               source="stripe_refund_scan", event_type="subscription.refund_scan")
        conn.commit()
        return result["result"]
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


async def run_scan(api, connect, reconcile):
    invoices = await asyncio.to_thread(candidates, connect)
    failures = 0
    revoked = 0
    for invoice in invoices:
        try:
            proof = await asyncio.to_thread(verified_refund, api, invoice)
            if proof:
                result = await asyncio.to_thread(apply_verified, connect, reconcile, proof)
                revoked += int(result == "access_revoked")
        except Exception as exc:
            failures += 1
            logging.warning("SUBSCRIPTION_REFUND_SCAN_ERROR type=%s", type(exc).__name__)
    logging.info("SUBSCRIPTION_REFUND_SCAN checked=%d revoked=%d failed=%d", len(invoices), revoked, failures)
    if failures:
        raise RuntimeError("subscription_refund_scan_incomplete")
    return {"checked": len(invoices), "revoked": revoked}
