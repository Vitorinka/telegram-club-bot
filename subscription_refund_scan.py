"""One read-only Stripe proof path for webhooks and missed subscription refunds."""
import asyncio
import logging
from datetime import datetime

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


def webhook_proof(api, event):
    """Resolve modern charges via InvoicePayment, never via a customer-only guess."""
    charge_id, intent = event.get("charge_id"), event.get("payment_intent_id")
    if not charge_id:
        return dict(event, review_reason="missing_charge")
    event = dict(event, reconciliation_key="charge:" + charge_id)
    if event.get("refund_status") != "succeeded" or event.get("pending_refunds") or event.get("failed_refunds"):
        return dict(event, review_reason="refund_not_final")
    invoice_id = event.get("invoice_id")
    if not intent:
        charge = api.Charge.retrieve(charge_id)
        if object_id(charge) != charge_id:
            return dict(event, review_reason="charge_mismatch")
        intent = object_id(value(charge, "payment_intent"))
        invoice_id = invoice_id or object_id(value(charge, "invoice"))
    if not intent:
        return dict(event, review_reason="missing_payment_intent")
    if not invoice_id:
        page = api.InvoicePayment.list(
            payment={"type": "payment_intent", "payment_intent": intent}, limit=2,
        )
        rows = value(page, "data") or []
        if len(rows) == 1 and value(page, "has_more") is False and value(rows[0], "status") == "paid":
            invoice_id = object_id(value(rows[0], "invoice"))
    if not invoice_id:
        return dict(event, review_reason="missing_or_ambiguous_invoice")
    proof = inspect_invoice(api, invoice_id)
    if (not proof or proof.get("charge_id") != charge_id or proof.get("payment_intent_id") != intent
            or event.get("customer_id") not in (None, proof.get("customer_id"))
            or event.get("currency") not in (None, proof.get("currency"))):
        return dict(event, review_reason="refund_invoice_mismatch")
    return proof


def inspect_invoice(api, invoice_id):
    invoice = api.Invoice.retrieve(invoice_id, expand=["payments"])
    customer = object_id(value(invoice, "customer"))
    subscription = object_id(value(invoice, "parent", "subscription_details", "subscription")) or object_id(
        value(invoice, "subscription")
    )
    amount = value(invoice, "amount_paid")
    currency = value(invoice, "currency")
    intent = paid_intent(invoice)
    proof = dict(reconciliation_key="invoice:" + invoice_id, invoice_id=invoice_id, customer_id=customer,
                 subscription_id=subscription, payment_intent_id=intent, currency=currency)
    if (object_id(invoice) != invoice_id or value(invoice, "status") != "paid"
            or not customer or not subscription or not currency or not intent or not amount or amount <= 0):
        return dict(proof, review_reason="ambiguous_invoice_payment")
    page = api.Refund.list(payment_intent=intent, limit=100)
    refunds = value(page, "data") or []
    if value(page, "has_more") is not False:
        return dict(proof, review_reason="incomplete_refund_history")
    if not refunds:
        return None
    charge_id = object_id(value(refunds[0], "charge"))
    if charge_id:
        proof.update(reconciliation_key="charge:" + charge_id, charge_id=charge_id, proof_model="charge")
        if len(refunds) == 1:
            proof["refund_id"] = object_id(refunds[0])
            proof["refund_created"] = value(refunds[0], "created")
    if not charge_id or any(
        value(r, "status") != "succeeded" or value(r, "currency") != currency
        or not isinstance(value(r, "amount"), int) or value(r, "amount") <= 0
        or object_id(value(r, "payment_intent")) != intent or object_id(value(r, "charge")) != charge_id
        for r in refunds
    ):
        return dict(proof, review_reason="refund_not_final_or_inconsistent")
    proof.update(amount_refunded=sum(value(r, "amount") for r in refunds), refund_status="succeeded")
    if proof["amount_refunded"] != amount:
        return dict(proof, review_reason="amount_mismatch_or_partial_refund")
    charge = api.Charge.retrieve(charge_id)
    if (object_id(charge) != charge_id or value(charge, "refunded") is not True
            or value(charge, "amount") != amount or value(charge, "amount_refunded") != amount
            or value(charge, "currency") != currency or object_id(value(charge, "customer")) != customer
            or object_id(value(charge, "payment_intent")) != intent
            or object_id(value(charge, "invoice")) not in (None, invoice_id)):
        return dict(proof, review_reason="charge_mismatch")
    # A refund does not cancel a subscription. Never orphan a renewing subscription.
    sub = api.Subscription.retrieve(subscription)
    if (object_id(sub) != subscription or object_id(value(sub, "customer")) != customer
            or object_id(value(sub, "latest_invoice")) != invoice_id):
        return dict(proof, review_reason="subscription_or_latest_invoice_mismatch")
    if value(sub, "status") != "canceled":
        if value(sub, "status") != "active" or value(sub, "cancel_at_period_end") is not True:
            return dict(proof, review_reason="check_stripe_auto_renewal")
        items = value(sub, "items", "data") or []
        end = value(sub, "current_period_end")
        if len(items) == 1:
            end = value(items[0], "current_period_end") or end
        if not end or len(items) > 1 or value(sub, "cancel_at") not in (None, end):
            return dict(proof, review_reason="ambiguous_subscription_period")
        proof["stripe_period_end"] = datetime.utcfromtimestamp(end)
    subscriptions = api.Subscription.list(customer=customer, status="all", limit=100)
    if value(subscriptions, "has_more") is not False or any(
        object_id(other) != subscription and value(other, "status") not in ("canceled", "incomplete_expired")
        for other in value(subscriptions, "data") or []
    ):
        return dict(proof, review_reason="other_subscription_requires_review")
    return dict(proof, verified_invoice_scan=True)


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
            result = reconcile(cur, "scan_" + (proof.get("charge_id") or proof["invoice_id"]), proof,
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
            proof = await asyncio.to_thread(inspect_invoice, api, invoice)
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
