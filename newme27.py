"""One-off prepaid access. All timestamps persisted here are UTC without tzinfo."""

import hashlib
import json
import logging
import os
import secrets
from contextlib import contextmanager, closing
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from checkout_safety import stripe_value as val
from renewal_notifications import format_eur

# The flag is already live: the advertised week must not interrupt early access.
CAMPAIGN_WEEK = datetime(2026, 12, 16, tzinfo=ZoneInfo("Europe/Vilnius"))
END_LOCAL = CAMPAIGN_WEEK + timedelta(days=7)
END = END_LOCAL.astimezone(timezone.utc).replace(tzinfo=None)
DAYS = {"sub_6": 180, "sub_12": 365}
LABEL = {"sub_6": "6 месяцев", "sub_12": "12 месяцев"}
PRICES = {"sub_6": "PRICE_6M", "sub_12": "PRICE_12M"}
BUTTON = "🎁 Ввести промокод"
RETURN_URL = "https://t.me/Natalia_SoulFit_bot"
LOG = logging.getLogger(__name__)


class Unsafe(ValueError):
    pass


def require(condition, reason="conflict"):
    if not condition:
        raise Unsafe(reason)


def now():
    return datetime.utcnow().replace(microsecond=0)


def seconds(t):
    return int(t.replace(tzinfo=timezone.utc).timestamp())


def date(t):
    return (
        t.replace(tzinfo=timezone.utc)
        .astimezone(ZoneInfo("Europe/Moscow"))
        .strftime("%d.%m.%Y %H:%M МСК")
    )


def enabled(at=None):
    at = at or now()
    if at.tzinfo is not None:
        at = at.astimezone(timezone.utc).replace(tzinfo=None)
    return os.getenv("NEWME27_ENABLED", "").lower() == "true" and at < END


def daily_price(total_minor, code):
    days = DAYS[code]
    cents, remainder = divmod(total_minor, days)
    if remainder * 2 >= days:
        cents += 1
    return ("≈ " if remainder else "") + format_eur(cents)


GIFT_CODES = {"gift_6m": "sub_6", "gift_12m": "sub_12"}


def gift_quote(price, tariff):
    original = val(price, "unit_amount")
    product = identifier(val(price, "product"))
    require(tariff in GIFT_CODES and val(price, "active") is True
            and val(price, "type") == "one_time" and val(price, "currency") == "eur"
            and isinstance(original, int) and original > 0 and product
            and not val(price, "transform_quantity") and val(price, "id"), "price")
    return dict(base=val(price, "id"), product=product, original=original,
                total=(original * 85 + 50) // 100, tariff=tariff)


def gift_proof(quote, tariff, price, metadata, total):
    return (tariff in GIFT_CODES and quote["tariff"] == tariff
            and val(metadata, "base_price") == quote["base"]
            and identifier(val(price, "product")) == quote["product"]
            and val(price, "currency") == "eur"
            and total == quote["total"] == (quote["original"] * 85 + 50) // 100)


def gift_checkout_options(created, gift_id):
    if created.tzinfo:
        created = created.astimezone(timezone.utc).replace(tzinfo=None)
    require(enabled(), "ended")
    expires = created + timedelta(hours=1)
    if END - created > timedelta(minutes=31):
        return {"expires_at": seconds(min(expires, END))}
    # Stripe requires a 30-minute session. A late authorization must not turn into a sale.
    return {"expires_at": seconds(expires), "payment_intent_data": {
        "capture_method": "manual", "metadata": {"newme27_gift": str(gift_id)},
    }}


def settle_gift_hold(api, gift_id, intent_id, total):
    intent = api.PaymentIntent.retrieve(intent_id)
    require(identifier(intent) == intent_id and val(intent, "capture_method") == "manual"
            and val(intent, "metadata", "newme27_gift") == str(gift_id)
            and val(intent, "amount") == total and val(intent, "currency") == "eur")
    if val(intent, "status") == "requires_capture":
        require(val(intent, "amount_capturable") == total)
        if not enabled():
            intent = api.PaymentIntent.cancel(intent_id, idempotency_key="gift:void:" + str(gift_id))
            require(val(intent, "status") == "canceled")
        else:
            intent = api.PaymentIntent.capture(intent_id, idempotency_key="gift:capture:" + str(gift_id))
    require(identifier(intent) == intent_id and val(intent, "status") in ("succeeded", "canceled"))
    if val(intent, "status") == "canceled":
        return False
    require(val(intent, "amount_received") == total)
    return True


def reserved_gift(cur, uid):
    cur.execute("""SELECT g.id FROM gift_access_grants g
                   JOIN gift_access_events e ON e.gift_id=g.id
                   WHERE g.purchaser_telegram_id=%s AND e.event_type='newme27_reserved'
                   AND (g.status <> 'cancelled' OR g.paid_at IS NOT NULL)
                   LIMIT 1""", (uid,))
    row = cur.fetchone()
    return str(row[0]) if row else None


def reserve_gift(cur, uid, row, result, quote):
    # Caller holds the same checkout lock as Campaign.reserve.
    cur.execute("SELECT notes FROM gift_access_events WHERE gift_id=%s AND event_type='newme27_reserved'",
                (row["id"],))
    previous = cur.fetchone()
    if previous:
        require(quote and json.loads(previous[0]) == quote, "reserved")
    elif quote:
        require(not result, "ordinary")
    if not quote:
        return
    require(enabled(), "ended")
    require(reserved_gift(cur, uid) in (None, str(row["id"])), "reserved")
    cur.execute("SELECT 1 FROM newme27_orders WHERE telegram_id=%s AND state NOT IN ('expired','cancelled')",
                (uid,))
    require(not cur.fetchone(), "reserved")
    if not previous:
        cur.execute("""INSERT INTO gift_access_events
                    (gift_id, public_reference, telegram_id, event_type, source, notes)
                    VALUES (%s,%s,%s,'newme27_reserved','gift_fsm',%s)""",
                    (row["id"], row["public_reference"], uid, json.dumps(quote)))


def matches(code):
    return isinstance(code, str) and code.strip().upper() in (
        "NEWME27", "NEWME_27", "NEWME 27", "NEWME-27",
    )


def valid(code, at=None):
    return enabled(at) and matches(code)


def switch_key(session_id):
    return "newme27:replace:" + hashlib.sha256(session_id.encode()).hexdigest()


def extended(at, previous, code):
    return max(at, previous or at) + timedelta(days=DAYS[code])


def amount(price):
    n = val(price, "unit_amount")
    require(
        val(price, "type") == "recurring"
        and val(price, "currency") == "eur"
        and isinstance(n, int)
        and n > 0
        and not val(price, "transform_quantity"),
        "price",
    )
    return n


def discounted(price, code):
    require(code in DAYS and val(price, "active") is True, "price")
    months = {"month": 1, "year": 12}.get(val(price, "recurring", "interval"), 0)
    require(months * val(price, "recurring", "interval_count") == int(code[4:]), "price")
    return (amount(price) * 85 + 50) // 100


def move_args(order_id, until, sub):
    args = dict(
        trial_end=seconds(until),
        proration_behavior="none",
        metadata={"newme27_order": order_id},
        idempotency_key="newme27:move:" + order_id,
    )
    if val(sub, "cancel_at_period_end"):
        args["cancel_at_period_end"] = True
    return args


def new_subscription_args(order_id, uid, customer, price, method, until):
    require(customer and price and method, "subscription_payment_method")
    return dict(
        customer=customer,
        items=[{"price": price}],
        default_payment_method=method,
        trial_end=seconds(until),
        proration_behavior="none",
        metadata={"newme27_order": order_id, "telegram_id": str(uid)},
        idempotency_key="newme27:subscribe:" + order_id,
    )


def identifier(x):
    return x if isinstance(x, str) else val(x, "id")


def one(cur):
    row = cur.fetchone()
    return dict(zip([i[0] for i in cur.description], row)) if row else None


def user(cur, uid, lock=False):
    cur.execute(
        """SELECT paid, expiry_date, auto_renew, payment_failed, first_payment_done,
                          stripe_customer_id, stripe_subscription_id
                   FROM users WHERE telegram_id=%s""" + (" FOR UPDATE" if lock else ""),
        (uid,),
    )
    u = one(cur)
    require(u and not u["payment_failed"], "account")
    return u


def lock_user(cur, uid):
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"checkout:{uid}",))


def check_renewal(u, q):
    if q["sub"]:
        require(bool(u["auto_renew"]) == q["renew"], "renewal_changed")


def description(q):
    projected = date(extended(now(), datetime.utcfromtimestamp(q["base"]), q["tariff"]))
    text = [
        f"NEWME27 · {LABEL[q['tariff']]} ({DAYS[q['tariff']]} дней)",
        f"Стоимость: {format_eur(q['original'])}. Экономия 15%: {format_eur(q['original']-q['total'])}.",
        f"К оплате сегодня: {format_eur(q['total'])}.",
    ]
    if q["base"]:
        text.append("Текущий доступ до " + date(datetime.utcfromtimestamp(q["base"])))
    text.append("Доступ после оплаты до " + projected)
    if q["renew"]:
        if not q["sub"]:
            text.append("Вы выбрали подписку. Карта будет сохранена для автосписаний.")
        text.append(
            "Следующее автосписание: "
            + projected
            + " · "
            + format_eur(q["renew_amount"])
            + f". Далее раз в {q['renew_months']} мес. по полной цене без скидки до отмены."
        )
        text.append("Автопродление можно отключить в профиле.")
    else:
        text.append("Автопродление выключено. Следующего списания нет.")
    if not q["base"]:
        text.append("Даты рассчитаны на момент просмотра и уточнятся при оплате.")
    return "\n".join(text)


class Campaign:
    def __init__(self, connect, stripe, apply_access, alert, identity):
        self.connect, self.stripe = connect, stripe
        self.apply_access, self.alert, self.identity = apply_access, alert, identity

    @contextmanager
    def transaction(self):
        with closing(self.connect()) as conn, conn.cursor() as cur:
            try:
                yield cur
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def price(self, code):
        require(code in DAYS and os.getenv(PRICES[code]), "price")
        pid = os.environ[PRICES[code]]
        p = self.stripe.Price.retrieve(pid)
        require(identifier(p) == pid, "price")
        return pid, amount(p), discounted(p, code)

    def subscriptions(self, customer, uid=None):
        if not customer:
            return []
        page = self.stripe.Subscription.list(customer=customer, status="all", limit=100)
        require(not val(page, "has_more"), "multiple")
        if uid is not None:
            for sub in val(page, "data"):
                require(identifier(val(sub, "customer")) == customer)
                require(str(val(sub, "metadata", "telegram_id") or uid) == str(uid))
        return [
            s for s in val(page, "data") if val(s, "status") not in ("canceled", "incomplete_expired")
        ]

    def checked_subscriptions(self, uid, customer, history):
        # A previous customer must never be selected as a fallback billing target.
        if history:
            for cid in [customer, *history]:
                profile = self.stripe.Customer.retrieve(cid)
                require(identifier(profile) == cid and not val(profile, "deleted"))
                require(str(val(profile, "metadata", "telegram_id") or uid) == str(uid))
            for cid in history:
                require(not self.subscriptions(cid, uid), "multiple")
        return self.subscriptions(customer, uid)

    def verify_owners(self, cur, uid, customer, sub, history):
        for cid in sorted(set(history) | ({customer} if customer else set())):
            self.identity(cur, uid, cid, sub if cid == customer else None, source="newme27")

    def quote(self, uid, code, consent=False):
        require(enabled(), "ended")
        pid, original, total = self.price(code)
        with self.transaction() as cur:
            u = user(cur, uid)
            cur.execute(
                "SELECT DISTINCT stripe_customer_id FROM stripe_links WHERE telegram_id=%s AND stripe_customer_id IS NOT NULL",
                (uid,),
            )
            customers = {r[0] for r in cur.fetchall()}
            if u["stripe_customer_id"]:
                customers.add(u["stripe_customer_id"])
            cur.execute(
                "SELECT DISTINCT stripe_subscription_id FROM stripe_links WHERE telegram_id=%s AND (is_active OR status IN ('active','trialing')) AND stripe_subscription_id IS NOT NULL",
                (uid,),
            )
            linked = {r[0] for r in cur.fetchall()}
        pointer = u["stripe_subscription_id"]
        sub = None
        if pointer:
            obj = self.stripe.Subscription.retrieve(pointer, expand=["latest_invoice"])
            require(identifier(obj) == pointer)
            customers.add(identifier(val(obj, "customer")))
            if val(obj, "status") not in ("canceled", "incomplete_expired"):
                sub = obj
        require(None not in customers)
        customer = u["stripe_customer_id"] or (next(iter(customers)) if len(customers) == 1 else None)
        require(not customers or customer)
        require(not sub or identifier(val(sub, "customer")) == customer)
        history = sorted(customers - {customer})
        if history:
            with self.transaction() as cur:
                self.verify_owners(cur, uid, customer, identifier(sub), history)
        live = self.checked_subscriptions(uid, customer, history)
        require(
            [identifier(s) for s in live] == ([pointer] if sub else []) and linked <= {identifier(sub)},
            "multiple",
        )
        base = (
            seconds(u["expiry_date"])
            if u["paid"] and u["expiry_date"] and u["expiry_date"] > now()
            else 0
        )
        renew, renew_amount, renew_price = consent, original, pid
        renew_months = int(code[4:])
        if sub:
            items = val(sub, "items", "data")
            require(
                val(sub, "status") in ("active", "trialing")
                and len(items) == 1
                and val(items[0], "quantity") == 1
                and not val(sub, "schedule")
                and not val(sub, "pending_update")
                and not val(sub, "pause_collection")
                and not val(sub, "discounts")
                and not val(sub, "discount")
                and val(sub, "collection_method") == "charge_automatically"
                and val(sub, "latest_invoice", "status") == "paid"
                and (not val(sub, "cancel_at") or val(sub, "cancel_at_period_end")),
                "account",
            )
            period = (
                val(sub, "trial_end")
                if val(sub, "status") == "trialing"
                else (val(items[0], "current_period_end") or val(sub, "current_period_end"))
            )
            require(period and base and period > seconds(now() + timedelta(hours=24)), "near_renewal")
            base = max(base, period)
            renew = not val(sub, "cancel_at_period_end")
            require(renew == bool(u["auto_renew"]), "account")
            existing = val(items[0], "price")
            renew_amount, renew_price = amount(existing), identifier(existing)
            renew_months = {"month": 1, "year": 12}.get(val(existing, "recurring", "interval"), 0) * val(
                existing, "recurring", "interval_count"
            )
            require(renew_months in (1, 6, 12) and renew_price, "account")
        require(
            extended(now(), datetime.utcfromtimestamp(base), code) <= now() + timedelta(days=730),
            "too_long",
        )
        return dict(
            uid=uid,
            tariff=code,
            price=pid,
            original=original,
            total=total,
            customer=customer,
            history=history,
            sub=identifier(sub),
            pointer=pointer,
            base=base,
            renew=renew,
            renew_amount=renew_amount,
            renew_price=renew_price,
            renew_months=renew_months,
            kind="extension" if base else ("returning" if u["first_payment_done"] or pointer else "new"),
        )

    def ordinary_offer(self, uid, expected=None):
        """Bind the confirmation to one open, unbound ordinary Checkout, never its URL."""
        with self.transaction() as cur:
            lock_user(cur, uid)
            require(not reserved_gift(cur, uid), "reserved")
            cur.execute(
                """SELECT id, stripe_session_id, tariff_code, mode, status,
                          stripe_subscription_id, completed_at,
                          (SELECT max(id) FROM checkout_sessions WHERE telegram_id=%s)
                   FROM checkout_sessions WHERE telegram_id=%s AND status IN
                   ('creating','creation_unknown','open','payment_pending','manual_review_required')
                   FOR UPDATE""", (uid, uid),
            )
            rows = cur.fetchall()
            if not rows and expected is None:
                return None
            require(len(rows) == 1, "ordinary")
            rid, sid, tariff, mode, status, sub, completed, latest = rows[0]
            require(status == "open" and sid and not sub and not completed, "ordinary")
            require(tariff in ("sub_trial", "sub_1", "sub_6", "sub_12")
                    and mode == ("payment" if tariff == "sub_trial" else "subscription"), "ordinary")
            offer = dict(id=rid, key=switch_key(sid), tariff=tariff, latest=latest)
            require(expected is None or expected == offer, "changed")
            cur.execute("""SELECT 1 FROM newme27_orders WHERE telegram_id=%s
                           AND state NOT IN ('expired','cancelled')""", (uid,))
            require(not cur.fetchone(), "reserved")

        # Stripe calls run outside the DB transaction. A completed or ambiguous
        # payment must never be treated as an abandoned Checkout.
        def verify(wanted):
            session = self.stripe.checkout.Session.retrieve(sid, expand=["payment_intent"])
            days = {"sub_trial": 7, "sub_1": 30, **DAYS}[tariff]
            require(
                identifier(session) == sid and val(session, "mode") == mode
                and val(session, "client_reference_id") == str(uid)
                and val(session, "metadata", "telegram_id") == str(uid)
                and val(session, "metadata", "days") == str(days)
                and not val(session, "metadata", "payment_kind")
                and val(session, "status") == wanted and val(session, "payment_status") == "unpaid"
                and not val(session, "subscription") and not val(session, "invoice")
                and not val(session, "setup_intent")
                and not val(session, "after_expiration", "recovery", "enabled"),
                "ordinary",
            )
            intent = val(session, "payment_intent")
            if intent is not None:
                require(val(intent, "status") in ("requires_payment_method", "canceled")
                        and val(intent, "amount_received") == 0
                        and val(intent, "amount_capturable") == 0, "ordinary")

        verify("open")
        if expected is None:
            return offer
        require(enabled(), "ended")
        expired = self.stripe.checkout.Session.expire(sid, idempotency_key=offer["key"])
        require(identifier(expired) == sid and val(expired, "status") == "expired"
                and val(expired, "payment_status") == "unpaid", "ordinary")
        verify("expired")
        return sid

    def reserve(self, q, replaced=None):
        uid = q["uid"]
        with self.transaction() as cur:
            lock_user(cur, uid)
            require(not reserved_gift(cur, uid), "reserved")
            cur.execute(
                "SELECT * FROM newme27_orders WHERE telegram_id=%s AND state NOT IN ('expired','cancelled') FOR UPDATE",
                (uid,),
            )
            old = one(cur)
            if old:
                require(old["state"] in ("creating", "open") and old["quote"] == q, "reserved")
                return old
            u = user(cur, uid, True)
            require(
                u["stripe_subscription_id"] == q["pointer"]
                and u["stripe_customer_id"] in (None, q["customer"])
            )
            self.verify_owners(cur, uid, q["customer"], q["sub"], q["history"])
            if replaced:
                # The signed expired webhook may already have closed this row.
                # Close it and claim the discount under the same user-wide lock.
                offer, sid = replaced
                cur.execute(
                    """UPDATE checkout_sessions SET status='expired', updated_at=NOW()
                       WHERE id=%s AND telegram_id=%s AND stripe_session_id=%s AND tariff_code=%s
                         AND status IN ('open','expired') AND completed_at IS NULL
                         AND stripe_subscription_id IS NULL
                         AND NOT EXISTS (SELECT 1 FROM checkout_sessions
                                         WHERE telegram_id=%s AND id>%s)
                       RETURNING id""",
                    (offer["id"], uid, sid, offer["tariff"], uid, offer["latest"]),
                )
                require(cur.fetchone(), "ordinary")
            cur.execute(
                """SELECT 1 FROM checkout_sessions WHERE telegram_id=%s AND
                           status IN ('creating','creation_unknown','open','payment_pending','manual_review_required')
                           LIMIT 1 FOR UPDATE""",
                (uid,),
            )
            require(not cur.fetchone(), "ordinary")
            require(enabled(), "ended")
            cur.execute(
                """INSERT INTO newme27_orders
                (order_id,telegram_id,tariff,kind,state,quote,original_minor,discount_minor,total_minor,
                 previous_expiry,customer_id,subscription_id)
                VALUES (%s,%s,%s,%s,'creating',%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (
                    secrets.token_hex(16),
                    uid,
                    q["tariff"],
                    q["kind"],
                    json.dumps(q),
                    q["original"],
                    q["original"] - q["total"],
                    q["total"],
                    u["expiry_date"],
                    q["customer"],
                    q["sub"],
                ),
            )
            return one(cur)

    def checkout(self, q, replace=None):
        require(self.quote(q["uid"], q["tariff"], q["renew"]) == q, "changed")
        replaced = None
        if replace is not None:
            sid = self.ordinary_offer(q["uid"], replace)
            replaced = (replace, sid)
        order = self.reserve(q, replaced)
        session = self.session(order)
        require(val(session, "status") == "open" and val(session, "url"), "reserved")
        return val(session, "url")

    def cancel(self, uid, key):
        order = self.load(key)
        require(order and order["telegram_id"] == uid and order["state"] == "open", "reserved")
        session = self.stripe.checkout.Session.expire(order["session_id"])
        require(identifier(session) == order["session_id"] and val(session, "status") == "expired")
        require(self.transition(key, ("open",), "expired"), "reserved")

    def current(self, uid):
        with self.transaction() as cur:
            cur.execute(
                "SELECT * FROM newme27_orders WHERE telegram_id=%s AND state NOT IN ('expired','cancelled')",
                (uid,),
            )
            return one(cur)

    def session(self, order):
        if order["session_id"]:
            return self.stripe.checkout.Session.retrieve(order["session_id"])
        q, key = order["quote"], order["order_id"]
        require(enabled() and now() - order["created_at"] < timedelta(minutes=29), "creation_unknown")
        metadata = {"payment_kind": "newme27", "order_id": key, "telegram_id": str(q["uid"])}
        intent = {"capture_method": "manual", "metadata": metadata}
        if q["renew"] and not q["sub"]:
            intent["setup_future_usage"] = "off_session"
        customer = {"customer": q["customer"]} if q["customer"] else {"customer_creation": "always"}
        expires = order["created_at"] + timedelta(hours=1)
        if END - order["created_at"] > timedelta(minutes=31):
            expires = min(expires, END)
        session = self.stripe.checkout.Session.create(
            mode="payment",
            payment_method_types=["card"],
            client_reference_id=key,
            metadata=metadata,
            payment_intent_data=intent,
            success_url=RETURN_URL,
            cancel_url=RETURN_URL,
            expires_at=seconds(expires),
            line_items=[
                {
                    "quantity": 1,
                    "price_data": {
                        "unit_amount": q["total"],
                        "currency": "eur",
                        "product_data": {"name": "SOULFIT NEWME27 · " + LABEL[q["tariff"]]},
                    },
                }
            ],
            idempotency_key="newme27:session:" + key,
            **customer,
        )
        require(identifier(session))
        with self.transaction() as cur:
            cur.execute(
                """UPDATE newme27_orders SET session_id=%s,state='open'
                           WHERE order_id=%s AND state='creating'""",
                (identifier(session), key),
            )
        return session

    def transition(self, key, expected, state, **fields):
        with self.transaction() as cur:
            cur.execute("SELECT * FROM newme27_orders WHERE order_id=%s FOR UPDATE", (key,))
            row = one(cur)
            if not row or row["state"] not in expected:
                return None
            # Only internal, fixed column names may be assigned.
            assert fields.keys() <= {
                "payment_id",
                "paid_at",
                "new_expiry",
                "subscription_id",
                "customer_id",
                "review_reason",
            }
            assignments = "".join(f", {field}=%s" for field in fields)
            cur.execute(
                "UPDATE newme27_orders SET state=%s, next_check=NOW()+interval '5 minutes'"
                + assignments
                + " WHERE order_id=%s RETURNING *",
                (state, *fields.values(), key),
            )
            row = one(cur)
            if state in ("review", "refund_review"):
                self.alert(cur, row)
            if state == "applied":
                self.apply_access(cur, row)
            return row

    def load(self, key):
        with self.transaction() as cur:
            cur.execute("SELECT * FROM newme27_orders WHERE order_id=%s", (key,))
            return one(cur)

    def process(self, key, session_id=None):
        order = self.load(key)
        require(order, "unknown_order")
        if session_id:
            require(not order["session_id"] or order["session_id"] == session_id, "wrong_session")
            if order["state"] == "creating":
                # Stripe may have accepted Session.create even if its response was lost.
                live = self.stripe.checkout.Session.retrieve(session_id)
                require(
                    val(live, "client_reference_id") == key and val(live, "metadata", "order_id") == key
                )
                with self.transaction() as cur:
                    cur.execute(
                        """UPDATE newme27_orders SET state='open',session_id=%s
                                   WHERE order_id=%s AND state='creating'""",
                        (session_id, key),
                    )
                order = self.load(key)
                require(order["session_id"] == session_id, "wrong_session")
        if order["state"] not in ("creating", "open", "capturing", "paid"):
            return
        try:
            if order["state"] == "paid":
                # The refund webhook may be delayed while we recover a captured order.
                intent = self.stripe.PaymentIntent.retrieve(order["payment_id"])
                require(
                    identifier(intent) == order["payment_id"]
                    and identifier(val(intent, "customer")) == order["customer_id"]
                    and val(intent, "metadata", "order_id") == key
                    and val(intent, "currency") == "eur",
                    "payment_changed",
                )
                if not self.captured_charge(order, intent, order["payment_id"]):
                    return
            else:
                order = self.collect(order)
            if order:
                self.sync(order)
        except Unsafe as exc:
            self.transition(
                key, ("creating", "open", "capturing", "paid"), "review", review_reason=str(exc)
            )

    def collect(self, order):
        key, q = order["order_id"], order["quote"]
        session = self.session(order)
        require(
            identifier(session) == (order["session_id"] or self.load(key)["session_id"])
            and val(session, "client_reference_id") == key
            and val(session, "metadata", "order_id") == key
            and val(session, "metadata", "payment_kind") == "newme27"
            and val(session, "metadata", "telegram_id") == str(q["uid"])
            and val(session, "mode") == "payment"
            and val(session, "currency") == "eur"
            and val(session, "amount_total") == q["total"]
        )
        if val(session, "status") == "open":
            if enabled():
                return None
            session = self.stripe.checkout.Session.expire(identifier(session))
        if val(session, "status") == "expired":
            require(identifier(session) == order["session_id"] or not order["session_id"])
            self.transition(key, ("open",), "expired")
            return None
        require(val(session, "status") == "complete")
        pi = identifier(val(session, "payment_intent"))
        customer = identifier(val(session, "customer"))
        require(
            pi and customer and q["customer"] in (None, customer) and order["payment_id"] in (None, pi)
        )
        intent = self.stripe.PaymentIntent.retrieve(pi)
        require(
            identifier(intent) == pi
            and val(intent, "amount") == q["total"]
            and val(intent, "currency") == "eur"
            and identifier(val(intent, "customer")) == customer
            and val(intent, "metadata", "order_id") == key
            and val(intent, "capture_method") == "manual"
        )
        if val(intent, "status") == "requires_payment_method":
            intent = self.stripe.PaymentIntent.cancel(pi, idempotency_key="newme27:void:" + key)
        if val(intent, "status") == "canceled":
            self.transition(key, ("open", "capturing"), "cancelled")
            return None
        if val(intent, "status") == "requires_capture":
            require(val(intent, "amount_capturable") == q["total"])
            try:
                require(self.quote(q["uid"], q["tariff"], q["renew"]) == q, "changed")
                require(enabled(), "ended")
            except Unsafe:
                result = self.stripe.PaymentIntent.cancel(pi, idempotency_key="newme27:void:" + key)
                require(val(result, "status") == "canceled")
                self.transition(key, ("open", "capturing"), "cancelled")
                return None
            if order["state"] != "capturing":
                order = self.transition(key, ("open",), "capturing", payment_id=pi, customer_id=customer)
                if not order:
                    return None
            if not enabled():
                result = self.stripe.PaymentIntent.cancel(pi, idempotency_key="newme27:void:" + key)
                require(val(result, "status") == "canceled")
                self.transition(key, ("capturing",), "cancelled")
                return None
            intent = self.stripe.PaymentIntent.capture(pi, idempotency_key="newme27:capture:" + key)
        if val(intent, "status") == "processing":
            return None
        charge = self.captured_charge(order, intent, pi)
        if not charge:
            return None
        # Charge.created can be the time of the card hold, not the capture.
        if not val(charge, "balance_transaction"):
            raise RuntimeError("capture_not_settled")
        payment = self.stripe.BalanceTransaction.retrieve(identifier(val(charge, "balance_transaction")))
        require(identifier(val(payment, "source")) == identifier(charge), "capture_evidence")
        paid = datetime.utcfromtimestamp(val(payment, "created"))
        target = extended(paid, datetime.utcfromtimestamp(q["base"]), q["tariff"])
        return self.transition(
            key,
            ("capturing", "open"),
            "paid",
            payment_id=pi,
            customer_id=customer,
            paid_at=paid,
            new_expiry=target,
        )

    def captured_charge(self, order, intent, pi):
        require(
            identifier(intent) == pi
            and val(intent, "status") == "succeeded"
            and val(intent, "amount_received") == order["total_minor"]
            and identifier(val(intent, "latest_charge")),
            "payment_changed",
        )
        charge = self.stripe.Charge.retrieve(identifier(val(intent, "latest_charge")))
        require(
            identifier(charge) == identifier(val(intent, "latest_charge"))
            and val(charge, "paid")
            and val(charge, "captured")
            and identifier(val(charge, "payment_intent")) == pi,
            "charge_review",
        )
        if val(charge, "amount_refunded") or val(charge, "refunded"):
            self.transition(
                order["order_id"], ("open", "capturing", "paid"), "refund_review",
                payment_id=pi, review_reason="payment_refunded",
            )
            return None
        return charge

    def sync(self, order):
        key, q = order["order_id"], order["quote"]
        customer, target = order["customer_id"], order["new_expiry"]
        with self.transaction() as cur:
            u = user(cur, q["uid"], True)
            check_renewal(u, q)
            require(
                u["stripe_subscription_id"] == q["pointer"]
                and u["stripe_customer_id"] in (None, customer)
            )
            require(
                not u["paid"]
                or not u["expiry_date"]
                or u["expiry_date"] <= datetime.utcfromtimestamp(q["base"])
                or u["expiry_date"] == target,
                "access_changed",
            )
            self.verify_owners(cur, q["uid"], customer, q["sub"], q.get("history", []))
        subs = self.checked_subscriptions(q["uid"], customer, q.get("history", []))
        require(len(subs) <= 1, "multiple")
        sub = subs[0] if subs else None
        if q["sub"]:
            require(identifier(sub) == q["sub"], "subscription_changed")
            if val(sub, "metadata", "newme27_order") != key:
                # Never replace an intervening subscription cycle with our old quote.
                item = val(sub, "items", "data")[0]
                period = (
                    val(sub, "trial_end")
                    if val(sub, "status") == "trialing"
                    else (val(item, "current_period_end") or val(sub, "current_period_end"))
                )
                require(period and seconds(now()) < period <= q["base"], "period_changed")
                require(
                    val(sub, "status") in ("active", "trialing")
                    and not val(sub, "schedule")
                    and bool(val(sub, "cancel_at_period_end")) == (not q["renew"])
                    and identifier(val(val(sub, "items", "data")[0], "price")) == q["renew_price"],
                    "subscription_changed",
                )
                sub = self.stripe.Subscription.modify(q["sub"], **move_args(key, target, sub))
        elif q["renew"]:
            if not sub:
                require(now() - order["paid_at"] < timedelta(hours=20), "create_recheck")
                pi = self.stripe.PaymentIntent.retrieve(order["payment_id"])
                sub = self.stripe.Subscription.create(
                    **new_subscription_args(
                        key, q["uid"], customer, q["price"], identifier(val(pi, "payment_method")), target
                    )
                )
        else:
            require(not sub)
        if sub:
            live = self.stripe.Subscription.retrieve(identifier(sub))
            require(
                identifier(live) == identifier(sub)
                and (not q["sub"] or identifier(live) == q["sub"])
                and val(live, "cancel_at") in (None, seconds(target))
                and val(live, "metadata", "newme27_order") == key
                and val(live, "trial_end") == seconds(target)
                and val(live, "billing_cycle_anchor") == seconds(target)
                and val(live, "status") == "trialing"
                and identifier(val(live, "customer")) == customer
                and identifier(val(val(live, "items", "data")[0], "price")) == q["renew_price"]
                and bool(val(live, "cancel_at_period_end")) == (not q["renew"]),
                "stripe_sync",
            )
        self.transition(key, ("paid",), "applied", subscription_id=identifier(sub))

    def refund(self, payment_id, event_type, status):
        with self.transaction() as cur:
            cur.execute("SELECT order_id FROM newme27_orders WHERE payment_id=%s", (payment_id,))
            match = cur.fetchone()
        if not match:
            return False
        if event_type == "charge.refunded" or status == "succeeded":
            self.transition(
                match[0],
                ("capturing", "paid", "applied", "review"),
                "refund_review",
                review_reason="payment_refunded",
            )
        return True

    def recover(self):
        with self.transaction() as cur:
            cur.execute("""SELECT order_id FROM newme27_orders
                           WHERE state IN ('creating','open','capturing','paid') AND next_check <= NOW()
                           ORDER BY next_check LIMIT 20 FOR UPDATE SKIP LOCKED""")
            keys = [r[0] for r in cur.fetchall()]
            for key in keys:
                cur.execute(
                    "UPDATE newme27_orders SET next_check=NOW()+interval '5 minutes' WHERE order_id=%s",
                    (key,),
                )
        for key in keys:
            try:
                self.process(key)
            except Exception as exc:
                LOG.error("NEWME27_RETRY order=%s category=%s", key, type(exc).__name__)
                with self.transaction() as cur:
                    cur.execute(
                        """SELECT * FROM newme27_orders WHERE order_id=%s
                                   AND state IN ('creating','capturing','paid')
                                   AND created_at < NOW()-interval '10 minutes'""",
                        (key,),
                    )
                    row = one(cur)
                    if row:
                        self.alert(cur, dict(row, review_reason="retry_pending"))
