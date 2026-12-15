import asyncio
import concurrent.futures
import json
from types import SimpleNamespace
import os
import unittest
from aiogram.fsm.storage.base import StorageKey
from contextlib import closing
from datetime import timedelta
from unittest.mock import patch, Mock, AsyncMock

import newme27 as promo
from checkout_safety import claim_checkout_session_record
from db_migrations import MigrationError, migration_schema_matches, run_migrations
from tests.test_newme27 import price, subscription, NOW, END
from tests.test_postgres_migrations_integration import create_temp_db, drop_temp_db, import_main, connect


@unittest.skipUnless(os.getenv("POSTGRES_TEST_DSN"), "isolated PostgreSQL required")
class CampaignTests(unittest.TestCase):
    def setUp(self):
        name, self.dsn = create_temp_db()
        self.addCleanup(drop_temp_db, name)
        run_migrations(self.conn)
        self.bot = import_main()
        for p in (
            patch.dict(
                os.environ, NEWME27_ENABLED="true", PRICE_6M="price_sub_6", PRICE_12M="price_sub_12"
            ),
            patch.object(promo, "now", return_value=NOW),
        ):
            p.start()
            self.addCleanup(p.stop)
        self.api = Mock()
        self.api.Price.retrieve.side_effect = lambda pid: price(pid[6:])
        self.live = []
        self.api.Subscription.list.side_effect = lambda **kw: {"data": self.live}
        self.api.Subscription.retrieve.side_effect = lambda *a, **kw: self.live[0]
        self.api.Subscription.modify.side_effect = self.move
        self.api.Subscription.create.side_effect = self.create
        self.api.checkout.Session.create.side_effect = self.open
        self.api.checkout.Session.retrieve.side_effect = lambda sid: self.session
        self.api.PaymentIntent.retrieve.side_effect = lambda pi: self.intent
        self.api.PaymentIntent.capture.side_effect = self.capture
        self.api.Charge.retrieve.side_effect = lambda cid: self.charge
        self.flow = promo.Campaign(
            self.conn,
            self.api,
            self.bot.apply_newme_access,
            self.bot.newme_review,
            self.bot.assert_stripe_identity_available,
        )
        self.query("INSERT INTO users (telegram_id, paid) VALUES (123,false)")

    def conn(self):
        db = connect(self.dsn)
        with db.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
        return db

    def query(self, query, args=()):
        with closing(self.conn()) as db, db, db.cursor() as cur:
            cur.execute(query, args)
            return cur.fetchall() if cur.description else None

    def active(self, code, cancel=False):
        self.live = [subscription(code, cancel)]
        self.query(
            """UPDATE users SET paid=true,expiry_date=%s,stripe_customer_id='cus_test',
                   stripe_subscription_id='sub_test',auto_renew=%s WHERE telegram_id=123""",
            (END, not cancel),
        )

    def move(self, sid, **args):
        self.assertEqual(self.intent["status"], "succeeded")
        self.assertNotIn("items", args)
        self.assertEqual(sid, "sub_test")
        self.live[0].update(status="trialing", billing_cycle_anchor=args["trial_end"], **args)
        return self.live[0]

    def create(self, **args):
        self.assertFalse(self.live)
        self.live = [subscription(args["items"][0]["price"][6:])]
        return self.move("sub_test", trial_end=args["trial_end"], metadata=args["metadata"])

    def open(self, **args):
        self.assertEqual(args["mode"], "payment")
        self.assertEqual(args["payment_intent_data"]["capture_method"], "manual")
        self.key = args["client_reference_id"]
        total = args["line_items"][0]["price_data"]["unit_amount"]
        self.session = dict(
            args,
            id="cs_test",
            status="open",
            amount_total=total,
            currency="eur",
            payment_intent="pi_test",
            url="https://example.invalid",
            customer="cus_test",
        )
        self.intent = dict(
            id="pi_test",
            customer="cus_test",
            amount=total,
            currency="eur",
            payment_method="pm_card",
            status="requires_capture",
            amount_capturable=total,
            **args["payment_intent_data"],
        )
        return self.session

    def capture(self, pi, **args):
        self.intent.update(
            status="succeeded", amount_received=self.intent["amount"], latest_charge="ch_test"
        )
        self.charge = dict(
            id="ch_test",
            paid=True,
            captured=True,
            created=promo.seconds(NOW) - 200,
            payment_intent=pi,
            balance_transaction="txn_test",
        )
        self.api.BalanceTransaction.retrieve.return_value = dict(
            source="ch_test", created=promo.seconds(NOW)
        )
        return self.intent

    def order(self, code="sub_6", renew=False):
        self.q = self.flow.quote(123, code, renew)
        self.flow.checkout(self.q)
        self.session.update(status="complete")

    def check(self, expiry, renew):
        self.assertEqual(
            self.query("SELECT paid,expiry_date,auto_renew FROM users"), [(True, expiry, renew)]
        )
        self.assertEqual(
            self.query("SELECT state,payment_id FROM newme27_orders"), [("applied", "pi_test")]
        )
        for table in ("payment_events", "access_events"):
            self.assertEqual(self.query(f"SELECT count(*) FROM {table}"), [(1,)])
        self.assertEqual(
            self.query(
                "SELECT count(*) FROM message_delivery_events WHERE delivery_type='stripe_user_message'"
            ),
            [(1,)],
        )

    def test_new_six_and_duplicate_webhook(self):
        self.order(renew=True)
        self.flow.process(self.key)
        self.flow.process(self.key)
        self.check(NOW + timedelta(days=180), True)
        self.api.Subscription.create.assert_called_once()
        self.api.PaymentIntent.capture.assert_called_once()
        with self.assertRaises(promo.Unsafe):
            self.flow.reserve(self.q)

    def test_new_year_without_consent(self):
        self.order("sub_12")
        self.assertNotIn("setup_future_usage", self.intent)
        self.flow.process(self.key)
        self.check(NOW + timedelta(days=365), False)
        self.api.Subscription.create.assert_not_called()

    def test_returning(self):
        self.query(
            "UPDATE users SET first_payment_done=true,auto_renew=false,expiry_date=%s",
            (NOW - timedelta(days=1),),
        )
        self.order()
        self.flow.process(self.key)
        self.check(NOW + timedelta(days=180), False)
        self.assertEqual(self.q["kind"], "returning")

    def test_returning_year_opt_in_requires_current_confirmation(self):
        self.query("UPDATE users SET first_payment_done=true,auto_renew=false")
        data = {"uid": 123, "nonce": "first"}
        state = AsyncMock()
        state.get_data.return_value = data
        state.set_data.side_effect = data.update
        message = AsyncMock()
        message.chat.type = "private"
        callback = SimpleNamespace(
            from_user=SimpleNamespace(id=123), message=message, answer=AsyncMock()
        )

        def tap(action):
            callback.data = "nm:" + action
            with patch.object(self.bot, "newme_campaign", return_value=self.flow):
                asyncio.run(self.bot.newme_select(callback, state))

        tap("first:sub_12")
        self.assertFalse(data["quote"]["renew"])
        initial = data["nonce"]
        tap(initial + ":renew")
        text = message.edit_text.await_args.args[0]
        for expected in ("348,50 €", "410 €", "12 мес.", "до отмены", promo.date(NOW + timedelta(days=365))):
            self.assertIn(expected, text)
        markup = message.edit_text.await_args.kwargs["reply_markup"]
        self.assertIn("автопродление", markup.inline_keyboard[0][0].text)
        tap(initial + ":pay")
        self.api.checkout.Session.create.assert_not_called()
        tap(data["nonce"] + ":pay")
        self.assertEqual(self.intent["setup_future_usage"], "off_session")
        self.api.Subscription.create.assert_not_called()
        self.session["status"] = "complete"
        self.flow.process(self.key)
        self.flow.process(self.key)
        self.check(NOW + timedelta(days=365), True)
        self.api.Subscription.create.assert_called_once()
        self.assertEqual(self.api.Subscription.create.call_args.kwargs["items"], [{"price": "price_sub_12"}])
        self.assertEqual(self.flow.load(self.key)["kind"], "returning")

    def test_missing_payment_method_does_not_subscribe_with_another_card(self):
        self.order(renew=True)
        self.intent.pop("payment_method")
        self.flow.process(self.key)
        self.api.Subscription.create.assert_not_called()
        self.assertEqual(self.flow.load(self.key)["state"], "review")
        self.assertEqual(self.query("SELECT paid FROM users"), [(False,)])

    def test_campaign_last_day_imminent_renewal_still_blocked(self):
        self.active("sub_1")
        at = promo.END - timedelta(minutes=5)
        self.live[0]["items"]["data"][0]["current_period_end"] = promo.seconds(at + timedelta(hours=24))
        with patch.object(promo, "now", return_value=at), self.assertRaisesRegex(promo.Unsafe, "near_renewal"):
            self.flow.quote(123, "sub_12")
        self.api.checkout.Session.create.assert_not_called()
        self.api.Subscription.modify.assert_not_called()

    def test_monthly_prepaid_six(self):
        self.active("sub_1")
        self.order()
        self.flow.process(self.key)
        self.check(END + timedelta(days=180), True)
        self.assertEqual(self.q["renew_amount"], 5000)
        self.api.Subscription.create.assert_not_called()

    def test_year_to_six_keeps_original_renewal(self):
        self.active("sub_12")
        self.order("sub_6")
        self.flow.process(self.key)
        self.check(END + timedelta(days=180), True)
        self.assertEqual(self.q["renew_amount"], 41000)
        self.assertEqual(self.q["renew_months"], 12)
        self.assertEqual(self.live[0]["billing_cycle_anchor"], promo.seconds(END + timedelta(days=180)))
        self.api.Subscription.create.assert_not_called()

    def test_anchor_not_confirmed_never_sends_false_success(self):
        self.active("sub_1")
        self.order()

        def incorrect(*args, **kwargs):
            result = self.move(*args, **kwargs)
            result["billing_cycle_anchor"] = promo.seconds(END)
            return result

        self.api.Subscription.modify.side_effect = incorrect
        self.flow.process(self.key)
        self.assertEqual(self.query("SELECT state FROM newme27_orders"), [("review",)])
        self.assertEqual(
            self.query(
                "SELECT count(*) FROM message_delivery_events WHERE delivery_type='stripe_user_message'"
            ),
            [(0,)],
        )

    def test_subscription_cancelled_before_capture(self):
        self.active("sub_1")
        self.order()
        self.live[0]["cancel_at_period_end"] = True
        self.api.PaymentIntent.cancel.return_value = {"status": "canceled"}
        self.flow.process(self.key)
        self.api.PaymentIntent.capture.assert_not_called()
        self.api.Subscription.modify.assert_not_called()

    def test_admin_stats_and_multiple_subscriptions(self):
        self.active("sub_1")
        self.live.append(dict(subscription("sub_6"), id="sub_second"))
        with self.assertRaises(promo.Unsafe):
            self.flow.quote(123, "sub_6")
        self.live.pop()
        self.order()
        self.flow.process(self.key)
        admin = SimpleNamespace(
            id=(
                self.bot.ADMIN_IDS[0]
                if isinstance(self.bot.ADMIN_IDS, list)
                else next(iter(self.bot.ADMIN_IDS))
            )
        )
        message = SimpleNamespace(
            chat=SimpleNamespace(type="private"), answer=AsyncMock(), from_user=admin
        )
        callback = SimpleNamespace(from_user=admin, message=message, answer=AsyncMock())
        with patch.object(self.bot, "newme_campaign", return_value=self.flow):
            asyncio.run(self.bot.newme_stats(callback))
        text = message.answer.await_args.args[0]
        self.assertIn("Продления: 1", text)
        self.assertIn("Выручка: 204 €", text)
        self.assertIn("Скидки: 36 €", text)

    def test_yearly_prepaid_year_recover_after_stripe_response_lost(self):
        self.active("sub_12")
        self.order("sub_12")

        def lost(*a, **kw):
            self.move(*a, **kw)
            raise TimeoutError

        self.api.Subscription.modify.side_effect = lost
        with self.assertRaises(TimeoutError):
            self.flow.process(self.key)
        self.assertEqual(self.query("SELECT state FROM newme27_orders"), [("paid",)])
        self.flow.process(self.key)
        self.check(END + timedelta(days=365), True)
        self.api.Subscription.modify.assert_called_once()
        self.api.PaymentIntent.capture.assert_called_once()

    def test_yearly_prepaid_six_disabled(self):
        self.active("sub_12", True)
        self.order()
        self.flow.process(self.key)
        self.check(END + timedelta(days=180), False)
        self.assertTrue(self.api.Subscription.modify.call_args.kwargs["cancel_at_period_end"])

    def test_cross_checkout_guard_and_concurrent_claim(self):
        q = self.flow.quote(123, "sub_6")
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            rows = list(pool.map(self.flow.reserve, [q, q]))
        self.assertEqual(rows[0]["order_id"], rows[1]["order_id"])
        with self.flow.transaction() as cur:
            self.assertEqual(
                claim_checkout_session_record(cur, 123, "sub_12", "subscription")["action"],
                "payment_pending",
            )
        self.assertEqual(self.query("SELECT count(*) FROM checkout_sessions"), [(0,)])

    def test_normal_blocks_campaign(self):
        with self.flow.transaction() as cur:
            claim_checkout_session_record(cur, 123, "sub_1", "subscription")
        with self.assertRaises(promo.Unsafe):
            self.flow.checkout(self.flow.quote(123, "sub_6"))
        self.api.checkout.Session.create.assert_not_called()

    def ordinary(self, code="sub_12"):
        self.query("""INSERT INTO checkout_sessions
                   (telegram_id,tariff_code,mode,stripe_session_id,status,idempotency_key)
                   VALUES (123,%s,'subscription','cs_old','open','old')""", (code,))
        session = dict(
            id="cs_old", status="open", payment_status="unpaid", mode="subscription",
            client_reference_id="123", metadata=dict(telegram_id="123", days=str(
                {"sub_1": 30, **promo.DAYS}[code])),
        )
        api = self.api.checkout.Session
        api.retrieve.side_effect = lambda sid, **kw: session.copy() if sid == "cs_old" else self.session

        def expire(sid, idempotency_key):
            self.assertEqual((sid, idempotency_key), ("cs_old", promo.switch_key("cs_old")))
            api.create.assert_not_called()
            session["status"] = "expired"
            return session.copy()

        api.expire.side_effect = expire
        return session

    def switch_dialog(self, code="sub_12"):
        self.ordinary(code)
        bot = self.bot
        state = bot.FSMContext(storage=bot.PostgresFSMStorage(self.conn),
                               key=StorageKey(bot_id=10, chat_id=123, user_id=123))
        message = SimpleNamespace(text="NewMe-27", from_user=SimpleNamespace(id=123),
                                  chat=SimpleNamespace(type="private"), answer=AsyncMock(), edit_text=AsyncMock())
        with patch.object(bot, "newme_campaign", return_value=self.flow), patch.object(bot, "get_db_conn", self.conn):
            asyncio.run(bot.newme_code(message, state))
        prompt = message.answer.await_args
        self.assertIn("Хотите применить промокод и получить скидку 15%?", prompt.args[0])
        rows = prompt.kwargs["reply_markup"].inline_keyboard
        self.assertEqual([r[0].text for r in rows], [
            "Применить скидку 15%", "Оставить прежнюю оплату", "🎁 Подарить со скидкой 15%",
        ])
        self.assertNotIn("cs_old", json.dumps(asyncio.run(state.get_data())))

        def tap(data, uid=123):
            callback = SimpleNamespace(message=message, from_user=SimpleNamespace(id=uid),
                                       data=data, answer=AsyncMock())
            with patch.object(bot, "newme_campaign", return_value=self.flow):
                asyncio.run(bot.newme_select(callback, state))

        return message, tap, rows

    def test_switch_keep_is_final_and_foreign_callback_cannot_replace(self):
        message, tap, rows = self.switch_dialog()
        tap(rows[0][0].callback_data, uid=999)
        message.edit_text.assert_not_awaited()
        tap(rows[1][0].callback_data)
        self.assertIn("без изменений", message.edit_text.await_args.args[0])
        tap(rows[0][0].callback_data)
        self.assertEqual(self.query("SELECT status FROM checkout_sessions"), [("open",)])
        self.api.checkout.Session.expire.assert_not_called()
        self.api.checkout.Session.create.assert_not_called()

    def test_switch_confirm_same_tariff_expire_before_create_and_replay(self):
        message, tap, rows = self.switch_dialog()
        tap(rows[0][0].callback_data)
        terms = message.edit_text.await_args
        self.assertIn("348,50 €", terms.args[0])
        self.api.checkout.Session.expire.assert_not_called()
        pay = terms.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
        tap(pay)
        tap(pay)
        self.api.checkout.Session.expire.assert_called_once()
        self.api.checkout.Session.create.assert_called_once()
        self.assertEqual(self.query("SELECT status FROM checkout_sessions"), [("expired",)])
        self.assertEqual(self.query("SELECT tariff,total_minor,state FROM newme27_orders"),
                         [("sub_12", 34850, "open")])
        self.assertEqual(self.query("SELECT paid FROM users"), [(False,)])
        self.api.PaymentIntent.capture.assert_not_called()

    def test_switch_monthly_requires_eligible_tariff_selection(self):
        message, tap, rows = self.switch_dialog("sub_1")
        tap(rows[0][0].callback_data)
        options = message.answer.await_args.kwargs["reply_markup"].inline_keyboard
        self.assertEqual([r[0].text for r in options], [
            "🤍 6 месяцев — 204 €", "🤍 12 месяцев — 348,50 €", "🎁 Подарить со скидкой 15%",
        ])
        tap(options[0][0].callback_data)
        self.api.checkout.Session.expire.assert_not_called()
        tap(message.edit_text.await_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data)
        self.assertEqual(self.query("SELECT total_minor FROM newme27_orders"), [(20400,)])

    def test_discounted_gift_checkout_and_certificate_once(self):
        self.active("sub_6")
        bot = self.bot
        access = "SELECT paid,expiry_date,auto_renew,stripe_subscription_id FROM users ORDER BY telegram_id"
        self.query("INSERT INTO users (telegram_id,paid) VALUES (456,false)")
        before = self.query(access)
        prices = {
            "price_gift_6m": 24000, "price_gift_12m": 41000,
        }
        def price_lookup(pid):
            return dict(id=pid, product="prod_"+pid, type="one_time", currency="eur",
                        active=True, unit_amount=prices[pid])

        for uid, tariff, total, days in [(123, "gift_6m", 20400, 180), (456, "gift_12m", 34850, 365)]:
            sid = f"cs_gift_{uid}"
            msg = SimpleNamespace(chat=SimpleNamespace(type="private"), answer=AsyncMock())
            callback = SimpleNamespace(message=msg, from_user=SimpleNamespace(id=uid),
                                       data="nm:abc:gift", answer=AsyncMock())
            state = bot.FSMContext(storage=bot.PostgresFSMStorage(self.conn),
                                   key=StorageKey(bot_id=10, chat_id=uid, user_id=uid))
            asyncio.run(state.set_data({"nonce":"abc", "uid":uid}))
            with patch.object(bot, "get_db_conn", self.conn), patch.object(bot, "stripe", self.api):
                self.api.Price.retrieve.side_effect = price_lookup
                asyncio.run(bot.newme_select(callback, state))
                rows = msg.answer.await_args.kwargs["reply_markup"].inline_keyboard
                self.assertEqual([r[0].callback_data for r in rows[:-1]],
                                 ["gift_tariff:promo:gift_6m", "gift_tariff:promo:gift_12m"])
                callback.data = "gift_tariff:promo:" + tariff
                asyncio.run(bot.gift_tariff_selected(callback, state))
                asyncio.run(state.update_data(certificate_name="Ann", sender_name="Sender"))
                msg.text = "Hello"
                asyncio.run(bot.gift_message_received(msg, state))
                self.assertIn(promo.format_eur(total), msg.answer.await_args.args[0])
                self.api.checkout.Session.create.side_effect = None
                self.api.checkout.Session.create.return_value = SimpleNamespace(
                    id=sid, url="https://example.invalid", expires_at=promo.seconds(promo.END))
                asyncio.run(bot.gift_pay_callback(callback, state))
                args = self.api.checkout.Session.create.call_args.kwargs
            self.assertEqual(args["mode"], "payment")
            self.assertNotIn("subscription_data", args)
            self.assertEqual(args["metadata"]["duration_days"], str(days))
            line, = args["line_items"]
            self.assertEqual(line["quantity"], 1)
            self.assertEqual(line["price_data"]["unit_amount"], total)
            price_data = dict(line["price_data"], id="price_inline", type="one_time")
            session = dict(id=sid, client_reference_id=str(uid), metadata=args["metadata"], mode="payment",
                           amount_total=total, currency="eur", payment_status="paid", payment_intent=f"pi_{uid}")
            with self.flow.transaction() as cur:
                for attempt in (1, 2):
                    cur.execute("SELECT * FROM gift_access_grants WHERE stripe_session_id=%s FOR UPDATE", (sid,))
                    gift = bot.gift_row_dict(cur,cur.fetchone())
                    self.assertIsNotNone(gift)
                    self.assertFalse(bot.validate_gift_payment_proof(session, line, price_data, gift))
                    bot.mark_gift_paid_and_enqueue(cur, f"evt_{uid}_{attempt}", "checkout.session.completed",
                                                   session, line, price_data, gift)
            self.assertEqual(self.query("SELECT status,amount_total FROM gift_access_grants WHERE stripe_session_id=%s",
                                        (sid,)), [("paid_unclaimed",total)])
            self.assertEqual(self.query("SELECT amount_paid FROM payment_events WHERE telegram_id=%s", (uid,)),
                             [(total,)])
            self.assertEqual(self.query("SELECT status FROM message_delivery_events WHERE telegram_id=%s "
                                        "AND delivery_type='gift_certificate_buyer'", (uid,)), [("pending",)])
            with self.assertRaises(promo.Unsafe):
                self.flow.ordinary_offer(uid)
        self.assertEqual(self.query(access), before)
        self.api.Subscription.modify.assert_not_called()
        self.api.Subscription.create.assert_not_called()

    def test_gift_deadline_hold_verifies_order_and_never_charges_after_cutoff(self):
        last = promo.END - timedelta(seconds=1)
        with patch.object(promo, "now", return_value=last):
            self.assertEqual(promo.gift_checkout_options(promo.END - timedelta(minutes=45), "id"),
                             {"expires_at": promo.seconds(promo.END)})
            options = promo.gift_checkout_options(last, "id")
            self.assertEqual(options["payment_intent_data"]["capture_method"], "manual")
            self.assertGreaterEqual(options["expires_at"], promo.seconds(last + timedelta(minutes=30)))
        with patch.object(promo, "now", return_value=promo.END):
            with self.assertRaises(promo.Unsafe):
                promo.gift_checkout_options(last, "id")
        bot = self.bot
        api = self.api.PaymentIntent
        api.retrieve.side_effect = api.capture.side_effect = None
        for uid, at in [(123, last), (456, promo.END)]:
            tariff = "gift_6m"
            q = promo.gift_quote(dict(id="price_gift_6m", product="prod", type="one_time",
                                      currency="eur", active=True, unit_amount=24000), tariff)
            sid = f"cs_hold_{uid}"
            with self.flow.transaction() as cur:
                row = bot.create_gift_checkout_draft(cur, uid, tariff, "A", "B", "")
                promo.reserve_gift(cur, uid, row, False, q)
                bot.mark_gift_checkout_open(cur, row["id"], "checkout_pending", sid, "https://example.invalid")
            gid = str(row["id"])
            metadata = dict(payment_kind=bot.GIFT_PAYMENT_KIND, gift_id=gid, purchaser_telegram_id=str(uid),
                            tariff_code=tariff, duration_days="180", campaign="newme27",
                            deadline_hold="1", base_price=q["base"])
            pi = f"pi_{uid}"
            session = dict(id=sid, client_reference_id=str(uid), metadata=metadata, status="complete",
                           payment_status="unpaid", mode="payment", payment_intent=pi, amount_total=20400, currency="eur")
            line = dict(quantity=1)
            price_obj = dict(type="one_time", currency="eur", product="prod", unit_amount=20400)
            api.retrieve.return_value = dict(id=pi, capture_method="manual", amount=20400, currency="eur",
                                             amount_capturable=20400, status="requires_capture",
                                             metadata={"newme27_gift":gid})
            api.capture.return_value = dict(id=pi, status="succeeded", amount_received=20400)
            api.cancel.return_value = dict(id=pi, status="canceled")
            api.reset_mock()
            paid = (dict(session, payment_status="paid"), line, price_obj)
            with patch.object(bot, "get_db_conn", self.conn), patch.object(bot, "stripe", self.api), \
                    patch.object(bot, "fetch_gift_checkout_payment_proof", return_value=paid), \
                    patch.object(promo, "now", return_value=at):
                with self.assertRaises(promo.Unsafe):
                    bot.settle_newme_gift_checkout(dict(session,amount_total=1), line, price_obj)
                api.capture.assert_not_called()
                result = bot.settle_newme_gift_checkout(session,line,price_obj)
                if at < promo.END:
                    self.assertEqual(result, paid)
                    api.capture.assert_called_once_with(pi, idempotency_key="gift:capture:"+gid)
                    api.cancel.assert_not_called()
                else:
                    self.assertIsNone(result)
                    self.assertIsNone(bot.settle_newme_gift_checkout(session,line,price_obj))
                    api.capture.assert_not_called()
                    api.cancel.assert_called_once_with(pi, idempotency_key="gift:void:"+gid)
                    self.assertEqual(self.query("SELECT status FROM gift_access_grants WHERE id=%s", (gid,)),
                                     [("cancelled",)])

    def test_switch_rechecks_live_payment_proof_and_owner(self):
        session = self.ordinary()
        offer = self.flow.ordinary_offer(123)
        q = self.flow.quote(123, "sub_12")
        for changes in (
            dict(status="complete"), dict(payment_status="paid"), dict(payment_status="processing"),
            dict(subscription="sub_other"), dict(invoice="in_other"), dict(client_reference_id="456"),
            dict(metadata={"telegram_id":"456", "days":"365"}), dict(id="cs_changed"),
            dict(payment_intent="pi_unexpanded"),
            *(dict(payment_intent=dict(status=s, amount_received=0, amount_capturable=0))
              for s in ("processing", "requires_action", "requires_capture", "succeeded")),
        ):
            with self.subTest(changes=changes), patch.dict(session, changes), self.assertRaises(promo.Unsafe):
                self.flow.checkout(q, replace=offer)
        for status in ("payment_pending", "completed", "manual_review_required"):
            self.query("UPDATE checkout_sessions SET status=%s", (status,))
            with self.assertRaises(promo.Unsafe):
                self.flow.checkout(q, replace=offer)
        self.query("UPDATE checkout_sessions SET status='open', stripe_session_id='cs_other'")
        with self.assertRaises(promo.Unsafe):
            self.flow.checkout(q, replace=offer)
        self.api.checkout.Session.expire.assert_not_called()
        self.api.checkout.Session.create.assert_not_called()

    def test_switch_ambiguous_expiration_or_concurrent_payment_blocks_discount(self):
        session = self.ordinary()
        offer = self.flow.ordinary_offer(123)
        q = self.flow.quote(123, "sub_6")
        api = self.api.checkout.Session
        for result in (TimeoutError(), dict(session, status="complete", payment_status="paid"),
                       dict(session, status="expired", id="cs_other"), dict(session, status="expired")):
            api.expire.side_effect = [result]
            with self.assertRaises((TimeoutError, promo.Unsafe)):
                self.flow.checkout(q, replace=offer)
        self.assertEqual(self.query("SELECT status FROM checkout_sessions"), [("open",)])

        def race(*args, **kwargs):
            self.query("UPDATE checkout_sessions SET status='completed', completed_at=NOW()")
            session["status"] = "expired"
            return session

        api.expire.side_effect = race
        with self.assertRaises(promo.Unsafe):
            self.flow.checkout(q, replace=offer)
        self.assertEqual(self.query("SELECT status FROM checkout_sessions"), [("completed",)])
        self.assertFalse(self.query("SELECT 1 FROM newme27_orders"))
        api.create.assert_not_called()

    def test_switch_expired_webhook_before_reservation_does_not_prompt_retry(self):
        session = self.ordinary()
        offer = self.flow.ordinary_offer(123)
        expire = self.api.checkout.Session.expire.side_effect

        def webhook(sid, idempotency_key):
            expired = expire(sid, idempotency_key)
            event = dict(id="evt_replace", created=promo.seconds(NOW), type="checkout.session.expired",
                         request=dict(idempotency_key=idempotency_key), data=dict(object=expired))
            req = SimpleNamespace(path="/stripe-payment", host="club.example", content_type="application/json",
                                  headers={"Stripe-Signature":"sig"}, read=AsyncMock(return_value=b"{}"))
            with patch.object(self.bot, "get_db_conn", self.conn), \
                 patch.object(self.bot, "construct_verified_stripe_event", return_value=event):
                self.assertEqual(asyncio.run(self.bot.stripe_webhook(req)).status, 200)
            self.assertEqual(self.query("SELECT status FROM checkout_sessions"), [("expired",)])
            return session

        self.api.checkout.Session.expire.side_effect = webhook
        self.flow.checkout(self.flow.quote(123, "sub_12"), replace=offer)
        self.assertFalse(self.query("SELECT 1 FROM message_delivery_events"))
        self.api.checkout.Session.create.assert_called_once()

    def historical_customer(self):
        self.query("UPDATE users SET stripe_customer_id='cus_test', first_payment_done=true")
        self.query("""INSERT INTO stripe_links
                   (telegram_id,stripe_customer_id,stripe_subscription_id,status,is_active)
                   VALUES (123,'cus_old','sub_old','canceled',false)""")
        self.old = dict(subscription(), id="sub_old", customer="cus_old", status="canceled")
        self.api.Customer.retrieve.side_effect = lambda cid: dict(id=cid, metadata={"telegram_id":"123"})
        self.api.Subscription.list.side_effect = lambda customer, **kw: {
            "data": [self.old] if customer == "cus_old" else self.live
        }

    def test_active_with_historical_customer_keeps_tariff_and_history(self):
        self.active("sub_1", cancel=True)
        self.historical_customer()
        self.order()
        self.flow.process(self.key)
        self.check(END + timedelta(days=180), False)
        self.api.Subscription.create.assert_not_called()
        self.api.Subscription.modify.assert_called_once()
        self.assertEqual(self.query("SELECT status FROM stripe_links WHERE stripe_customer_id='cus_old'"),
                         [("canceled",)])

    def test_returning_with_historical_customer_uses_current_only(self):
        self.historical_customer()
        self.order("sub_12", renew=True)
        self.assertEqual(self.session["customer"], "cus_test")
        self.flow.process(self.key)
        self.check(NOW + timedelta(days=365), True)
        self.api.Subscription.create.assert_called_once()

    def test_historical_owner_mismatch_or_active_subscription_blocks_checkout(self):
        self.historical_customer()
        self.query("INSERT INTO users(telegram_id,stripe_customer_id) VALUES(456,'cus_old')")
        with self.assertRaises(self.bot.StripeIdentityConflictError):
            self.flow.quote(123, "sub_6")
        self.query("UPDATE users SET stripe_customer_id=NULL WHERE telegram_id=456")
        self.old["metadata"] = {"telegram_id": "456"}
        with self.assertRaises(promo.Unsafe):
            self.flow.quote(123, "sub_6")
        self.old.pop("metadata")
        for status in ("active", "trialing", "past_due", "incomplete", "paused"):
            self.old["status"] = status
            with self.assertRaisesRegex(promo.Unsafe, "multiple"):
                self.flow.quote(123, "sub_6")
        self.api.checkout.Session.create.assert_not_called()

    def test_parallel_subscription_appears_before_capture(self):
        self.historical_customer()
        self.order()
        self.old["status"] = "active"
        self.api.PaymentIntent.cancel.return_value = {"status": "canceled"}
        self.flow.process(self.key)
        self.api.PaymentIntent.capture.assert_not_called()
        self.api.Subscription.create.assert_not_called()
        self.assertEqual(self.flow.load(self.key)["state"], "cancelled")

    def subscription_events(self, invoice_first, paid):
        self.query("""INSERT INTO checkout_sessions
                   (telegram_id,tariff_code,mode,stripe_session_id,status,idempotency_key)
                   VALUES (123,'sub_1','subscription','cs_order','open','order')""")
        sub = dict(subscription(), metadata={"telegram_id":"123"}, current_period_end=promo.seconds(END))
        shared = dict(subscription="sub_test", customer="cus_test", metadata={"telegram_id":"123"})
        session = dict(shared, id="cs_order", mode="subscription", status="complete",
                       client_reference_id="123", payment_status="paid" if paid else "unpaid")
        invoice = dict(shared, id="in_order", billing_reason="subscription_create", paid=True,
                       amount_paid=5000, amount_due=5000, currency="eur", status="paid",
                       lines={"data":[dict(subscription="sub_test", price={"id":"price_1m"},
                                           period=dict(start=promo.seconds(NOW), end=promo.seconds(END)))]},
                       payments={"data":[dict(status="paid", amount_paid=5000,
                                             payment=dict(type="payment_intent",payment_intent="pi_order"))]})

        def send(obj, eid):
            event = dict(id=eid, created=promo.seconds(NOW), data={"object": obj},
                         type="invoice.payment_succeeded" if obj is invoice else "checkout.session.completed")
            req = SimpleNamespace(path="/stripe-payment", host="club.example", content_type="application/json",
                                  headers={"Stripe-Signature":"sig"}, read=AsyncMock(return_value=b"{}"))
            with patch.object(self.bot, "get_db_conn", self.conn), \
                 patch.object(self.bot, "construct_verified_stripe_event", return_value=event), \
                 patch.object(self.bot.stripe.Subscription, "retrieve", return_value=sub), \
                 patch.object(self.bot.stripe.Invoice, "retrieve", return_value=invoice), \
                 patch.object(self.bot, "notify_admins", AsyncMock()):
                self.assertEqual(asyncio.run(self.bot.stripe_webhook(req)).status, 200)

        if not invoice_first:
            send(session,"evt_order")
            self.assertEqual(self.query("SELECT paid FROM users"), [(False,)])
            self.assertEqual(self.query("SELECT status FROM checkout_sessions"),
                             [("completed" if paid else "open",)])
        send(invoice,"evt_paid")
        self.query("UPDATE users SET auto_renew=false")
        send(session,"evt_order")
        send(session,"evt_late")
        self.assertEqual(self.query("SELECT paid,expiry_date,auto_renew FROM users"), [(True,END,False)])
        self.assertEqual(self.query("SELECT status,is_active FROM stripe_links"), [("active",True)])
        self.assertEqual(self.query("SELECT count(*) FROM payment_events"), [(1,)])
        self.assertEqual(self.query("SELECT count(*) FROM access_events WHERE event_type='stripe_invoice_paid'"), [(1,)])
        self.assertEqual(self.query("SELECT status FROM checkout_sessions"), [("completed",)])

    def test_paid_checkout_then_invoice(self):
        self.subscription_events(False, True)

    def test_unpaid_checkout_then_invoice(self):
        self.subscription_events(False, False)

    def test_invoice_before_checkout_preserves_access_and_renewal(self):
        self.subscription_events(True, False)

    def test_double_click_reuses_and_expired_releases(self):
        q = self.flow.quote(123, "sub_6")
        self.flow.checkout(q)
        self.flow.checkout(q)
        self.api.checkout.Session.create.assert_called_once()
        self.session.update(status="expired")
        self.flow.process(self.key)
        self.assertNotEqual(self.flow.reserve(q)["order_id"], self.key)

    def test_checkout_in_extra_vilnius_hour_uses_new_cutoff(self):
        at = promo.END - timedelta(minutes=45)
        with patch.object(promo, "now", return_value=at):
            q = self.flow.quote(123, "sub_6")
            order = self.flow.reserve(q)
            self.query("UPDATE newme27_orders SET created_at=%s WHERE order_id=%s", (at, order["order_id"]))
            self.flow.checkout(q)
        self.assertEqual(self.session["expires_at"], promo.seconds(promo.END))
        with patch.object(promo, "now", return_value=promo.END):
            with self.assertRaisesRegex(promo.Unsafe, "ended"):
                self.flow.checkout(q)
        self.api.checkout.Session.create.assert_called_once()

    def test_open_last_minute_checkout_expires_on_recovery_after_midnight(self):
        at = promo.END - timedelta(seconds=1)
        with patch.object(promo, "now", return_value=at):
            q = self.flow.quote(123, "sub_12")
            order = self.flow.reserve(q)
            self.query("UPDATE newme27_orders SET created_at=%s WHERE order_id=%s", (at, order["order_id"]))
            self.flow.checkout(q)
            self.flow.process(self.key)
        self.assertGreaterEqual(self.session["expires_at"], promo.seconds(at + timedelta(minutes=30)))
        self.api.checkout.Session.expire.assert_not_called()
        self.api.checkout.Session.expire.return_value = {"id": "cs_test", "status": "expired"}
        self.query("UPDATE newme27_orders SET next_check=NOW() WHERE order_id=%s", (self.key,))
        with patch.object(promo, "now", return_value=promo.END):
            self.flow.recover()
        self.api.checkout.Session.expire.assert_called_once_with("cs_test")
        self.assertEqual(self.flow.load(self.key)["state"], "expired")
        self.api.PaymentIntent.capture.assert_not_called()

    def test_late_authorization_is_voided(self):
        self.order()
        self.api.PaymentIntent.cancel.return_value = {"status": "canceled"}
        with patch.object(promo, "now", return_value=promo.END):
            self.flow.process(self.key)
        self.api.PaymentIntent.capture.assert_not_called()
        self.assertEqual(self.query("SELECT state FROM newme27_orders"), [("cancelled",)])

    def test_failed_or_cancelled_not_credited(self):
        self.order()
        self.intent.update(status="canceled")
        self.flow.process(self.key)
        self.assertEqual(self.query("SELECT paid FROM users"), [(False,)])
        self.assertEqual(self.query("SELECT count(*) FROM payment_events"), [(0,)])

    def test_wrong_amount_never_captured(self):
        self.order()
        self.intent.update(amount=1)
        self.flow.process(self.key)
        self.api.PaymentIntent.capture.assert_not_called()
        self.assertEqual(self.query("SELECT state FROM newme27_orders"), [("review",)])

    def test_refund_is_reviewed_without_revoke_or_reuse(self):
        self.order()
        self.flow.process(self.key)
        self.assertTrue(self.flow.refund("pi_test", "charge.refunded", "succeeded"))
        self.flow.process(self.key)
        self.assertEqual(self.query("SELECT state FROM newme27_orders"), [("refund_review",)])
        self.assertEqual(self.query("SELECT paid FROM users"), [(True,)])

    def test_paid_retry_after_refund_without_webhook_does_not_subscribe(self):
        self.order(renew=True)
        with patch.object(self.flow, "sync", side_effect=TimeoutError), self.assertRaises(TimeoutError):
            self.flow.process(self.key)
        self.charge["amount_refunded"] = self.intent["amount"]
        self.flow.process(self.key)
        self.assertEqual(self.flow.load(self.key)["state"], "refund_review")
        self.assertEqual(self.query("SELECT paid FROM users"), [(False,)])
        self.api.Subscription.create.assert_not_called()
        self.api.PaymentIntent.capture.assert_called_once()

    def test_cancellation_between_stripe_sync_and_local_commit_is_preserved(self):
        self.active("sub_1")
        self.order()

        def cancel_during_read(*args, **kwargs):
            if self.live[0]["status"] == "trialing":
                self.query("UPDATE users SET auto_renew=FALSE")
            return self.live[0]

        self.api.Subscription.retrieve.side_effect = cancel_during_read
        self.flow.process(self.key)
        self.assertEqual(self.query("SELECT auto_renew, expiry_date FROM users"), [(False, END)])
        self.assertEqual(self.flow.load(self.key)["state"], "review")
        self.api.Subscription.create.assert_not_called()

    def test_migration_rejects_non_unique_or_wrong_order_guard(self):
        with self.flow.transaction() as cur:
            self.assertTrue(migration_schema_matches(cur, "0040_newme27"))
        for unique, predicate in [
            ("", "state NOT IN ('expired','cancelled')"),
            ("UNIQUE", "state='applied'"),
        ]:
            self.query("DROP INDEX newme27_one_order_per_user")
            self.query(
                f"CREATE {unique} INDEX newme27_one_order_per_user ON newme27_orders(telegram_id) WHERE {predicate}"
            )
            with self.flow.transaction() as cur:
                self.assertFalse(migration_schema_matches(cur, "0040_newme27"))
            with self.assertRaises(MigrationError):
                run_migrations(self.conn)

    def test_owner_only_cancel_before_capture(self):
        self.flow.checkout(self.flow.quote(123, "sub_6"))
        with self.assertRaises(promo.Unsafe):
            self.flow.cancel(124, self.key)
        self.api.checkout.Session.expire.assert_not_called()
        self.api.checkout.Session.expire.return_value = {"id": "cs_test", "status": "expired"}
        self.flow.cancel(123, self.key)
        self.assertEqual(self.query("SELECT state FROM newme27_orders"), [("expired",)])

    def test_recovered_capture_after_kill_switch(self):
        self.order()

        def lost(*a, **kw):
            self.capture(*a, **kw)
            raise TimeoutError

        self.api.PaymentIntent.capture.side_effect = lost
        with self.assertRaises(TimeoutError):
            self.flow.process(self.key)
        with patch.object(self.bot, "get_db_conn", self.conn):
            self.assertTrue(self.bot.fetch_subscription_removal_user(123)[-1])
        with patch.dict(os.environ, NEWME27_ENABLED="false"):
            self.flow.process(self.key)
        self.check(NOW + timedelta(days=180), False)
        self.api.PaymentIntent.capture.assert_called_once()

    def test_newme_webhook_real_claim_duplicate_and_second_event(self):
        self.order()

        async def send(eid):
            event = dict(
                id=eid,
                type="checkout.session.completed",
                created=promo.seconds(NOW),
                data={"object": self.session},
            )
            req = SimpleNamespace(
                path="/stripe-payment",
                host="club.example",
                content_type="application/json",
                headers={"Stripe-Signature": "sig"},
                read=AsyncMock(return_value=json.dumps(event).encode()),
            )
            with patch.object(
                self.bot, "construct_verified_stripe_event", return_value=event
            ), patch.object(self.bot, "get_db_conn", self.conn), patch.object(
                self.bot, "newme_campaign", return_value=self.flow
            ):
                result = await self.bot.stripe_webhook(req)
                self.assertEqual(result.status, 200)

        for eid in ("evt_newme1", "evt_newme1", "evt_newme2"):
            asyncio.run(send(eid))
        self.check(NOW + timedelta(days=180), False)
        self.assertEqual(self.query("SELECT count(*) FROM stripe_events WHERE processed"), [(2,)])

    def test_old_renewal_imminent_fails_before_checkout(self):
        self.active("sub_1")
        self.live[0]["items"]["data"][0]["current_period_end"] = promo.seconds(NOW + timedelta(hours=1))
        with self.assertRaises(promo.Unsafe):
            self.flow.quote(123, "sub_6")
        self.api.checkout.Session.create.assert_not_called()

    def test_changed_price_voids_hold(self):
        self.order()
        self.api.Price.retrieve.side_effect = lambda _: dict(price("sub_6"), unit_amount=35000)
        self.api.PaymentIntent.cancel.return_value = {"status": "canceled"}
        self.flow.process(self.key)
        self.api.PaymentIntent.capture.assert_not_called()
        self.assertEqual(self.query("SELECT state FROM newme27_orders"), [("cancelled",)])

    def test_menu_deadline_and_visible_amounts(self):
        buttons = lambda: [b.text for row in self.bot.get_main_keyboard(123).keyboard for b in row]
        self.assertIn(promo.BUTTON, buttons())
        self.active("sub_1")
        quote = self.flow.quote(123, "sub_6")
        text = promo.description(quote)
        for label in (
            "240 €",
            "36 €",
            "204 €",
            "50 €",
            "15.09.2027",
            promo.date(END + timedelta(days=180)),
        ):
            self.assertIn(label, text)
        with patch.object(promo, "now", return_value=promo.END):
            self.assertNotIn(promo.BUTTON, buttons())
