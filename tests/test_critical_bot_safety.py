import asyncio
import ast
import inspect
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from admin_security import (
    PRIVATE_ADMIN_MESSAGE,
    admin_action_confirmation_keyboard,
    broadcast_preview,
    cancel_admin_action,
    claim_admin_action,
    complete_admin_action,
    fail_admin_action,
    is_private_admin_message,
)
from checkout_safety import (
    active_or_resumable_subscriptions,
    backup_decision,
    BLOCKING_SUBSCRIPTION_STATUSES,
    build_pg_dump_command,
    CHECKOUT_AMBIGUOUS_AUTO_RETRY_HOURS,
    classify_invoice_collection_risk,
    has_active_access,
    is_out_of_band_access,
    is_terminal_subscription_status,
    live_subscription_is_paid,
    manual_link_access_decision,
    parse_moscow_expiry,
    should_apply_failed_invoice_to_user,
    should_apply_negative_event,
    stable_checkout_idempotency_key,
    stripe_link_active_for_status,
    subscription_status_action,
)
from db_migrations import MIGRATION_BASELINE_REQUIREMENTS
from group_access import (
    group_join_decision,
    invite_link_options,
    load_active_bot_invite_links,
    mark_bot_invite_link_revoked,
    save_bot_invite_link,
)
from scheduled_jobs import (
    cancel_message_delivery,
    claim_message_delivery,
    claim_pending_message_deliveries,
    claim_scheduled_job,
    enqueue_message_delivery,
    mark_delivery_cancelled,
    mark_delivery_failed,
    process_claimed_delivery,
)
from stripe_invoice_rules import (
    should_apply_subscription_state_update,
    should_live_check_stale_negative_subscription_update,
)


ROOT = Path(__file__).resolve().parents[1]
MAIN_SOURCE = (ROOT / "main.py").read_text()
CHECKOUT_SAFETY_SOURCE = (ROOT / "checkout_safety.py").read_text()


class Obj:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


class FakeCursor:
    def __init__(self, fetches=None):
        self.fetches = list(fetches or [])
        self.queries = []
        self.closed = False

    def execute(self, query, params=()):
        self.queries.append((query, params))

    def fetchone(self):
        if self.fetches:
            return self.fetches.pop(0)
        return None

    def fetchall(self):
        if self.fetches:
            return self.fetches.pop(0)
        return []

    def close(self):
        self.closed = True


class FakeConn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self):
        return self._cursor

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class AdminActionCursor(FakeCursor):
    def __init__(self, action_id="act_1", owner_id=10):
        super().__init__()
        self.action_id = action_id
        self.owner_id = owner_id
        self.status = "pending"
        self.payload_json = '{"text": "hello"}'
        self.action_type = "broadcast"

    def fetchone(self):
        query, params = self.queries[-1]
        if "UPDATE admin_action_requests" in query and "RETURNING action_type, payload_json" in query:
            action_id, admin_id = params[0], params[1]
            if action_id == self.action_id and admin_id == self.owner_id and self.status == "pending":
                self.status = "processing"
                return (self.action_type, self.payload_json)
            return None
        if "SELECT status FROM admin_action_requests" in query:
            return (self.status,)
        if "RETURNING action_id" in query:
            if self.status == "pending":
                self.status = "cancelled"
                return (self.action_id,)
            return None
        return super().fetchone()

    def execute(self, query, params=()):
        super().execute(query, params)
        if "SET status = 'completed'" in query:
            self.status = "completed"
        if "SET status = 'failed'" in query:
            self.status = "failed"


class DeliveryCursor(FakeCursor):
    def __init__(self, claim_fetch=(1,), status_fetch=None):
        super().__init__()
        self.claim_fetch = claim_fetch
        self.status_fetch = status_fetch
        self.closed = False

    def fetchone(self):
        query, _ = self.queries[-1]
        if "RETURNING claim_generation" in query:
            return self.claim_fetch
        if "SELECT status FROM message_delivery_events" in query:
            return self.status_fetch
        return super().fetchone()

    def close(self):
        self.closed = True


class CriticalBotSafetyTests(unittest.TestCase):
    def on_startup_node(self):
        tree = ast.parse(MAIN_SOURCE)
        for node in ast.walk(tree):
            if isinstance(node, ast.AsyncFunctionDef) and node.name == "on_startup":
                return node
        self.fail("on_startup not found")

    def test_checkout_idempotency_key_reused_for_same_record_seed(self):
        first = stable_checkout_idempotency_key(123, "sub_1", "2026-07-23T10:00:00")
        second = stable_checkout_idempotency_key(123, "sub_1", "2026-07-23T10:00:00")
        other = stable_checkout_idempotency_key(123, "sub_6", "2026-07-23T10:00:00")
        self.assertEqual(first, second)
        self.assertNotEqual(first, other)

    def test_duplicate_subscription_detection(self):
        subscriptions = Obj(data=[
            Obj(id="sub_a", status="active"),
            Obj(id="sub_b", status="trialing"),
            Obj(id="sub_c", status="canceled"),
        ])
        blocking = active_or_resumable_subscriptions(subscriptions)
        self.assertEqual([sub.id for sub in blocking], ["sub_a", "sub_b"])
        self.assertEqual(subscription_status_action("active", count=2), "duplicate_subscriptions")

    def test_trial_and_checkout_migrations_exist(self):
        migration_source = str(MIGRATION_BASELINE_REQUIREMENTS)
        for needle in (
            "checkout_sessions",
            "checkout_sessions_one_open_tariff",
            "trial_redemptions",
            "stripe_identity_conflicts",
        ):
            self.assertIn(needle, migration_source)

    def test_init_db_uses_only_versioned_migration_runner(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("def init_db"):MAIN_SOURCE.index("# Идемпотентность вебхуков")]
        self.assertIn("run_migrations(get_db_conn)", source)
        self.assertNotIn("CREATE TABLE", source)
        self.assertNotIn("ALTER TABLE", source)

    def test_process_payment_uses_db_claim_and_stripe_idempotency_key(self):
        self.assertIn("claim_checkout_session_record", MAIN_SOURCE)
        self.assertIn("idempotency_key=checkout_record", MAIN_SOURCE)
        self.assertNotIn("session = stripe.checkout.Session.create(**session_params)", MAIN_SOURCE)

    def test_group_join_decisions(self):
        self.assertEqual(group_join_decision(1, False, False, True), "authorized")
        self.assertEqual(group_join_decision(1, False, False, False), "remove_unauthorized")
        self.assertEqual(group_join_decision(1, False, True, False), "preserve_admin")
        self.assertEqual(group_join_decision(1, True, False, False), "preserve_bot")
        self.assertEqual(group_join_decision(1, False, False, False, db_error=True), "preserve_db_error")

    def test_invite_links_are_one_use_and_24h(self):
        now = datetime(2026, 7, 23, 12, 0)
        options = invite_link_options("test", 123, now=now)
        self.assertEqual(options["member_limit"], 1)
        self.assertEqual(options["expire_date"], now + timedelta(hours=24))
        self.assertIn("test_123", options["name"])

    def test_admin_private_only_decision(self):
        private_message = Obj(from_user=Obj(id=10), chat=Obj(type="private"))
        group_message = Obj(from_user=Obj(id=10), chat=Obj(type="group"))
        self.assertTrue(is_private_admin_message(private_message, [10]))
        self.assertFalse(is_private_admin_message(group_message, [10]))
        self.assertEqual(PRIVATE_ADMIN_MESSAGE, "Используйте эту команду в личном чате с ботом")

    def test_admin_commands_are_decorated_private_only(self):
        for command in (
            "broadcast",
            "give_access",
            "set_expiry",
            "sync_stripe_user",
            "link_stripe_user",
            "weekly_report",
            "weekly_report_current",
            "weekly_report_send",
            "duplicate_subscriptions",
            "revoke_invite_links",
        ):
            marker = f"@router.message(Command('{command}')"
            start = MAIN_SOURCE.index(marker)
            snippet = MAIN_SOURCE[start:start + 220]
            self.assertIn("@admin_private_only(ADMIN_IDS)", snippet, command)

    def test_scheduled_job_claim_has_lease_semantics(self):
        cur = FakeCursor(fetches=[("subscription_check:2026-07-23",)])
        result = claim_scheduled_job(cur, "subscription_check:2026-07-23", "subscription_check", "2026-07-23")
        self.assertEqual(result, "claimed")
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertIn("lease_until", sql)
        self.assertIn("ON CONFLICT", sql)

    def test_message_delivery_claim_has_sent_and_stale_paths(self):
        cur = FakeCursor(fetches=[None, ("sent",)])
        result = claim_message_delivery(cur, "free_lesson:1", 1, "free_lesson")
        self.assertEqual(result, ("already_sent", None))
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertIn("message_delivery_events", sql)
        self.assertIn("lease_until < %s", sql)

    def test_message_delivery_outbox_enqueue_is_idempotent(self):
        cur = FakeCursor(fetches=[("stripe:evt_1:payment_success_notice",)])
        created = enqueue_message_delivery(
            cur,
            "stripe:evt_1:payment_success_notice",
            1,
            "stripe_payment_success",
            {"text": "ok"},
        )
        self.assertTrue(created)
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertIn("ON CONFLICT (delivery_key) DO UPDATE", sql)
        self.assertIn("WHERE message_delivery_events.status NOT IN ('sent', 'permanently_failed')", sql)
        self.assertIn("payload_json", sql)

    def test_message_delivery_cancelled_is_terminal_status(self):
        cur = FakeCursor()
        cancel_message_delivery(cur, "first_purchase_recovery:key", "no_longer_due")

        sql, params = cur.queries[-1]
        self.assertIn("status = 'cancelled'", sql)
        self.assertIn("next_attempt_at = NULL", sql)
        self.assertEqual(params, ("no_longer_due", "first_purchase_recovery:key"))

    def test_message_delivery_outbox_claims_due_rows_with_skip_locked(self):
        cur = FakeCursor(fetches=[[("stripe:evt_1:payment_success_notice", 1, "stripe_payment_success", "{}", 1, None, 1)]])
        rows = claim_pending_message_deliveries(cur, limit=5)
        self.assertEqual(rows[0][0], "stripe:evt_1:payment_success_notice")
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertIn("FOR UPDATE SKIP LOCKED", sql)
        self.assertIn("status IN ('pending', 'failed')", sql)
        self.assertIn("status = 'processing'", sql)
        self.assertIn("lease_until < NOW()", sql)
        self.assertNotIn("permanently_failed", sql)
        self.assertIn("RETURNING delivery_key, telegram_id, delivery_type, payload_json, attempt_count, invite_link", sql)

    def test_permanent_message_delivery_failure_is_terminal(self):
        cur = FakeCursor()
        mark_delivery_failed(cur, "stripe:evt_1:notice", 1, "blocked", permanently_failed=True)
        sql, params = cur.queries[-1]
        self.assertIn("SET status = %s", sql)
        self.assertIn("next_attempt_at = NULL", sql)
        self.assertEqual(params[0], "permanently_failed")

    def test_stripe_delivery_worker_uses_existing_outbox_and_saved_invite_links(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def process_pending_message_deliveries"):MAIN_SOURCE.index("async def scheduled_process_message_deliveries")]
        self.assertIn("claim_pending_message_deliveries", source)
        self.assertIn("save_delivery_invite_link", source)
        self.assertIn("mark_delivery_sent", source)
        self.assertIn("mark_delivery_failed", source)
        self.assertIn("classify_delivery_error", source)
        self.assertIn("blocked_bot = TRUE", source)
        self.assertLess(source.index("try:"), source.index("payload = json.loads"))
        self.assertIn("stripe_delivery_reply_markup", source)
        self.assertIn("first_purchase_recovery_reminder_still_due", source)

    def test_first_purchase_recovery_reminder_uses_durable_outbox(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("def first_purchase_recovery_delivery_key"):
            MAIN_SOURCE.index("def enqueue_rejoin_invite_after_payment")
        ]
        self.assertIn('return f"first_purchase_recovery:{safe_delivery_hash(int(telegram_id))}"', source)
        self.assertIn("ON CONFLICT (delivery_key) DO UPDATE", source)
        self.assertIn("WHERE message_delivery_events.status = 'cancelled'", source)
        self.assertIn("first_purchase_recovery_reminder", source)
        self.assertIn('keyboard_kind="retry_payment"', source)

    def test_first_purchase_recovery_due_query_is_first_purchase_only(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("def first_purchase_recovery_eligibility_sql"):
            MAIN_SOURCE.index("def enqueue_first_purchase_recovery_reminder")
        ]
        sql = source
        self.assertIn("FROM checkout_sessions", sql)
        self.assertIn("FROM checkout_retry_events", sql)
        self.assertIn("status = ANY", sql)
        self.assertIn("first_payment_done IS NOT TRUE", sql)
        self.assertIn("payment_events", sql)
        self.assertIn("access_events", sql)
        self.assertIn("stripe_links", sql)
        self.assertNotIn("completed_cs.status = 'completed'", sql)
        self.assertNotIn("FROM checkout_sessions completed_cs", sql)
        self.assertIn("md.status IN ('pending', 'processing', 'sent')", sql)
        self.assertIn("blocked_bot IS NOT TRUE", sql)
        self.assertNotIn("payment_failed = TRUE", sql)
        self.assertNotIn("u.stripe_subscription_id IS NULL", sql)
        self.assertNotIn("checkout_completed", sql)
        self.assertNotIn("sl.current_period_end IS NOT NULL", sql)
        self.assertNotIn("sl.current_period_end >", sql)

    def test_stripe_webhook_user_notifications_are_outbox_only(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def stripe_webhook"):MAIN_SOURCE.index("@router.message(Command('test_auto_lesson')")]
        for forbidden in (
            "bot.send_message",
            "bot.send_video",
            "bot.send_photo",
            "bot.create_chat_invite_link",
            "generate_invite_link(",
        ):
            self.assertNotIn(forbidden, source)
        self.assertIn("enqueue_stripe_user_message", source)
        self.assertIn("enqueue_rejoin_invite_after_payment", source)
        self.assertIn('stripe_delivery_key(event_id, purpose)', MAIN_SOURCE)
        for purpose in (
            "payment_success",
            "trial_success",
            "renewal_success",
            "payment_recovered",
            "rejoin_invite",
            "payment_failed",
            "checkout_expired",
        ):
            self.assertIn(purpose, MAIN_SOURCE)
        rejoin_helper = MAIN_SOURCE[
            MAIN_SOURCE.index("async def send_rejoin_invite_after_payment"):
            MAIN_SOURCE.index("def is_undeliverable_user_error")
        ]
        for forbidden in (
            "bot.send_message",
            "bot.create_chat_invite_link",
            "generate_invite_link(",
        ):
            self.assertNotIn(forbidden, rejoin_helper)

    def test_stripe_webhook_admin_notifications_are_outbox_only(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def stripe_webhook"):MAIN_SOURCE.index("@router.message(Command('test_auto_lesson')")]
        self.assertNotIn("await notify_admins", source)
        self.assertIn("enqueue_admin_payment_success", source)
        self.assertIn("enqueue_admin_payment_problem", source)
        self.assertIn("enqueue_admin_payment_problem_now", source)
        self.assertIn('"stripe_admin_message"', MAIN_SOURCE)
        self.assertIn("delivery_type == \"stripe_admin_message\"", MAIN_SOURCE)

    def test_stripe_webhook_enqueues_user_notifications_before_transaction_commit(self):
        webhook_source = MAIN_SOURCE[MAIN_SOURCE.index("async def stripe_webhook"):MAIN_SOURCE.index("@router.message(Command('test_auto_lesson')")]
        notification_blocks = (
            webhook_source[webhook_source.index('if purpose == "trial_success"'):],
            webhook_source[webhook_source.index("enqueue_user_payment_success_message("):],
            webhook_source[webhook_source.index('"PAYMENT_FAILED_MARKED: telegram_id=%s'):],
            webhook_source[webhook_source.index('"expired" if event_type == \'checkout.session.expired\' else "failed"'):],
        )
        for block in notification_blocks:
            enqueue_index = min(
                index for index in (
                    block.find("enqueue_stripe_user_message"),
                    block.find("enqueue_user_payment_success_message"),
                    block.find("enqueue_failed_renewal_user_message"),
                )
                if index >= 0
            )
            self.assertLess(enqueue_index, block.index("conn.commit()"))

        rejoin_blocks = (
            webhook_source[webhook_source.index("if checkout_access_confirmed:"):],
            webhook_source[webhook_source.index("if invoice_access_confirmed:\n                        enqueue"):],
        )
        for block in rejoin_blocks:
            self.assertLess(block.index("enqueue_rejoin_invite_after_payment"), block.index("conn.commit()"))
        checkout_branch = webhook_source[
            webhook_source.index("has_subscription = bool(sub_id)"):
            webhook_source.index("elif event_type == 'invoice.payment_succeeded':")
        ]
        self.assertNotIn("get_group_member_status_for_payment", checkout_branch)
        self.assertNotIn("payment_needs_rejoin_invite", webhook_source)

    def test_message_delivery_worker_is_scheduled_with_distributed_lock(self):
        self.assertIn("async def scheduled_process_message_deliveries", MAIN_SOURCE)
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def scheduled_process_message_deliveries"):MAIN_SOURCE.index("async def on_startup")]
        self.assertIn("run_scheduled_with_lock", source)
        self.assertIn('"process_message_deliveries"', source)
        self.assertIn("five_minute_schedule_slot()", source)
        self.assertIn("async def scheduled_enqueue_first_purchase_recovery_reminders", MAIN_SOURCE)
        reminder_source = MAIN_SOURCE[
            MAIN_SOURCE.index("async def scheduled_enqueue_first_purchase_recovery_reminders"):
            MAIN_SOURCE.index("async def scheduled_check_auto_free_lessons")
        ]
        self.assertIn('"enqueue_first_purchase_recovery_reminders"', reminder_source)
        self.assertIn("hourly_schedule_slot()", reminder_source)
        cleanup_source = MAIN_SOURCE[
            MAIN_SOURCE.index("async def scheduled_cleanup_stale_postgres_fsm_storage"):
            MAIN_SOURCE.index("async def scheduled_enqueue_first_purchase_recovery_reminders")
        ]
        self.assertIn('"cleanup_stale_postgres_fsm_storage"', cleanup_source)
        self.assertIn("daily_schedule_slot()", cleanup_source)
        startup = MAIN_SOURCE[MAIN_SOURCE.index("async def on_startup"):]
        self.assertIn("scheduled_process_message_deliveries", startup)
        self.assertIn("scheduled_enqueue_first_purchase_recovery_reminders", source)
        self.assertIn("scheduled_cleanup_stale_postgres_fsm_storage", source)

    def test_aiogram3_commands_use_command_object_for_args(self):
        self.assertIn("CommandObject", MAIN_SOURCE)
        self.assertNotIn("message.get_args()", MAIN_SOURCE)
        self.assertIn('(command.args or "").split()', MAIN_SOURCE)

    def test_stale_negative_event_decisions(self):
        success = datetime(2026, 7, 23, 12, 0)
        old_failed = datetime(2026, 7, 23, 11, 59)
        new_failed = datetime(2026, 7, 23, 12, 1)
        self.assertFalse(should_apply_negative_event(old_failed, success))
        self.assertTrue(should_apply_negative_event(new_failed, success))
        self.assertTrue(live_subscription_is_paid("active", "paid"))

    def test_moscow_expiry_conversion(self):
        local_dt, utc_dt = parse_moscow_expiry("23.07.2026", "23:59")
        self.assertEqual(local_dt.tzinfo.key, "Europe/Moscow")
        self.assertEqual(utc_dt, datetime(2026, 7, 23, 20, 59))

    def test_grace_only_after_payment_failure(self):
        now = datetime(2026, 7, 23, 12, 0)
        expired = now - timedelta(minutes=5)
        grace = now + timedelta(hours=1)
        self.assertFalse(has_active_access(True, expired, payment_failed=False, grace_period_end=grace, now=now))
        self.assertTrue(has_active_access(True, expired, payment_failed=True, grace_period_end=grace, now=now))

    def test_webhook_required_env_declared(self):
        for name in (
            "BOT_TOKEN",
            "DATABASE_URL",
            "GROUP_ID",
            "ADMIN_IDS",
            "STRIPE_API_KEY",
            "STRIPE_WEBHOOK_SECRET",
            "WEBHOOK_SECRET",
            "YOUR_DOMAIN",
            "PRICE_TRIAL",
            "PRICE_1M",
            "PRICE_6M",
            "PRICE_12M",
        ):
            self.assertIn(name, MAIN_SOURCE)

    def test_db_pool_uses_timeouts_and_threaded_pool(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("class TrackedThreadedConnectionPool"):MAIN_SOURCE.index("def init_db")]
        self.assertIn("ThreadedConnectionPool", source)
        self.assertIn("connect_timeout=DB_CONNECT_TIMEOUT_SECONDS", source)
        self.assertIn("statement_timeout", source)
        self.assertIn("putconn(self._raw_conn)", source)
        self.assertIn("putconn(self._raw_conn, close=True)", source)
        self.assertIn("DB_POOL_DOUBLE_PUT_IGNORED", source)

    def test_db_pool_health_and_shutdown_are_exposed(self):
        self.assertIn("def db_pool_health", MAIN_SOURCE)
        self.assertIn("pool_available", MAIN_SOURCE)
        self.assertIn("pool_used", MAIN_SOURCE)
        self.assertIn("connection_errors", MAIN_SOURCE)
        health_source = MAIN_SOURCE[MAIN_SOURCE.index("def db_pool_health"):MAIN_SOURCE.index("def init_db")]
        self.assertNotIn('"_used"', health_source)
        self.assertNotIn('"_pool"', health_source)
        self.assertIn("close_db_pool()", MAIN_SOURCE[MAIN_SOURCE.index("async def on_shutdown"):])
        self.assertIn("app.router.add_get('/health', health)", MAIN_SOURCE)

    def test_admin_error_responses_use_safe_reference_helper(self):
        self.assertIn("def safe_admin_error_reference", MAIN_SOURCE)
        forbidden_fragments = (
            "await notify_admins(f\"❌ Непредвиденная ошибка бэкапа: {e}",
            "f\"Ошибка: {e}",
            "f\"❌ Ошибка отправки тестового урока: {e}",
            "f\"❌ Ошибка /unlinked_stripe: {e}",
            "f\"❌ Ошибка /stripe_links: {e}",
            "f\"❌ Не удалось получить Stripe subscription: {e}",
        )
        for fragment in forbidden_fragments:
            self.assertNotIn(fragment, MAIN_SOURCE)

    def test_confirmed_stripe_sensitive_logs_redact_ids_and_exception_text(self):
        forbidden_fragments = (
            "stripe_subscription_id={stripe_subscription_id}",
            "stripe_customer_id={stripe_customer_id}",
            "subscription_id={sub_id}, customer_id={customer_id}, invoice_id={invoice_id}, event={event_id}",
            '"Не удалось получить invoices Stripe для /sync_stripe_user %s: %s"',
            '"Ошибка /sync_stripe_user для %s: %s"',
            'f"Не удалось проверить Stripe перед Checkout для пользователя {user_id}: {e}"',
        )
        for fragment in forbidden_fragments:
            self.assertNotIn(fragment, MAIN_SOURCE)

    def test_backup_config_decision(self):
        self.assertEqual(backup_decision({})["telegram_enabled"], False)
        self.assertFalse(backup_decision({"BACKUP_TELEGRAM_ENABLED": "true"})["allowed"])
        self.assertFalse(backup_decision({
            "BACKUP_TELEGRAM_ENABLED": "true", "BACKUP_ENCRYPTION_KEY": "invalid\x00key",
        })["allowed"])
        self.assertTrue(
            backup_decision({"BACKUP_TELEGRAM_ENABLED": "true", "BACKUP_ENCRYPTION_KEY": "secret"})["allowed"]
        )

    def test_backup_pipeline_has_no_plaintext_file_or_shell_boundary(self):
        source = (ROOT / "db_backup_stream.py").read_text(encoding="utf-8")
        self.assertIn("os.pipe()", source)
        self.assertIn("suffix=\".sql.enc\"", source)
        self.assertIn("os.chmod(output_path, 0o600)", source)
        self.assertNotIn('"-in"', source)
        self.assertNotIn("shell=True", source)
        self.assertNotIn(".sql\"", source)

    def test_no_direct_blocking_stripe_calls_in_async_functions(self):
        tree = ast.parse(MAIN_SOURCE)
        parents = {}
        for node in ast.walk(tree):
            for child in ast.iter_child_nodes(node):
                parents[child] = node

        def attr_chain(node):
            parts = []
            while isinstance(node, ast.Attribute):
                parts.append(node.attr)
                node = node.value
            if isinstance(node, ast.Name):
                parts.append(node.id)
            return list(reversed(parts))

        offenders = []
        for fn in [node for node in ast.walk(tree) if isinstance(node, ast.AsyncFunctionDef)]:
            for call in ast.walk(fn):
                if not isinstance(call, ast.Call):
                    continue
                chain = attr_chain(call.func)
                if not chain or chain[0] != "stripe":
                    continue
                if chain == ["stripe", "Webhook", "construct_event"]:
                    continue
                parent = parents.get(call)
                grandparent = parents.get(parent)
                wrapped = (
                    isinstance(grandparent, ast.Call)
                    and attr_chain(grandparent.func) == ["asyncio", "to_thread"]
                )
                if not wrapped:
                    offenders.append((fn.name, ".".join(chain), call.lineno))
        self.assertEqual(offenders, [])

    def test_dependencies_are_pinned_and_ci_exists(self):
        requirements = (ROOT / "requirements.txt").read_text().splitlines()
        for package in ("aiogram", "aiohttp", "stripe", "psycopg2-binary", "apscheduler"):
            self.assertTrue(any(line.startswith(package + "==") for line in requirements))
        self.assertTrue((ROOT / ".github/workflows/tests.yml").exists())

    def test_on_startup_does_not_delete_existing_webhook(self):
        startup = self.on_startup_node()
        self.assertNotIn("delete_webhook", ast.get_source_segment(MAIN_SOURCE, startup))
        self.assertIn("set_webhook", ast.get_source_segment(MAIN_SOURCE, startup))
        self.assertIn("get_webhook_info", ast.get_source_segment(MAIN_SOURCE, startup))

    def test_on_startup_verifies_webhook_url_after_set(self):
        startup_source = ast.get_source_segment(MAIN_SOURCE, self.on_startup_node())
        self.assertIn("actual_url != webhook_url", startup_source)
        self.assertIn("raise ValueError", startup_source)
        self.assertLess(startup_source.index("set_webhook"), startup_source.index("get_webhook_info"))
        self.assertLess(startup_source.index("get_webhook_info"), startup_source.index("actual_url != webhook_url"))

    def test_on_startup_logs_safe_webhook_path_only(self):
        startup_source = ast.get_source_segment(MAIN_SOURCE, self.on_startup_node())
        self.assertIn("safe_webhook_path", startup_source)
        self.assertIn("path=%s", startup_source)
        self.assertNotIn("safe_webhook_url", startup_source)
        self.assertNotIn("url=%s", startup_source)

    def test_pg_dump_command_keeps_database_url_out_of_argv(self):
        database_url = "postgres://bot_user:very-secret@db.example.com:6543/club_db"
        argv, env = build_pg_dump_command(database_url, {"PATH": "/usr/bin"})
        argv_text = " ".join(argv)
        self.assertEqual(
            argv,
            [
                "pg_dump",
                "--host", "db.example.com",
                "--port", "6543",
                "--username", "bot_user",
                "--dbname", "club_db",
                "--no-owner",
                "--no-privileges",
            ],
        )
        self.assertNotIn("very-secret", argv_text)
        self.assertNotIn(database_url, argv_text)
        self.assertNotIn("postgres://", argv_text)
        self.assertEqual(env["PGPASSWORD"], "very-secret")
        self.assertEqual(env["PGSSLMODE"], "require")
        self.assertEqual(env["PATH"], "/usr/bin")

    def test_pg_dump_command_decodes_percent_encoded_credentials(self):
        database_url = "postgresql://bot%40user:p%40ss%2Fword@db.example.com/safe%20db"
        argv, env = build_pg_dump_command(database_url)
        self.assertIn("bot@user", argv)
        self.assertIn("safe db", argv)
        self.assertEqual(env["PGPASSWORD"], "p@ss/word")
        self.assertNotIn("p%40ss%2Fword", " ".join(argv))

    def test_pg_dump_command_defaults_port_to_5432(self):
        argv, env = build_pg_dump_command("postgres://bot:secret@db.example.com/club")
        self.assertIn("5432", argv)
        self.assertEqual(env["PGSSLMODE"], "require")

    def test_pg_dump_command_rejects_invalid_url_safely(self):
        bad_url = "postgres://user:secret@/club"
        with self.assertRaisesRegex(ValueError, "Invalid PostgreSQL DATABASE_URL") as ctx:
            build_pg_dump_command(bad_url)
        self.assertNotIn("secret", str(ctx.exception))
        self.assertNotIn(bad_url, str(ctx.exception))

    def test_process_payment_trial_redeemed_loaded_before_cursor_close(self):
        start = MAIN_SOURCE.index("async def process_payment")
        end = MAIN_SOURCE.index('@router.callback_query(F.data == "retry_payment"', start)
        source = MAIN_SOURCE[start:end]
        self.assertIn("EXISTS (\n                SELECT 1\n                FROM trial_redemptions", source)
        first_close = source.index("cur.close()")
        trial_branch = source.index('if sub_type == "sub_trial"')
        self.assertLess(first_close, trial_branch)
        self.assertNotIn("cur.execute(\n            \"SELECT 1 FROM trial_redemptions", source[trial_branch:])

    def test_existing_subscription_guard_sql_has_matching_params_and_no_success_timestamps(self):
        marker = "GREATEST(COALESCE(expiry_date, %s), %s)"
        marker_index = MAIN_SOURCE.index(marker)
        source = MAIN_SOURCE[MAIN_SOURCE.rfind('cur.execute("""', 0, marker_index):MAIN_SOURCE.index("))", marker_index)]
        sql = source[source.index('cur.execute("""') + len('cur.execute("""'):source.index('""", (')]
        params = source[source.index('""", (') + len('""", ('):]
        self.assertEqual(sql.count("%s"), len([part for part in params.split(",") if part.strip()]))
        self.assertIn("GREATEST(COALESCE(expiry_date, %s), %s)", sql)
        self.assertNotIn("last_payment_succeeded_at", sql)
        self.assertNotIn("last_successful_invoice_created_at", sql)

    def test_admin_action_confirm_claims_once_and_completes(self):
        cur = AdminActionCursor()
        claim = claim_admin_action(cur, "act_1", 10)
        self.assertEqual(claim["status"], "claimed")
        self.assertEqual(cur.status, "processing")
        duplicate = claim_admin_action(cur, "act_1", 10)
        self.assertEqual(duplicate["status"], "processing")
        complete_admin_action(cur, "act_1")
        self.assertEqual(cur.status, "completed")

    def test_admin_action_wrong_admin_cannot_claim(self):
        cur = AdminActionCursor(owner_id=10)
        claim = claim_admin_action(cur, "act_1", 20)
        self.assertEqual(claim["status"], "pending")
        self.assertEqual(cur.status, "pending")

    def test_admin_action_cancel_pending_only(self):
        cur = AdminActionCursor()
        self.assertTrue(cancel_admin_action(cur, "act_1", 10))
        self.assertEqual(cur.status, "cancelled")
        self.assertFalse(cancel_admin_action(cur, "act_1", 10))

    def test_admin_action_fail_marks_processing_failed(self):
        cur = AdminActionCursor()
        claim_admin_action(cur, "act_1", 10)
        fail_admin_action(cur, "act_1")
        self.assertEqual(cur.status, "failed")

    def test_admin_confirmation_keyboard_and_broadcast_preview(self):
        keyboard = admin_action_confirmation_keyboard("abc")
        self.assertEqual(keyboard["confirm"], "admin_action:confirm:abc")
        self.assertEqual(keyboard["cancel"], "admin_action:cancel:abc")
        preview = broadcast_preview(7, "x" * 350)
        self.assertEqual(preview["recipient_count"], 7)
        self.assertEqual(preview["length"], 350)
        self.assertLessEqual(len(preview["preview"]), 303)

    def test_auto_free_lesson_uses_delivery_claim_helper(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def send_auto_free_lesson"):MAIN_SOURCE.index("async def check_auto_free_lessons")]
        self.assertIn("process_claimed_delivery", source)
        self.assertIn('f"free_lesson:{int(user_id)}"', source)
        self.assertNotIn("cur.execute(\"\"\"\n        UPDATE users\n        SET video_sent", source)

    def test_check_auto_free_lessons_has_no_single_commit_for_all_users(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def check_auto_free_lessons"):MAIN_SOURCE.index("async def send_free_lesson_followup(user_id")]
        self.assertIn("for (user_id,) in users:", source)
        self.assertNotIn("\n        conn.commit()\n\n        logging.info", source)

    def test_delivery_claim_sent_does_not_repeat(self):
        cur = DeliveryCursor(claim_fetch=None, status_fetch=("sent",))
        self.assertEqual(claim_message_delivery(cur, "free_lesson:1", 1, "free_lesson"), ("already_sent", None))

    def test_delivery_claim_fresh_processing_does_not_repeat(self):
        cur = DeliveryCursor(claim_fetch=None, status_fetch=("processing",))
        self.assertEqual(claim_message_delivery(cur, "free_lesson:1", 1, "free_lesson"), ("already_processing", None))

    def test_delivery_claim_failed_rows_respect_next_attempt_at_backoff(self):
        cur = DeliveryCursor(claim_fetch=None, status_fetch=("failed",))
        self.assertEqual(claim_message_delivery(cur, "free_lesson:1", 1, "free_lesson"), ("failed", None))
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertIn("message_delivery_events.status = 'failed'", sql)
        self.assertIn("COALESCE(message_delivery_events.next_attempt_at, %s) <= %s", sql)
        self.assertIn("attempt_count = message_delivery_events.attempt_count + 1", sql)

    def test_future_failed_delivery_does_not_increment_attempt_count_without_claim(self):
        cur = DeliveryCursor(claim_fetch=None, status_fetch=("failed",))
        result = claim_message_delivery(cur, "free_lesson:future", 1, "free_lesson")

        self.assertEqual(result, ("failed", None))
        self.assertEqual(len(cur.queries), 2)
        update_sql = cur.queries[0][0]
        self.assertIn("attempt_count = message_delivery_events.attempt_count + 1", update_sql)
        self.assertIn("COALESCE(message_delivery_events.next_attempt_at, %s) <= %s", update_sql)
        self.assertIn("SELECT status FROM message_delivery_events", cur.queries[1][0])

    def test_delivery_claim_due_failed_and_expired_processing_are_claimed(self):
        pending = DeliveryCursor(claim_fetch=(2,))
        self.assertEqual(claim_message_delivery(pending, "free_lesson:manual:1:1:10", 1, "free_lesson"), ("claimed", 2))
        self.assertIn("message_delivery_events.status = 'pending'", pending.queries[0][0])

        due_failed = DeliveryCursor(claim_fetch=(3,))
        self.assertEqual(claim_message_delivery(due_failed, "free_lesson:1", 1, "free_lesson"), ("claimed", 3))

        expired_processing = DeliveryCursor(claim_fetch=(4,))
        self.assertEqual(claim_message_delivery(expired_processing, "free_lesson:2", 2, "free_lesson"), ("claimed", 4))
        sql = "\n".join(query for query, _ in expired_processing.queries)
        self.assertIn("message_delivery_events.status = 'processing'", sql)
        self.assertIn("message_delivery_events.lease_until < %s", sql)

    def test_delivery_claim_sent_and_permanently_failed_do_not_auto_claim(self):
        sent = DeliveryCursor(claim_fetch=None, status_fetch=("sent",))
        self.assertEqual(claim_message_delivery(sent, "free_lesson:1", 1, "free_lesson"), ("already_sent", None))

        permanent = DeliveryCursor(claim_fetch=None, status_fetch=("permanently_failed",))
        self.assertEqual(claim_message_delivery(permanent, "free_lesson:2", 2, "free_lesson"), ("permanently_failed", None))

    def test_confirmed_manual_retry_sets_now_for_worker_backoff(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def execute_confirmed_retry_delivery"):MAIN_SOURCE.index("async def execute_confirmed_admin_action")]
        self.assertIn("SET status = 'failed'", source)
        self.assertIn("next_attempt_at = NOW()", source)
        self.assertIn("status IN ('failed', 'permanently_failed')", source)

    def test_process_claimed_delivery_commits_claim_before_send(self):
        cursors = [DeliveryCursor(claim_fetch=(1,)), FakeCursor(fetches=[("free_lesson:1",)])]
        claim_conn = FakeConn(cursors[0])
        conns = [claim_conn, FakeConn(cursors[1])]
        sends = []

        async def send_func():
            sends.append(claim_conn.commits)

        def get_conn():
            return conns.pop(0)

        result = asyncio.run(process_claimed_delivery(get_conn, "free_lesson:1", 1, "free_lesson", send_func))
        self.assertEqual(result, "sent")
        self.assertEqual(sends, [1])

    def test_subscription_update_stale_rules(self):
        newer = datetime(2026, 7, 24, 12, 0)
        older = datetime(2026, 7, 24, 11, 0)
        self.assertFalse(should_apply_subscription_state_update(older, newer))
        self.assertTrue(should_apply_subscription_state_update(newer, older))
        self.assertTrue(should_live_check_stale_negative_subscription_update(older, newer))

    def test_subscription_updated_sql_tracks_last_state_and_live_check(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("elif event_type == 'customer.subscription.updated'"):MAIN_SOURCE.index("# ---------- 5. СЕССИЯ ОПЛАТЫ")]
        self.assertIn("last_subscription_state_event_created_at", source)
        self.assertIn("last_successful_invoice_created_at", source)
        self.assertIn("SUBSCRIPTION_UPDATED_NEGATIVE_STALE_IGNORED", source)
        self.assertIn("stripe.Subscription.retrieve", source)
        self.assertIn("live_subscription_is_paid", source)

    def test_subscription_updated_active_sql_params_match_placeholders(self):
        marker = "last_subscription_state_event_created_at = GREATEST("
        subscription_updated_index = MAIN_SOURCE.index("elif event_type == 'customer.subscription.updated'")
        active_status_index = MAIN_SOURCE.index("elif status in (\"active\", \"trialing\")", subscription_updated_index)
        marker_index = MAIN_SOURCE.index(marker, active_status_index)
        source = MAIN_SOURCE[MAIN_SOURCE.rfind('cur.execute("""', 0, marker_index):MAIN_SOURCE.index("))", marker_index)]
        sql = source[source.index('cur.execute("""') + len('cur.execute("""'):source.index('""", (')]
        self.assertEqual(sql.count("%s"), 9)
        compact_source = "\n".join(line.strip() for line in source.splitlines())
        self.assertIn(
            "customer_id,\n"
            "event_created_at,\n"
            "event_created_at,\n"
            "sub_id,",
            compact_source,
        )

    def test_group_admin_live_status_prevents_removal(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def ban_user_logic"):MAIN_SOURCE.index("# 1. Пытаемся удалить пользователя из группы")]
        self.assertIn("bot.get_chat_member", source)
        self.assertIn('telegram_status in ("administrator", "creator")', source)
        self.assertIn("telegram_status_error", source)

    def test_subscription_removal_has_durable_lease_table(self):
        migration = MIGRATION_BASELINE_REQUIREMENTS["0002_checkout_and_hardening_tables"]
        self.assertIn("subscription_removal_events", migration["tables"])
        columns = migration["columns"]["subscription_removal_events"]
        self.assertIn("telegram_removed_at", columns)
        self.assertIn("db_finalized_at", columns)
        source = MAIN_SOURCE[MAIN_SOURCE.index("def claim_subscription_removal"):MAIN_SOURCE.index("def mark_subscription_removal_status")]
        self.assertIn("FOR UPDATE", source)
        self.assertIn("current_lease_until < now", source)
        self.assertIn('current_status in ("pending", "stripe_canceled", "telegram_failed")', source)
        self.assertIn('"telegram_removed"', source)
        self.assertIn("claimed_after_telegram_removed", source)
        self.assertIn("last_payment_succeeded_at > %s", source)
        self.assertIn("already_processing", source)

    def test_subscription_removal_closes_db_before_stripe_and_telegram(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def ban_user_logic"):MAIN_SOURCE.index("async def check_subscriptions_and_reminders")]
        self.assertLess(source.index("claim_conn.close()"), source.index("fetch_subscription_removal_user"))
        self.assertLess(source.index("fetch_subscription_removal_user"), source.index("refresh_active_stripe_subscription"))
        self.assertLess(source.index("fetch_subscription_removal_user"), source.index("bot.get_chat_member"))
        self.assertLess(source.index('mark_owned("telegram_removed")'), source.rindex("finalize_subscription_removal_in_db"))

    def test_subscription_removal_kick_failure_does_not_close_access(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def ban_user_logic"):MAIN_SOURCE.index("async def check_subscriptions_and_reminders")]
        failure_pos = source.index('mark_owned("telegram_failed", e)')
        return_pos = source.index("if status == \"kick_failed\":")
        finalize_pos = source.rindex("finalize_subscription_removal_in_db")
        self.assertLess(failure_pos, return_pos)
        self.assertLess(return_pos, finalize_pos)

    def test_subscription_removal_uses_real_aiogram_api_and_failed_removal_is_not_counted(self):
        removal = MAIN_SOURCE[MAIN_SOURCE.index("async def ban_user_logic"):MAIN_SOURCE.index("async def check_subscriptions_and_reminders")]
        scheduler = MAIN_SOURCE[MAIN_SOURCE.index("async def check_subscriptions_and_reminders"):MAIN_SOURCE.index("async def check_free_lesson_followups")]
        self.assertNotIn("bot.kick_chat_member", removal)
        self.assertIn("bot.ban_chat_member", removal)
        self.assertIn("only_if_banned=True", removal)
        self.assertIn('elif ban_status in ("removed", "db_finalized"):', scheduler)
        self.assertIn('elif ban_status == "stripe_cancel_failed":', scheduler)
        self.assertIn('elif ban_status in ("kick_failed", "unban_failed"):', scheduler)
        self.assertIn("stripe_cancellation_errors += 1", scheduler)
        self.assertNotIn('ban_status in ("removed", "kick_failed")', scheduler)

    def test_all_production_telegram_bans_are_confined_to_fenced_removal_paths(self):
        tree = ast.parse(MAIN_SOURCE)
        parents = {}
        for parent in ast.walk(tree):
            for child in ast.iter_child_nodes(parent):
                parents[child] = parent

        ban_owners = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if not (
                isinstance(func, ast.Attribute)
                and func.attr == "ban_chat_member"
                and isinstance(func.value, ast.Name)
                and func.value.id == "bot"
            ):
                continue
            owner = parents.get(node)
            while owner is not None and not isinstance(
                owner, (ast.FunctionDef, ast.AsyncFunctionDef)
            ):
                owner = parents.get(owner)
            ban_owners.append(owner.name if owner else None)

        self.assertEqual(
            set(ban_owners),
            {
                "ban_user_logic",
                "terminate_failed_subscription",
                "delete_join_leave_service_messages",
            },
        )

    def test_failed_renewal_cancellation_precedes_telegram_and_local_finalization(self):
        removal = MAIN_SOURCE[
            MAIN_SOURCE.index("async def ban_user_logic"):
            MAIN_SOURCE.index("async def check_subscriptions_and_reminders")
        ]
        cancel_pos = removal.index("cancel_failed_renewal_subscription_after_grace")
        ban_pos = removal.index("bot.ban_chat_member")
        finalize_pos = removal.rindex("finalize_subscription_removal_in_db")
        self.assertLess(cancel_pos, ban_pos)
        self.assertLess(ban_pos, finalize_pos)
        cancel_failure = removal[
            removal.index('if cancellation_status not in ("canceled", "already_canceled")'):
            removal.index("if not subscription_refund_group_removal_still_due")
        ]
        self.assertIn('return "stripe_cancel_failed"', cancel_failure)
        self.assertNotIn("bot.ban_chat_member", cancel_failure)
        self.assertNotIn("finalize_subscription_removal_in_db", cancel_failure)

    def test_final_pre_ban_fence_checks_grace_identity_and_positive_stripe_evidence(self):
        fence = MAIN_SOURCE[
            MAIN_SOURCE.index("def subscription_removal_claim_is_current"):
            MAIN_SOURCE.index("def fail_telegram_unban_compensation")
        ]
        self.assertIn("payment_failed_at + (%s * INTERVAL '1 hour') > NOW()", fence)
        self.assertIn("grace_period_end > NOW()", fence)
        self.assertIn("user_row.stripe_subscription_id = removal.stripe_subscription_id", fence)
        self.assertIn("removal.stripe_canceled_at IS NULL", fence)
        removal = MAIN_SOURCE[
            MAIN_SOURCE.index("async def ban_user_logic"):
            MAIN_SOURCE.index("async def check_subscriptions_and_reminders")
        ]
        final_fence = removal.rindex("subscription_removal_claim_is_current")
        ban_call = removal.index("await bot.ban_chat_member", final_fence)
        between = removal[final_fence:ban_call]
        self.assertNotIn("await ", between)
        self.assertIn("USER_REMOVE_FINAL_DECISION", between)
        termination = MAIN_SOURCE[
            MAIN_SOURCE.index("async def terminate_failed_subscription"):
            MAIN_SOURCE.index("async def cancel_failed_renewal_subscription_after_grace")
        ]
        termination_fence = termination.index("failed_termination_pre_ban_fence")
        termination_ban = termination.index("await bot.ban_chat_member", termination_fence)
        self.assertNotIn("await ", termination[termination_fence:termination_ban])
        self.assertIn(
            "FAILED_SUBSCRIPTION_FINAL_TELEGRAM_DECISION",
            termination[termination_fence:termination_ban],
        )

    def test_subscription_check_releases_batch_cursor_before_side_effects(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def check_subscriptions_and_reminders"):MAIN_SOURCE.index("async def check_free_lesson_followups")]
        self.assertLess(source.index("conn.close()"), source.index("for (telegram_id, expiry"))
        self.assertIn("set_subscription_reminder_sent", source)
        self.assertIn("ban_status = await ban_user_logic(telegram_id)", source)
        self.assertNotIn("ban_user_logic(telegram_id, cur)", source)

    def test_duplicate_subscriptions_uses_live_stripe_list(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def duplicate_subscriptions_command"):MAIN_SOURCE.index("@router.message(Command('revoke_invite_links')")]
        self.assertIn("stripe.Subscription.list", source)
        self.assertIn("asyncio.to_thread", source)
        self.assertIn("asyncio.Semaphore(5)", source)
        self.assertIn("active_or_resumable_subscriptions", source)

    def test_bot_invite_links_migration_and_revoke_command(self):
        migration = MIGRATION_BASELINE_REQUIREMENTS["0002_checkout_and_hardening_tables"]
        self.assertIn("bot_invite_links", migration["tables"])
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def revoke_invite_links_command"):MAIN_SOURCE.index("@router.message(Command('resolve_checkout')")]
        self.assertIn("load_active_bot_invite_links", source)
        self.assertIn("make_action_request", source)
        executor = MAIN_SOURCE[MAIN_SOURCE.index("async def execute_confirmed_revoke_invite_links"):MAIN_SOURCE.index('@router.callback_query(F.data.startswith("admin_action:confirm:")')]
        self.assertIn("revoke_chat_invite_link", executor)
        self.assertIn("mark_bot_invite_link_revoked", executor)
        self.assertNotIn("create_chat_invite_link", source)

    def test_bot_invite_link_helpers_use_saved_active_links_only(self):
        cur = FakeCursor(fetches=[[("https://t.me/+one",), ("https://t.me/+two",)]])
        self.assertEqual(load_active_bot_invite_links(cur), ["https://t.me/+one", "https://t.me/+two"])
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertIn("bot_invite_links", sql)
        self.assertIn("status = 'active'", sql)
        save_bot_invite_link(cur, "https://t.me/+one", "test", 1)
        mark_bot_invite_link_revoked(cur, "https://t.me/+one")
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertIn("ON CONFLICT", sql)
        self.assertIn("revoked_at = NOW()", sql)

    def test_subscription_checkout_stripe_check_failure_is_fail_closed(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def process_payment"):MAIN_SOURCE.index('@router.callback_query(F.data == "retry_payment"')]
        self.assertIn("CHECKOUT_CUSTOMER_SUBSCRIPTIONS_CHECK_FAILED", source)
        self.assertIn("Новый subscription Checkout НЕ создан", source)
        self.assertIn("await state.clear()", source)
        failure_index = source.index("CHECKOUT_CUSTOMER_SUBSCRIPTIONS_CHECK_FAILED")
        create_index = source.index("stripe.checkout.Session.create")
        self.assertLess(failure_index, create_index)

    def test_trial_checkout_not_blocked_by_subscription_fail_closed_guard(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def process_payment"):MAIN_SOURCE.index('@router.callback_query(F.data == "retry_payment"')]
        self.assertIn("mode = 'payment' if sub_type == \"sub_trial\" else 'subscription'", source)
        self.assertIn("if mode == 'subscription' and stripe_customer_id", source)
        self.assertIn("if mode == 'subscription' and stripe_subscription_id", source)

    def test_creation_unknown_is_active_checkout_status(self):
        cur = FakeCursor(fetches=[None, (1, None, None, "creation_unknown", None, "idem_1", datetime.utcnow())])
        result = active_result = __import__("checkout_safety").claim_checkout_session_record(cur, 1, "sub_1", "subscription")
        self.assertEqual(result["action"], "retry_create")
        self.assertEqual(active_result["record"]["idempotency_key"], "idem_1")
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertIn("'creation_unknown'", sql)

    def test_checkout_network_error_marks_creation_unknown_not_failed(self):
        cur = FakeCursor()
        __import__("checkout_safety").mark_checkout_failed(cur, 1, TimeoutError("timeout"), status="creation_unknown")
        sql, params = cur.queries[-1]
        self.assertIn("SET status = %s", sql)
        self.assertEqual(params[0], "creation_unknown")

    def test_checkout_invalid_request_can_mark_failed(self):
        cur = FakeCursor()
        __import__("checkout_safety").mark_checkout_failed(cur, 1, ValueError("bad"), status="failed")
        self.assertEqual(cur.queries[-1][1][0], "failed")

    def test_checkout_unique_index_includes_creation_unknown(self):
        self.assertIn('CHECKOUT_OPEN_STATUSES = ("creating", "creation_unknown", "open", "payment_pending")', CHECKOUT_SAFETY_SOURCE)
        self.assertIn("status IN ('creating', 'creation_unknown', 'open', 'payment_pending')", CHECKOUT_SAFETY_SOURCE)

    def test_checkout_retry_events_persist_attempts_for_restart_and_replicas(self):
        migration = MIGRATION_BASELINE_REQUIREMENTS["0002_checkout_and_hardening_tables"]
        self.assertIn("checkout_retry_events", migration["tables"])
        source = MAIN_SOURCE[MAIN_SOURCE.index("def register_checkout_attempt"):MAIN_SOURCE.index("async def notify_admins_about_checkout_retry")]
        self.assertIn("INSERT INTO checkout_retry_events", source)
        self.assertIn("SELECT COUNT(*)", source)
        self.assertIn("FROM checkout_retry_events", source)
        self.assertNotIn("len(retry_state", source)

    def test_checkout_retry_admin_cooldown_is_db_persisted(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def notify_admins_about_checkout_retry"):MAIN_SOURCE.index("def reset_checkout_retry_state_after_success")]
        self.assertIn("FOR UPDATE", source)
        self.assertIn("UPDATE checkout_retry_events", source)
        self.assertIn("last_admin_alert_at < %s", source)
        self.assertIn("RETURNING username, first_name, last_name", source)
        self.assertNotIn('retry_state["last_admin_alert_at"]', source)

    def test_checkout_success_resolves_retry_rows_without_deleting_fresh_audit(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("def reset_checkout_retry_state_after_success"):MAIN_SOURCE.index("async def send_checkout_open_instruction")]
        self.assertIn("resolved_at = COALESCE(resolved_at, NOW())", source)
        self.assertIn("resolved_source = COALESCE(resolved_source, %s)", source)
        self.assertIn("resolved_at < NOW() - INTERVAL '30 days'", source)
        self.assertNotIn("DELETE FROM checkout_retry_events\n            WHERE telegram_id = %s", source)

    def test_checkout_cleanup_preserves_active_creating_and_unknown_rows(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("def reset_checkout_retry_state_after_success"):MAIN_SOURCE.index("async def send_checkout_open_instruction")]
        self.assertIn("DELETE FROM checkout_sessions", source)
        self.assertIn("status IN ('completed', 'expired', 'failed')", source)
        self.assertNotIn("'creating'", source)
        self.assertNotIn("'creation_unknown'", source)
        self.assertNotIn("'open'", source)

    def test_checkout_retry_memory_is_optional_cache_only(self):
        register_source = MAIN_SOURCE[MAIN_SOURCE.index("def register_checkout_attempt"):MAIN_SOURCE.index("async def notify_admins_about_checkout_retry")]
        notify_source = MAIN_SOURCE[MAIN_SOURCE.index("async def notify_admins_about_checkout_retry"):MAIN_SOURCE.index("def reset_checkout_retry_state_after_success")]
        self.assertLess(register_source.index("INSERT INTO checkout_retry_events"), register_source.index("checkout_retry_state[user_id]"))
        self.assertIn("row[0] or checkout_retry_state.get", notify_source)
        self.assertIn("if not row:\n        return", notify_source)

    def test_revoke_invite_links_command_is_confirm_only(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def revoke_invite_links_command"):MAIN_SOURCE.index("@router.message(Command('resolve_checkout')")]
        self.assertIn("make_action_request", source)
        self.assertIn("admin_action_confirmation_keyboard", source)
        self.assertIn("До подтверждения ссылки не отзываются", source)
        self.assertNotIn("revoke_chat_invite_link", source)

    def test_execute_confirmed_admin_action_supports_required_types(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def execute_confirmed_admin_action"):MAIN_SOURCE.index("async def execute_confirmed_broadcast")]
        for action_type in ("broadcast", "give_access", "set_expiry", "link_stripe_user", "revoke_invite_links"):
            self.assertIn(f'action_type == "{action_type}"', source)

    def test_link_stripe_confirm_rechecks_conflicts(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def perform_link_stripe_user"):MAIN_SOURCE.index("async def execute_confirmed_give_access")]
        self.assertIn("assert_stripe_identity_available", source)
        self.assertIn("StripeIdentityConflictError", source)
        self.assertIn('"reason": "stripe_identity_conflict"', source)
        helper_source = MAIN_SOURCE[
            MAIN_SOURCE.index("def assert_stripe_identity_available"):
            MAIN_SOURCE.index("def insert_stripe_identity_conflict")
        ]
        self.assertIn("FROM users", helper_source)
        self.assertIn("FROM stripe_links", helper_source)

    def test_group_join_handler_checks_live_telegram_status_before_removal(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def delete_join_leave_service_messages"):MAIN_SOURCE.index("GROUP_SERVICE_MESSAGE")]
        self.assertIn("refresh_active_stripe_subscription", source)
        self.assertIn("bot.get_chat_member", source)
        self.assertIn('telegram_status in ("administrator", "creator")', source)
        self.assertIn("GROUP_JOIN_TELEGRAM_STATUS_ERROR", source)
        self.assertLess(source.index("bot.get_chat_member"), source.index("bot.ban_chat_member"))
        fence_pos = source.index("unauthorized_group_join_removal_is_still_safe")
        ban_pos = source.index("await bot.ban_chat_member", fence_pos)
        self.assertNotIn("await ", source[fence_pos:ban_pos])
        self.assertIn("until_date=join_ban_until", source[ban_pos:])

    def test_followup_uses_per_user_delivery_claim(self):
        start = MAIN_SOURCE.index("async def send_free_lesson_followup")
        source = MAIN_SOURCE[start:MAIN_SOURCE.index("@router.message(F.content_type.in_([", start)]
        self.assertIn("process_claimed_delivery", source)
        self.assertIn("free_lesson_followup", source)
        self.assertIn("feedback_sent = TRUE", source)

    def test_check_followups_closes_db_before_user_sends(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def check_free_lesson_followups"):MAIN_SOURCE.index("# --- БЭКАП БАЗЫ ДАННЫХ ---")]
        self.assertLess(source.index("cur.close()"), source.index("send_free_lesson_followup"))
        self.assertNotIn("conn.commit()\n\n        logging.info", source)

    def test_duplicate_subscriptions_closes_db_before_stripe_gather(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def duplicate_subscriptions_command"):MAIN_SOURCE.index("@router.message(Command('revoke_invite_links')")]
        self.assertLess(source.index("cur.close()"), source.index("await asyncio.gather"))
        self.assertLess(source.index("await asyncio.gather"), source.rindex("conn = get_db_conn()"))

    def test_grace_block_is_reachable_for_reminder(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("for reminder_row in reminder_users"):MAIN_SOURCE.index("# ----- Напоминание за 48 часов -----")]
        self.assertIn("grace_total += 1", source)
        self.assertIn("if not reminder_sent:", source)
        self.assertNotIn("пропущен из-за активного grace_period_end={fmt_report_dt(grace_end)}\"\n                )\n                continue", source)

    def test_give_access_handler_is_confirm_only(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def give_access_command"):MAIN_SOURCE.index("@router.message(Command('set_expiry')")]
        self.assertIn("make_action_request", source)
        self.assertIn("send_admin_action_confirmation", source)
        self.assertNotIn("INSERT INTO users", source)
        self.assertNotIn("UPDATE users", source)
        self.assertNotIn("generate_invite_link", source)
        self.assertNotIn("bot.send_message", source)

    def test_set_expiry_handler_is_confirm_only(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def set_expiry_command"):MAIN_SOURCE.index("@router.message(Command('sync_stripe_user')")]
        self.assertIn("make_action_request", source)
        self.assertIn("send_admin_action_confirmation", source)
        self.assertNotIn("INSERT INTO users", source)
        self.assertNotIn("UPDATE users", source)
        self.assertNotIn("generate_invite_link", source)

    def test_link_stripe_user_handler_is_confirm_only(self):
        link_start = MAIN_SOURCE.index("async def link_stripe_user_command")
        next_handler = MAIN_SOURCE.find("\n@router.message", link_start + 1)
        source = MAIN_SOURCE[link_start:next_handler]
        self.assertIn("make_action_request", source)
        self.assertIn("send_admin_action_confirmation", source)
        self.assertNotIn("backfill_payment_events_for_manual_link", source)
        self.assertNotIn("upsert_stripe_link", source)
        self.assertNotIn("UPDATE users", source)
        self.assertNotIn("UPDATE unlinked_stripe_events", source)

    def test_execute_confirmed_actions_call_perform_functions(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def execute_confirmed_admin_action"):MAIN_SOURCE.index("async def execute_confirmed_broadcast")]
        self.assertIn("execute_confirmed_give_access", MAIN_SOURCE)
        self.assertIn("return await perform_give_access(payload)", MAIN_SOURCE)
        self.assertIn("return await perform_set_expiry(payload)", MAIN_SOURCE)
        self.assertIn("return await perform_link_stripe_user(payload)", MAIN_SOURCE)
        self.assertIn('action_type == "give_access"', source)
        self.assertIn('action_type == "set_expiry"', source)
        self.assertIn('action_type == "link_stripe_user"', source)

    def test_admin_confirm_callback_closes_claim_connection_before_action(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def admin_action_confirm_callback"):MAIN_SOURCE.index('@router.callback_query(F.data.startswith("admin_action:cancel:")')]
        self.assertLess(source.index("conn.close()"), source.index("execute_confirmed_admin_action"))
        self.assertIn("complete_conn = get_db_conn()", source)
        self.assertIn("fail_conn = get_db_conn()", source)

    def test_perform_give_access_preserves_manual_semantics(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def perform_give_access"):MAIN_SOURCE.index("async def perform_set_expiry")]
        self.assertIn("new_expiry = canonical_manual_access_expiry(old_expiry, days)", source)
        self.assertIn("manual_give_access", source)
        self.assertIn("payment_failed = FALSE", source)
        self.assertNotIn("trial_used", source)
        self.assertNotIn("last_payment_succeeded_at", source)

    def test_perform_set_expiry_upserts_missing_user(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def perform_set_expiry"):MAIN_SOURCE.index("async def perform_link_stripe_user")]
        self.assertIn("INSERT INTO users", source)
        self.assertIn("ON CONFLICT (telegram_id) DO UPDATE", source)
        self.assertIn("manual_set_expiry", source)
        self.assertIn("manual_sync_at = NOW()", source)
        self.assertNotIn("last_payment_succeeded_at", source)

    def test_perform_link_stripe_rechecks_stripe_and_conflicts(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def perform_link_stripe_user"):MAIN_SOURCE.index("async def execute_confirmed_give_access")]
        self.assertIn("stripe.Subscription.retrieve", source)
        self.assertIn("Stripe subscription customer mismatch", source)
        self.assertIn("assert_stripe_identity_available", source)
        self.assertIn("StripeIdentityConflictError", source)
        self.assertIn('"reason": "stripe_identity_conflict"', source)
        helper_source = MAIN_SOURCE[
            MAIN_SOURCE.index("def assert_stripe_identity_available"):
            MAIN_SOURCE.index("def insert_stripe_identity_conflict")
        ]
        self.assertIn("FROM stripe_links", helper_source)
        self.assertIn("prepare_manual_link_payment_events", source)
        self.assertIn("backfill_payment_events_for_manual_link", source)
        self.assertIn("UPDATE unlinked_stripe_events", source)
        self.assertIn("resolved = TRUE", source)
        self.assertIn("upsert_stripe_link", source)

    def test_creation_unknown_old_record_retries_same_key_without_insert(self):
        old = datetime.utcnow() - timedelta(hours=3)
        cur = FakeCursor(fetches=[None, (7, None, None, "creation_unknown", None, "idem_old", old)])
        result = __import__("checkout_safety").claim_checkout_session_record(cur, 1, "sub_1", "subscription")
        self.assertEqual(result["action"], "retry_create")
        self.assertEqual(result["record"]["id"], 7)
        self.assertEqual(result["record"]["idempotency_key"], "idem_old")
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertNotIn("INSERT INTO checkout_sessions", sql)

    def test_recurring_confirmation_seed_is_stable_and_unknown_retry_reuses_key(self):
        checkout_safety = __import__("checkout_safety")
        expected_key = checkout_safety.stable_checkout_idempotency_key(
            1, "sub_1", "recurring-confirmation:stable-seed",
        )
        first_cur = FakeCursor(fetches=[
            None,
            None,
            (70, None, None, "creating", None, expected_key, datetime.utcnow()),
        ])
        created = checkout_safety.claim_checkout_session_record(
            first_cur, 1, "sub_1", "subscription",
            idempotency_seed="recurring-confirmation:stable-seed",
        )
        self.assertEqual(created["action"], "create")
        insert_params = next(
            params for query, params in first_cur.queries
            if "INSERT INTO checkout_sessions" in query
        )
        self.assertEqual(insert_params[3], expected_key)

        old = datetime.utcnow() - timedelta(hours=3)
        retry_cur = FakeCursor(fetches=[
            None,
            (70, None, None, "creation_unknown", None, expected_key, old),
        ])
        recovered = checkout_safety.claim_checkout_session_record(
            retry_cur, 1, "sub_1", "subscription",
            idempotency_seed="recurring-confirmation:stable-seed",
        )
        self.assertEqual(recovered["action"], "retry_create")
        self.assertEqual(recovered["record"]["idempotency_key"], expected_key)
        self.assertNotIn(
            "INSERT INTO checkout_sessions",
            "\n".join(query for query, _ in retry_cur.queries),
        )

    def test_stale_creating_retries_same_key_without_insert(self):
        old = datetime.utcnow() - timedelta(minutes=3)
        cur = FakeCursor(fetches=[None, (8, None, None, "creating", None, "idem_creating", old)])
        result = __import__("checkout_safety").claim_checkout_session_record(cur, 2, "sub_1", "subscription")
        self.assertEqual(result["action"], "retry_create")
        self.assertEqual(result["record"]["idempotency_key"], "idem_creating")
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertNotIn("INSERT INTO checkout_sessions", sql)

    def test_fresh_creating_still_reports_in_progress(self):
        fresh = datetime.utcnow()
        cur = FakeCursor(fetches=[None, (9, None, None, "creating", None, "idem_fresh", fresh)])
        result = __import__("checkout_safety").claim_checkout_session_record(cur, 3, "sub_1", "subscription")
        self.assertEqual(result["action"], "creating_in_progress")

    def test_payment_pending_checkout_blocks_new_checkout_creation(self):
        old = datetime.utcnow() - timedelta(minutes=10)
        cur = FakeCursor(fetches=[(24, "cs_pending", None, "payment_pending", None, "idem_pending", old)])
        result = __import__("checkout_safety").claim_checkout_session_record(cur, 9, "sub_1", "subscription")
        self.assertEqual(result["action"], "payment_pending")
        self.assertEqual(result["record"]["stripe_session_id"], "cs_pending")
        self.assertNotIn("INSERT INTO checkout_sessions", "\n".join(query for query, _ in cur.queries))

    def test_payment_pending_other_tariff_blocks_new_checkout_creation(self):
        old = datetime.utcnow() - timedelta(minutes=10)
        cur = FakeCursor(fetches=[(25, "cs_pending_sub_1", None, "payment_pending", None, "idem_pending_sub_1", old)])
        result = __import__("checkout_safety").claim_checkout_session_record(cur, 9, "sub_6", "subscription")
        self.assertEqual(result["action"], "payment_pending")
        self.assertEqual(result["record"]["stripe_session_id"], "cs_pending_sub_1")
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertIn("status = 'payment_pending'", sql)
        self.assertNotIn("INSERT INTO checkout_sessions", sql)

    def test_completed_failed_or_expired_other_tariff_do_not_block_checkout_creation(self):
        for status in ("completed", "failed", "expired"):
            with self.subTest(status=status):
                cur = FakeCursor(fetches=[
                    None,
                    None,
                    (30, None, None, "creating", None, f"idem_{status}", datetime.utcnow()),
                ])
                result = __import__("checkout_safety").claim_checkout_session_record(cur, 10, "sub_12", "subscription")
                self.assertEqual(result["action"], "create")
                self.assertIn("INSERT INTO checkout_sessions", "\n".join(query for query, _ in cur.queries))

    def test_open_expired_terminal_update_allows_new_insert(self):
        old = datetime.utcnow() - timedelta(minutes=5)
        cur = FakeCursor(fetches=[
            None,
            (10, "cs_old", "https://checkout", "open", old, "idem_open", old),
            (11, None, None, "creating", None, "idem_new", datetime.utcnow()),
        ])
        result = __import__("checkout_safety").claim_checkout_session_record(cur, 4, "sub_1", "subscription")
        self.assertEqual(result["action"], "create")
        sql = "\n".join(query for query, _ in cur.queries)
        self.assertIn("SET status = CASE WHEN status = 'open' THEN 'expired' ELSE 'failed' END", sql)
        self.assertIn("INSERT INTO checkout_sessions", sql)

    def test_failed_status_not_active_allows_new_key(self):
        cur = FakeCursor(fetches=[None, None, (12, None, None, "creating", None, "idem_new_failed", datetime.utcnow())])
        result = __import__("checkout_safety").claim_checkout_session_record(cur, 5, "sub_1", "subscription")
        self.assertEqual(result["action"], "create")
        self.assertEqual(result["record"]["id"], 12)

    def test_identity_conflicts_are_upserted_not_duplicated(self):
        migration = MIGRATION_BASELINE_REQUIREMENTS["0003_stripe_identity_guards"]
        self.assertIn("stripe_identity_conflicts", migration["tables"])
        self.assertIn("updated_at", migration["columns"]["stripe_identity_conflicts"])
        self.assertIn("stripe_identity_conflicts_active_unique", migration["indexes"])

    def test_literal_cur_execute_placeholder_counts_match_literal_params(self):
        tree = ast.parse(MAIN_SOURCE)
        mismatches = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            if not isinstance(node.func, ast.Attribute) or node.func.attr != "execute":
                continue
            if len(node.args) < 2:
                continue
            sql_node = node.args[0]
            params_node = node.args[1]
            if not isinstance(sql_node, ast.Constant) or not isinstance(sql_node.value, str):
                continue
            if not isinstance(params_node, (ast.Tuple, ast.List)):
                continue
            placeholder_count = sql_node.value.count("%s")
            param_count = len(params_node.elts)
            if placeholder_count != param_count:
                mismatches.append((node.lineno, placeholder_count, param_count, sql_node.value.strip().splitlines()[0]))
        self.assertEqual(mismatches, [])

    def test_metadata_invoice_update_tracks_success_timestamp_and_initial_flag(self):
        marker = "GREATEST(COALESCE(users.last_successful_invoice_created_at, %s), %s)"
        marker_pos = MAIN_SOURCE.index(marker)
        start = MAIN_SOURCE.rindex('cur.execute("""', 0, marker_pos)
        end = MAIN_SOURCE.index("row = cur.fetchone()", marker_pos)
        block = MAIN_SOURCE[start:end]
        self.assertIn("last_successful_invoice_created_at", block)
        self.assertIn(marker, block)
        self.assertIn("first_payment_done = CASE WHEN %s THEN TRUE ELSE users.first_payment_done END", block)
        cur = FakeCursor()
        query = block[block.index('cur.execute("""') + len('cur.execute("""'):block.index('""", (')]
        event_at = datetime.utcnow()
        params = (
            1, "sub_1", "in_1", event_at, event_at,
            event_at, event_at, "sub_1", "cus_1", event_at, event_at, True,
        )
        cur.execute(query, params)
        self.assertEqual(query.count("%s"), len(params))

    def test_metadata_invoice_success_timestamp_none_preserves_existing_value(self):
        marker = "GREATEST(COALESCE(users.last_successful_invoice_created_at, %s), %s)"
        marker_pos = MAIN_SOURCE.index(marker)
        start = MAIN_SOURCE.rindex('cur.execute("""', 0, marker_pos)
        end = MAIN_SOURCE.index("row = cur.fetchone()", marker_pos)
        block = MAIN_SOURCE[start:end]
        self.assertIn("COALESCE(", block)
        self.assertIn("users.last_successful_invoice_created_at", block)
        params_start = block.index('""", (')
        params_block = block[params_start:]
        self.assertEqual(params_block.count("event_created_at"), 4)

    def test_ambiguous_checkout_under_retry_limit_reuses_same_key(self):
        old = datetime.utcnow() - timedelta(hours=19)
        cur = FakeCursor(fetches=[None, (21, None, None, "creation_unknown", None, "idem_19h", old)])
        result = __import__("checkout_safety").claim_checkout_session_record(cur, 6, "sub_1", "subscription")
        self.assertEqual(result["action"], "retry_create")
        self.assertEqual(result["record"]["idempotency_key"], "idem_19h")
        self.assertNotIn("INSERT INTO checkout_sessions", "\n".join(query for query, _ in cur.queries))

    def test_ambiguous_checkout_over_retry_limit_requires_manual_review(self):
        old = datetime.utcnow() - timedelta(hours=21)
        cur = FakeCursor(fetches=[None, (22, None, None, "creation_unknown", None, "idem_21h", old)])
        result = __import__("checkout_safety").claim_checkout_session_record(cur, 7, "sub_1", "subscription")
        self.assertEqual(result["action"], "manual_review_required")
        self.assertEqual(result["record"]["idempotency_key"], "idem_21h")
        self.assertNotIn("INSERT INTO checkout_sessions", "\n".join(query for query, _ in cur.queries))

    def test_ambiguous_checkout_days_old_requires_manual_review(self):
        old = datetime.utcnow() - timedelta(days=3)
        cur = FakeCursor(fetches=[None, (23, None, None, "creating", None, "idem_days", old)])
        result = __import__("checkout_safety").claim_checkout_session_record(cur, 8, "sub_1", "subscription")
        self.assertEqual(result["action"], "manual_review_required")
        self.assertEqual(CHECKOUT_AMBIGUOUS_AUTO_RETRY_HOURS, 20)

    def test_process_payment_manual_review_path_does_not_create_stripe_session(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index('if claim_result["action"] == "manual_review_required"'):MAIN_SOURCE.index('if claim_result["action"] == "reuse_open"')]
        self.assertIn("enqueue_admin_payment_problem_now", source)
        self.assertIn("/resolve_checkout <record_id> <failed|expired>", source)
        self.assertNotIn("stripe.checkout.Session.create", source)

    def test_process_payment_payment_pending_path_does_not_create_stripe_session(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index('if claim_result["action"] == "payment_pending"'):MAIN_SOURCE.index('if claim_result["action"] == "manual_review_required"')]
        self.assertIn("Оплата уже обрабатывается Stripe", source)
        self.assertNotIn("stripe.checkout.Session.create", source)

    def test_async_success_uses_common_paid_checkout_access_pipeline(self):
        helper_index = MAIN_SOURCE.index("async def apply_paid_checkout_access")
        async_index = MAIN_SOURCE.index("elif event_type == 'checkout.session.async_payment_succeeded'")
        async_source = MAIN_SOURCE[async_index:MAIN_SOURCE.index("elif event_type in (\"charge.refunded\"", async_index)]
        self.assertIn("await apply_paid_checkout_access", async_source)
        helper_source = MAIN_SOURCE[helper_index:MAIN_SOURCE.index("# ---------- 1. ОПЛАТА ЧЕРЕЗ CHECKOUT", helper_index)]
        self.assertIn("SELECT telegram_id, tariff_code, mode, status", helper_source)
        self.assertIn("FOR UPDATE", helper_source)
        self.assertIn("INSERT INTO users", helper_source)
        self.assertIn("insert_payment_event(", helper_source)
        self.assertIn("INSERT INTO access_events", helper_source)

    def test_checkout_claim_uses_user_wide_pending_lock_before_per_tariff_logic(self):
        self.assertIn('f"checkout:{int(telegram_id)}"', CHECKOUT_SAFETY_SOURCE)
        self.assertIn("status = 'payment_pending'", CHECKOUT_SAFETY_SOURCE)
        pending_index = CHECKOUT_SAFETY_SOURCE.index("status = 'payment_pending'")
        tariff_index = CHECKOUT_SAFETY_SOURCE.index("AND tariff_code = %s")
        self.assertLess(pending_index, tariff_index)

    def test_resolve_checkout_command_is_confirm_only(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def resolve_checkout_command"):MAIN_SOURCE.index("@router.message(Command('link_stripe_user')")]
        self.assertIn("make_action_request", source)
        self.assertIn("send_admin_action_confirmation", source)
        self.assertNotIn("UPDATE checkout_sessions", source)

    def test_confirmed_resolve_checkout_updates_only_selected_record(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def execute_confirmed_resolve_checkout"):MAIN_SOURCE.index("async def execute_confirmed_revoke_invite_links")]
        self.assertIn("UPDATE checkout_sessions", source)
        self.assertIn("WHERE id = %s", source)
        self.assertIn("status IN ('creating', 'creation_unknown', 'open')", source)
        self.assertIn("RETURNING id, telegram_id, tariff_code, status", source)

    def test_perform_set_expiry_enqueues_durable_membership_repair(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def perform_set_expiry"):MAIN_SOURCE.index("async def perform_link_stripe_user")]
        self.assertIn("enqueue_automatic_membership_repair", source)
        self.assertIn("manual_set_expiry_confirmed", source)
        self.assertLess(source.index("enqueue_automatic_membership_repair"), source.index("conn.commit()"))
        self.assertNotIn("user_is_current_group_member", source)
        self.assertNotIn("generate_invite_link", source)
        self.assertNotIn("bot.send_message", source)
        self.assertNotIn("bot.unban_chat_member", source)

    def test_perform_give_access_enqueues_durable_membership_repair(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def perform_give_access"):MAIN_SOURCE.index("async def perform_set_expiry")]
        self.assertIn("enqueue_automatic_membership_repair", source)
        self.assertIn("manual_give_access_confirmed", source)
        self.assertLess(source.index("enqueue_automatic_membership_repair"), source.index("conn.commit()"))
        self.assertNotIn("bot.send_message", source)
        self.assertNotIn("bot.unban_chat_member", source)
        self.assertNotIn("notify_admins", source)
        self.assertNotIn("mark_user_blocked_bot", source)
        self.assertNotIn("last_payment_succeeded_at", source)
        self.assertNotIn("trial_used", source)

    def test_perform_link_stripe_status_branches_are_safe(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def perform_link_stripe_user"):MAIN_SOURCE.index("async def execute_confirmed_give_access")]
        self.assertIn("manual_link_access_decision", source)
        self.assertIn("paid = CASE WHEN %s THEN TRUE ELSE users.paid END", source)
        self.assertIn("payment_failed = CASE WHEN %s THEN FALSE ELSE users.payment_failed END", source)
        self.assertNotIn("blocked_bot = FALSE", source)

    def test_manual_link_active_status_grants_future_access(self):
        now = datetime(2026, 7, 24, 10, 0)
        period_end = int((now + timedelta(days=30)).timestamp())
        decision = manual_link_access_decision("active", period_end, False, old_expiry=None, now=now)
        self.assertTrue(decision["grant_paid_access"])
        self.assertTrue(decision["auto_renew"])
        self.assertGreater(decision["effective_expiry"], now)

    def test_manual_link_trialing_status_grants_future_access(self):
        now = datetime(2026, 7, 24, 10, 0)
        period_end = int((now + timedelta(days=7)).timestamp())
        decision = manual_link_access_decision("trialing", period_end, True, old_expiry=None, now=now)
        self.assertTrue(decision["grant_paid_access"])
        self.assertFalse(decision["auto_renew"])

    def test_manual_link_past_due_does_not_extend_access(self):
        now = datetime(2026, 7, 24, 10, 0)
        old_expiry = now + timedelta(days=3)
        period_end = int((now + timedelta(days=30)).timestamp())
        decision = manual_link_access_decision("past_due", period_end, False, old_expiry=old_expiry, now=now)
        self.assertFalse(decision["grant_paid_access"])
        self.assertEqual(decision["effective_expiry"], old_expiry)
        self.assertTrue(decision["auto_renew"])

    def test_manual_link_unpaid_does_not_extend_access(self):
        now = datetime(2026, 7, 24, 10, 0)
        period_end = int((now + timedelta(days=30)).timestamp())
        decision = manual_link_access_decision("unpaid", period_end, False, old_expiry=None, now=now)
        self.assertFalse(decision["grant_paid_access"])
        self.assertIsNone(decision["effective_expiry"])

    def test_manual_link_canceled_does_not_grant_access(self):
        now = datetime(2026, 7, 24, 10, 0)
        period_end = int((now + timedelta(days=30)).timestamp())
        decision = manual_link_access_decision("canceled", period_end, False, old_expiry=None, now=now)
        self.assertFalse(decision["grant_paid_access"])
        self.assertFalse(decision["auto_renew"])

    def test_manual_link_past_period_end_does_not_grant_access(self):
        now = datetime(2026, 7, 24, 10, 0)
        old_expiry = now - timedelta(days=1)
        period_end = int((now - timedelta(hours=1)).timestamp())
        decision = manual_link_access_decision("active", period_end, False, old_expiry=old_expiry, now=now)
        self.assertFalse(decision["grant_paid_access"])
        self.assertEqual(decision["effective_expiry"], old_expiry)

    def test_perform_link_stripe_sends_invite_only_after_active_access_and_non_member(self):
        source = MAIN_SOURCE[MAIN_SOURCE.index("async def perform_link_stripe_user"):MAIN_SOURCE.index("async def execute_confirmed_give_access")]
        self.assertIn("if grant_paid_access:", source)
        self.assertIn("is_member = await user_is_current_group_member", source)
        self.assertIn("if not is_member:", source)
        self.assertIn("invite_sent = True", source)

    def test_identity_conflict_queries_sort_telegram_ids(self):
        import checkout_safety
        joined = "\n".join(query for _, query in checkout_safety.stripe_identity_conflict_queries())
        self.assertIn("array_agg(telegram_id ORDER BY telegram_id)", joined)
        self.assertIn("array_agg(DISTINCT telegram_id ORDER BY telegram_id)", joined)

    def test_manual_sync_timestamp_is_not_out_of_band_by_itself(self):
        self.assertFalse(is_out_of_band_access(manual_sync_at=datetime.utcnow()))
        self.assertFalse(is_out_of_band_access(payment_kind="recurring", manual_sync_at=datetime.utcnow()))
        self.assertTrue(is_out_of_band_access(payment_kind="out_of_band"))
        self.assertTrue(is_out_of_band_access(access_source="manual_give_access"))
        self.assertTrue(is_out_of_band_access(access_source="manual_set_expiry"))
        self.assertTrue(is_out_of_band_access(access_source="out_of_band"))

    def test_invoice_collection_risk_matrix(self):
        self.assertEqual(
            classify_invoice_collection_risk("open", "charge_automatically", 5000, 1780000000),
            "scheduled_retry",
        )
        self.assertEqual(
            classify_invoice_collection_risk("open", "send_invoice", 5000, None),
            "manual_only_collectible",
        )
        self.assertEqual(
            classify_invoice_collection_risk("open", "charge_automatically", 5000, None),
            "open_collectible",
        )
        self.assertEqual(classify_invoice_collection_risk("paid", "charge_automatically", 0, None), "paid")
        self.assertEqual(classify_invoice_collection_risk("void", "charge_automatically", 5000, None), "void")
        self.assertEqual(
            classify_invoice_collection_risk("uncollectible", "send_invoice", 5000, None),
            "uncollectible",
        )
        self.assertEqual(classify_invoice_collection_risk("draft", "send_invoice", 5000, None), "not_collectible")

    def test_terminal_subscription_status_and_link_active_rules(self):
        self.assertTrue(is_terminal_subscription_status("canceled"))
        self.assertTrue(is_terminal_subscription_status("incomplete_expired"))
        self.assertFalse(is_terminal_subscription_status("active"))
        expected = {
            "active": True,
            "trialing": True,
            "incomplete": False,
            "past_due": False,
            "unpaid": False,
            "paused": False,
            "canceled": False,
            "incomplete_expired": False,
            None: False,
        }
        for status, is_active in expected.items():
            with self.subTest(status=status):
                self.assertEqual(stripe_link_active_for_status(status), is_active)
        self.assertTrue({"incomplete", "past_due", "unpaid"}.issubset(BLOCKING_SUBSCRIPTION_STATUSES))
        self.assertTrue(active_or_resumable_subscriptions([{"status": "incomplete"}]))
        self.assertFalse(stripe_link_active_for_status("incomplete"))

    def test_failed_invoice_subscription_guard(self):
        self.assertFalse(should_apply_failed_invoice_to_user(None, None))
        self.assertFalse(should_apply_failed_invoice_to_user("sub_current", None))
        self.assertTrue(should_apply_failed_invoice_to_user(None, "sub_old"))
        self.assertTrue(should_apply_failed_invoice_to_user("", "sub_old"))
        self.assertTrue(should_apply_failed_invoice_to_user("sub_old", "sub_old"))
        self.assertFalse(should_apply_failed_invoice_to_user("sub_current", "sub_old"))

    def test_invoice_payment_failed_customer_fallback_is_subscription_guarded(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("elif event_type == 'invoice.payment_failed'"):
            MAIN_SOURCE.index("# ---------- 4. ПОЛЬЗОВАТЕЛЬ ОТМЕНИЛ")
        ]
        self.assertIn("should_apply_failed_invoice_to_user", source)
        self.assertIn("PAYMENT_FAILED_CUSTOMER_FALLBACK_BLOCKED", source)
        self.assertIn("AND (stripe_subscription_id IS NULL OR stripe_subscription_id = %s)", source)
        self.assertIn("SELECT telegram_id, stripe_subscription_id", source)
        self.assertIn("len(customer_matches) == 1", source)
        self.assertIn("ignored_stale_invoice_payment_failed", source)
        self.assertIn("safe_ref=stale_payment_failed_alert_key", source)
        self.assertIn("await enqueue_admin_payment_problem_now", source)

    def test_subscription_deleted_marks_stripe_link_terminal(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("elif event_type == 'customer.subscription.deleted'"):
            MAIN_SOURCE.index("# ---------- 4.1. ОБНОВЛЕНИЕ ПОДПИСКИ")
        ]
        self.assertIn("mark_stripe_link_subscription_terminal(cur, sub_id, status or \"canceled\")", source)
        self.assertIn("WHEN expiry_date IS NOT NULL AND expiry_date > NOW() THEN paid", source)

    def test_subscription_updated_terminal_status_marks_stripe_link_inactive(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("elif event_type == 'customer.subscription.updated'"):
            MAIN_SOURCE.index("# ---------- 5. СЕССИЯ")
        ]
        self.assertIn("stripe_link_active_for_status(status)", source)
        self.assertIn("is_terminal_subscription_status(status)", source)
        self.assertIn("mark_stripe_link_subscription_terminal(cur, sub_id, status)", source)

    def test_stripe_identity_conflicts_are_structured_and_constraint_based(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("class StripeIdentityConflictError"):
            MAIN_SOURCE.index("def upsert_stripe_link")
        ]
        self.assertIn("self.conflict_type", source)
        self.assertIn("self.safe_stripe_id", source)
        self.assertIn("self.existing_telegram_id", source)
        self.assertIn("self.requested_telegram_id", source)
        self.assertIn("self.constraint_name", source)
        self.assertIn("error, \"diag\"", source)
        self.assertIn("constraint_name", source)
        self.assertIn("separators=(\",\", \":\")", source)
        self.assertIn("ON CONFLICT (conflict_type, stripe_id, telegram_ids) WHERE resolved IS NOT TRUE", source)
        self.assertIn("known_stripe_identity_unique_violation_is_same_user", MAIN_SOURCE)
        self.assertNotIn("pgerror", source)
        self.assertNotIn("str(error)", source)

    def test_stripe_identity_writes_use_row_lock_guard(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("def assert_stripe_identity_available"):
            MAIN_SOURCE.index("def insert_stripe_identity_conflict")
        ]
        self.assertIn("FROM users", source)
        self.assertIn("FROM stripe_links", source)
        self.assertGreaterEqual(source.count("FOR UPDATE"), 3)
        self.assertIn("SELECT telegram_id", MAIN_SOURCE[MAIN_SOURCE.index("def upsert_stripe_link"):MAIN_SOURCE.index("def mark_stripe_link_subscription_terminal")])
        self.assertIn("WHERE stripe_subscription_id = %s", MAIN_SOURCE[MAIN_SOURCE.index("def upsert_stripe_link"):MAIN_SOURCE.index("def mark_stripe_link_subscription_terminal")])
        self.assertIn("UPDATE stripe_links", MAIN_SOURCE[MAIN_SOURCE.index("def upsert_stripe_link"):MAIN_SOURCE.index("def mark_stripe_link_subscription_terminal")])
        self.assertIn("assert_existing_subscription_identity_available", MAIN_SOURCE)
        self.assertNotIn("target_user_customer_changed", source)
        self.assertNotIn("target_user_subscription_changed", source)
        self.assertNotIn("target_link_customer_changed", source)
        self.assertNotIn("target_link_subscription_changed", source)

        invoice_source = MAIN_SOURCE[
            MAIN_SOURCE.index("elif event_type == 'invoice.payment_succeeded'"):
            MAIN_SOURCE.index("# ---------- 3. ОШИБКА ОПЛАТЫ")
        ]
        self.assertIn("assert_stripe_identity_available", invoice_source)
        self.assertIn("except StripeIdentityConflictError", invoice_source)
        self.assertIn("except psycopg2_errors.UniqueViolation", invoice_source)
        self.assertIn("linked_telegram_id", invoice_source)
        self.assertNotIn("locals().get(\"telegram_id\")", invoice_source)

        checkout_source = MAIN_SOURCE[
            MAIN_SOURCE.index("async def apply_paid_checkout_access"):
            MAIN_SOURCE.index("if event_type == 'checkout.session.completed'")
        ]
        self.assertIn("assert_stripe_identity_available", checkout_source)
        self.assertIn("except StripeIdentityConflictError", checkout_source)

        link_only_source = MAIN_SOURCE[
            MAIN_SOURCE.index("if checkout_action == \"link_only\":"):
            MAIN_SOURCE.index("await apply_paid_checkout_access")
        ]
        self.assertIn("assert_stripe_identity_available", link_only_source)
        self.assertIn("except StripeIdentityConflictError", link_only_source)
        self.assertIn("except psycopg2_errors.UniqueViolation", link_only_source)

        manual_source = MAIN_SOURCE[
            MAIN_SOURCE.index("async def perform_link_stripe_user"):
            MAIN_SOURCE.index("async def execute_confirmed_give_access")
        ]
        self.assertIn("assert_stripe_identity_available", manual_source)
        self.assertNotIn("Stripe IDs conflict changed before confirmation", manual_source)

    def test_log_access_event_has_no_stripe_webhook_conflict_handling(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("async def log_access_event"):
            MAIN_SOURCE.index("def get_obj_value")
        ]
        self.assertNotIn("StripeIdentityConflictError", source)
        self.assertNotIn("release_event_processing", source)
        self.assertNotIn("mark_event_processed", source)
        self.assertNotIn("web.Response", source)

    def test_stripe_conflicts_command_is_private_admin_read_only(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("@router.message(Command('stripe_conflicts')"):
            MAIN_SOURCE.index("@router.message(Command('link_stripe_user')")
        ]
        self.assertIn("@admin_private_only(ADMIN_IDS)", source)
        self.assertIn("WHERE resolved IS NOT TRUE", source)
        self.assertIn("safe_log_id(stripe_id)", source)
        self.assertNotIn("INSERT", source)
        self.assertNotIn("UPDATE", source)
        self.assertNotIn("DELETE", source)

    def test_bot_health_reports_missing_customer_id_and_stale_links(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("async def bot_health_command"):
            MAIN_SOURCE.index("ADMIN_MENU_SECTIONS")
        ]
        self.assertIn("stripe_subscription_id IS NOT NULL", source)
        self.assertIn("stripe_customer_id IS NULL", source)
        self.assertIn("active stripe_links с terminal status", source)
        self.assertIn("status IN ('canceled', 'incomplete_expired')", source)
        self.assertIn("first_purchase_recovery_stats", source)
        self.assertIn("outbox_stats", source)
        self.assertIn("Active subscription mismatches", source)
        self.assertIn("load_access_mismatch_counts", source)
        self.assertNotIn("stripe.Balance.retrieve", source)
        self.assertNotIn("stripe.Price.retrieve", source)

    def test_access_mismatches_command_is_private_admin_and_read_only(self):
        source = MAIN_SOURCE[
            MAIN_SOURCE.index("@router.message(Command('access_mismatches')"):
            MAIN_SOURCE.index("ADMIN_MENU_SECTIONS")
        ]
        self.assertIn("@admin_private_only(ADMIN_IDS)", source)
        self.assertIn("load_access_mismatch_counts", source)
        self.assertIn("load_access_mismatch_samples", source)
        self.assertIn("safe_log_id", source)
        self.assertNotIn("stripe.", source)
        self.assertNotIn("INSERT", source)
        self.assertNotIn("UPDATE", source)
        self.assertNotIn("DELETE", source)


if __name__ == "__main__":
    unittest.main()
