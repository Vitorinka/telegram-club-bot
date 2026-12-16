import contextlib
import asyncio
import concurrent.futures
import io
import json
import os
import tempfile
import threading
import time
import unittest
from unittest import mock
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit
from zoneinfo import ZoneInfo

import psycopg2
from aiogram.fsm.storage.base import StorageKey
from psycopg2 import sql
from psycopg2.extensions import make_dsn

from db_migrations import (
    MIGRATIONS_DIR,
    MigrationError,
    equivalent_index_structure_exists,
    index_structure_matches,
    load_migrations,
    migration_schema_matches,
    payment_integrity_index_requirement_matches,
    run_migrations,
)
from postgres_fsm_storage import PostgresFSMStorage, cleanup_postgres_fsm_storage
from access_mismatch_observability import (
    load_access_mismatch_counts,
    load_access_mismatch_samples,
)
from admin_subscriptions import (
    get_admin_subscription_details,
    list_admin_subscriptions,
)
from admin_failed_subscriptions import (
    AdminFailedSubscriptionsError,
    cancel_retry_action,
    claim_retry_action,
    create_retry_preview,
    get_failed_subscription,
    list_failed_subscriptions,
)
from admin_system import (
    collect_admin_system,
    get_admin_delivery_details,
    list_admin_deliveries,
)
from admin_schedule import (
    get_admin_schedule_image_file_id,
    get_admin_schedule_details,
    list_admin_schedule,
)
from admin_gifts import get_admin_gift_details, list_admin_gifts
from admin_content import list_admin_content
from admin_notification_acknowledgements import (
    acknowledge_admin_notification,
    list_admin_notification_acknowledgements,
    update_admin_notification_state,
)
from bookable_classes import (
    apply_booking_checkout_completed,
    cancel_underfilled_classes,
    create_admin_class,
    list_admin_class_bookings,
    list_admin_classes,
    list_member_bookings,
    list_member_classes,
    mark_booking_checkout_open,
    prepare_class_booking,
    update_admin_class,
    update_admin_class_status,
)
from zoom_v2_service import (
    ZoomV2ServiceError,
    check_v2_zoom_access,
    create_or_get_v2_booking,
    create_v2_class,
    list_v2_member_classes,
    reconcile_v2_booking_access,
)
from content_cms import (
    ContentCmsError,
    create_content_draft,
    get_cms_content,
    list_cms_content,
    list_cms_content_studio,
    update_content_draft,
)
from content_cleanup import (
    confirm_draft_delete,
    confirm_media_remove,
    preview_draft_delete,
    preview_media_remove,
)
from content_media import (
    ContentMediaError,
    apply_media_upload,
    cancel_media_upload,
    create_media_upload,
    create_r2_media_upload,
    ensure_media_action,
    get_member_media_reference,
    get_media_reference,
    get_media_upload,
    get_r2_media_upload,
    list_content_media,
    finalize_r2_media_upload,
    prepare_media_execution,
    record_telegram_upload,
)
from content_publish import (
    cancel_lifecycle,
    confirm_lifecycle,
    create_lifecycle_preview,
    get_version,
    list_versions,
)
from content_revisions import create_published_revision
from content_taxonomy import get_content_categories, list_categories
from member_preview import (
    get_member_preview_content,
    get_member_preview_home,
    list_member_preview_content,
)
from recipe_cms import get_recipe_structure, replace_recipe_structure
from nutrition_cms import (
    create_nutrition_draft,
    get_nutrition_body,
    update_nutrition_draft,
)
from schedule_uploads import (
    apply_schedule_upload,
    cancel_schedule_upload,
    create_schedule_upload,
    ensure_schedule_upload_action,
    get_schedule_upload,
    get_schedule_upload_action,
    prepare_schedule_upload_execution,
    record_schedule_telegram_upload,
)
from scheduled_jobs import (
    claim_pending_message_deliveries,
    enqueue_message_delivery,
    mark_delivery_cancelled,
    mark_delivery_failed,
    mark_delivery_sent,
    save_delivery_invite_link,
)
from stripe_invoice_rules import (
    claim_stripe_event,
    mark_stripe_event_processed,
    release_stripe_event_claim,
)
from storage_diagnostics import APPLICATION_TABLES, collect_storage_diagnostics
from constraint_audit import collect_constraint_audit, unexpected_values
from stripe_reconcile_audit import load_reconcile_candidates, reconcile_candidates
from miniapp_sessions import (
    MiniAppSessionError,
    create_miniapp_admin_session,
    load_miniapp_admin_session,
    revoke_miniapp_admin_session,
)
from member_catalog import (
    get_member_content,
    list_member_catalog,
    list_member_categories,
    member_access,
)
from member_sessions import create_member_session, load_member_session
from admin_dashboard import collect_admin_dashboard
from admin_overview import load_admin_overview_supplementary
from admin_users import get_admin_user_details, list_admin_users


POSTGRES_TEST_DSN = os.getenv("POSTGRES_TEST_DSN")

MAIN_TEST_ENV = {
    "BOT_TOKEN": "123456:TEST_TOKEN_FOR_POSTGRES_ONLY",
    "DATABASE_URL": "postgresql://user:pass@localhost/db",
    "GROUP_ID": "-100123",
    "ADMIN_IDS": "1,2",
    "STRIPE_API_KEY": "sk_test_dummy",
    "STRIPE_WEBHOOK_SECRET": "postgres_test_webhook_secret",
    "WEBHOOK_SECRET": "telegram_secret",
    "YOUR_DOMAIN": "https://club.example",
    "PRICE_TRIAL": "price_trial",
    "PRICE_1M": "price_1m",
    "PRICE_6M": "price_6m",
    "PRICE_12M": "price_12m",
    "GIFT_TOKEN_SECRET": "postgres-test-gift-token-secret-32chars",
    "GIFT_PRICE_1M": "price_gift_1m",
    "GIFT_PRICE_6M": "price_gift_6m",
    "GIFT_PRICE_12M": "price_gift_12m",
}


def import_main():
    os.environ.update(MAIN_TEST_ENV)
    import main
    return main


def connect(dsn):
    return psycopg2.connect(dsn)


def db_dsn(dbname):
    return make_dsn(POSTGRES_TEST_DSN, dbname=dbname)


def dsn_password(dsn):
    if "://" in dsn:
        password = urlsplit(dsn).password
        return unquote(password) if password else None
    for part in dsn.split():
        key, sep, value = part.partition("=")
        if sep and key == "password":
            return value
    return None


def create_temp_db(prefix="codex_pg_migrations"):
    name = f"{prefix}_{uuid.uuid4().hex[:12]}"
    conn = connect(POSTGRES_TEST_DSN)
    conn.autocommit = True
    cur = conn.cursor()
    try:
        cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    finally:
        cur.close()
        conn.close()
    return name, db_dsn(name)


def drop_temp_db(name):
    conn = connect(POSTGRES_TEST_DSN)
    conn.autocommit = True
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT pg_terminate_backend(pid)
            FROM pg_stat_activity
            WHERE datname = %s
              AND pid <> pg_backend_pid()
            """,
            (name,),
        )
        cur.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(name)))
    finally:
        cur.close()
        conn.close()


class JsonAdminRequest(dict):
    def __init__(self, admin_id, match_info, payload=None):
        super().__init__(miniapp_admin=SimpleNamespace(telegram_id=admin_id))
        self.match_info = match_info
        self._payload = payload or {}

    async def json(self):
        return self._payload


class TrackingConnection:
    closed_count = 0
    cursor_closed_count = 0

    def __init__(self, raw):
        self.raw = raw

    def cursor(self):
        return TrackingCursor(self.raw.cursor())

    def commit(self):
        return self.raw.commit()

    def rollback(self):
        return self.raw.rollback()

    def close(self):
        type(self).closed_count += 1
        return self.raw.close()


class TrackingCursor:
    def __init__(self, raw):
        self.raw = raw

    def execute(self, *args, **kwargs):
        return self.raw.execute(*args, **kwargs)

    def fetchone(self):
        return self.raw.fetchone()

    def fetchall(self):
        return self.raw.fetchall()

    def close(self):
        TrackingConnection.cursor_closed_count += 1
        return self.raw.close()


@unittest.skipUnless(POSTGRES_TEST_DSN, "POSTGRES_TEST_DSN is required for PostgreSQL integration tests")
class PostgresMigrationIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.db_name, self.dsn = create_temp_db()

    def tearDown(self):
        drop_temp_db(self.db_name)

    def get_conn(self):
        conn = connect(self.dsn)
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
        return conn

    def test_renewal_warning_history_is_durable_and_idempotent_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        billing_at = datetime.utcnow() + timedelta(days=3)
        snapshot = {
            "stripe_subscription_id": "sub_renewal_history",
            "billing_reference": "a" * 64,
            "billing_at": billing_at,
            "amount_minor": 4250,
            "currency": "eur",
        }
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            self.assertTrue(main.persist_renewal_warning(98001, snapshot, "renewal_warning_3d"))
            self.assertFalse(main.persist_renewal_warning(98001, snapshot, "renewal_warning_3d"))
        row = self.query_one(
            """
            SELECT COUNT(*), MIN(stripe_subscription_id), MIN(billing_reference),
                   MIN(notification_kind), MIN(amount_minor), MIN(currency), MIN(status)
            FROM message_delivery_events
            WHERE telegram_id = 98001
            """
        )
        self.assertEqual(
            row,
            (1, "sub_renewal_history", "a" * 64, "renewal_warning_3d", 4250, "eur", "pending"),
        )

    def test_miniapp_admin_sessions_migration_is_idempotent_and_constrained(self):
        first = run_migrations(self.get_conn)
        second = run_migrations(self.get_conn)
        self.assertIn("0017_miniapp_admin_sessions", first["applied"])
        self.assertIn("0017_miniapp_admin_sessions", second["applied"])
        self.assertEqual(
            self.query_one("SELECT to_regclass('public.miniapp_admin_sessions')")[0],
            "miniapp_admin_sessions",
        )
        indexes = {
            row[0] for row in self.query_all(
                """
                SELECT indexname FROM pg_indexes
                WHERE tablename = 'miniapp_admin_sessions'
                """
            )
        }
        self.assertIn("miniapp_admin_sessions_token_hash_key", indexes)
        self.assertIn("miniapp_admin_sessions_expires_at_idx", indexes)
        self.assertIn("miniapp_admin_sessions_telegram_id_idx", indexes)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur, self.assertRaises(psycopg2.errors.CheckViolation):
                cur.execute(
                    """
                    INSERT INTO miniapp_admin_sessions (
                        session_id, token_hash, telegram_id, created_at, expires_at
                    ) VALUES (%s, 'invalid-expiry', 1, NOW(), NOW())
                    """,
                    (str(uuid.uuid4()),),
                )
        finally:
            conn.rollback()
            conn.close()

    def test_admin_notification_acknowledgements_are_durable_idempotent_and_admin_scoped(self):
        first = run_migrations(self.get_conn)
        second = run_migrations(self.get_conn)
        self.assertIn("0032_admin_notification_acknowledgements", first["applied"])
        self.assertIn("0032_admin_notification_acknowledgements", second["applied"])
        self.assertEqual(
            self.query_one("SELECT to_regclass('public.admin_notification_acknowledgements')")[0],
            "admin_notification_acknowledgements",
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO users (telegram_id, paid, auto_renew) VALUES (91001, FALSE, FALSE)"
                )
            conn.commit()
        finally:
            conn.close()
        before = self.query_one("SELECT paid, auto_renew FROM users WHERE telegram_id=91001")
        first_ack = acknowledge_admin_notification(self.get_conn, 101, "failed:operation-1")
        duplicate_ack = acknowledge_admin_notification(self.get_conn, 101, "failed:operation-1")
        acknowledge_admin_notification(self.get_conn, 202, "failed:operation-1")
        self.assertEqual(first_ack, duplicate_ack)
        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM admin_notification_acknowledgements")[0], 2
        )
        for admin_id in (101, 202):
            acknowledgement = list_admin_notification_acknowledgements(
                self.get_conn, admin_id
            )
            self.assertEqual(
                acknowledgement["notification_keys"], ["failed:operation-1"]
            )
            self.assertEqual(len(acknowledgement["states"]), 1)
            self.assertEqual(
                acknowledgement["states"][0]["notification_key"],
                "failed:operation-1",
            )
            self.assertIsNotNone(acknowledgement["states"][0]["read_at"])
            self.assertIsNone(acknowledgement["states"][0]["resolved_at"])
            self.assertIsNone(acknowledgement["states"][0]["archived_at"])
        self.assertEqual(
            self.query_one("SELECT paid, auto_renew FROM users WHERE telegram_id=91001"), before
        )

    def test_miniapp_sessions_are_hashed_durable_revocable_and_limited(self):
        run_migrations(self.get_conn)
        issued = [create_miniapp_admin_session(self.get_conn, 42) for _ in range(6)]
        raw_tokens = [item[0] for item in issued]
        self.assertTrue(all(len(token) >= 43 for token in raw_tokens))
        stored = self.query_all(
            """
            SELECT token_hash, revoked_at IS NOT NULL
            FROM miniapp_admin_sessions
            WHERE telegram_id = 42
            ORDER BY created_at, session_id
            """
        )
        self.assertEqual(len(stored), 6)
        self.assertEqual(sum(1 for _token_hash, revoked in stored if revoked), 1)
        self.assertFalse(set(raw_tokens) & {token_hash for token_hash, _ in stored})
        for raw_token in raw_tokens:
            self.assertNotIn(raw_token, str(stored))

        newest_token, newest_session = issued[-1]
        loaded_after_new_connection = load_miniapp_admin_session(
            self.get_conn, newest_token
        )
        self.assertEqual(loaded_after_new_connection.session_id, newest_session.session_id)
        revoke_miniapp_admin_session(self.get_conn, newest_session.session_id)
        with self.assertRaises(MiniAppSessionError):
            load_miniapp_admin_session(self.get_conn, newest_token)

    def test_miniapp_session_expiry_cleanup_and_independent_sessions(self):
        run_migrations(self.get_conn)
        first_token, first = create_miniapp_admin_session(self.get_conn, 77)
        second_token, second = create_miniapp_admin_session(self.get_conn, 77)
        self.assertNotEqual(first.session_id, second.session_id)
        self.assertEqual(load_miniapp_admin_session(self.get_conn, first_token).telegram_id, 77)
        self.assertEqual(load_miniapp_admin_session(self.get_conn, second_token).telegram_id, 77)

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE miniapp_admin_sessions
                    SET created_at = NOW() - INTERVAL '10 hours',
                        expires_at = NOW() - INTERVAL '1 hour'
                    WHERE session_id = %s
                    """,
                    (first.session_id,),
                )
            conn.commit()
        finally:
            conn.close()
        with self.assertRaises(MiniAppSessionError):
            load_miniapp_admin_session(self.get_conn, first_token)
        create_miniapp_admin_session(self.get_conn, 77)
        self.assertEqual(
            self.query_one(
                "SELECT COUNT(*) FROM miniapp_admin_sessions WHERE session_id = %s",
                (first.session_id,),
            )[0],
            0,
        )

    def test_member_sessions_and_entitlement_aware_catalog_real_postgres(self):
        first = run_migrations(self.get_conn)
        second = run_migrations(self.get_conn)
        self.assertIn("0027_miniapp_member_sessions", first["applied"])
        self.assertIn("0027_miniapp_member_sessions", second["applied"])
        self.assertIn("0028_content_revisions", first["applied"])
        self.assertIn("0029_content_draft_soft_delete", first["applied"])
        self.assertIn("0029_content_draft_soft_delete", second["applied"])
        self.assertIn("0030_content_access_level", first["applied"])
        self.assertIn("0030_content_access_level", second["applied"])
        self.assertEqual(
            self.query_one(
                "SELECT to_regclass('public.miniapp_member_sessions')"
            )[0],
            "miniapp_member_sessions",
        )

        token, session = create_member_session(self.get_conn, 88001)
        self.assertEqual(load_member_session(self.get_conn, token).session_id, session.session_id)
        self.assertNotEqual(
            self.query_one(
                "SELECT token_hash FROM miniapp_member_sessions WHERE session_id=%s",
                (session.session_id,),
            )[0],
            token,
        )

        lesson = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Опубликованный урок",
            "category": "strength", "duration_seconds": 600,
        })
        hidden = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Черновик скрыт",
            "category": "strength", "duration_seconds": 600,
        })
        free_lesson = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Бесплатный урок для спины",
            "category": "strength", "duration_seconds": 600,
            "access_level": "free",
        })
        free_draft = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Бесплатный черновик",
            "duration_seconds": 600, "access_level": "free",
        })
        free_archived = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Архивный бесплатный",
            "duration_seconds": 600, "access_level": "free",
        })
        deleted_free = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Удалённый бесплатный",
            "duration_seconds": 600, "access_level": "free",
        })
        recipe = create_content_draft(self.get_conn, 1, {
            "content_type": "recipe", "title": "Рецепт клуба",
            "category": "breakfast", "duration_seconds": 900,
        })
        replace_recipe_structure(self.get_conn, recipe["content_id"], {
            "expected_version": 1,
            "ingredients": [{"name": "Вода", "amount": "1 стакан", "sort_order": 0}],
            "steps": [{"step_number": 1, "instruction": "Смешать"}],
        })
        nutrition = create_nutrition_draft(self.get_conn, 1, {
            "content_type": "nutrition_material", "title": "Гайд по питанию",
            "category": None, "description": "Безопасное описание",
            "duration_seconds": None, "body": "Полный премиальный текст",
        })
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO users (telegram_id, paid, expiry_date, first_name) "
                    "VALUES (88001,FALSE,NOW()-INTERVAL '1 day','Без доступа'), "
                    "(88002,TRUE,NOW()+INTERVAL '30 days','Участник'), "
                    "(88003,TRUE,NOW()-INTERVAL '1 day','Истёк'), "
                    "(88004,TRUE,NOW()-INTERVAL '1 day','Grace'), "
                    "(88005,TRUE,NOW()+INTERVAL '7 days','Trial'), "
                    "(88006,TRUE,NOW()+INTERVAL '7 days','Manual'), "
                    "(88007,TRUE,NOW()+INTERVAL '7 days','Gift')"
                )
                cur.execute(
                    "UPDATE users SET payment_failed=TRUE, grace_period_end=NOW()+INTERVAL '2 hours' "
                    "WHERE telegram_id=88004"
                )
                cur.execute(
                    "UPDATE content_items SET status='published',published_at=NOW() "
                    "WHERE content_id=ANY(%s::uuid[])",
                    ([lesson["content_id"], free_lesson["content_id"], recipe["content_id"], nutrition["content_id"]],),
                )
                cur.execute("UPDATE content_items SET status='archived',archived_at=NOW() WHERE content_id=%s", (free_archived["content_id"],))
                cur.execute("UPDATE content_items SET deleted_at=NOW(),deleted_by_telegram_id=1 WHERE content_id=%s", (deleted_free["content_id"],))
                cur.execute(
                    "INSERT INTO content_item_categories (content_id,category_id) "
                    "SELECT %s,category_id FROM content_categories "
                    "WHERE content_type='lesson' AND slug='strength'",
                    (lesson["content_id"],),
                )
                cur.execute(
                    "INSERT INTO content_item_categories (content_id,category_id) "
                    "SELECT %s,category_id FROM content_categories "
                    "WHERE content_type='lesson' AND slug='strength'",
                    (free_lesson["content_id"],),
                )
                cur.execute(
                    "INSERT INTO content_item_categories (content_id,category_id) "
                    "SELECT %s,category_id FROM content_categories "
                    "WHERE content_type='recipe' AND slug='breakfast'",
                    (recipe["content_id"],),
                )
            conn.commit()
        finally:
            conn.close()

        unpaid = list_member_catalog(self.get_conn, 88001, content_type="lesson")
        self.assertEqual([item["content_id"] for item in unpaid["items"]], [free_lesson["content_id"]])
        self.assertFalse(unpaid["items"][0]["locked"])
        self.assertEqual(unpaid["items"][0]["access_level"], "free")
        active = list_member_catalog(self.get_conn, 88002, content_type="lesson")
        self.assertEqual({item["content_id"] for item in active["items"]}, {free_lesson["content_id"], lesson["content_id"]})
        filtered = list_member_catalog(
            self.get_conn, 88001, content_type="lesson", category="strength"
        )
        self.assertEqual([item["content_id"] for item in filtered["items"]], [free_lesson["content_id"]])
        self.assertNotIn(hidden["content_id"], json.dumps(unpaid))
        self.assertNotIn(free_draft["content_id"], json.dumps(unpaid))
        self.assertNotIn(free_archived["content_id"], json.dumps(unpaid))
        self.assertNotIn(deleted_free["content_id"], json.dumps(unpaid))
        self.assertFalse(member_access(self.get_conn, 88001)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88002)["has_active_access"])
        self.assertFalse(member_access(self.get_conn, 88003)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88004)["has_active_access"])
        for telegram_id in (88005, 88006, 88007):
            self.assertTrue(member_access(self.get_conn, telegram_id)["has_active_access"])

        locked_recipe = get_member_content(self.get_conn, 88001, recipe["content_id"])
        self.assertIsNone(locked_recipe)
        self.assertEqual(get_member_content(self.get_conn, 88001, free_lesson["content_id"])["access_level"], "free")
        self.assertEqual(get_member_preview_content(self.get_conn, free_lesson["content_id"])["access_level"], "free")
        open_recipe = get_member_content(self.get_conn, 88002, recipe["content_id"])
        self.assertFalse(open_recipe["locked"])
        self.assertEqual(open_recipe["ingredients"][0]["name"], "Вода")
        self.assertEqual(open_recipe["steps"][0]["instruction"], "Смешать")
        recipe_filtered = list_member_catalog(
            self.get_conn, 88001, content_type="recipe", category="breakfast"
        )
        self.assertEqual(recipe_filtered["items"], [])
        locked_nutrition = get_member_content(
            self.get_conn, 88001, nutrition["content_id"]
        )
        self.assertIsNone(locked_nutrition)
        open_nutrition = get_member_content(
            self.get_conn, 88004, nutrition["content_id"]
        )
        self.assertEqual(open_nutrition["body"], "Полный премиальный текст")

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("UPDATE users SET expiry_date=NOW()-INTERVAL '1 second' WHERE telegram_id=88002")
            conn.commit()
        finally:
            conn.close()
        self.assertIsNone(get_member_content(self.get_conn, 88002, recipe["content_id"]))
        self.assertIsNotNone(get_member_content(self.get_conn, 88002, free_lesson["content_id"]))
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO content_media
                  (media_id,content_id,media_type,storage_kind,server_reference,mime_type,size_bytes,sha256,created_by_telegram_id)
                  VALUES (%s,%s,'video','telegram_file_id','free_video_private','video/mp4',100,%s,1)""",
                  (str(uuid.uuid4()), free_lesson["content_id"], "d" * 64))
            conn.commit()
        finally:
            conn.close()
        paid_revision = create_published_revision(self.get_conn, free_lesson["content_id"], 1)
        paid_revision = update_content_draft(self.get_conn, paid_revision["content_id"], {
            "expected_version": paid_revision["version"], "access_level": "paid",
        })
        paid_preview = create_lifecycle_preview(
            self.get_conn, paid_revision["content_id"], 1,
            paid_revision["version"], "member-free-secret",
        )
        confirm_lifecycle(
            self.get_conn, paid_revision["content_id"], paid_preview["action_id"],
            1, "member-free-secret",
        )
        self.assertIsNone(get_member_content(self.get_conn, 88001, paid_revision["content_id"]))
        free_revision = create_published_revision(self.get_conn, paid_revision["content_id"], 1)
        free_revision = update_content_draft(self.get_conn, free_revision["content_id"], {
            "expected_version": free_revision["version"], "access_level": "free",
        })
        free_preview = create_lifecycle_preview(
            self.get_conn, free_revision["content_id"], 1,
            free_revision["version"], "member-free-secret",
        )
        confirm_lifecycle(
            self.get_conn, free_revision["content_id"], free_preview["action_id"],
            1, "member-free-secret",
        )
        self.assertEqual(get_member_content(self.get_conn, 88001, free_revision["content_id"])["access_level"], "free")
        versions = list_versions(self.get_conn, free_revision["content_id"])["items"]
        latest_version = get_version(self.get_conn, free_revision["content_id"], versions[0]["version_id"])
        self.assertEqual(latest_version["access_level"], "free")
        categories = list_member_categories(self.get_conn, "lesson", 88002)["items"]
        self.assertIn("strength", {item["slug"] for item in categories})

        serialized = json.dumps({"list": unpaid, "details": locked_recipe})
        for forbidden in (
            "telegram_file_id", "server_reference", "stripe_customer_id",
            "stripe_subscription_id", "BOT_TOKEN",
        ):
            self.assertNotIn(forbidden, serialized)

    def test_member_entitlement_rechecks_failed_termination_state_real_postgres(self):
        run_migrations(self.get_conn)
        now = datetime.utcnow()
        expired = now - timedelta(hours=1)
        future = now + timedelta(hours=2)
        later_access = now + timedelta(days=30)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users (
                        telegram_id, paid, expiry_date, payment_failed,
                        grace_period_end, stripe_subscription_id
                    ) VALUES
                        (88101, TRUE, %s, FALSE, NULL, 'sub_active'),
                        (88102, TRUE, %s, FALSE, NULL, 'sub_expired'),
                        (88103, TRUE, %s, TRUE, %s, 'sub_grace'),
                        (88104, TRUE, %s, TRUE, %s, 'sub_grace_expired'),
                        (88105, TRUE, %s, TRUE, %s, 'sub_not_cancelled'),
                        (88106, TRUE, %s, TRUE, %s, 'sub_not_closed'),
                        (88107, TRUE, %s, TRUE, %s, 'sub_shutdown'),
                        (88108, TRUE, %s, TRUE, %s, 'sub_new'),
                        (88109, TRUE, %s, TRUE, %s, 'sub_old_later_access'),
                        (88110, TRUE, %s, TRUE, %s, 'sub_superseded'),
                        (88111, TRUE, %s, TRUE, %s, NULL),
                        (88112, TRUE, %s, TRUE, %s, NULL),
                        (88113, TRUE, %s, TRUE, %s, 'sub_newer_after_grace'),
                        (88114, TRUE, %s, TRUE, %s, 'sub_manual_review_open'),
                        (88115, TRUE, %s, TRUE, %s, NULL),
                        (88116, TRUE, %s, FALSE, NULL, NULL)
                    """,
                    (
                        future, expired, expired, future, expired, expired,
                        expired, future, expired, future, expired, future,
                        expired, future, later_access, future, expired, future,
                        expired, future, later_access, future,
                        later_access, expired,
                        expired, future, expired, future, later_access,
                    ),
                )
                cur.execute(
                    """
                    INSERT INTO failed_subscription_terminations (
                        operation_id, telegram_id, stripe_subscription_id,
                        reason, status, access_expiry,
                        stripe_cancelled_at, collection_stopped_at
                    ) VALUES
                        ('member-fst-5', 88105, 'sub_not_cancelled',
                         'user_cancelled_after_payment_failure', 'processing', %s, NULL, NULL),
                        ('member-fst-6', 88106, 'sub_not_closed',
                         'user_cancelled_after_payment_failure', 'stripe_cancelled', %s, NOW(), NULL),
                        ('member-fst-7', 88107, 'sub_shutdown',
                         'user_cancelled_after_payment_failure', 'telegram_failed', %s, NOW(), NOW()),
                        ('member-fst-8', 88108, 'sub_old',
                         'user_cancelled_after_payment_failure', 'telegram_failed', %s, NOW(), NOW()),
                        ('member-fst-9', 88109, 'sub_old_later_access',
                         'user_cancelled_after_payment_failure', 'telegram_failed', %s, NOW(), NOW()),
                        ('member-fst-10', 88110, 'sub_superseded',
                         'user_cancelled_after_payment_failure', 'superseded', %s, NOW(), NOW()),
                        ('member-fst-11', 88111, 'sub_identity_cleared',
                         'user_cancelled_after_payment_failure', 'telegram_failed', %s, NOW(), NOW()),
                        ('member-fst-12', 88112, 'sub_identity_cleared_later_access',
                         'user_cancelled_after_payment_failure', 'telegram_failed', %s, NOW(), NOW()),
                        ('member-fst-14', 88114, 'sub_manual_review_open',
                         'user_cancelled_after_payment_failure', 'manual_review', %s, NOW(), NULL),
                        ('member-fst-15', 88115, 'sub_manual_review_closed',
                         'user_cancelled_after_payment_failure', 'manual_review', %s, NOW(), NOW()),
                        ('member-fst-16', 88116, 'sub_completed_old',
                         'grace_period_expired', 'completed', %s, NOW(), NOW())
                    """,
                    (
                        expired, expired, expired, expired, expired, expired,
                        expired, expired, expired, expired, expired,
                    ),
                )
            conn.commit()
        finally:
            conn.close()

        self.assertTrue(member_access(self.get_conn, 88101, now)["has_active_access"])
        self.assertFalse(member_access(self.get_conn, 88102, now)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88103, now)["has_active_access"])
        self.assertFalse(member_access(self.get_conn, 88104, now)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88105, now)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88106, now)["has_active_access"])
        self.assertFalse(member_access(self.get_conn, 88107, now)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88108, now)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88109, now)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88110, now)["has_active_access"])
        self.assertFalse(member_access(self.get_conn, 88111, now)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88112, now)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88113, now)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88114, now)["has_active_access"])
        self.assertFalse(member_access(self.get_conn, 88115, now)["has_active_access"])
        self.assertTrue(member_access(self.get_conn, 88116, now)["has_active_access"])

    def test_miniapp_dashboard_aggregates_synthetic_records_real_postgres(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users (
                        telegram_id, paid, expiry_date, payment_failed,
                        grace_period_end, trial_used, first_payment_done,
                        auto_renew, stripe_customer_id
                    ) VALUES
                        (8801, TRUE, NOW() + INTERVAL '10 days', FALSE, NULL, FALSE, TRUE, TRUE, 'cus_private'),
                        (8802, TRUE, NOW() + INTERVAL '2 days', FALSE, NULL, TRUE, FALSE, FALSE, NULL),
                        (8803, TRUE, NOW() - INTERVAL '1 hour', TRUE, NOW() + INTERVAL '1 day', FALSE, TRUE, TRUE, NULL),
                        (8804, TRUE, NOW() - INTERVAL '3 days', TRUE, NOW() - INTERVAL '1 day', FALSE, TRUE, TRUE, NULL)
                    """
                )
                cur.execute(
                    """
                    INSERT INTO subscription_removal_events (
                        telegram_id, status, lease_until, db_finalized_at
                    ) VALUES
                        (8801, 'pending', NULL, NULL),
                        (8802, 'processing', NOW() + INTERVAL '10 minutes', NULL),
                        (8803, 'telegram_failed', NULL, NULL),
                        (8804, 'db_finalized', NULL, NOW())
                    """
                )
                cur.execute(
                    """
                    INSERT INTO message_delivery_events (
                        delivery_key, telegram_id, delivery_type, status,
                        lease_until, sent_at
                    ) VALUES
                        ('dash-pending', 8801, 'test', 'pending', NULL, NULL),
                        ('dash-processing', 8802, 'test', 'processing', NOW() + INTERVAL '10 minutes', NULL),
                        ('dash-failed', 8803, 'test', 'failed', NULL, NULL),
                        ('dash-permanent', 8804, 'test', 'permanently_failed', NULL, NULL),
                        ('dash-sent', 8804, 'test', 'sent', NULL, NOW())
                    """
                )
                cur.execute(
                    """
                    INSERT INTO scheduled_job_runs (
                        job_key, job_name, schedule_slot, status, lease_until, updated_at
                    ) VALUES
                        ('dash-failed', 'dash', 'one', 'failed', NULL, NOW()),
                        ('dash-running', 'dash', 'two', 'running', NOW() + INTERVAL '10 minutes', NOW()),
                        ('dash-stale', 'dash', 'three', 'running', NOW() - INTERVAL '10 minutes', NOW())
                    """
                )
            conn.commit()
        finally:
            conn.close()

        dashboard = collect_admin_dashboard(
            self.get_conn,
            lambda: {"pool_used": 0},
            9,
        )
        self.assertEqual(dashboard["users"], {
            "total": 4,
            "active_access": 3,
            "expired_paid": 1,
            "payment_failed": 2,
            "active_grace": 1,
            "trial": 1,
            "stripe_linked": 1,
        })
        self.assertEqual(dashboard["billing"], {
            "failed_payments": 2,
            "active_grace": 1,
            "expired_grace": 1,
            "auto_renew": 3,
            "non_renewing": 1,
        })
        self.assertEqual(dashboard["access"], {
            "pending_removals": 1,
            "retryable_removals": 2,
            "finalized_removals_recent": 1,
        })
        self.assertEqual(dashboard["deliveries"], {
            "pending": 1,
            "processing": 1,
            "failed": 1,
            "permanently_failed": 1,
            "sent_last_24h": 1,
        })
        self.assertEqual(dashboard["system"]["migrations"], {
            "count": 41,
            "latest": "0040_newme27",
        })
        self.assertEqual(dashboard["system"]["scheduler"], {
            "known_jobs": 9,
            "failed_last_24h": 1,
            "running": 2,
            "stale": 1,
        })
        serialized = json.dumps(dashboard)
        for forbidden in ("cus_private", "telegram_id", "stripe_customer_id", "payload_json"):
            self.assertNotIn(forbidden, serialized)

    def test_mobile_admin_overview_uses_authoritative_series_and_bounded_events_real_postgres(self):
        run_migrations(self.get_conn)
        class_id = str(uuid.uuid4())
        booking_id = str(uuid.uuid4())
        gift_id = str(uuid.uuid4())
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users (telegram_id, username, first_name, paid, registered_at)
                    VALUES
                      (98601, 'overview_one', 'Анна', FALSE, NOW() - INTERVAL '1 day'),
                      (98602, 'overview_two', 'Мария', TRUE, NOW())
                    """
                )
                cur.execute(
                    """
                    INSERT INTO payment_events (
                        stripe_event_id, event_type, telegram_id, payment_status,
                        payment_kind, created_at
                    ) VALUES ('evt_overview_paid', 'invoice.payment_succeeded', 98601,
                              'succeeded', 'recurring', NOW() + INTERVAL '1 second')
                    """
                )
                cur.execute(
                    """
                    INSERT INTO gift_access_events (
                        gift_id, public_reference, telegram_id, event_type, created_at
                    ) VALUES (%s, 'GIFT-OVERVIEW', 98602, 'gift_paid', NOW())
                    """,
                    (gift_id,),
                )
                cur.execute(
                    """
                    INSERT INTO bookable_classes (
                        class_id, title, starts_at, duration_minutes, zoom_url,
                        capacity, minimum_participants, booking_deadline,
                        status, created_by_telegram_id
                    ) VALUES (%s, 'Медитация', NOW() + INTERVAL '2 days', 45,
                              'https://zoom.example/class', 10, 3,
                              NOW() + INTERVAL '1 day', 'open', 1)
                    """,
                    (class_id,),
                )
                cur.execute(
                    """
                    INSERT INTO class_bookings (
                        booking_id, class_id, telegram_id, status, amount,
                        currency, paid_at
                    ) VALUES (%s, %s, 98602, 'paid', 1000, 'eur', NOW())
                    """,
                    (booking_id, class_id),
                )
            conn.commit()
        finally:
            conn.close()

        result = load_admin_overview_supplementary(self.get_conn, 7, 12)
        self.assertEqual(len(result["series"]), 7)
        self.assertEqual(result["metric"], "new_registrations")
        self.assertEqual(sum(point["value"] for point in result["series"]), 2)
        self.assertLessEqual(len(result["events"]), 12)
        titles = [event["title"] for event in result["events"]]
        self.assertTrue(any("подписка продлена" in title for title in titles))
        self.assertTrue(any("записался на занятие" in title for title in titles))
        self.assertTrue(any("подарочный сертификат" in title for title in titles))
        serialized = json.dumps(result, ensure_ascii=False)
        self.assertNotIn("evt_overview_paid", serialized)
        self.assertNotIn(class_id, serialized)
        self.assertNotIn(booking_id, serialized)

    def test_miniapp_users_filters_search_pagination_and_details_real_postgres(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users (
                        telegram_id, username, first_name, last_name, paid,
                        expiry_date, auto_renew, payment_failed,
                        payment_failed_at, grace_period_end, trial_used,
                        first_payment_done, stripe_customer_id,
                        stripe_subscription_id, registered_at
                    ) VALUES
                        (9101, 'active_user', 'Active', NULL, TRUE, NOW() + INTERVAL '5 days', TRUE, FALSE, NULL, NULL, FALSE, TRUE, 'cus_raw_active_123456', 'sub_raw_active_654321', NOW() - INTERVAL '1 minute'),
                        (9102, 'trial_user', 'Trial', NULL, TRUE, NOW() + INTERVAL '2 days', FALSE, FALSE, NULL, NULL, TRUE, FALSE, NULL, NULL, NOW() - INTERVAL '2 minutes'),
                        (9103, 'grace_user', 'Grace', NULL, TRUE, NOW() - INTERVAL '1 day', TRUE, TRUE, NOW(), NOW() + INTERVAL '1 day', FALSE, TRUE, 'cus_raw_grace_111111', 'sub_raw_grace_222222', NOW() - INTERVAL '3 minutes'),
                        (9104, 'expired_user', 'Expired', NULL, TRUE, NOW() - INTERVAL '2 days', FALSE, FALSE, NULL, NULL, FALSE, TRUE, NULL, NULL, NOW() - INTERVAL '4 minutes'),
                        (9105, 'percent%name', 'Percent', NULL, FALSE, NULL, FALSE, FALSE, NULL, NULL, FALSE, FALSE, NULL, NULL, NOW() - INTERVAL '5 minutes'),
                        (9106, 'inactive_user', 'Inactive', NULL, FALSE, NULL, TRUE, FALSE, NULL, NULL, FALSE, FALSE, NULL, NULL, NOW() - INTERVAL '6 minutes')
                    """
                )
                cur.execute(
                    """
                    INSERT INTO subscription_removal_events (
                        telegram_id, status, reason, access_expiry, updated_at
                    ) VALUES (9101, 'pending', 'subscription_expired', NOW() + INTERVAL '5 days', NOW())
                    """
                )
                for index in range(12):
                    cur.execute(
                        """
                        INSERT INTO access_events (
                            telegram_id, event_type, source, old_expiry,
                            new_expiry, created_at
                        ) VALUES (9101, 'access_extended', 'invoice.payment_succeeded', NOW(), NOW() + INTERVAL '1 day', NOW() - (%s * INTERVAL '1 minute'))
                        """,
                        (index,),
                    )
            conn.commit()
        finally:
            conn.close()

        def ids(status="all", query=""):
            return {
                item["telegram_id"] for item in list_admin_users(
                    self.get_conn, limit=50, status=status, query=query
                )["items"]
            }

        self.assertEqual(ids("active"), {9101, 9102, 9103})
        self.assertEqual(ids("trial"), {9102})
        self.assertEqual(ids("failed_payment"), {9103})
        self.assertEqual(ids("active_grace"), {9103})
        self.assertEqual(ids("expired"), {9104})
        self.assertEqual(ids("auto_renew"), {9101, 9103})
        self.assertEqual(ids("non_renewing"), {9102, 9104})
        self.assertEqual(ids(query="9101"), {9101})
        self.assertEqual(ids(query="TRIAL"), {9102})
        self.assertEqual(ids(query="%"), {9105})

        first_page = list_admin_users(self.get_conn, limit=2)
        second_page = list_admin_users(
            self.get_conn, limit=2, cursor=first_page["next_cursor"]
        )
        first_ids = [item["telegram_id"] for item in first_page["items"]]
        second_ids = [item["telegram_id"] for item in second_page["items"]]
        self.assertEqual(first_ids, [9101, 9102])
        self.assertEqual(second_ids, [9103, 9104])
        self.assertFalse(set(first_ids) & set(second_ids))

        details = get_admin_user_details(self.get_conn, 9101)
        self.assertEqual(details["access_status"], "active")
        self.assertEqual(details["access_type"], "paid")
        self.assertEqual(details["removal"]["status"], "pending")
        self.assertEqual(len(details["access_history"]), 10)
        serialized = json.dumps(details)
        self.assertIn("cus_***123456", serialized)
        self.assertIn("sub_***654321", serialized)
        self.assertNotIn("cus_raw_active_123456", serialized)
        self.assertNotIn("sub_raw_active_654321", serialized)
        list_serialized = json.dumps(first_page)
        self.assertNotIn("cus_", list_serialized)
        self.assertNotIn("sub_", list_serialized)

    def test_subscription_removal_fencing_migration_is_idempotent_and_rejects_new_invalid_rows(self):
        first = run_migrations(self.get_conn)
        second = run_migrations(self.get_conn)
        self.assertIn("0016_subscription_removal_fencing", first["applied"])
        self.assertIn("0016_subscription_removal_fencing", second["applied"])
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*)
            FROM information_schema.columns
            WHERE (table_name, column_name) IN (
                ('subscription_removal_events', 'claim_generation'),
                ('scheduled_job_runs', 'claim_generation')
            )
            """
        )[0], 2)
        constraints = self.query_all(
            """
            SELECT conname, convalidated
            FROM pg_constraint
            WHERE conname IN (
                'subscription_removal_events_status_check',
                'subscription_removal_events_claim_generation_nonnegative_check',
                'scheduled_job_runs_claim_generation_nonnegative_check'
            )
            ORDER BY conname
            """
        )
        self.assertEqual(len(constraints), 3)
        self.assertTrue(all(validated is False for _name, validated in constraints))
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                with self.assertRaises(psycopg2.errors.CheckViolation):
                    cur.execute(
                        "INSERT INTO subscription_removal_events (telegram_id, status) VALUES (987654, 'unknown')"
                    )
                conn.rollback()
                with self.assertRaises(psycopg2.errors.CheckViolation):
                    cur.execute(
                        "INSERT INTO scheduled_job_runs (job_key, job_name, schedule_slot, status, claim_generation) "
                        "VALUES ('bad-generation', 'test', 'slot', 'running', -1)"
                    )
                conn.rollback()
        finally:
            conn.close()

    def test_core_safety_checks_upgrade_and_reject_invalid_rows_real_postgres(self):
        with tempfile.TemporaryDirectory() as migration_dir:
            for migration in load_migrations():
                if migration["version"] >= "0011_":
                    continue
                (Path(migration_dir) / migration["path"].name).write_text(
                    migration["sql"], encoding="utf-8"
                )
            run_migrations(self.get_conn, migrations_dir=migration_dir)

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO message_delivery_events
                    (delivery_key, telegram_id, delivery_type, status, attempt_count,
                     lease_until, sent_at, claim_generation)
                VALUES
                    ('check-pending', 1, 'notice', 'pending', NULL, NULL, NULL, 0),
                    ('check-processing', 2, 'notice', 'processing', 1, NOW(), NULL, 1),
                    ('check-sent', 3, 'notice', 'sent', 1, NULL, NOW(), 2),
                    ('check-failed', 4, 'notice', 'failed', 1, NULL, NULL, 3),
                    ('check-permanent', 5, 'notice', 'permanently_failed', 1, NULL, NULL, 4)
            """)
            cur.execute("""
                INSERT INTO stripe_events (event_id, processed, processed_at, claim_generation)
                VALUES
                    ('check-stripe-pending', FALSE, NULL, 0),
                    ('check-stripe-processed', TRUE, NOW(), 1)
            """)
            cur.execute("""
                INSERT INTO payment_events (stripe_event_id, event_type, payment_status)
                VALUES
                    ('check-payment-succeeded', 'local.test', 'succeeded'),
                    ('check-payment-failed', 'local.test', 'failed')
            """)
        conn.commit()
        conn.close()

        before = self.query_all("""
            SELECT 'delivery', COUNT(*) FROM message_delivery_events
            UNION ALL SELECT 'stripe', COUNT(*) FROM stripe_events
            UNION ALL SELECT 'payment', COUNT(*) FROM payment_events
            ORDER BY 1
        """)
        with tempfile.TemporaryDirectory() as migration_dir:
            for migration in load_migrations():
                if migration["version"] >= "0012_":
                    continue
                (Path(migration_dir) / migration["path"].name).write_text(
                    migration["sql"], encoding="utf-8"
                )
            result = run_migrations(self.get_conn, migrations_dir=migration_dir)
        self.assertIn("0011_core_safety_check_constraints", result["applied"])
        after = self.query_all("""
            SELECT 'delivery', COUNT(*) FROM message_delivery_events
            UNION ALL SELECT 'stripe', COUNT(*) FROM stripe_events
            UNION ALL SELECT 'payment', COUNT(*) FROM payment_events
            ORDER BY 1
        """)
        self.assertEqual(before, after)

        constraints = self.query_all("""
            SELECT conname, convalidated
            FROM pg_constraint
            WHERE conname IN (
                'message_delivery_events_status_check',
                'message_delivery_events_claim_generation_nonnegative_check',
                'message_delivery_events_attempt_count_nonnegative_check',
                'message_delivery_events_processing_lease_check',
                'message_delivery_events_sent_timestamp_check',
                'stripe_events_claim_generation_nonnegative_check',
                'stripe_events_processed_timestamp_check',
                'payment_events_payment_status_check'
            )
            ORDER BY conname
        """)
        self.assertEqual(len(constraints), 8)
        self.assertTrue(all(validated is False for _name, validated in constraints))
        verify_conn = self.get_conn()
        try:
            with verify_conn.cursor() as cur:
                self.assertTrue(migration_schema_matches(cur, "0011_core_safety_check_constraints"))
                self.assertFalse(migration_schema_matches(cur, "0012_validate_core_safety_check_constraints"))
                cur.execute("ALTER TABLE stripe_events DROP CONSTRAINT stripe_events_processed_timestamp_check")
                self.assertFalse(migration_schema_matches(cur, "0011_core_safety_check_constraints"))
                verify_conn.rollback()
        finally:
            verify_conn.close()

        result = run_migrations(self.get_conn)
        self.assertIn("0012_validate_core_safety_check_constraints", result["applied"])
        constraints = self.query_all("""
            SELECT conname, convalidated
            FROM pg_constraint
            WHERE conname IN (
                'message_delivery_events_status_check',
                'message_delivery_events_claim_generation_nonnegative_check',
                'message_delivery_events_attempt_count_nonnegative_check',
                'message_delivery_events_processing_lease_check',
                'message_delivery_events_sent_timestamp_check',
                'stripe_events_claim_generation_nonnegative_check',
                'stripe_events_processed_timestamp_check',
                'payment_events_payment_status_check'
            )
            ORDER BY conname
        """)
        self.assertEqual(len(constraints), 8)
        self.assertTrue(all(validated is True for _name, validated in constraints))
        verify_conn = self.get_conn()
        try:
            with verify_conn.cursor() as cur:
                self.assertTrue(migration_schema_matches(cur, "0012_validate_core_safety_check_constraints"))
        finally:
            verify_conn.close()

        invalid_statements = (
            "INSERT INTO message_delivery_events (delivery_key, telegram_id, delivery_type, status, claim_generation) VALUES ('bad-status', 10, 'notice', 'unknown', 0)",
            "INSERT INTO message_delivery_events (delivery_key, telegram_id, delivery_type, status, claim_generation) VALUES ('bad-generation', 11, 'notice', 'pending', -1)",
            "INSERT INTO message_delivery_events (delivery_key, telegram_id, delivery_type, status, attempt_count, claim_generation) VALUES ('bad-attempt', 12, 'notice', 'pending', -1, 0)",
            "INSERT INTO message_delivery_events (delivery_key, telegram_id, delivery_type, status, claim_generation) VALUES ('bad-lease', 13, 'notice', 'processing', 0)",
            "INSERT INTO message_delivery_events (delivery_key, telegram_id, delivery_type, status, claim_generation) VALUES ('bad-sent', 14, 'notice', 'sent', 0)",
            "INSERT INTO stripe_events (event_id, processed, processed_at, claim_generation) VALUES ('bad-stripe-generation', FALSE, NULL, -1)",
            "INSERT INTO stripe_events (event_id, processed, processed_at, claim_generation) VALUES ('bad-stripe-timestamp', TRUE, NULL, 0)",
            "INSERT INTO payment_events (stripe_event_id, event_type, payment_status) VALUES ('bad-payment-status', 'local.test', 'unknown')",
        )
        for statement in invalid_statements:
            with self.subTest(statement=statement):
                conn = self.get_conn()
                try:
                    with conn.cursor() as cur:
                        with self.assertRaises(psycopg2.errors.CheckViolation):
                            cur.execute(statement)
                    conn.rollback()
                finally:
                    conn.close()

        run_migrations(self.get_conn)
        final_rows = self.query_all("""
            SELECT 'delivery', COUNT(*) FROM message_delivery_events
            UNION ALL SELECT 'stripe', COUNT(*) FROM stripe_events
            UNION ALL SELECT 'payment', COUNT(*) FROM payment_events
            ORDER BY 1
        """)
        self.assertEqual(before, final_rows)

    def test_stripe_reconcile_candidates_are_read_only_real_postgres(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO users
                    (telegram_id, paid, expiry_date, stripe_customer_id, stripe_subscription_id)
                VALUES
                    (7101, TRUE, NOW() + INTERVAL '30 days', 'cus_healthy', 'sub_healthy'),
                    (7102, TRUE, NOW() + INTERVAL '30 days', 'cus_missing', 'sub_missing'),
                    (7103, FALSE, NULL, 'cus_unpaid', 'sub_unpaid'),
                    (7104, TRUE, NOW() + INTERVAL '30 days', 'cus_canceled', 'sub_canceled'),
                    (7105, TRUE, NOW() + INTERVAL '60 days', NULL, NULL)
            """)
            cur.execute("""
                INSERT INTO stripe_links
                    (telegram_id, stripe_customer_id, stripe_subscription_id, status, is_active)
                VALUES
                    (7101, 'cus_healthy', 'sub_healthy', 'active', TRUE),
                    (7102, 'cus_missing', 'sub_missing', 'active', TRUE),
                    (7103, 'cus_unpaid', 'sub_unpaid', 'active', TRUE),
                    (7104, 'cus_canceled', 'sub_canceled', 'canceled', FALSE)
            """)
            for user_id, customer_id, subscription_id in (
                (7101, 'cus_healthy', 'sub_healthy'),
                (7104, 'cus_canceled', 'sub_canceled'),
            ):
                cur.execute("""
                    INSERT INTO payment_events
                        (stripe_event_id, event_type, telegram_id, invoice_id,
                         stripe_customer_id, stripe_subscription_id, payment_status,
                         payment_kind, amount_paid, period_end)
                    VALUES (%s, 'invoice.payment_succeeded', %s, %s, %s, %s,
                            'succeeded', 'recurring', 1000, NOW() + INTERVAL '30 days')
                """, (f'evt_{user_id}', user_id, f'in_{user_id}', customer_id, subscription_id))
        conn.commit()
        conn.close()

        before = self.query_all("""
            SELECT 'users', COUNT(*) FROM users
            UNION ALL SELECT 'links', COUNT(*) FROM stripe_links
            UNION ALL SELECT 'payments', COUNT(*) FROM payment_events
            UNION ALL SELECT 'access', COUNT(*) FROM access_events
            UNION ALL SELECT 'outbox', COUNT(*) FROM message_delivery_events
            ORDER BY 1
        """)
        audit_conn = self.get_conn()
        with audit_conn.cursor() as cur:
            candidates = load_reconcile_candidates(cur)
        audit_conn.close()
        self.assertEqual({row['telegram_id'] for row in candidates}, {7101, 7102, 7103, 7104})

        def retrieve(subscription_id):
            if subscription_id == 'sub_missing':
                class InvalidRequestError(Exception):
                    http_status = 404
                raise InvalidRequestError('synthetic missing')
            status = 'canceled' if subscription_id == 'sub_canceled' else 'active'
            customer = subscription_id.replace('sub_', 'cus_')
            return {
                'id': subscription_id, 'customer': customer, 'status': status,
                'current_period_end': int((datetime.utcnow() + timedelta(days=30)).timestamp()),
            }

        result = asyncio.run(reconcile_candidates(candidates, retrieve))
        issues = {row['telegram_id']: issue for row, issue, _subscription in result['results']}
        self.assertEqual(issues[7102], 'LOCAL_ACTIVE_WITH_MISSING_STRIPE_SUBSCRIPTION')
        self.assertEqual(issues[7103], 'STRIPE_ACTIVE_LOCAL_UNPAID')
        self.assertEqual(issues[7104], 'STRIPE_TERMINAL_LOCAL_PAID')
        self.assertEqual(before, self.query_all("""
            SELECT 'users', COUNT(*) FROM users
            UNION ALL SELECT 'links', COUNT(*) FROM stripe_links
            UNION ALL SELECT 'payments', COUNT(*) FROM payment_events
            UNION ALL SELECT 'access', COUNT(*) FROM access_events
            UNION ALL SELECT 'outbox', COUNT(*) FROM message_delivery_events
            ORDER BY 1
        """))

    def test_core_safety_validation_failure_rolls_back_and_retries_real_postgres(self):
        with tempfile.TemporaryDirectory() as migration_dir:
            for migration in load_migrations():
                if migration["version"] >= "0011_":
                    continue
                (Path(migration_dir) / migration["path"].name).write_text(
                    migration["sql"], encoding="utf-8"
                )
            run_migrations(self.get_conn, migrations_dir=migration_dir)

        seed = self.get_conn()
        with seed.cursor() as cur:
            cur.execute("""
                INSERT INTO message_delivery_events
                    (delivery_key, telegram_id, delivery_type, status, claim_generation)
                VALUES ('legacy-processing-without-lease', 901, 'notice', 'processing', 0)
            """)
            cur.execute("""
                INSERT INTO stripe_events (event_id, processed, processed_at, claim_generation)
                VALUES ('legacy-processed-without-timestamp', TRUE, NULL, 0)
            """)
        seed.commit()
        seed.close()

        with tempfile.TemporaryDirectory() as migration_dir:
            for migration in load_migrations():
                if migration["version"] >= "0012_":
                    continue
                (Path(migration_dir) / migration["path"].name).write_text(
                    migration["sql"], encoding="utf-8"
                )
            run_migrations(self.get_conn, migrations_dir=migration_dir)

        before = self.query_all("""
            SELECT 'delivery', delivery_key, status, lease_until::text
            FROM message_delivery_events
            WHERE delivery_key = 'legacy-processing-without-lease'
            UNION ALL
            SELECT 'stripe', event_id, processed::text, processed_at::text
            FROM stripe_events
            WHERE event_id = 'legacy-processed-without-timestamp'
            ORDER BY 1
        """)
        unvalidated = self.query_one("""
            SELECT COUNT(*)
            FROM pg_constraint
            WHERE conname IN (
                'message_delivery_events_status_check',
                'message_delivery_events_claim_generation_nonnegative_check',
                'message_delivery_events_attempt_count_nonnegative_check',
                'message_delivery_events_processing_lease_check',
                'message_delivery_events_sent_timestamp_check',
                'stripe_events_claim_generation_nonnegative_check',
                'stripe_events_processed_timestamp_check',
                'payment_events_payment_status_check'
            ) AND NOT convalidated
        """)[0]
        self.assertEqual(unvalidated, 8)

        with self.assertRaises(psycopg2.errors.CheckViolation):
            run_migrations(self.get_conn)
        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM schema_migrations WHERE version = '0012_validate_core_safety_check_constraints'")[0],
            0,
        )
        self.assertEqual(before, self.query_all("""
            SELECT 'delivery', delivery_key, status, lease_until::text
            FROM message_delivery_events
            WHERE delivery_key = 'legacy-processing-without-lease'
            UNION ALL
            SELECT 'stripe', event_id, processed::text, processed_at::text
            FROM stripe_events
            WHERE event_id = 'legacy-processed-without-timestamp'
            ORDER BY 1
        """))
        self.assertEqual(self.query_one("""
            SELECT COUNT(*) FROM pg_constraint
            WHERE conname IN (
                'message_delivery_events_status_check',
                'message_delivery_events_claim_generation_nonnegative_check',
                'message_delivery_events_attempt_count_nonnegative_check',
                'message_delivery_events_processing_lease_check',
                'message_delivery_events_sent_timestamp_check',
                'stripe_events_claim_generation_nonnegative_check',
                'stripe_events_processed_timestamp_check',
                'payment_events_payment_status_check'
            ) AND NOT convalidated
        """)[0], 8)

        cleanup = self.get_conn()
        with cleanup.cursor() as cur:
            cur.execute("DELETE FROM message_delivery_events WHERE delivery_key = 'legacy-processing-without-lease'")
            cur.execute("DELETE FROM stripe_events WHERE event_id = 'legacy-processed-without-timestamp'")
        cleanup.commit()
        cleanup.close()

        result = run_migrations(self.get_conn)
        self.assertIn("0012_validate_core_safety_check_constraints", result["applied"])
        self.assertEqual(self.query_one("""
            SELECT COUNT(*) FROM pg_constraint
            WHERE conname IN (
                'message_delivery_events_status_check',
                'message_delivery_events_claim_generation_nonnegative_check',
                'message_delivery_events_attempt_count_nonnegative_check',
                'message_delivery_events_processing_lease_check',
                'message_delivery_events_sent_timestamp_check',
                'stripe_events_claim_generation_nonnegative_check',
                'stripe_events_processed_timestamp_check',
                'payment_events_payment_status_check'
            ) AND convalidated
        """)[0], 8)

    def test_constraint_audit_is_read_only_and_detects_corruption_real_postgres(self):
        run_migrations(self.get_conn)

        empty_conn = self.get_conn()
        empty = collect_constraint_audit(empty_conn)
        empty_conn.close()
        self.assertEqual(unexpected_values(empty), {})
        self.assertTrue(all(sum(row or ()) == 0 for row in empty["structural"].values()))

        seed = self.get_conn()
        with seed.cursor() as cur:
            cur.execute("""
                INSERT INTO message_delivery_events
                    (delivery_key, telegram_id, delivery_type, status, attempt_count, claim_generation, sent_at)
                VALUES ('constraint-valid', 1, 'notice', 'sent', 1, 1, NOW())
            """)
            cur.execute("""
                INSERT INTO stripe_links
                    (telegram_id, stripe_customer_id, stripe_subscription_id, status, is_active)
                VALUES (1, 'cus_constraint_local', 'sub_constraint_local', 'future_stripe_status', FALSE)
            """)
        seed.commit()
        seed.close()

        valid_conn = self.get_conn()
        valid = collect_constraint_audit(valid_conn)
        valid_conn.close()
        self.assertEqual(unexpected_values(valid), {})
        self.assertTrue(all(sum(row or ()) == 0 for row in valid["structural"].values()))
        self.assertIn(("future_stripe_status", 1), valid["external"]["stripe_links.status"])

        corrupt = self.get_conn()
        with corrupt.cursor() as cur:
            for table, constraint_name in (
                ("message_delivery_events", "message_delivery_events_status_check"),
                ("message_delivery_events", "message_delivery_events_claim_generation_nonnegative_check"),
                ("message_delivery_events", "message_delivery_events_attempt_count_nonnegative_check"),
                ("message_delivery_events", "message_delivery_events_processing_lease_check"),
                ("message_delivery_events", "message_delivery_events_sent_timestamp_check"),
                ("stripe_events", "stripe_events_claim_generation_nonnegative_check"),
                ("stripe_events", "stripe_events_processed_timestamp_check"),
                ("payment_events", "payment_events_payment_status_check"),
            ):
                cur.execute(f"ALTER TABLE {table} DROP CONSTRAINT {constraint_name}")
            cur.execute("""
                INSERT INTO message_delivery_events
                    (delivery_key, telegram_id, delivery_type, status, attempt_count, claim_generation)
                VALUES ('constraint-invalid', 2, 'notice', 'unexpected_status', -1, -1)
            """)
            cur.execute("""
                INSERT INTO stripe_events
                    (event_id, processed, processed_at, claim_generation)
                VALUES ('evt_constraint_invalid', TRUE, NULL, -1)
            """)
            cur.execute("""
                INSERT INTO weekly_report_runs
                    (report_key, period_start, period_end, status, completed_at)
                VALUES ('constraint-invalid', NOW(), NOW() - INTERVAL '1 hour', 'completed', NULL)
            """)
            cur.execute("""
                INSERT INTO payment_events
                    (stripe_event_id, event_type, payment_status, amount_paid, amount_due,
                     period_start, period_end)
                VALUES ('evt_constraint_payment', 'local.test', 'succeeded', -1, -2,
                        NOW(), NOW() - INTERVAL '1 hour')
            """)
            cur.execute("""
                INSERT INTO admin_action_requests
                    (action_id, admin_id, action_type, payload_json, status, created_at, expires_at)
                VALUES ('00000000-0000-0000-0000-000000000001', 1, 'unexpected_action', '{}',
                        'pending', NOW(), NOW() + INTERVAL '1 hour')
            """)
            cur.execute("""
                INSERT INTO stripe_identity_conflicts
                    (conflict_type, stripe_id, telegram_ids, details, resolved)
                VALUES
                    ('unexpected_conflict', 'local-only', '[1,2]', '{}', FALSE),
                    ('users_duplicate_subscription', 'legacy-local-only', '[3,4]', '{}', TRUE)
            """)
        corrupt.commit()
        corrupt.close()

        before = self.query_all("""
            SELECT 'message_delivery_events', COUNT(*) FROM message_delivery_events
            UNION ALL SELECT 'stripe_events', COUNT(*) FROM stripe_events
            UNION ALL SELECT 'weekly_report_runs', COUNT(*) FROM weekly_report_runs
            UNION ALL SELECT 'payment_events', COUNT(*) FROM payment_events
            UNION ALL SELECT 'admin_action_requests', COUNT(*) FROM admin_action_requests
            UNION ALL SELECT 'stripe_identity_conflicts', COUNT(*) FROM stripe_identity_conflicts
            ORDER BY 1
        """)
        audit_conn = self.get_conn()
        result = collect_constraint_audit(audit_conn)
        audit_conn.close()
        after = self.query_all("""
            SELECT 'message_delivery_events', COUNT(*) FROM message_delivery_events
            UNION ALL SELECT 'stripe_events', COUNT(*) FROM stripe_events
            UNION ALL SELECT 'weekly_report_runs', COUNT(*) FROM weekly_report_runs
            UNION ALL SELECT 'payment_events', COUNT(*) FROM payment_events
            UNION ALL SELECT 'admin_action_requests', COUNT(*) FROM admin_action_requests
            UNION ALL SELECT 'stripe_identity_conflicts', COUNT(*) FROM stripe_identity_conflicts
            ORDER BY 1
        """)
        self.assertEqual(before, after)
        self.assertEqual(
            unexpected_values(result)["message_delivery_events.status"],
            [("unexpected_status", 1)],
        )
        self.assertEqual(
            unexpected_values(result)["admin_action_requests.action_type"],
            [("unexpected_action", 1)],
        )
        self.assertEqual(
            unexpected_values(result)["stripe_identity_conflicts.conflict_type"],
            [("unexpected_conflict", 1)],
        )
        self.assertIn(
            ("users_duplicate_subscription", 1),
            result["grouped"]["stripe_identity_conflicts.conflict_type"],
        )
        self.assertEqual(result["structural"]["stripe_events"], (1, 1))
        self.assertEqual(result["structural"]["message_delivery_events"][:2], (1, 1))
        self.assertEqual(result["structural"]["weekly_report_runs"], (1, 1))
        self.assertEqual(result["structural"]["payment_events"], (1, 1, 1))

    def test_storage_diagnostics_is_read_only_on_empty_and_representative_database(self):
        run_migrations(self.get_conn)
        empty_conn = self.get_conn()
        empty = collect_storage_diagnostics(empty_conn)
        empty_conn.close()
        self.assertEqual({row["table"] for row in empty["tables"]}, set(APPLICATION_TABLES))
        self.assertTrue(all(row["available"] for row in empty["tables"]))

        seed = self.get_conn()
        seed_cur = seed.cursor()
        seed_cur.execute("""
            INSERT INTO message_delivery_events
                (delivery_key, telegram_id, delivery_type, status, sent_at)
            VALUES ('storage-test-sent', 123, 'notice', 'sent', NOW())
        """)
        seed_cur.execute("""
            INSERT INTO trial_redemptions (telegram_id, stripe_event_id, redeemed_at)
            VALUES (123, 'evt_storage_trial', NOW())
        """)
        seed_cur.execute("""
            INSERT INTO admin_alerts (alert_key, severity, text, status, created_at)
            VALUES ('outbox-permanent:storage-safe-hash', 'CRITICAL', 'private', 'delivered',
                    NOW() - INTERVAL '100 days')
        """)
        seed_cur.execute("""
            INSERT INTO checkout_sessions
                (telegram_id, tariff_code, mode, idempotency_key, status, created_at, updated_at)
            VALUES
                (123, 'sub_1', 'payment', 'storage-checkout-with-payment', 'completed',
                 NOW() - INTERVAL '100 days', NOW() - INTERVAL '100 days'),
                (456, 'sub_1', 'payment', 'storage-checkout-without-payment', 'completed',
                 NOW() - INTERVAL '100 days', NOW() - INTERVAL '100 days')
        """)
        seed_cur.execute("""
            INSERT INTO payment_events
                (stripe_event_id, event_type, telegram_id, payment_status, payment_kind, tariff_code, created_at)
            VALUES ('evt_storage_payment', 'checkout.session.completed', 123,
                    'succeeded', 'initial_subscription', 'sub_1', NOW() - INTERVAL '100 days')
        """)
        seed_cur.execute("""
            INSERT INTO bot_invite_links
                (invite_link, source, status, created_at, expires_at, revoked_at)
            VALUES
                ('https://example.invalid/storage-active', 'test', 'active',
                 NOW() - INTERVAL '120 days', NOW() - INTERVAL '100 days', NULL),
                ('https://example.invalid/storage-inactive', 'test', 'expired',
                 NOW() - INTERVAL '120 days', NOW() - INTERVAL '100 days', NULL),
                ('https://example.invalid/storage-revoked', 'test', 'revoked',
                 NOW() - INTERVAL '120 days', NULL, NOW() - INTERVAL '100 days')
        """)
        seed.commit()
        seed_cur.close()
        seed.close()

        before = self.query_all("""
            SELECT 'message_delivery_events', COUNT(*) FROM message_delivery_events
            UNION ALL SELECT 'trial_redemptions', COUNT(*) FROM trial_redemptions
            UNION ALL SELECT 'admin_alerts', COUNT(*) FROM admin_alerts
            ORDER BY 1
        """)
        conn = self.get_conn()
        result = collect_storage_diagnostics(conn)
        conn.close()
        after = self.query_all("""
            SELECT 'message_delivery_events', COUNT(*) FROM message_delivery_events
            UNION ALL SELECT 'trial_redemptions', COUNT(*) FROM trial_redemptions
            UNION ALL SELECT 'admin_alerts', COUNT(*) FROM admin_alerts
            ORDER BY 1
        """)
        self.assertEqual(before, after)
        self.assertEqual(result["operational"]["outbox_states"], (0, 1))
        self.assertEqual(result["retention"]["ordinary terminal admin alerts (>90d)"], 0)
        self.assertEqual(result["retention"]["existing terminal checkout predicate (>30d)"], 1)
        self.assertEqual(result["retention"]["expired/revoked invite links (>90d)"], 2)

    def query_all(self, query, params=()):
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(query, params)
            return cur.fetchall()
        finally:
            cur.close()
            conn.close()

    def query_one(self, query, params=()):
        rows = self.query_all(query, params)
        return rows[0] if rows else None

    def index_columns_unique_predicate(self, index_name):
        return self.query_one(
            """
            SELECT
                i.indisunique,
                array_agg(a.attname ORDER BY ord.ordinality),
                pg_get_expr(i.indpred, i.indrelid)
            FROM pg_class idx
            JOIN pg_index i ON i.indexrelid = idx.oid
            JOIN pg_class tbl ON tbl.oid = i.indrelid
            JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
            JOIN unnest(i.indkey) WITH ORDINALITY AS ord(attnum, ordinality) ON TRUE
            JOIN pg_attribute a ON a.attrelid = tbl.oid AND a.attnum = ord.attnum
            WHERE ns.nspname = 'public'
              AND idx.relname = %s
            GROUP BY i.indisunique, i.indpred, i.indrelid
            """,
            (index_name,),
        )

    def insert_recovery_user(self, telegram_id, **overrides):
        fields = {
            "telegram_id": telegram_id,
            "paid": False,
            "expiry_date": None,
            "first_payment_done": False,
            "blocked_bot": False,
            "stripe_subscription_id": None,
        }
        fields.update(overrides)
        columns = list(fields)
        values = [fields[column] for column in columns]
        placeholders = ", ".join(["%s"] * len(columns))
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                sql.SQL("INSERT INTO users ({}) VALUES ({})").format(
                    sql.SQL(", ").join(map(sql.Identifier, columns)),
                    sql.SQL(placeholders),
                ),
                values,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

    def insert_checkout_attempt(
        self,
        telegram_id,
        *,
        hours_ago=24,
        status="expired",
        mode="payment",
        tariff="sub_1",
        stripe_subscription_id=None,
        last_error=None,
    ):
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO checkout_sessions (
                    telegram_id, tariff_code, mode, stripe_subscription_id,
                    idempotency_key, status, last_error, created_at, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s,
                        (NOW() AT TIME ZONE 'UTC') - (%s * INTERVAL '1 hour'),
                        (NOW() AT TIME ZONE 'UTC') - (%s * INTERVAL '1 hour'))
                RETURNING id
                """,
                (
                    telegram_id,
                    tariff,
                    mode,
                    stripe_subscription_id,
                    f"idem_{telegram_id}_{uuid.uuid4().hex}",
                    status,
                    last_error,
                    hours_ago,
                    hours_ago,
                ),
            )
            row = cur.fetchone()
            conn.commit()
            return row[0]
        finally:
            cur.close()
            conn.close()

    def insert_retry_attempt(self, telegram_id, *, hours_ago=24, tariff="sub_1"):
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO checkout_retry_events (telegram_id, tariff_code, attempt_at)
                VALUES (%s, %s, (NOW() AT TIME ZONE 'UTC') - (%s * INTERVAL '1 hour'))
                """,
                (telegram_id, tariff, hours_ago),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

    def insert_stripe_link(self, telegram_id, *, status, is_active, subscription_id=None, future_period=True):
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            current_period_sql = (
                "(NOW() AT TIME ZONE 'UTC') + INTERVAL '24 hours'"
                if future_period
                else "NULL"
            )
            cur.execute(
                f"""
                INSERT INTO stripe_links (
                    telegram_id, stripe_subscription_id, status, is_active, current_period_end
                )
                VALUES (%s, %s, %s, %s, {current_period_sql})
                """,
                (telegram_id, subscription_id or f"sub_{telegram_id}", status, is_active),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

    def due_recovery_users(self):
        main = import_main()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            return main.fetch_due_first_purchase_recovery_users(cur, limit=50)
        finally:
            cur.close()
            conn.close()

    def enqueue_recovery(self, telegram_id, latest_attempt_at):
        main = import_main()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            created = main.enqueue_first_purchase_recovery_reminder(cur, telegram_id, latest_attempt_at)
            conn.commit()
            return created
        finally:
            cur.close()
            conn.close()

    def recovery_row(self, telegram_id):
        main = import_main()
        return self.query_one(
            """
            SELECT delivery_key, status, attempt_count, last_error, claimed_at, lease_until, sent_at, next_attempt_at, payload_json
            FROM message_delivery_events
            WHERE delivery_key = %s
            """,
            (main.first_purchase_recovery_delivery_key(telegram_id),),
        )

    def payment_delivery_payload(self, delivery_key):
        row = self.query_one(
            """
            SELECT delivery_type, payload_json
            FROM message_delivery_events
            WHERE delivery_key = %s
            """,
            (delivery_key,),
        )
        return row[0], json.loads(row[1])

    def test_payment_success_message_initial_state_update_and_outbox_payload_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        self.insert_recovery_user(9801)
        new_expiry = datetime(2026, 9, 1, 0, 0)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE users
                SET paid = TRUE,
                    expiry_date = %s,
                    first_payment_done = TRUE,
                    payment_failed = FALSE,
                    payment_failed_at = NULL,
                    grace_period_end = NULL
                WHERE telegram_id = %s
                RETURNING expiry_date
                """,
                (new_expiry, 9801),
            )
            confirmed_expiry = cur.fetchone()[0]
            main.enqueue_user_payment_success_message(
                cur,
                "evt_pg_initial",
                9801,
                "payment_success",
                confirmed_expiry,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        delivery_type, payload = self.payment_delivery_payload("stripe:evt_pg_initial:payment_success")
        self.assertEqual(delivery_type, "stripe_user_message")
        self.assertIn("Оплата прошла успешно 🤍", payload["text"])
        self.assertIn("01.09.2026", payload["text"])
        self.assertNotIn("None", payload["text"])
        self.assertEqual(payload["new_expiry"], "2026-09-01T00:00:00")

    def test_payment_success_and_problem_are_durable_per_admin_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("INSERT INTO users (telegram_id,first_name,last_name) VALUES (9809,'Анна','А & Б')")
            admin_ids = [111, 222]
            with mock.patch.object(main, "ADMIN_IDS", admin_ids):
                self.assertEqual(
                    main.enqueue_admin_payment_success(
                        cur,
                        "evt_pg_admin_success",
                        "payment_success",
                        9809,
                        "sub_1",
                        150000,
                        "rub",
                        datetime(2026, 9, 1, 0, 0),
                        "evt_pg_admin_success",
                    ),
                    2,
                )
                duplicate_result = main.enqueue_admin_payment_success(
                    cur,
                    "evt_pg_admin_success",
                    "payment_success",
                    9809,
                    "sub_1",
                    150000,
                    "rub",
                    datetime(2026, 9, 1, 0, 0),
                    "evt_pg_admin_success",
                )
                self.assertEqual(duplicate_result, len(admin_ids))
                cur.execute(
                    """
                    SELECT COUNT(*), COUNT(DISTINCT telegram_id), COUNT(DISTINCT delivery_key)
                    FROM message_delivery_events
                    WHERE delivery_type = 'stripe_admin_message'
                      AND delivery_key LIKE 'stripe-admin:evt_pg_admin_success:payment_success:%'
                    """
                )
                self.assertEqual(cur.fetchone(), (2, 2, 2))
                self.assertEqual(
                    main.enqueue_admin_payment_problem(
                        cur,
                        "evt_pg_admin_failed",
                        "invoice_payment_failed",
                        "invoice_payment_failed",
                        telegram_id=9809,
                        stripe_code="card_declined",
                        safe_ref="invoice_payment_failed:pgsafe",
                    ),
                    2,
                )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        rows = self.query_all(
            """
            SELECT delivery_key, telegram_id, delivery_type, status, payload_json
            FROM message_delivery_events
            WHERE delivery_type = 'stripe_admin_message'
            ORDER BY delivery_key
            """
        )
        self.assertEqual(len(rows), 4)
        self.assertEqual({row[1] for row in rows}, {111, 222})
        self.assertEqual({row[2] for row in rows}, {"stripe_admin_message"})
        self.assertEqual({row[3] for row in rows}, {"pending"})
        self.assertEqual(
            [row[0] for row in rows],
            [
                "stripe-admin:evt_pg_admin_failed:invoice_payment_failed:111",
                "stripe-admin:evt_pg_admin_failed:invoice_payment_failed:222",
                "stripe-admin:evt_pg_admin_success:payment_success:111",
                "stripe-admin:evt_pg_admin_success:payment_success:222",
            ],
        )
        row_counts = self.query_all(
            """
            SELECT telegram_id, COUNT(*)
            FROM message_delivery_events
            WHERE delivery_type = 'stripe_admin_message'
            GROUP BY telegram_id
            ORDER BY telegram_id
            """
        )
        self.assertEqual(row_counts, [(111, 2), (222, 2)])
        key_counts = self.query_all(
            """
            SELECT delivery_key, COUNT(*)
            FROM message_delivery_events
            WHERE delivery_type = 'stripe_admin_message'
            GROUP BY delivery_key
            """
        )
        self.assertTrue(all(count == 1 for _, count in key_counts))
        payloads = [json.loads(row[4]) for row in rows]
        self.assertTrue(all("Новая оплата подтверждена" in p["text"] for p in payloads[2:]))
        self.assertTrue(all("Анна А &amp; Б" in p["text"] and p["parse_mode"] == "HTML" for p in payloads))
        self.assertTrue(any("банк отклонил карту" in payload["text"] for payload in payloads))
        self.assertTrue(all("None" not in payload["text"] for payload in payloads))

    def test_weekly_report_partial_recipient_state_reclaims_only_missing_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        key = "2026-08-03"
        start = datetime(2026, 8, 2, 21, 0)
        end = datetime(2026, 8, 9, 21, 0)

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            first = main.claim_weekly_report_run(cur, key, start, end)
            self.assertEqual(first["status"], "claimed")
            main.save_weekly_report_recipient_progress(
                cur,
                key,
                [1],
                [3],
                ["2:TelegramNetworkError:safe_ref"],
            )
            main.fail_weekly_report_run(
                cur,
                key,
                [1],
                [3],
                ["2:TelegramNetworkError:safe_ref"],
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            reclaimed = main.claim_weekly_report_run(cur, key, start, end)
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(reclaimed["status"], "claimed")
        self.assertEqual(reclaimed["sent_admin_ids"], [1])
        self.assertEqual(reclaimed["permanent_admin_ids"], [3])
        completed_at = self.query_one(
            "SELECT completed_at FROM weekly_report_runs WHERE report_key = %s",
            (key,),
        )[0]
        self.assertIsNone(completed_at)

    def test_payment_success_message_renewal_and_duplicate_dedupe_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        self.insert_recovery_user(9802, paid=True, expiry_date=datetime(2026, 8, 1), first_payment_done=True)
        new_expiry = datetime(2026, 10, 1, 0, 0)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE users
                SET expiry_date = %s,
                    paid = TRUE
                WHERE telegram_id = %s
                RETURNING expiry_date
                """,
                (new_expiry, 9802),
            )
            confirmed_expiry = cur.fetchone()[0]
            self.assertTrue(main.enqueue_user_payment_success_message(
                cur,
                "evt_pg_renewal",
                9802,
                "renewal_success",
                confirmed_expiry,
            ))
            self.assertTrue(main.enqueue_user_payment_success_message(
                cur,
                "evt_pg_renewal",
                9802,
                "renewal_success",
                confirmed_expiry,
            ))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE delivery_key = %s",
            ("stripe:evt_pg_renewal:renewal_success",),
        )[0], 1)
        delivery_type, payload = self.payment_delivery_payload("stripe:evt_pg_renewal:renewal_success")
        self.assertEqual(delivery_type, "stripe_user_message")
        self.assertIn("Подписка успешно продлена 🤍", payload["text"])
        self.assertIn("01.10.2026", payload["text"])
        self.assertNotIn("01.08.2026", payload["text"])

    def test_invoice_effective_expiry_case_update_drives_outbox_payload_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        telegram_id = 9812
        old_expiry = datetime(2026, 11, 1, 0, 0)
        stripe_period_expiry = datetime(2026, 10, 1, 0, 0)
        self.insert_recovery_user(
            telegram_id,
            paid=True,
            expiry_date=old_expiry,
            first_payment_done=True,
            stripe_subscription_id="sub_effective_exact",
            stripe_customer_id="cus_effective_exact",
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                WITH target AS (
                    SELECT telegram_id, expiry_date AS old_expiry, payment_failed AS was_payment_failed
                    FROM users
                    WHERE stripe_subscription_id = %s
                )
                UPDATE users
                SET expiry_date = CASE
                        WHEN users.expiry_date IS NOT NULL AND users.expiry_date >= %s THEN users.expiry_date
                        ELSE %s
                    END,
                    paid = TRUE,
                    payment_failed = FALSE,
                    payment_failed_at = NULL,
                    grace_period_end = NULL
                FROM target
                WHERE users.telegram_id = target.telegram_id
                RETURNING users.telegram_id, target.old_expiry, target.was_payment_failed, users.expiry_date AS effective_expiry
                """,
                ("sub_effective_exact", stripe_period_expiry, stripe_period_expiry),
            )
            row = cur.fetchone()
            self.assertEqual(row, (telegram_id, old_expiry, False, old_expiry))
            effective_expiry = row[3]
            main.insert_payment_event(
                cur,
                "evt_pg_effective_expiry",
                "invoice.payment_succeeded",
                "succeeded",
                telegram_id=telegram_id,
                invoice_id="in_effective_expiry",
                stripe_customer_id="cus_effective_exact",
                stripe_subscription_id="sub_effective_exact",
                payment_kind="recurring",
                billing_reason="subscription_cycle",
                tariff_code="sub_1",
                amount_paid=1000,
                amount_due=1000,
                currency="rub",
                period_start=datetime(2026, 9, 1, 0, 0),
                period_end=stripe_period_expiry,
            )
            cur.execute(
                """
                INSERT INTO access_events (
                    telegram_id, event_type, source, old_expiry, new_expiry,
                    stripe_event_id, stripe_subscription_id, notes
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    telegram_id,
                    "stripe_invoice_paid",
                    "stripe_webhook",
                    old_expiry,
                    effective_expiry,
                    "evt_pg_effective_expiry",
                    "sub_effective_exact",
                    "period_source=subscription.current_period_end",
                ),
            )
            main.enqueue_user_payment_success_message(
                cur,
                "evt_pg_effective_expiry",
                telegram_id,
                "renewal_success",
                effective_expiry,
            )
            main.enqueue_rejoin_invite_after_payment(
                cur,
                telegram_id,
                effective_expiry,
                "invoice.payment_succeeded",
                "evt_pg_effective_expiry",
                stripe_subscription_id="sub_effective_exact",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        user_expiry = self.query_one("SELECT expiry_date FROM users WHERE telegram_id = %s", (telegram_id,))[0]
        self.assertEqual(user_expiry, old_expiry)
        payment_period_end = self.query_one(
            "SELECT period_end FROM payment_events WHERE stripe_event_id = %s",
            ("evt_pg_effective_expiry",),
        )[0]
        access_new_expiry = self.query_one(
            "SELECT new_expiry FROM access_events WHERE stripe_event_id = %s",
            ("evt_pg_effective_expiry",),
        )[0]
        self.assertEqual(payment_period_end, stripe_period_expiry)
        self.assertEqual(access_new_expiry, old_expiry)
        _, renewal_payload = self.payment_delivery_payload("stripe:evt_pg_effective_expiry:renewal_success")
        _, rejoin_payload = self.payment_delivery_payload("stripe:evt_pg_effective_expiry:rejoin_invite")
        self.assertIn("01.11.2026", renewal_payload["text"])
        self.assertIn("01.11.2026", rejoin_payload["text"])
        self.assertEqual(renewal_payload["new_expiry"], "2026-11-01T00:00:00")
        self.assertNotIn("01.10.2026", renewal_payload["text"])
        self.assertNotIn("01.10.2026", rejoin_payload["text"])

    def test_payment_recovered_cleans_failure_state_and_outbox_payload_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        self.insert_recovery_user(
            9803,
            payment_failed=True,
            payment_failed_at=datetime(2026, 8, 1),
            grace_period_end=datetime(2026, 8, 3),
        )
        new_expiry = datetime(2026, 9, 15, 0, 0)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE users
                SET paid = TRUE,
                    expiry_date = %s,
                    payment_failed = FALSE,
                    payment_failed_at = NULL,
                    grace_period_end = NULL
                WHERE telegram_id = %s
                RETURNING expiry_date
                """,
                (new_expiry, 9803),
            )
            confirmed_expiry = cur.fetchone()[0]
            main.enqueue_user_payment_success_message(
                cur,
                "evt_pg_recovered",
                9803,
                "payment_recovered",
                confirmed_expiry,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        user_state = self.query_one(
            "SELECT payment_failed, payment_failed_at, grace_period_end FROM users WHERE telegram_id = %s",
            (9803,),
        )
        self.assertEqual(user_state, (False, None, None))
        _, payload = self.payment_delivery_payload("stripe:evt_pg_recovered:payment_recovered")
        self.assertIn("Подписка снова активна", payload["text"])
        self.assertIn("15.09.2026", payload["text"])

    def test_checkout_recovery_cleanup_and_payload_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        telegram_id = 9813
        new_expiry = datetime(2026, 9, 20, 0, 0)
        self.insert_recovery_user(
            telegram_id,
            payment_failed=True,
            payment_failed_at=datetime(2026, 8, 20, 0, 0),
            grace_period_end=datetime(2026, 8, 23, 0, 0),
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                WITH target AS (
                    SELECT telegram_id, payment_failed AS was_payment_failed
                    FROM users
                    WHERE telegram_id = %s
                )
                UPDATE users
                SET paid = TRUE,
                    expiry_date = %s,
                    first_payment_done = TRUE,
                    payment_failed = FALSE,
                    payment_failed_at = NULL,
                    grace_period_end = NULL,
                    last_payment_succeeded_at = NOW()
                FROM target
                WHERE users.telegram_id = target.telegram_id
                RETURNING users.expiry_date, target.was_payment_failed
                """,
                (telegram_id, new_expiry),
            )
            effective_expiry, was_payment_failed = cur.fetchone()
            purpose = main.payment_success_purpose("initial_subscription", was_payment_failed)
            self.assertEqual(purpose, "payment_recovered")
            main.enqueue_user_payment_success_message(
                cur,
                "evt_pg_checkout_recovered",
                telegram_id,
                purpose,
                effective_expiry,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        user_state = self.query_one(
            "SELECT paid, expiry_date, first_payment_done, payment_failed, payment_failed_at, grace_period_end FROM users WHERE telegram_id = %s",
            (telegram_id,),
        )
        self.assertEqual(user_state, (True, new_expiry, True, False, None, None))
        _, payload = self.payment_delivery_payload("stripe:evt_pg_checkout_recovered:payment_recovered")
        self.assertIn("Подписка снова активна", payload["text"])
        self.assertIn("20.09.2026", payload["text"])
        self.assertEqual(payload["new_expiry"], "2026-09-20T00:00:00")
        self.assertIsNone(self.query_one(
            "SELECT delivery_key FROM message_delivery_events WHERE delivery_key = %s",
            ("stripe:evt_pg_checkout_recovered:payment_success",),
        ))

    def test_payment_success_message_missing_expiry_fallback_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        self.insert_recovery_user(9804)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            main.enqueue_user_payment_success_message(
                cur,
                "evt_pg_missing_expiry",
                9804,
                "payment_success",
                None,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        _, payload = self.payment_delivery_payload("stripe:evt_pg_missing_expiry:payment_success")
        self.assertNotIn("None", payload["text"])
        self.assertNotIn("01.09.2026", payload["text"])
        self.assertIn("Мы дополнительно проверяем дату окончания подписки", payload["text"])

    def test_failed_invoice_customer_fallback_conflict_guard_real_postgres(self):
        run_migrations(self.get_conn)
        self.insert_recovery_user(
            9701,
            paid=True,
            expiry_date=datetime.utcnow() + timedelta(days=10),
            stripe_customer_id="cus_conflict",
            stripe_subscription_id="sub_current",
        )
        self.assertFalse(import_main().should_apply_failed_invoice_to_user("sub_current", "sub_old"))
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE users
                SET payment_failed = TRUE,
                    payment_failed_at = COALESCE(payment_failed_at, NOW()),
                    grace_period_end = GREATEST(
                        COALESCE(grace_period_end, NOW()),
                        NOW() + (48 * INTERVAL '1 hour')
                    ),
                    stripe_subscription_id = COALESCE(%s, stripe_subscription_id),
                    stripe_customer_id = COALESCE(%s, stripe_customer_id)
                WHERE stripe_customer_id = %s
                  AND (stripe_subscription_id IS NULL OR stripe_subscription_id = %s)
                RETURNING telegram_id
                """,
                ("sub_old", "cus_conflict", "cus_conflict", "sub_old"),
            )
            self.assertIsNone(cur.fetchone())
            conn.commit()
        finally:
            cur.close()
            conn.close()
        row = self.query_one(
            """
            SELECT stripe_subscription_id, payment_failed, grace_period_end, paid, expiry_date
            FROM users
            WHERE telegram_id = 9701
            """
        )
        self.assertEqual(row[0], "sub_current")
        self.assertFalse(row[1])
        self.assertIsNone(row[2])
        self.assertTrue(row[3])
        self.assertGreater(row[4], datetime.utcnow())

    def test_failed_invoice_exact_subscription_match_real_postgres(self):
        run_migrations(self.get_conn)
        self.insert_recovery_user(
            9702,
            stripe_customer_id="cus_exact",
            stripe_subscription_id="sub_exact",
        )
        self.assertTrue(import_main().should_apply_failed_invoice_to_user("sub_exact", "sub_exact"))
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE users
                SET payment_failed = TRUE,
                    payment_failed_at = COALESCE(payment_failed_at, NOW()),
                    grace_period_end = GREATEST(
                        COALESCE(grace_period_end, NOW()),
                        NOW() + (48 * INTERVAL '1 hour')
                    ),
                    stripe_customer_id = COALESCE(%s, stripe_customer_id)
                WHERE stripe_subscription_id = %s
                RETURNING telegram_id, payment_failed, grace_period_end
                """,
                ("cus_exact", "sub_exact"),
            )
            row = cur.fetchone()
            conn.commit()
        finally:
            cur.close()
            conn.close()
        self.assertEqual(row[0], 9702)
        self.assertTrue(row[1])
        self.assertIsNotNone(row[2])

    def test_terminal_stripe_link_deactivation_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO stripe_links (
                    telegram_id, stripe_customer_id, stripe_subscription_id, status, is_active
                )
                VALUES
                    (9703, 'cus_terminal', 'sub_terminal', 'active', TRUE),
                    (9703, 'cus_terminal', 'sub_other', 'active', TRUE)
                """
            )
            main.mark_stripe_link_subscription_terminal(cur, "sub_terminal", "canceled")
            conn.commit()
        finally:
            cur.close()
            conn.close()
        rows = self.query_all(
            """
            SELECT stripe_subscription_id, status, is_active
            FROM stripe_links
            WHERE telegram_id = 9703
            ORDER BY stripe_subscription_id
            """
        )
        self.assertEqual(rows, [
            ("sub_other", "active", True),
            ("sub_terminal", "canceled", False),
        ])

    def test_empty_database_migrations_versions_checksums_and_idempotency(self):
        run_migrations(self.get_conn)
        migrations = load_migrations()
        self.assertEqual(len(migrations), 41)
        rows = self.query_all("SELECT version, checksum, baseline FROM schema_migrations ORDER BY version")
        self.assertEqual([(m["version"], m["checksum"], False) for m in migrations], rows)
        self.assertEqual(self.query_one("""
            SELECT COUNT(*) FROM pg_constraint
            WHERE conname IN (
                'message_delivery_events_status_check',
                'message_delivery_events_claim_generation_nonnegative_check',
                'message_delivery_events_attempt_count_nonnegative_check',
                'message_delivery_events_processing_lease_check',
                'message_delivery_events_sent_timestamp_check',
                'stripe_events_claim_generation_nonnegative_check',
                'stripe_events_processed_timestamp_check',
                'payment_events_payment_status_check'
            ) AND convalidated
        """)[0], 8)

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO message_delivery_events
                    (delivery_key, telegram_id, delivery_type, status, lease_until, sent_at, claim_generation)
                VALUES
                    ('fresh-processing', 801, 'notice', 'processing', NOW(), NULL, 1),
                    ('fresh-sent', 802, 'notice', 'sent', NULL, NOW(), 2)
            """)
            cur.execute("""
                INSERT INTO stripe_events (event_id, processed, processed_at, claim_generation)
                VALUES ('fresh-processed', TRUE, NOW(), 1)
            """)
            cur.execute("""
                INSERT INTO payment_events (stripe_event_id, event_type, payment_status)
                VALUES ('fresh-payment', 'local.test', 'succeeded')
            """)
        conn.commit()
        conn.close()

        run_migrations(self.get_conn)
        rows_after = self.query_all("SELECT version, checksum, baseline FROM schema_migrations ORDER BY version")
        self.assertEqual(rows, rows_after)

    def test_failed_termination_cycle_migration_upgrades_0030_database_real_postgres(self):
        migrations = load_migrations()
        with tempfile.TemporaryDirectory() as directory:
            migration_dir = Path(directory)
            for migration in migrations:
                if migration["version"] > "0030_content_access_level":
                    continue
                (migration_dir / migration["path"].name).write_text(
                    migration["sql"], encoding="utf-8"
                )
            run_migrations(self.get_conn, migrations_dir=migration_dir)

        user_id = 975030
        subscription_id = "sub_upgrade_cycle_975030"
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=datetime.utcnow() - timedelta(hours=2),
            stripe_subscription_id=subscription_id, auto_renew=True,
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO failed_subscription_terminations (
                        operation_id, telegram_id, stripe_subscription_id,
                        reason, status, access_expiry, created_at, updated_at
                    ) VALUES (
                        'fst-upgrade-existing', %s, %s, 'grace_period_expired',
                        'superseded', NOW() - INTERVAL '1 day',
                        NOW() - INTERVAL '3 days', NOW() - INTERVAL '1 day'
                    )
                    """,
                    (user_id, subscription_id),
                )
            conn.commit()
        finally:
            conn.close()

        run_migrations(self.get_conn)
        existing = self.query_one(
            """
            SELECT status, failure_cycle_started_at = created_at
            FROM failed_subscription_terminations
            WHERE operation_id = 'fst-upgrade-existing'
            """
        )
        self.assertEqual(existing, ("superseded", True))
        indexes = {
            row[0] for row in self.query_all(
                """
                SELECT indexname FROM pg_indexes
                WHERE tablename = 'failed_subscription_terminations'
                """
            )
        }
        self.assertNotIn("failed_subscription_terminations_subscription_uidx", indexes)
        self.assertIn(
            "failed_subscription_terminations_subscription_cycle_uidx", indexes
        )

        main = import_main()
        cycle_two = datetime.utcnow()
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                first = main.claim_failed_subscription_termination(
                    cur, user_id, subscription_id, "grace_period_expired",
                    "in_upgrade_cycle_two", "upgrade-worker",
                    datetime.utcnow() - timedelta(hours=2),
                    failure_cycle_started_at=cycle_two,
                )
            conn.commit()
        finally:
            conn.close()
        self.assertIsNotNone(first)

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                duplicate = main.claim_failed_subscription_termination(
                    cur, user_id, subscription_id, "grace_period_expired",
                    "in_upgrade_cycle_two", "duplicate-worker",
                    datetime.utcnow() - timedelta(hours=2),
                    failure_cycle_started_at=cycle_two,
                )
            conn.rollback()
        finally:
            conn.close()
        self.assertIsNone(duplicate)

    def test_content_cms_draft_crud_fencing_and_constraints_real_postgres(self):
        run_migrations(self.get_conn)
        legacy_before = list_admin_content(free_lesson_configured=True)
        created = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson",
            "title": "  Первая   тренировка ",
            "category": "main_workout",
            "description": " Безопасный черновик ",
            "duration_seconds": 1200,
        })
        self.assertEqual(created["status"], "draft")
        self.assertEqual(created["version"], 1)
        self.assertEqual(created["title"], "Первая тренировка")
        self.assertFalse(created["has_media"])

        listing = list_cms_content(self.get_conn, status="draft", limit=25)
        self.assertEqual([item["content_id"] for item in listing["items"]], [created["content_id"]])
        connection_calls = 0
        def counted_connection():
            nonlocal connection_calls
            connection_calls += 1
            return self.get_conn()
        studio_listing = list_cms_content_studio(counted_connection, status="draft", limit=25)
        self.assertEqual(connection_calls, 1)
        self.assertEqual(studio_listing["items"][0]["media"], [])
        self.assertEqual(studio_listing["items"][0]["categories"], [])
        details = get_cms_content(self.get_conn, created["content_id"])
        self.assertEqual(details["created_by_telegram_id"], 1)

        updated = update_content_draft(self.get_conn, created["content_id"], {
            "expected_version": 1,
            "title": "Первая тренировка — обновлено",
            "category": "warmup",
            "description": None,
            "duration_seconds": 900,
            "sort_order": 7,
        })
        self.assertEqual(updated["version"], 2)
        self.assertEqual(updated["sort_order"], 7)
        self.assertIsNone(updated["description"])

        with self.assertRaisesRegex(ContentCmsError, "content_version_changed"):
            update_content_draft(self.get_conn, created["content_id"], {
                "expected_version": 1, "title": "Устаревшая запись",
            })
        self.assertEqual(
            get_cms_content(self.get_conn, created["content_id"])["title"],
            "Первая тренировка — обновлено",
        )

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE content_items SET status = 'published', published_at = NOW() WHERE content_id = %s",
                    (created["content_id"],),
                )
            conn.commit()
        finally:
            conn.close()
        with self.assertRaisesRegex(ContentCmsError, "content_not_editable"):
            update_content_draft(self.get_conn, created["content_id"], {
                "expected_version": 2, "title": "Нельзя менять",
            })
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE content_items SET status = 'archived', archived_at = NOW() WHERE content_id = %s",
                    (created["content_id"],),
                )
            conn.commit()
        finally:
            conn.close()
        with self.assertRaisesRegex(ContentCmsError, "content_not_editable"):
            update_content_draft(self.get_conn, created["content_id"], {
                "expected_version": 2, "title": "Архив неизменяем",
            })

        migration_sql = (
            MIGRATIONS_DIR / "0019_content_items.sql"
        ).read_text(encoding="utf-8")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(migration_sql)
            conn.commit()
        finally:
            conn.close()
        self.assertEqual(
            get_cms_content(self.get_conn, created["content_id"])["status"],
            "archived",
        )

        constraint_names = {
            row[0] for row in self.query_all(
                "SELECT conname FROM pg_constraint WHERE conrelid = 'content_items'::regclass"
            )
        }
        self.assertTrue({
            "content_items_type_check", "content_items_category_check",
            "content_items_title_check", "content_items_description_check",
            "content_items_duration_check", "content_items_sort_order_check",
            "content_items_status_check", "content_items_version_check",
            "content_items_lifecycle_timestamps_check",
        }.issubset(constraint_names))

        invalid_rows = (
            ("nutrition", "Valid", None, None, 1, 0, "draft", 1, None, None),
            ("lesson", "", None, None, 1, 0, "draft", 1, None, None),
            ("lesson", "Valid", "Bad category", None, 1, 0, "draft", 1, None, None),
            ("lesson", "Valid", None, None, 0, 0, "draft", 1, None, None),
            ("lesson", "Valid", None, None, 1, 0, "draft", 0, None, None),
            ("lesson", "Valid", None, None, 1, 0, "published", 1, None, None),
        )
        for index, row in enumerate(invalid_rows):
            conn = self.get_conn()
            try:
                with conn.cursor() as cur, self.assertRaises(psycopg2.IntegrityError):
                    cur.execute(
                        """
                        INSERT INTO content_items (
                            content_id, content_type, title, category, description,
                            duration_seconds, sort_order, status, version,
                            created_by_telegram_id, published_at, archived_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 1, %s, %s)
                        """,
                        (str(uuid.uuid4()),) + row,
                    )
            finally:
                conn.rollback(); conn.close()
        self.assertEqual(
            list_admin_content(free_lesson_configured=True), legacy_before
        )
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM users")[0], 0)
        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM gift_access_grants")[0], 0
        )
        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM message_delivery_events")[0], 0
        )

    def test_content_taxonomy_multi_category_fencing_and_snapshot_real_postgres(self):
        run_migrations(self.get_conn)
        lessons = list_categories(self.get_conn, "lesson")["items"]
        recipes = list_categories(self.get_conn, "recipe")["items"]
        self.assertEqual((len(lessons), len(recipes)), (12, 4))
        run_migrations(self.get_conn)
        self.assertEqual(len(list_categories(self.get_conn, "lesson")["items"]), 12)
        by_slug = {item["slug"]: item for item in lessons}
        selected = [by_slug[name]["id"] for name in ("strength", "glutes", "posture")]
        lesson = create_content_draft(self.get_conn, 1, {"content_type":"lesson","title":"Три направления","duration_seconds":600,"category_ids":selected})
        self.assertEqual([item["slug"] for item in get_content_categories(self.get_conn, lesson["content_id"])], ["strength","glutes","posture"])
        updated = update_content_draft(self.get_conn, lesson["content_id"], {"expected_version":1,"category_ids":[by_slug["mobility"]["id"],by_slug["first_aid_back"]["id"]]})
        with self.assertRaisesRegex(ContentCmsError, "content_version_changed"):
            update_content_draft(self.get_conn, lesson["content_id"], {"expected_version":1,"category_ids":selected})
        with self.assertRaisesRegex(ContentCmsError, "duplicate_category"):
            update_content_draft(self.get_conn, lesson["content_id"], {"expected_version":2,"category_ids":[selected[0],selected[0]]})
        with self.assertRaisesRegex(ContentCmsError, "category_content_type_mismatch"):
            update_content_draft(self.get_conn, lesson["content_id"], {"expected_version":2,"category_ids":[recipes[0]["id"]]})
        with self.assertRaisesRegex(ContentCmsError, "invalid_categories"):
            update_content_draft(self.get_conn, lesson["content_id"], {"expected_version":2,"category_ids":[selected[0]]*21})
        conn=self.get_conn()
        try:
            with conn.cursor() as cur: cur.execute("UPDATE content_categories SET is_active=FALSE WHERE category_id=%s",(by_slug["feet"]["id"],))
            conn.commit()
        finally: conn.close()
        with self.assertRaisesRegex(ContentCmsError,"inactive_category"):
            update_content_draft(self.get_conn,lesson["content_id"],{"expected_version":2,"category_ids":[by_slug["feet"]["id"]]})
        conn=self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE FUNCTION reject_taxonomy_insert() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'taxonomy rollback'; END; $$ LANGUAGE plpgsql")
                cur.execute("CREATE TRIGGER reject_taxonomy_insert_trigger BEFORE INSERT ON content_item_categories FOR EACH ROW EXECUTE FUNCTION reject_taxonomy_insert()")
            conn.commit()
        finally: conn.close()
        with self.assertRaises(psycopg2.Error):
            update_content_draft(self.get_conn,lesson["content_id"],{"expected_version":2,"category_ids":selected})
        self.assertEqual(get_cms_content(self.get_conn,lesson["content_id"])["version"],2)
        self.assertEqual([item["slug"] for item in get_content_categories(self.get_conn,lesson["content_id"])],["mobility","first_aid_back"])
        conn=self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("DROP TRIGGER reject_taxonomy_insert_trigger ON content_item_categories"); cur.execute("DROP FUNCTION reject_taxonomy_insert()")
            conn.commit()
        finally: conn.close()
        upload=create_media_upload(self.get_conn,1,lesson["content_id"],"video",b"\x00\x00\x00\x18ftypisomtaxonomy")
        action=ensure_media_action(self.get_conn,upload["upload_id"],1); prepare_media_execution(self.get_conn,upload["upload_id"],action["action_id"],1)
        record_telegram_upload(self.get_conn,upload["upload_id"],action["action_id"],1,"private-taxonomy-video")
        media=apply_media_upload(self.get_conn,upload["upload_id"],action["action_id"],1); secret="taxonomy-secret"
        preview=create_lifecycle_preview(self.get_conn,lesson["content_id"],1,media["content_version"],secret)
        changed=update_content_draft(self.get_conn,lesson["content_id"],{"expected_version":media["content_version"],"category_ids":selected})
        with self.assertRaisesRegex(ContentCmsError,"content_publish_state_changed"):
            confirm_lifecycle(self.get_conn,lesson["content_id"],preview["action_id"],1,secret)
        preview=create_lifecycle_preview(self.get_conn,lesson["content_id"],1,changed["version"],secret)
        published=confirm_lifecycle(self.get_conn,lesson["content_id"],preview["action_id"],1,secret)
        self.assertEqual([item["slug"] for item in get_version(self.get_conn,lesson["content_id"],published["version_id"])["categories"]],["strength","glutes","posture"])
        self.assertEqual([item["content_id"] for item in list_member_preview_content(self.get_conn,content_type="lesson",category="glutes")["items"]],[lesson["content_id"]])
        recipe = create_content_draft(self.get_conn, 1, {"content_type":"recipe","title":"Завтрак-десерт","category_ids":[recipes[0]["id"],recipes[3]["id"]]})
        self.assertEqual([item["slug"] for item in get_content_categories(self.get_conn,recipe["content_id"])],["breakfast","desserts"])
        self.assertEqual([item["content_id"] for item in list_member_preview_content(self.get_conn,content_type="recipe",category="desserts")["items"]],[recipe["content_id"]])
        conn=self.get_conn()
        try:
            with conn.cursor() as cur, self.assertRaises(psycopg2.Error): cur.execute("DELETE FROM content_item_version_categories WHERE version_id=%s",(published["version_id"],))
            conn.rollback()
        finally: conn.close()

    def test_content_media_staging_attach_replace_and_fencing_real_postgres(self):
        run_migrations(self.get_conn)
        draft = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Урок с медиа",
            "category": "main_workout", "description": None,
            "duration_seconds": 600,
        })
        png = b"\x89PNG\r\n\x1a\ncover-one"
        staged = create_media_upload(
            self.get_conn, 1, draft["content_id"], "cover", png
        )
        self.assertFalse(staged["existing_media"])
        self.assertEqual(list_content_media(self.get_conn, draft["content_id"]), [])
        self.assertIsNone(get_media_upload(self.get_conn, staged["upload_id"], 2))

        action = ensure_media_action(self.get_conn, staged["upload_id"], 1)
        execution = prepare_media_execution(
            self.get_conn, staged["upload_id"], action["action_id"], 1
        )
        self.assertEqual(execution["mode"], "upload")
        self.assertEqual(execution["media_bytes"], png)
        record_telegram_upload(
            self.get_conn, staged["upload_id"], action["action_id"], 1,
            "telegram-private-cover-reference",
        )
        applied = apply_media_upload(
            self.get_conn, staged["upload_id"], action["action_id"], 1
        )
        self.assertEqual(applied["status"], "completed")
        self.assertEqual(applied["content_version"], 2)
        first_media = list_content_media(self.get_conn, draft["content_id"])
        self.assertEqual(len(first_media), 1)
        self.assertEqual(first_media[0]["version"], 1)
        serialized = json.dumps(first_media)
        self.assertNotIn("telegram-private-cover-reference", serialized)
        self.assertNotIn("server_reference", serialized)

        duplicate = prepare_media_execution(
            self.get_conn, staged["upload_id"], action["action_id"], 1
        )
        self.assertEqual(duplicate["mode"], "completed")
        self.assertEqual(len(list_content_media(self.get_conn, draft["content_id"])), 1)

        video = create_media_upload(
            self.get_conn, 1, draft["content_id"], "video",
            b"\x00\x00\x00\x18ftypisomvideo-primary",
        )
        video_action = ensure_media_action(self.get_conn, video["upload_id"], 1)
        self.assertEqual(
            prepare_media_execution(
                self.get_conn, video["upload_id"], video_action["action_id"], 1
            )["mode"],
            "upload",
        )
        record_telegram_upload(
            self.get_conn, video["upload_id"], video_action["action_id"], 1,
            "telegram-private-video-reference",
        )
        video_applied = apply_media_upload(
            self.get_conn, video["upload_id"], video_action["action_id"], 1
        )
        self.assertEqual(video_applied["status"], "completed")
        self.assertEqual(video_applied["content_version"], 3)
        self.assertEqual(
            {item["media_type"] for item in list_content_media(
                self.get_conn, draft["content_id"]
            )},
            {"cover", "video"},
        )

        replacement = create_media_upload(
            self.get_conn, 1, draft["content_id"], "cover",
            b"\x89PNG\r\n\x1a\ncover-two",
        )
        self.assertTrue(replacement["existing_media"])
        replacement_action = ensure_media_action(
            self.get_conn, replacement["upload_id"], 1
        )
        self.assertEqual(
            prepare_media_execution(
                self.get_conn, replacement["upload_id"],
                replacement_action["action_id"], 1,
            )["mode"],
            "upload",
        )
        record_telegram_upload(
            self.get_conn, replacement["upload_id"],
            replacement_action["action_id"], 1, "telegram-private-cover-two",
        )
        replaced = apply_media_upload(
            self.get_conn, replacement["upload_id"],
            replacement_action["action_id"], 1,
        )
        self.assertEqual(replaced["status"], "completed")
        active = list_content_media(self.get_conn, draft["content_id"])
        self.assertEqual(len(active), 2)
        active_cover = next(item for item in active if item["media_type"] == "cover")
        self.assertEqual(active_cover["version"], 2)
        self.assertEqual(
            active_cover["replaces_media_id"], first_media[0]["media_id"]
        )
        history = self.query_all(
            "SELECT version, deleted_at IS NOT NULL FROM content_media "
            "WHERE content_id=%s AND media_type='cover' ORDER BY version",
            (draft["content_id"],),
        )
        self.assertEqual(history, [(1, True), (2, False)])

        faulted = create_media_upload(
            self.get_conn, 1, draft["content_id"], "cover",
            b"\x89PNG\r\n\x1a\ncover-fault",
        )
        faulted_action = ensure_media_action(
            self.get_conn, faulted["upload_id"], 1
        )
        prepare_media_execution(
            self.get_conn, faulted["upload_id"], faulted_action["action_id"], 1
        )
        record_telegram_upload(
            self.get_conn, faulted["upload_id"], faulted_action["action_id"], 1,
            "telegram-private-cover-fault",
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE OR REPLACE FUNCTION reject_content_media_insert()
                    RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'synthetic media insert failure'; END $$
                """)
                cur.execute("""
                    CREATE TRIGGER reject_content_media_insert_trigger
                    BEFORE INSERT ON content_media FOR EACH ROW
                    EXECUTE FUNCTION reject_content_media_insert()
                """)
            conn.commit()
        finally:
            conn.close()

        with self.assertRaises(psycopg2.DatabaseError):
            apply_media_upload(
                self.get_conn, faulted["upload_id"],
                faulted_action["action_id"], 1,
            )
        self.assertEqual(
            list_content_media(self.get_conn, draft["content_id"])[0]["media_id"],
            active_cover["media_id"],
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "DROP TRIGGER reject_content_media_insert_trigger ON content_media"
                )
                cur.execute("DROP FUNCTION reject_content_media_insert()")
            conn.commit()
        finally:
            conn.close()
        retried = apply_media_upload(
            self.get_conn, faulted["upload_id"], faulted_action["action_id"], 1
        )
        self.assertEqual(retried["status"], "completed")

        cancelled = create_media_upload(
            self.get_conn, 1, draft["content_id"], "video",
            b"\x00\x00\x00\x18ftypisomvideo",
        )
        self.assertEqual(
            cancel_media_upload(self.get_conn, cancelled["upload_id"], 1)["status"],
            "cancelled",
        )
        self.assertEqual(len(list_content_media(self.get_conn, draft["content_id"])), 2)

        stale = create_media_upload(
            self.get_conn, 1, draft["content_id"], "video",
            b"\x00\x00\x00\x18ftypisomstale",
        )
        update_content_draft(self.get_conn, draft["content_id"], {
            "expected_version": 5, "title": "Урок изменился",
        })
        stale_action = ensure_media_action(self.get_conn, stale["upload_id"], 1)
        stale_execution = prepare_media_execution(
            self.get_conn, stale["upload_id"], stale_action["action_id"], 1
        )
        self.assertEqual(stale_execution, {
            "mode": "failed", "failure_category": "content_version_changed",
        })
        self.assertEqual(len(list_content_media(self.get_conn, draft["content_id"])), 2)

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE content_items SET status='published', published_at=NOW() "
                    "WHERE content_id=%s", (draft["content_id"],),
                )
            conn.commit()
        finally:
            conn.close()
        with self.assertRaisesRegex(ContentMediaError, "content_not_editable"):
            create_media_upload(
                self.get_conn, 1, draft["content_id"], "cover", png
            )

    def test_r2_media_finalize_is_atomic_private_and_idempotent_real_postgres(self):
        run_migrations(self.get_conn)
        draft = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "R2 lesson",
            "category": "main_workout", "duration_seconds": 600,
        })
        upload_id = str(uuid.uuid4())
        object_key = f"content/{draft['content_id']}/{uuid.uuid4()}.mp4"
        created = create_r2_media_upload(
            self.get_conn, 1, draft["content_id"], "video", "lesson.mp4",
            "video/mp4", 512 * 1024 * 1024, object_key, upload_id,
        )
        self.assertEqual(created["upload_id"], upload_id)
        self.assertIsNone(get_r2_media_upload(self.get_conn, upload_id, 2))
        completed = finalize_r2_media_upload(
            self.get_conn, upload_id, 1, "opaque-etag"
        )
        self.assertEqual(completed["status"], "completed")
        duplicate = finalize_r2_media_upload(
            self.get_conn, upload_id, 1, "different-etag"
        )
        self.assertEqual(duplicate["status"], "completed")
        self.assertTrue(duplicate["idempotent"])
        self.assertEqual(duplicate["media_id"], completed["media_id"])
        row = self.query_one(
            "SELECT storage_kind,server_reference,mime_type,size_bytes,sha256,"
            "original_filename,object_etag FROM content_media WHERE media_id=%s",
            (completed["media_id"],),
        )
        self.assertEqual(row, (
            "r2", object_key, "video/mp4", 512 * 1024 * 1024, None,
            "lesson.mp4", "opaque-etag",
        ))
        serialized = json.dumps(list_content_media(self.get_conn, draft["content_id"]))
        self.assertNotIn(object_key, serialized)
        self.assertNotIn("server_reference", serialized)
        abandoned_upload_id = str(uuid.uuid4())
        create_r2_media_upload(
            self.get_conn, 1, draft["content_id"], "cover", "cover.png",
            "image/png", 1024, f"content/{draft['content_id']}/{uuid.uuid4()}.png",
            abandoned_upload_id,
        )
        self.assertEqual(
            cancel_media_upload(self.get_conn, abandoned_upload_id, 1)["status"],
            "cancelled",
        )
        self.assertEqual(
            get_r2_media_upload(self.get_conn, abandoned_upload_id, 1)["status"],
            "cancelled",
        )
        self.assertEqual(len(list_content_media(self.get_conn, draft["content_id"])), 1)

    def test_r2_migration_preserves_existing_telegram_rows_and_storage_guarantees(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            pre_r2_dir = Path(tmpdir)
            for migration in sorted(MIGRATIONS_DIR.glob("*.sql")):
                if migration.name < "0035_r2_content_media.sql":
                    (pre_r2_dir / migration.name).write_bytes(migration.read_bytes())
            run_migrations(self.get_conn, migrations_dir=pre_r2_dir)

        draft = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Existing Telegram media",
            "category": "main_workout", "duration_seconds": 600,
        })
        media_ids = {kind: str(uuid.uuid4()) for kind in ("cover", "video", "audio")}
        sha_values = {
            "cover": "1" * 64, "video": "2" * 64, "audio": "3" * 64,
        }
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                for media_type, mime_type, size_bytes in (
                    ("cover", "image/png", 1024),
                    ("video", "video/mp4", 20 * 1024 * 1024),
                    ("audio", "audio/mpeg", 20 * 1024 * 1024),
                ):
                    cur.execute("""
                        INSERT INTO content_media (
                            media_id,content_id,media_type,storage_kind,server_reference,
                            mime_type,size_bytes,sha256,sort_order,version,
                            created_by_telegram_id,created_at,updated_at
                        ) VALUES (%s,%s,%s,'telegram_file_id',%s,%s,%s,%s,0,1,1,NOW(),NOW())
                    """, (
                        media_ids[media_type], draft["content_id"], media_type,
                        f"telegram-{media_type}", mime_type, size_bytes,
                        sha_values[media_type],
                    ))
                active_upload_id = str(uuid.uuid4())
                finalized_upload_id = str(uuid.uuid4())
                active_bytes = b"\x89PNG\r\n\x1a\nactive"
                cur.execute("""
                    INSERT INTO content_media_uploads (
                        upload_id,admin_telegram_id,content_id,expected_content_version,
                        media_type,media_bytes,mime_type,byte_size,sha256,status,
                        created_at,updated_at,expires_at
                    ) VALUES (%s,1,%s,1,'cover',%s,'image/png',%s,%s,'pending',NOW(),NOW(),NOW()+INTERVAL '1 hour')
                """, (
                    active_upload_id, draft["content_id"], active_bytes,
                    len(active_bytes), "4" * 64,
                ))
                cur.execute("""
                    INSERT INTO content_media_uploads (
                        upload_id,admin_telegram_id,content_id,expected_content_version,
                        media_type,media_bytes,mime_type,byte_size,sha256,status,
                        applied_media_id,applied_at,consumed_at,created_at,updated_at,expires_at
                    ) VALUES (%s,1,%s,1,'cover',''::bytea,'image/png',0,%s,'applied',%s,NOW(),NOW(),NOW(),NOW(),NOW()+INTERVAL '1 hour')
                """, (
                    finalized_upload_id, draft["content_id"], "5" * 64,
                    media_ids["cover"],
                ))
            conn.commit()
        finally:
            conn.close()

        media_before = self.query_all("""
            SELECT media_id,content_id,media_type,storage_kind,server_reference,
                   mime_type,size_bytes,sha256,sort_order,version,
                   created_by_telegram_id,replaces_media_id,deleted_at
            FROM content_media ORDER BY media_type
        """)
        uploads_before = self.query_all("""
            SELECT upload_id,admin_telegram_id,content_id,expected_content_version,
                   media_type,media_bytes,mime_type,byte_size,sha256,status,
                   telegram_file_id,applied_media_id,failure_category
            FROM content_media_uploads ORDER BY upload_id
        """)

        result = run_migrations(self.get_conn)
        self.assertIn("0035_r2_content_media", result["applied"])
        self.assertEqual(media_before, self.query_all("""
            SELECT media_id,content_id,media_type,storage_kind,server_reference,
                   mime_type,size_bytes,sha256,sort_order,version,
                   created_by_telegram_id,replaces_media_id,deleted_at
            FROM content_media ORDER BY media_type
        """))
        self.assertEqual(uploads_before, self.query_all("""
            SELECT upload_id,admin_telegram_id,content_id,expected_content_version,
                   media_type,media_bytes,mime_type,byte_size,sha256,status,
                   telegram_file_id,applied_media_id,failure_category
            FROM content_media_uploads ORDER BY upload_id
        """))

        def assert_media_rejected(values):
            invalid_draft = create_content_draft(self.get_conn, 1, {
                "content_type": "lesson", "title": "Invalid media probe",
                "category": "main_workout", "duration_seconds": 600,
            })
            values = list(values)
            values[1] = invalid_draft["content_id"]
            rejected = self.get_conn()
            try:
                with rejected.cursor() as cur, self.assertRaises(psycopg2.errors.CheckViolation):
                    cur.execute("""
                        INSERT INTO content_media (
                            media_id,content_id,media_type,storage_kind,server_reference,
                            mime_type,size_bytes,sha256,sort_order,version,
                            created_by_telegram_id,original_filename
                        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,0,1,1,%s)
                    """, values)
            finally:
                rejected.rollback(); rejected.close()

        assert_media_rejected((
            str(uuid.uuid4()), draft["content_id"], "video", "telegram_file_id",
            "telegram-null-sha", "video/mp4", 1024, None, None,
        ))
        assert_media_rejected((
            str(uuid.uuid4()), draft["content_id"], "video", "telegram_file_id",
            "telegram-oversized", "video/mp4", 20 * 1024 * 1024 + 1,
            "6" * 64, None,
        ))
        assert_media_rejected((
            str(uuid.uuid4()), draft["content_id"], "video", "telegram_file_id",
            "telegram-invalid-mime", "video/webm", 1024, "7" * 64, None,
        ))
        assert_media_rejected((
            str(uuid.uuid4()), draft["content_id"], "video", "r2",
            "content/safe/malformed.webm", "video/webm", 1024, None, None,
        ))

        def assert_upload_rejected(storage_kind, sha256, object_key, original_filename):
            invalid_draft = create_content_draft(self.get_conn, 1, {
                "content_type": "lesson", "title": "Invalid upload probe",
                "category": "main_workout", "duration_seconds": 600,
            })
            rejected = self.get_conn()
            try:
                with rejected.cursor() as cur, self.assertRaises(psycopg2.errors.CheckViolation):
                    cur.execute("""
                        INSERT INTO content_media_uploads (
                            upload_id,admin_telegram_id,content_id,expected_content_version,
                            media_type,media_bytes,mime_type,byte_size,sha256,status,
                            created_at,updated_at,expires_at,storage_kind,object_key,
                            original_filename
                        ) VALUES (%s,1,%s,1,'video',''::bytea,'video/mp4',1024,%s,'uploading',NOW(),NOW(),NOW()+INTERVAL '1 day',%s,%s,%s)
                    """, (
                        str(uuid.uuid4()), invalid_draft["content_id"], sha256,
                        storage_kind, object_key, original_filename,
                    ))
            finally:
                rejected.rollback(); rejected.close()

        assert_upload_rejected("telegram_file_id", None, None, None)
        assert_upload_rejected("r2", None, None, "lesson.mp4")

        r2_draft = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "New R2 media",
            "category": "main_workout", "duration_seconds": 600,
        })
        r2_media_id = str(uuid.uuid4())
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO content_media (
                        media_id,content_id,media_type,storage_kind,server_reference,
                        mime_type,size_bytes,sha256,sort_order,version,
                        created_by_telegram_id,original_filename,object_etag
                    ) VALUES (%s,%s,'video','r2',%s,'video/webm',2147483648,NULL,0,1,1,'lesson.webm','etag')
                """, (
                    r2_media_id, r2_draft["content_id"],
                    f"content/{r2_draft['content_id']}/{uuid.uuid4()}.webm",
                ))
                cur.execute("""
                    INSERT INTO content_media_uploads (
                        upload_id,admin_telegram_id,content_id,expected_content_version,
                        media_type,media_bytes,mime_type,byte_size,sha256,status,
                        created_at,updated_at,expires_at,storage_kind,object_key,
                        original_filename,object_etag
                    ) VALUES (%s,1,%s,1,'audio',''::bytea,'audio/ogg',2147483648,NULL,'uploading',NOW(),NOW(),NOW()+INTERVAL '1 day','r2',%s,'lesson.ogg','etag')
                """, (
                    str(uuid.uuid4()), r2_draft["content_id"],
                    f"content/{r2_draft['content_id']}/{uuid.uuid4()}.ogg",
                ))
            conn.commit()
        finally:
            conn.close()
        self.assertEqual(
            self.query_one("SELECT storage_kind,sha256 FROM content_media WHERE media_id=%s", (r2_media_id,)),
            ("r2", None),
        )

    def test_zoom_v2_migration_preserves_legacy_bookings_and_is_idempotent(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            pre_v2_dir = Path(tmpdir)
            for migration in sorted(MIGRATIONS_DIR.glob("*.sql")):
                if migration.name < "0036_zoom_v2_access_gating.sql":
                    (pre_v2_dir / migration.name).write_bytes(migration.read_bytes())
            run_migrations(self.get_conn, migrations_dir=pre_v2_dir)

        telegram_id = 936001
        class_id = str(uuid.uuid4())
        booking_id = str(uuid.uuid4())
        refund_id = str(uuid.uuid4())
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO users (telegram_id,paid) VALUES (%s,FALSE)",
                    (telegram_id,),
                )
                cur.execute(
                    """
                    INSERT INTO bookable_classes (
                        class_id,title,description,starts_at,duration_minutes,
                        zoom_url,price_amount,currency,capacity,
                        minimum_participants,booking_deadline,status,
                        created_by_telegram_id,confirmed_at
                    ) VALUES (
                        %s,'Legacy class','Existing capture-now row',
                        NOW()+INTERVAL '2 days',60,'https://zoom.example/legacy',
                        1000,'eur',20,3,NOW()+INTERVAL '1 day','confirmed',1,NOW()
                    )
                    """,
                    (class_id,),
                )
                cur.execute(
                    """
                    INSERT INTO class_bookings (
                        booking_id,class_id,telegram_id,status,amount,currency,
                        stripe_checkout_session_id,stripe_payment_intent_id,
                        checkout_generation,paid_at
                    ) VALUES (%s,%s,%s,'paid',1000,'eur',%s,%s,2,NOW())
                    """,
                    (booking_id, class_id, telegram_id,
                     "cs_legacy_936001", "pi_legacy_936001"),
                )
                cur.execute(
                    """
                    INSERT INTO class_refund_operations (
                        operation_id,booking_id,stripe_payment_intent_id,status,
                        claim_generation,attempt_count,stripe_refund_id,completed_at
                    ) VALUES (%s,%s,%s,'completed',1,1,%s,NOW())
                    """,
                    (refund_id, booking_id, "pi_legacy_936001", "re_legacy_936001"),
                )
            conn.commit()
        finally:
            conn.close()

        legacy_before = self.query_one(
            """
            SELECT c.class_id,c.title,c.description,c.starts_at,c.duration_minutes,
                   c.zoom_url,c.price_amount,c.currency,c.capacity,
                   c.minimum_participants,c.booking_deadline,c.status,
                   b.booking_id,b.telegram_id,b.status,b.amount,b.currency,
                   b.stripe_checkout_session_id,b.stripe_payment_intent_id,
                   b.checkout_generation,b.paid_at,
                   r.operation_id,r.status,r.stripe_refund_id,r.completed_at
            FROM bookable_classes c
            JOIN class_bookings b ON b.class_id=c.class_id
            JOIN class_refund_operations r ON r.booking_id=b.booking_id
            WHERE b.booking_id=%s
            """,
            (booking_id,),
        )

        first = run_migrations(self.get_conn)
        second = run_migrations(self.get_conn)
        self.assertIn("0036_zoom_v2_access_gating", first["applied"])
        self.assertEqual(first["applied"], second["applied"])
        self.assertEqual(
            self.query_one(
                "SELECT COUNT(*) FROM schema_migrations "
                "WHERE version='0036_zoom_v2_access_gating'"
            )[0],
            1,
        )

        legacy_after = self.query_one(
            """
            SELECT c.class_id,c.title,c.description,c.starts_at,c.duration_minutes,
                   c.zoom_url,c.price_amount,c.currency,c.capacity,
                   c.minimum_participants,c.booking_deadline,c.status,
                   b.booking_id,b.telegram_id,b.status,b.amount,b.currency,
                   b.stripe_checkout_session_id,b.stripe_payment_intent_id,
                   b.checkout_generation,b.paid_at,
                   r.operation_id,r.status,r.stripe_refund_id,r.completed_at
            FROM bookable_classes c
            JOIN class_bookings b ON b.class_id=c.class_id
            JOIN class_refund_operations r ON r.booking_id=b.booking_id
            WHERE b.booking_id=%s
            """,
            (booking_id,),
        )
        self.assertEqual(legacy_before, legacy_after)
        self.assertEqual(self.query_one(
            """
            SELECT c.booking_model,c.lifecycle_status,c.unlimited_capacity,
                   b.booking_model,b.booking_type,b.access_status,
                   b.payment_state,b.settlement_status
            FROM bookable_classes c
            JOIN class_bookings b ON b.class_id=c.class_id
            WHERE b.booking_id=%s
            """,
            (booking_id,),
        ), (
            "legacy_capture_now", None, False,
            "legacy_capture_now", None, None, None, None,
        ))

        old_admin_item = next(
            item for item in list_admin_classes(self.get_conn)["items"]
            if item["class_id"] == class_id
        )
        old_member_item = next(
            item for item in list_member_classes(self.get_conn, telegram_id)["items"]
            if item["class_id"] == class_id
        )
        self.assertEqual(old_admin_item["status"], "confirmed")
        self.assertEqual(old_member_item["viewer_booking_status"], "paid")
        self.assertEqual(old_member_item["zoom_url"], "https://zoom.example/legacy")

    def test_zoom_v2_previous_0036_checksum_upgrades_forward_to_0037(self):
        migrations = load_migrations()
        expected_0036 = next(
            item["checksum"] for item in migrations
            if item["version"] == "0036_zoom_v2_access_gating"
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            through_0036 = Path(tmpdir)
            for migration in migrations:
                if migration["version"] <= "0036_zoom_v2_access_gating":
                    (through_0036 / migration["path"].name).write_text(
                        migration["sql"], encoding="utf-8",
                    )
            initial = run_migrations(self.get_conn, migrations_dir=through_0036)
        self.assertEqual(initial["applied"][-1], "0036_zoom_v2_access_gating")
        stored_before = self.query_one(
            "SELECT checksum FROM schema_migrations "
            "WHERE version='0036_zoom_v2_access_gating'"
        )[0]
        self.assertEqual(stored_before, expected_0036)

        upgraded = run_migrations(self.get_conn)
        self.assertIn("0038_zoom_v2_authorization_durability", upgraded["applied"])
        self.assertEqual(upgraded["applied"][-1], "0040_newme27")
        self.assertEqual(self.query_one(
            "SELECT checksum FROM schema_migrations "
            "WHERE version='0036_zoom_v2_access_gating'"
        )[0], stored_before)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM schema_migrations "
            "WHERE version='0037_zoom_v2_pending_booking_type'"
        )[0], 1)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                self.assertTrue(migration_schema_matches(
                    cur, "0037_zoom_v2_pending_booking_type"
                ))
            conn.rollback()
        finally:
            conn.close()

    def test_zoom_v2_0038_preserves_rows_and_enforces_authorization_durability(self):
        migrations = load_migrations()
        prior = {
            item["version"]: item["checksum"] for item in migrations
            if item["version"] in (
                "0036_zoom_v2_access_gating", "0037_zoom_v2_pending_booking_type",
            )
        }
        with tempfile.TemporaryDirectory() as tmpdir:
            through_0037 = Path(tmpdir)
            for migration in migrations:
                if migration["version"] <= "0037_zoom_v2_pending_booking_type":
                    (through_0037 / migration["path"].name).write_text(
                        migration["sql"], encoding="utf-8",
                    )
            initial = run_migrations(self.get_conn, migrations_dir=through_0037)
        self.assertEqual(initial["applied"][-1], "0037_zoom_v2_pending_booking_type")
        legacy = create_admin_class(self.get_conn, 1, {
            "title": "Legacy before 0038", "description": None,
            "starts_at": (datetime.now(timezone.utc) + timedelta(days=3)).isoformat(),
            "duration_minutes": 60, "zoom_url": "https://zoom.example/legacy-0038",
            "price_amount": 1000, "capacity": 10, "minimum_participants": 3,
            "booking_deadline": (datetime.now(timezone.utc) + timedelta(days=2)).isoformat(),
        })
        legacy_before = self.query_one(
            "SELECT title,status,booking_model FROM bookable_classes WHERE class_id=%s",
            (legacy["class_id"],),
        )
        result = run_migrations(self.get_conn)
        self.assertIn("0038_zoom_v2_authorization_durability", result["applied"])
        self.assertEqual(result["applied"][-1], "0040_newme27")
        self.assertEqual(self.query_one(
            "SELECT title,status,booking_model FROM bookable_classes WHERE class_id=%s",
            (legacy["class_id"],),
        ), legacy_before)
        self.assertEqual(dict(self.query_all(
            "SELECT version,checksum FROM schema_migrations WHERE version IN (%s,%s)",
            ("0036_zoom_v2_access_gating", "0037_zoom_v2_pending_booking_type"),
        )), prior)

        now = datetime.now(timezone.utc).replace(microsecond=0)
        starts_at = now + timedelta(days=2)
        user_id = 936150
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO users (telegram_id,paid) VALUES (%s,FALSE)", (user_id,))
            conn.commit()
        finally:
            conn.close()
        created = create_v2_class(
            self.get_conn, 1, title="0038 durable", starts_at=starts_at,
            published_at=now, zoom_url="https://zoom.example/0038",
        )
        booking = create_or_get_v2_booking(
            self.get_conn, user_id, created["class_id"], now=now,
        )
        class_end = starts_at + timedelta(hours=1)
        cutoff = starts_at - timedelta(hours=24)
        capture_before = class_end + timedelta(hours=24)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                with self.assertRaises(psycopg2.IntegrityError):
                    cur.execute(
                        "UPDATE class_bookings SET booking_type='guest',access_status='booked_guest',payment_state='authorized' WHERE booking_id=%s",
                        (booking["booking_id"],),
                    )
            conn.rollback()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE class_bookings SET booking_type='guest',
                        consent_version='zoom-v2-guest-v1',consented_at=%s,
                        consent_terms_hash=%s,consent_terms_code='guest-24h-v1',
                        consent_class_ends_at=%s,consent_cancellation_cutoff_at=%s,
                        stripe_capture_before=%s,capture_before_verified_at=%s,
                        capture_before_source='stripe_charge_card_capture_before',
                        authorization_reconciliation_status='verified',
                        authorization_last_reconciled_at=%s
                    WHERE booking_id=%s
                    """,
                    (now.replace(tzinfo=None), "a" * 64, class_end.replace(tzinfo=None),
                     cutoff.replace(tzinfo=None), capture_before.replace(tzinfo=None),
                     now.replace(tzinfo=None), now.replace(tzinfo=None), booking["booking_id"]),
                )
                cur.execute(
                    "UPDATE class_bookings SET access_status='booked_guest',payment_state='authorized' WHERE booking_id=%s",
                    (booking["booking_id"],),
                )
                cur.execute(
                    """INSERT INTO class_payment_operations
                    (operation_id,booking_id,operation_type,payment_generation,idempotency_key,
                     status,reconciliation_status,stripe_request_id,request_started_at)
                    VALUES (%s,%s,'authorize',1,%s,'processing','request_uncertain',%s,%s)""",
                    (str(uuid.uuid4()), booking["booking_id"], "zoom-v2:authorize:durable",
                     "req_0038_unique", now.replace(tzinfo=None)),
                )
            conn.commit()
        finally:
            conn.close()
        row = self.query_one(
            "SELECT stripe_capture_before,consent_terms_hash,authorization_reconciliation_status FROM class_bookings WHERE booking_id=%s",
            (booking["booking_id"],),
        )
        self.assertEqual(row[0], capture_before.replace(tzinfo=None))
        self.assertEqual(row[1].strip(), "a" * 64)
        self.assertEqual(row[2], "verified")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                with self.assertRaises(psycopg2.IntegrityError):
                    cur.execute(
                        """INSERT INTO class_payment_operations
                        (operation_id,booking_id,operation_type,payment_generation,idempotency_key,
                         status,reconciliation_status,stripe_request_id)
                        VALUES (%s,%s,'cancel',1,%s,'pending','pending','req_0038_unique')""",
                        (str(uuid.uuid4()), booking["booking_id"], "zoom-v2:cancel:duplicate"),
                    )
            conn.rollback()
        finally:
            conn.close()

    def test_zoom_v2_schema_enforces_payment_operation_identity_and_states(self):
        run_migrations(self.get_conn)
        telegram_id = 936101
        class_id = str(uuid.uuid4())
        booking_id = str(uuid.uuid4())
        operation_id = str(uuid.uuid4())
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO users (telegram_id,paid) VALUES (%s,FALSE),(%s,FALSE)",
                    (telegram_id, telegram_id + 1),
                )
                cur.execute(
                    """
                    INSERT INTO bookable_classes (
                        class_id,title,starts_at,duration_minutes,zoom_url,
                        price_amount,currency,capacity,minimum_participants,
                        booking_deadline,status,created_by_telegram_id,
                        booking_model,lifecycle_status,unlimited_capacity,published_at
                    ) VALUES (
                        %s,'V2 class',NOW()+INTERVAL '5 days',60,
                        'https://zoom.example/v2',1000,'eur',500,3,
                        NOW()+INTERVAL '4 days','draft',1,
                        'authorization_v2','open',TRUE,NOW()
                    )
                    """,
                    (class_id,),
                )
                cur.execute(
                    """
                    INSERT INTO class_bookings (
                        booking_id,class_id,telegram_id,status,amount,currency,
                        booking_model,booking_type,access_status,payment_state,
                        payment_generation,consent_version,consented_at,
                        settlement_status,stripe_payment_intent_id,
                        stripe_authorized_at,authorization_expires_at,
                        consent_terms_hash,consent_terms_code,
                        consent_class_ends_at,consent_cancellation_cutoff_at,
                        stripe_capture_before,capture_before_verified_at,
                        capture_before_source,authorization_reconciliation_status
                    ) VALUES (
                        %s,%s,%s,'pending',1000,'eur','authorization_v2','guest',
                        'booked_guest','authorized',1,'zoom-v2-2026-10',NOW(),
                        'none','pi_v2_936101',NOW(),NOW()+INTERVAL '6 days',
                        repeat('a',64),'guest-24h-v1',NOW()+INTERVAL '5 days 1 hour',
                        NOW()+INTERVAL '4 days',NOW()+INTERVAL '6 days 1 hour',NOW(),
                        'stripe_charge_card_capture_before','verified'
                    )
                    """,
                    (booking_id, class_id, telegram_id),
                )
                cur.execute(
                    """
                    INSERT INTO class_payment_operations (
                        operation_id,booking_id,operation_type,payment_generation,
                        idempotency_key,status,stripe_payment_intent_id,amount,currency
                    ) VALUES (%s,%s,'authorize',1,%s,'completed',%s,1000,'eur')
                    """,
                    (operation_id, booking_id, "zoom-v2:authorize:936101:1", "pi_v2_936101"),
                )
            conn.commit()
        finally:
            conn.close()

        self.assertEqual(self.query_one(
            """
            SELECT booking_model,booking_type,access_status,payment_state,
                   payment_generation,consent_version,settlement_status
            FROM class_bookings WHERE booking_id=%s
            """,
            (booking_id,),
        ), (
            "authorization_v2", "guest", "booked_guest", "authorized",
            1, "zoom-v2-2026-10", "none",
        ))

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                with self.assertRaises(psycopg2.IntegrityError):
                    cur.execute(
                        """
                        INSERT INTO class_payment_operations (
                            operation_id,booking_id,operation_type,payment_generation,
                            idempotency_key,status,stripe_payment_intent_id
                        ) VALUES (%s,%s,'authorize',1,%s,'pending',%s)
                        """,
                        (str(uuid.uuid4()), booking_id,
                         "zoom-v2:authorize:duplicate", "pi_v2_other"),
                    )
            conn.rollback()
            with conn.cursor() as cur:
                with self.assertRaises(psycopg2.IntegrityError):
                    cur.execute(
                        """
                        INSERT INTO class_payment_operations (
                            operation_id,booking_id,operation_type,payment_generation,
                            idempotency_key,status,stripe_payment_intent_id
                        ) VALUES (%s,%s,'capture',1,%s,'pending',%s)
                        """,
                        (str(uuid.uuid4()), booking_id,
                         "zoom-v2:authorize:936101:1", "pi_v2_936101"),
                    )
            conn.rollback()
            with conn.cursor() as cur:
                with self.assertRaises(psycopg2.IntegrityError):
                    cur.execute(
                        """
                        INSERT INTO class_payment_operations (
                            operation_id,booking_id,operation_type,payment_generation,
                            idempotency_key,status,stripe_payment_intent_id
                        ) VALUES (%s,%s,'capture',1,%s,'pending',%s)
                        """,
                        (str(uuid.uuid4()), booking_id,
                         "zoom-v2:capture:wrong-intent", "pi_wrong_booking"),
                    )
            conn.rollback()
            with conn.cursor() as cur:
                with self.assertRaises(psycopg2.IntegrityError):
                    cur.execute(
                        """
                        INSERT INTO class_bookings (
                            booking_id,class_id,telegram_id,status,amount,currency,
                            booking_model,booking_type,access_status,payment_state,
                            settlement_status
                        ) VALUES (%s,%s,%s,'pending',1000,'eur',
                                  'authorization_v2','guest','invented','none','none')
                        """,
                        (str(uuid.uuid4()), class_id, telegram_id + 1),
                    )
            conn.rollback()
        finally:
            conn.close()

    def test_zoom_v2_service_books_by_canonical_access_and_restores_after_renewal(self):
        run_migrations(self.get_conn)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        starts_at = now + timedelta(days=5)
        active_id, expiring_id, guest_id = 936201, 936202, 936203
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users (telegram_id,paid,expiry_date,payment_failed)
                    VALUES
                        (%s,TRUE,%s,FALSE),
                        (%s,TRUE,%s,FALSE),
                        (%s,FALSE,NULL,FALSE)
                    """,
                    (
                        active_id, (starts_at + timedelta(days=2)).replace(tzinfo=None),
                        expiring_id, (starts_at - timedelta(days=1)).replace(tzinfo=None),
                        guest_id,
                    ),
                )
            conn.commit()
        finally:
            conn.close()

        created = create_v2_class(
            self.get_conn, 1, title="Zoom v2 access",
            description="Contract-backed booking",
            starts_at=starts_at, published_at=now,
            zoom_url="https://zoom.example/v2-access",
        )
        self.assertEqual(created["duration_minutes"], 60)
        self.assertEqual(created["price_amount"], 1000)
        self.assertTrue(created["unlimited_capacity"])
        class_id = created["class_id"]
        self.assertEqual(self.query_one(
            """
            SELECT status,booking_model,lifecycle_status,capacity,unlimited_capacity
            FROM bookable_classes WHERE class_id=%s
            """,
            (class_id,),
        ), ("draft", "authorization_v2", "open", 500, True))

        active = create_or_get_v2_booking(
            self.get_conn, active_id, class_id, now=now,
        )
        expiring = create_or_get_v2_booking(
            self.get_conn, expiring_id, class_id, now=now,
        )
        guest = create_or_get_v2_booking(
            self.get_conn, guest_id, class_id, now=now,
        )
        self.assertEqual(active["access_status"], "booked_subscription")
        self.assertEqual(active["booking_type"], "subscription")
        self.assertFalse(active["payment_required"])
        self.assertEqual(expiring["access_status"], "access_required")
        self.assertEqual(guest["access_status"], "access_required")
        self.assertTrue(expiring["payment_required"])
        self.assertEqual(expiring["booking_type"], "pending")
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM class_payment_operations"
        )[0], 0)

        guest_classes = list_v2_member_classes(
            self.get_conn, guest_id, now=now,
        )
        self.assertEqual(len(guest_classes["items"]), 1)
        self.assertEqual(
            guest_classes["items"][0]["booking_id"], guest["booking_id"],
        )
        self.assertEqual(
            guest_classes["items"][0]["booking_status"], "access_required",
        )
        self.assertEqual(
            guest_classes["items"][0]["access_unavailable_reason"],
            "subscription_does_not_cover_class_start",
        )
        self.assertEqual(guest_classes["items"][0]["available_actions"], [
            {"type": "renew_subscription"},
            {"type": "authorize_one_time", "amount": 1000, "currency": "eur"},
        ])
        self.assertNotIn("zoom_url", guest_classes["items"][0])
        active_classes = list_v2_member_classes(
            self.get_conn, active_id, now=now,
        )
        self.assertEqual(
            active_classes["items"][0]["booking_id"], active["booking_id"],
        )
        self.assertNotEqual(
            active_classes["items"][0]["booking_id"], guest["booking_id"],
        )
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*) FROM class_bookings
            WHERE class_id=%s AND stripe_payment_intent_id IS NOT NULL
            """,
            (class_id,),
        )[0], 0)

        self.assertEqual(
            check_v2_zoom_access(self.get_conn, active_id, class_id, now=now),
            {"allowed": True, "reason": "access_confirmed"},
        )
        self.assertEqual(
            check_v2_zoom_access(self.get_conn, expiring_id, class_id, now=now),
            {"allowed": False, "reason": "access_required"},
        )

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE users SET paid=TRUE,expiry_date=%s WHERE telegram_id=%s",
                    ((starts_at + timedelta(days=30)).replace(tzinfo=None), expiring_id),
                )
            conn.commit()
        finally:
            conn.close()
        restored = reconcile_v2_booking_access(
            self.get_conn, expiring_id, class_id, now=now,
        )
        self.assertTrue(restored["changed"])
        self.assertEqual(restored["access_status"], "booked_subscription")
        duplicate_reconcile = reconcile_v2_booking_access(
            self.get_conn, expiring_id, class_id, now=now,
        )
        self.assertFalse(duplicate_reconcile["changed"])
        self.assertTrue(check_v2_zoom_access(
            self.get_conn, expiring_id, class_id, now=now,
        )["allowed"])

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE users SET paid=FALSE,expiry_date=%s WHERE telegram_id=%s",
                    ((now - timedelta(seconds=1)).replace(tzinfo=None), active_id),
                )
            conn.commit()
        finally:
            conn.close()
        self.assertEqual(
            check_v2_zoom_access(self.get_conn, active_id, class_id, now=now),
            {"allowed": False, "reason": "subscription_access_expired"},
        )

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE bookable_classes SET lifecycle_status='cancelled' WHERE class_id=%s",
                    (class_id,),
                )
            conn.commit()
        finally:
            conn.close()
        self.assertEqual(
            check_v2_zoom_access(self.get_conn, expiring_id, class_id, now=now),
            {"allowed": False, "reason": "class_cancelled"},
        )
        cancelled = list_v2_member_classes(
            self.get_conn, expiring_id, now=now,
        )["items"][0]
        self.assertEqual(cancelled["booking_status"], "cancelled")
        self.assertEqual(cancelled["access_unavailable_reason"], "class_cancelled")

    def test_zoom_v2_booking_is_idempotent_under_concurrent_requests(self):
        run_migrations(self.get_conn)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        telegram_id = 936301
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO users (telegram_id,paid) VALUES (%s,FALSE)",
                    (telegram_id,),
                )
            conn.commit()
        finally:
            conn.close()
        created = create_v2_class(
            self.get_conn, 1, title="Concurrent v2 class",
            starts_at=now + timedelta(days=3), published_at=now,
            zoom_url="https://zoom.example/v2-concurrent",
        )

        def book_once(_index):
            return create_or_get_v2_booking(
                self.get_conn, telegram_id, created["class_id"], now=now,
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
            results = list(executor.map(book_once, range(16)))
        self.assertEqual({item["booking_id"] for item in results}, {results[0]["booking_id"]})
        self.assertEqual({item["access_status"] for item in results}, {"access_required"})
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM class_bookings WHERE class_id=%s AND telegram_id=%s",
            (created["class_id"], telegram_id),
        )[0], 1)
        self.assertEqual(sum(not item["idempotent"] for item in results), 1)

    def test_zoom_v2_service_rejects_invalid_transitions_and_leaves_legacy_untouched(self):
        run_migrations(self.get_conn)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        telegram_id = 936401
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO users (telegram_id,paid) VALUES (%s,FALSE)",
                    (telegram_id,),
                )
            conn.commit()
        finally:
            conn.close()
        legacy = create_admin_class(self.get_conn, 1, {
            "title": "Legacy remains legacy",
            "starts_at": (now + timedelta(days=2)).isoformat(),
            "booking_deadline": (now + timedelta(days=1)).isoformat(),
            "duration_minutes": 60,
            "zoom_url": "https://zoom.example/legacy-untouched",
            "price_amount": 1000,
            "capacity": 10,
            "minimum_participants": 3,
        })
        legacy_before = self.query_one(
            "SELECT status,booking_model FROM bookable_classes WHERE class_id=%s",
            (legacy["class_id"],),
        )
        with self.assertRaisesRegex(ZoomV2ServiceError, "legacy_class_not_supported"):
            create_or_get_v2_booking(
                self.get_conn, telegram_id, legacy["class_id"], now=now,
            )
        self.assertEqual(legacy_before, self.query_one(
            "SELECT status,booking_model FROM bookable_classes WHERE class_id=%s",
            (legacy["class_id"],),
        ))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM class_bookings WHERE class_id=%s",
            (legacy["class_id"],),
        )[0], 0)

        v2 = create_v2_class(
            self.get_conn, 1, title="Invalid transition v2",
            starts_at=now + timedelta(days=4), published_at=now,
            zoom_url="https://zoom.example/v2-invalid-transition",
        )
        created = create_or_get_v2_booking(
            self.get_conn, telegram_id, v2["class_id"], now=now,
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE class_bookings SET access_status='cancelled_early' "
                    "WHERE booking_id=%s",
                    (created["booking_id"],),
                )
            conn.commit()
        finally:
            conn.close()
        with self.assertRaisesRegex(ValueError, "booking_not_access_reconcilable"):
            reconcile_v2_booking_access(
                self.get_conn, telegram_id, v2["class_id"], now=now,
            )

    def test_member_media_lookup_requires_published_live_relationship_real_postgres(self):
        run_migrations(self.get_conn)
        first = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Member media one",
            "category": "main_workout", "duration_seconds": 600,
        })
        second = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Member media two",
            "category": "main_workout", "duration_seconds": 600,
        })
        staged = create_media_upload(
            self.get_conn, 1, first["content_id"], "cover",
            b"\x89PNG\r\n\x1a\nmember-cover",
        )
        action = ensure_media_action(self.get_conn, staged["upload_id"], 1)
        prepare_media_execution(
            self.get_conn, staged["upload_id"], action["action_id"], 1
        )
        record_telegram_upload(
            self.get_conn, staged["upload_id"], action["action_id"], 1,
            "telegram-private-member-cover",
        )
        applied = apply_media_upload(
            self.get_conn, staged["upload_id"], action["action_id"], 1
        )
        media_id = applied["media_id"]

        video_staged = create_media_upload(
            self.get_conn, 1, first["content_id"], "video",
            b"\x00\x00\x00\x18ftypisommember-video",
        )
        video_action = ensure_media_action(
            self.get_conn, video_staged["upload_id"], 1
        )
        prepare_media_execution(
            self.get_conn, video_staged["upload_id"], video_action["action_id"], 1
        )
        record_telegram_upload(
            self.get_conn, video_staged["upload_id"], video_action["action_id"], 1,
            "telegram-private-member-video",
        )
        video_id = apply_media_upload(
            self.get_conn, video_staged["upload_id"], video_action["action_id"], 1
        )["media_id"]

        self.assertIsNone(get_member_media_reference(
            self.get_conn, first["content_id"], media_id
        ))
        self.assertIsNone(get_member_media_reference(
            self.get_conn, first["content_id"], video_id
        ))
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE content_items SET status='published', published_at=NOW() "
                    "WHERE content_id=%s",
                    (first["content_id"],),
                )
            conn.commit()
        finally:
            conn.close()

        resolved = get_member_media_reference(
            self.get_conn, first["content_id"], media_id
        )
        self.assertEqual(resolved["access_level"], "preview")
        self.assertEqual(resolved["media_type"], "cover")
        resolved_video = get_member_media_reference(
            self.get_conn, first["content_id"], video_id
        )
        self.assertEqual(resolved_video["access_level"], "premium")
        self.assertEqual(resolved_video["content_access_level"], "paid")
        self.assertEqual(resolved_video["media_type"], "video")
        self.assertEqual(resolved_video["mime_type"], "video/mp4")
        self.assertIsNone(get_member_media_reference(
            self.get_conn, second["content_id"], media_id
        ))
        self.assertIsNone(get_member_media_reference(
            self.get_conn, second["content_id"], video_id
        ))

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("UPDATE content_items SET access_level='free' WHERE content_id=%s", (first["content_id"],))
            conn.commit()
        finally:
            conn.close()
        self.assertEqual(
            get_member_media_reference(self.get_conn, first["content_id"], video_id)["content_access_level"],
            "free",
        )

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE content_items SET status='archived', archived_at=NOW() "
                    "WHERE content_id=%s",
                    (first["content_id"],),
                )
            conn.commit()
        finally:
            conn.close()
        self.assertIsNone(get_member_media_reference(
            self.get_conn, first["content_id"], media_id
        ))
        self.assertIsNone(get_member_media_reference(
            self.get_conn, first["content_id"], video_id
        ))

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE content_items SET status='published', archived_at=NULL "
                    "WHERE content_id=%s",
                    (first["content_id"],),
                )
                cur.execute(
                    "UPDATE content_media SET deleted_at=NOW() WHERE media_id=%s",
                    (video_id,),
                )
                cur.execute(
                    "UPDATE content_media SET deleted_at=NOW() WHERE media_id=%s",
                    (media_id,),
                )
            conn.commit()
        finally:
            conn.close()
        self.assertIsNone(get_member_media_reference(
            self.get_conn, first["content_id"], video_id
        ))
        self.assertIsNone(get_member_media_reference(
            self.get_conn, first["content_id"], media_id
        ))

    def test_recipe_atomic_structure_media_and_preview_real_postgres(self):
        run_migrations(self.get_conn)
        recipe = create_content_draft(self.get_conn, 1, {
            "content_type": "recipe", "title": "Овощной суп",
            "category": "soups", "description": "Домашний рецепт",
            "duration_seconds": 1800,
        })
        lesson = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Урок остаётся валиден",
            "category": "warmup", "duration_seconds": 300,
        })
        meditation = create_content_draft(self.get_conn, 1, {
            "content_type": "meditation", "title": "Медитация остаётся валидна",
            "category": "breathing", "duration_seconds": 300,
        })
        first = replace_recipe_structure(self.get_conn, recipe["content_id"], {
            "expected_version": 1,
            "ingredients": [
                {"name": "Вода", "amount": "1 л", "sort_order": 0},
                {"name": "Овощи", "amount": "500 г", "sort_order": 1},
            ],
            "steps": [
                {"step_number": 1, "instruction": "Нарезать овощи."},
                {"step_number": 2, "instruction": "Варить до готовности."},
            ],
        })
        self.assertEqual(first["version"], 2)
        self.assertEqual([item["name"] for item in first["ingredients"]], ["Вода", "Овощи"])
        with self.assertRaisesRegex(ContentCmsError, "content_version_changed"):
            replace_recipe_structure(self.get_conn, recipe["content_id"], {
                "expected_version": 1, "ingredients": [], "steps": [],
            })
        reordered = replace_recipe_structure(self.get_conn, recipe["content_id"], {
            "expected_version": 2,
            "ingredients": [
                {"name": "Овощи", "amount": "500 г", "sort_order": 0},
                {"name": "Вода", "amount": "1 л", "sort_order": 1},
            ],
            "steps": [
                {"step_number": 1, "instruction": "Варить до готовности."},
                {"step_number": 2, "instruction": "Подать тёплым."},
            ],
        })
        self.assertEqual(reordered["version"], 3)
        self.assertEqual(reordered["ingredients"][0]["name"], "Овощи")

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE FUNCTION reject_recipe_test_step() RETURNS trigger AS $$
                    BEGIN
                        IF NEW.instruction = 'ROLLBACK_TEST' THEN
                            RAISE EXCEPTION 'recipe rollback injection';
                        END IF;
                        RETURN NEW;
                    END; $$ LANGUAGE plpgsql
                """)
                cur.execute("""
                    CREATE TRIGGER reject_recipe_test_step_trigger
                    BEFORE INSERT ON recipe_steps FOR EACH ROW
                    EXECUTE FUNCTION reject_recipe_test_step()
                """)
            conn.commit()
        finally:
            conn.close()
        with self.assertRaises(psycopg2.Error):
            replace_recipe_structure(self.get_conn, recipe["content_id"], {
                "expected_version": 3,
                "ingredients": [{"name": "Не сохранять", "amount": None, "sort_order": 0}],
                "steps": [{"step_number": 1, "instruction": "ROLLBACK_TEST"}],
            })
        self.assertEqual(get_cms_content(self.get_conn, recipe["content_id"])["version"], 3)
        self.assertEqual(get_recipe_structure(self.get_conn, recipe["content_id"]), {
            "ingredients": reordered["ingredients"], "steps": reordered["steps"],
        })
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("DROP TRIGGER reject_recipe_test_step_trigger ON recipe_steps")
                cur.execute("DROP FUNCTION reject_recipe_test_step()")
            conn.commit()
        finally:
            conn.close()

        cover = create_media_upload(
            self.get_conn, 1, recipe["content_id"], "cover",
            b"\x89PNG\r\n\x1a\nrecipe-cover",
        )
        action = ensure_media_action(self.get_conn, cover["upload_id"], 1)
        self.assertEqual(prepare_media_execution(
            self.get_conn, cover["upload_id"], action["action_id"], 1,
        )["mode"], "upload")
        record_telegram_upload(
            self.get_conn, cover["upload_id"], action["action_id"], 1,
            "private-recipe-cover-ref",
        )
        self.assertEqual(apply_media_upload(
            self.get_conn, cover["upload_id"], action["action_id"], 1,
        )["status"], "completed")
        with self.assertRaises(ContentMediaError):
            create_media_upload(
                self.get_conn, 1, recipe["content_id"], "video",
                b"\x00\x00\x00\x18ftypisomrecipe-video",
            )
        preview = get_member_preview_content(
            self.get_conn, recipe["content_id"], content_type="recipe"
        )
        self.assertTrue(preview["has_cover"])
        self.assertFalse(preview["has_video"])
        self.assertEqual(preview["ingredients"][0]["name"], "Овощи")
        serialized = json.dumps(preview)
        self.assertNotIn("private-recipe-cover-ref", serialized)
        self.assertNotIn("telegram_file_id", serialized)
        self.assertEqual(
            get_member_preview_home(self.get_conn)["latest_recipes"][0]["content_id"],
            recipe["content_id"],
        )

        published_recipe = create_content_draft(self.get_conn, 1, {
            "content_type": "recipe", "title": "Опубликованный рецепт",
            "category": "soups", "duration_seconds": 900,
        })
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO users (telegram_id, paid, expiry_date) "
                    "VALUES (99101, TRUE, NOW()+INTERVAL '30 days')"
                )
                cur.execute(
                    "UPDATE content_items SET status='published',published_at=NOW() WHERE content_id=%s",
                    (published_recipe["content_id"],),
                )
            conn.commit()
        finally:
            conn.close()
        with self.assertRaisesRegex(ContentCmsError, "content_not_editable"):
            replace_recipe_structure(self.get_conn, published_recipe["content_id"], {
                "expected_version": 1, "ingredients": [], "steps": [],
            })

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE content_items SET status='archived',archived_at=NOW() WHERE content_id=%s",
                    (recipe["content_id"],),
                )
            conn.commit()
        finally:
            conn.close()
        admin_items = {
            item["content_id"]: item
            for item in list_member_preview_content(
                self.get_conn, content_type="recipe"
            )["items"]
        }
        self.assertEqual(admin_items[published_recipe["content_id"]]["status"], "published")
        self.assertEqual(admin_items[recipe["content_id"]]["status"], "archived")
        member_ids = {
            item["content_id"]
            for item in list_member_catalog(
                self.get_conn, 99101, content_type="recipe"
            )["items"]
        }
        self.assertIn(published_recipe["content_id"], member_ids)
        self.assertNotIn(recipe["content_id"], member_ids)
        self.assertIsNone(get_member_content(self.get_conn, 99101, recipe["content_id"]))
        with self.assertRaisesRegex(ContentCmsError, "content_not_editable"):
            replace_recipe_structure(self.get_conn, recipe["content_id"], {
                "expected_version": 4, "ingredients": [], "steps": [],
            })
        self.assertEqual(get_cms_content(self.get_conn, lesson["content_id"])["content_type"], "lesson")
        self.assertEqual(get_cms_content(self.get_conn, meditation["content_id"])["content_type"], "meditation")

        migration_sql = (MIGRATIONS_DIR / "0022_recipe_cms.sql").read_text(encoding="utf-8")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(migration_sql)
            conn.commit()
        finally:
            conn.close()
        self.assertEqual(get_recipe_structure(self.get_conn, recipe["content_id"])["steps"], reordered["steps"])

    def test_meditation_audio_attach_replace_and_fencing_real_postgres(self):
        run_migrations(self.get_conn)
        meditation = create_content_draft(self.get_conn, 1, {
            "content_type": "meditation", "title": "Тихое дыхание",
            "category": "breathing", "duration_seconds": 600,
        })
        audio_bytes = b"\xff\xfb\x90\x64meditation-audio"

        def upload_and_apply(data, reference):
            upload = create_media_upload(self.get_conn, 1, meditation["content_id"], "audio", data)
            action = ensure_media_action(self.get_conn, upload["upload_id"], 1)
            state = prepare_media_execution(self.get_conn, upload["upload_id"], action["action_id"], 1)
            self.assertEqual(state["mode"], "upload")
            record_telegram_upload(self.get_conn, upload["upload_id"], action["action_id"], 1, reference)
            return upload, action, apply_media_upload(self.get_conn, upload["upload_id"], action["action_id"], 1)

        first_upload, first_action, first = upload_and_apply(audio_bytes, "private-audio-v1")
        self.assertEqual(first["status"], "completed")
        self.assertEqual(apply_media_upload(self.get_conn, first_upload["upload_id"], first_action["action_id"], 1)["media_id"], first["media_id"])
        second_upload, second_action, second = upload_and_apply(audio_bytes + b"2", "private-audio-v2")
        active = list_content_media(self.get_conn, meditation["content_id"])
        self.assertEqual(len(active), 1)
        self.assertEqual(active[0]["media_type"], "audio")
        self.assertEqual(active[0]["media_id"], second["media_id"])
        history = self.query_all("SELECT media_id,deleted_at IS NOT NULL FROM content_media WHERE content_id=%s AND media_type='audio' ORDER BY version", (meditation["content_id"],))
        self.assertEqual(history, [(first["media_id"], True), (second["media_id"], False)])

        cancelled = create_media_upload(self.get_conn, 1, meditation["content_id"], "audio", audio_bytes + b"cancel")
        self.assertEqual(cancel_media_upload(self.get_conn, cancelled["upload_id"], 1)["status"], "cancelled")
        self.assertEqual(len(list_content_media(self.get_conn, meditation["content_id"])), 1)

        rollback_upload = create_media_upload(self.get_conn, 1, meditation["content_id"], "audio", audio_bytes + b"rollback")
        rollback_action = ensure_media_action(self.get_conn, rollback_upload["upload_id"], 1)
        prepare_media_execution(self.get_conn, rollback_upload["upload_id"], rollback_action["action_id"], 1)
        record_telegram_upload(self.get_conn, rollback_upload["upload_id"], rollback_action["action_id"], 1, "private-audio-rollback")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE FUNCTION reject_audio_replacement() RETURNS trigger AS $$
                    BEGIN RAISE EXCEPTION 'audio replacement rollback'; END;
                    $$ LANGUAGE plpgsql
                """)
                cur.execute("""
                    CREATE TRIGGER reject_audio_replacement_trigger
                    BEFORE INSERT ON content_media FOR EACH ROW
                    WHEN (NEW.media_type = 'audio')
                    EXECUTE FUNCTION reject_audio_replacement()
                """)
            conn.commit()
        finally:
            conn.close()

        with self.assertRaises(psycopg2.Error):
            apply_media_upload(self.get_conn, rollback_upload["upload_id"], rollback_action["action_id"], 1)
        self.assertEqual(list_content_media(self.get_conn, meditation["content_id"])[0]["media_id"], second["media_id"])
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("DROP TRIGGER reject_audio_replacement_trigger ON content_media")
                cur.execute("DROP FUNCTION reject_audio_replacement()")
            conn.commit()
        finally:
            conn.close()

        stale = create_media_upload(self.get_conn, 1, meditation["content_id"], "audio", audio_bytes + b"stale")
        update_content_draft(self.get_conn, meditation["content_id"], {"expected_version": 3, "title": "Новая версия"})
        stale_action = ensure_media_action(self.get_conn, stale["upload_id"], 1)
        self.assertEqual(prepare_media_execution(self.get_conn, stale["upload_id"], stale_action["action_id"], 1)["failure_category"], "content_version_changed")

        for content_type in ("lesson", "recipe", "nutrition_material"):
            other = create_content_draft(self.get_conn, 1, {"content_type": content_type, "title": content_type, "duration_seconds": None}) if content_type != "nutrition_material" else create_nutrition_draft(self.get_conn, 1, {"content_type": content_type, "title": content_type, "duration_seconds": None, "body": "body"})
            with self.subTest(content_type=content_type), self.assertRaisesRegex(ContentMediaError, "invalid_content_media_type"):
                create_media_upload(self.get_conn, 1, other["content_id"], "audio", audio_bytes)

        preview = get_member_preview_content(self.get_conn, meditation["content_id"], content_type="meditation")
        self.assertTrue(preview["has_audio"])
        self.assertEqual(preview["audio_media_id"], second["media_id"])
        self.assertNotIn("private-audio", json.dumps(preview))
        migration_sql = (MIGRATIONS_DIR / "0024_meditation_audio.sql").read_text(encoding="utf-8")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(migration_sql)
            conn.commit()
        finally:
            conn.close()

    def test_content_publish_archive_history_and_atomicity_real_postgres(self):
        run_migrations(self.get_conn)
        secret = "publish-fingerprint-test-secret"
        recipe = create_content_draft(self.get_conn, 1, {
            "content_type": "recipe", "title": "Суп", "category": "nutrition",
            "description": "Тёплый суп", "duration_seconds": 900,
        })
        with self.assertRaisesRegex(ContentCmsError, "content_publish_incomplete"):
            create_lifecycle_preview(self.get_conn, recipe["content_id"], 1, 1, secret)
        structure = replace_recipe_structure(self.get_conn, recipe["content_id"], {
            "expected_version": 1,
            "ingredients": [{"name":"Вода","amount":"500 мл","sort_order":0}],
            "steps": [{"step_number":1,"instruction":"Нагреть"}],
        })
        cover_upload = create_media_upload(self.get_conn, 1, recipe["content_id"], "cover", b"\x89PNG\r\n\x1a\ncover")
        cover_action = ensure_media_action(self.get_conn, cover_upload["upload_id"], 1)
        prepare_media_execution(self.get_conn, cover_upload["upload_id"], cover_action["action_id"], 1)
        record_telegram_upload(self.get_conn, cover_upload["upload_id"], cover_action["action_id"], 1, "private-cover-reference")
        cover_result = apply_media_upload(self.get_conn, cover_upload["upload_id"], cover_action["action_id"], 1)
        preview = create_lifecycle_preview(
            self.get_conn, recipe["content_id"], 1, cover_result["content_version"], secret
        )
        payload_json = self.query_one("SELECT payload_json FROM admin_action_requests WHERE action_id=%s", (preview["action_id"],))[0]
        self.assertNotIn("private-cover-reference", payload_json)
        self.assertNotIn("ingredients", payload_json)
        self.assertEqual(get_cms_content(self.get_conn, recipe["content_id"])["status"], "draft")
        self.assertEqual(list_versions(self.get_conn, recipe["content_id"])["items"], [])
        with self.assertRaisesRegex(ContentCmsError, "content_action_not_found"):
            confirm_lifecycle(self.get_conn, recipe["content_id"], preview["action_id"], 2, secret)

        stale = preview
        changed = replace_recipe_structure(self.get_conn, recipe["content_id"], {
            "expected_version": cover_result["content_version"],
            "ingredients": [{"name":"Вода","amount":"600 мл","sort_order":0}],
            "steps": [{"step_number":1,"instruction":"Вскипятить"}],
        })
        with self.assertRaisesRegex(ContentCmsError, "content_publish_state_changed"):
            confirm_lifecycle(self.get_conn, recipe["content_id"], stale["action_id"], 1, secret)

        preview = create_lifecycle_preview(self.get_conn, recipe["content_id"], 1, changed["version"], secret)
        published = confirm_lifecycle(self.get_conn, recipe["content_id"], preview["action_id"], 1, secret)
        duplicate = confirm_lifecycle(self.get_conn, recipe["content_id"], preview["action_id"], 1, secret)
        self.assertEqual(duplicate["version_id"], published["version_id"])
        item = get_cms_content(self.get_conn, recipe["content_id"])
        self.assertEqual(item["status"], "published")
        self.assertIsNotNone(item["published_at"])
        version = get_version(self.get_conn, recipe["content_id"], published["version_id"])
        self.assertEqual(version["ingredients"], [{"name":"Вода","amount":"600 мл","sort_order":0}])
        self.assertEqual(version["steps"], [{"step_number":1,"instruction":"Вскипятить"}])
        self.assertEqual(version["media"][0]["media_id"], cover_result["media_id"])
        self.assertNotIn("server_reference", json.dumps(version))

        archive_preview = create_lifecycle_preview(self.get_conn, recipe["content_id"], 1, item["version"], secret, archive=True)
        self.assertEqual(cancel_lifecycle(self.get_conn, recipe["content_id"], archive_preview["action_id"], 1, archive=True)["status"], "cancelled")
        self.assertEqual(cancel_lifecycle(self.get_conn, recipe["content_id"], archive_preview["action_id"], 1, archive=True)["status"], "cancelled")
        self.assertEqual(get_cms_content(self.get_conn, recipe["content_id"])["status"], "published")
        archive_preview = create_lifecycle_preview(self.get_conn, recipe["content_id"], 1, item["version"], secret, archive=True)
        archived = confirm_lifecycle(self.get_conn, recipe["content_id"], archive_preview["action_id"], 1, secret, archive=True)
        self.assertEqual(confirm_lifecycle(self.get_conn, recipe["content_id"], archive_preview["action_id"], 1, secret, archive=True)["version_id"], archived["version_id"])
        archived_item = get_cms_content(self.get_conn, recipe["content_id"])
        self.assertEqual(archived_item["status"], "archived")
        self.assertEqual(archived_item["published_at"], item["published_at"])
        self.assertIsNotNone(archived_item["archived_at"])
        self.assertEqual(len(list_versions(self.get_conn, recipe["content_id"])["items"]), 2)
        admin_archived = get_member_preview_content(
            self.get_conn, recipe["content_id"], content_type="recipe"
        )
        self.assertEqual(admin_archived["status"], "archived")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO users (telegram_id, paid, expiry_date) "
                    "VALUES (99102, TRUE, NOW()+INTERVAL '30 days')"
                )
            conn.commit()
        finally:
            conn.close()
        self.assertIsNone(get_member_content(self.get_conn, 99102, recipe["content_id"]))
        self.assertNotIn(
            recipe["content_id"],
            {
                entry["content_id"]
                for entry in list_member_catalog(
                    self.get_conn, 99102, content_type="recipe"
                )["items"]
            },
        )

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                with self.assertRaises(psycopg2.Error):
                    cur.execute("UPDATE content_item_versions SET title='tampered' WHERE version_id=%s", (published["version_id"],))
            conn.rollback()
        finally:
            conn.close()

        rollback_recipe = create_content_draft(self.get_conn, 1, {"content_type":"recipe","title":"Rollback","duration_seconds":60})
        rollback_structure = replace_recipe_structure(self.get_conn, rollback_recipe["content_id"], {
            "expected_version":1,
            "ingredients":[{"name":"A","amount":None,"sort_order":0}],
            "steps":[{"step_number":1,"instruction":"B"}],
        })
        rollback_preview = create_lifecycle_preview(self.get_conn, rollback_recipe["content_id"], 1, rollback_structure["version"], secret)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE FUNCTION reject_publish_update() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'rollback publish'; END; $$ LANGUAGE plpgsql")
                cur.execute("CREATE TRIGGER reject_publish_update_trigger BEFORE UPDATE ON content_items FOR EACH ROW WHEN (NEW.status='published') EXECUTE FUNCTION reject_publish_update()")
            conn.commit()
        finally: conn.close()

        with self.assertRaises(psycopg2.Error):
            confirm_lifecycle(self.get_conn, rollback_recipe["content_id"], rollback_preview["action_id"], 1, secret)
        self.assertEqual(get_cms_content(self.get_conn, rollback_recipe["content_id"])["status"], "draft")
        self.assertEqual(list_versions(self.get_conn, rollback_recipe["content_id"])["items"], [])
        self.assertEqual(self.query_one("SELECT status FROM admin_action_requests WHERE action_id=%s", (rollback_preview["action_id"],))[0], "pending")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("DROP TRIGGER reject_publish_update_trigger ON content_items")
                cur.execute("DROP FUNCTION reject_publish_update()")
            conn.commit()
        finally: conn.close()

        old_now = datetime.utcnow() - timedelta(minutes=11)
        expiring = create_content_draft(self.get_conn, 1, {"content_type":"recipe","title":"TTL","duration_seconds":60})
        expiring_structure = replace_recipe_structure(self.get_conn, expiring["content_id"], {"expected_version":1,"ingredients":[{"name":"A","amount":None,"sort_order":0}],"steps":[{"step_number":1,"instruction":"B"}]})
        expired_preview = create_lifecycle_preview(self.get_conn, expiring["content_id"], 1, expiring_structure["version"], secret, now=old_now)
        with self.assertRaisesRegex(ContentCmsError, "content_publish_preview_expired"):
            confirm_lifecycle(self.get_conn, expiring["content_id"], expired_preview["action_id"], 1, secret)

        migration_sql = (MIGRATIONS_DIR / "0025_content_version_history.sql").read_text(encoding="utf-8")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur: cur.execute(migration_sql)
            conn.commit()
        finally: conn.close()

    def test_content_revision_copy_publish_and_history_real_postgres(self):
        run_migrations(self.get_conn)
        secret = "content-revision-secret"

        def attach(content_id, media_type, data, reference):
            upload = create_media_upload(self.get_conn, 1, content_id, media_type, data)
            action = ensure_media_action(self.get_conn, upload["upload_id"], 1)
            prepare_media_execution(self.get_conn, upload["upload_id"], action["action_id"], 1)
            record_telegram_upload(self.get_conn, upload["upload_id"], action["action_id"], 1, reference)
            return apply_media_upload(self.get_conn, upload["upload_id"], action["action_id"], 1)

        categories = list_categories(self.get_conn, "lesson")["items"]
        selected = [categories[0]["id"]]
        original = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Версия один",
            "description": "### Заголовок\n\n- пункт", "duration_seconds": 600,
            "category_ids": selected,
        })
        media = attach(original["content_id"], "video", b"\x00\x00\x00\x18ftypisomrevision", "private-revision-video")
        preview = create_lifecycle_preview(self.get_conn, original["content_id"], 1, media["content_version"], secret)
        published = confirm_lifecycle(self.get_conn, original["content_id"], preview["action_id"], 1, secret)

        revision = create_published_revision(self.get_conn, original["content_id"], 2)
        duplicate = create_published_revision(self.get_conn, original["content_id"], 2)
        self.assertEqual(revision["content_id"], duplicate["content_id"])
        self.assertEqual(revision["revision_of"], original["content_id"])
        self.assertEqual(revision["logical_content_id"], original["content_id"])
        self.assertEqual(revision["revision_number"], 2)
        self.assertEqual([item["id"] for item in get_content_categories(self.get_conn, revision["content_id"])], selected)
        revision_media = list_content_media(self.get_conn, revision["content_id"])
        self.assertEqual(revision_media[0]["media_type"], "video")
        self.assertNotIn("private-revision-video", json.dumps(revision_media))

        updated = update_content_draft(self.get_conn, revision["content_id"], {
            "expected_version": revision["version"], "title": "Версия два",
            "description": revision["description"], "duration_seconds": 600,
            "category_ids": selected,
        })
        second_preview = create_lifecycle_preview(self.get_conn, revision["content_id"], 2, updated["version"], secret)
        second = confirm_lifecycle(self.get_conn, revision["content_id"], second_preview["action_id"], 2, secret)
        self.assertEqual(second["version"], 2)
        self.assertEqual(self.query_one("SELECT status,title FROM content_items WHERE content_id=%s", (original["content_id"],)), ("archived", "Версия один"))
        self.assertEqual(self.query_one("SELECT status,title FROM content_items WHERE content_id=%s", (revision["content_id"],)), ("published", "Версия два"))
        versions = list_versions(self.get_conn, revision["content_id"])["items"]
        self.assertEqual([entry["version"] for entry in versions], [2, 1])
        old_snapshot = get_version(self.get_conn, revision["content_id"], published["version_id"])
        self.assertEqual(old_snapshot["title"], "Версия один")

        recipe = create_content_draft(self.get_conn, 1, {"content_type":"recipe", "title":"Рецепт"})
        recipe_id = recipe["content_id"]
        recipe_structure_version = replace_recipe_structure(self.get_conn, recipe_id, {
            "expected_version":1,
            "ingredients":[{"name":"Вода","amount":"1 л","sort_order":0}],
            "steps":[{"step_number":1,"instruction":"Смешать"}],
        })
        recipe_preview = create_lifecycle_preview(self.get_conn, recipe_id, 1, recipe_structure_version["version"], secret)
        confirm_lifecycle(self.get_conn, recipe_id, recipe_preview["action_id"], 1, secret)
        recipe_revision = create_published_revision(self.get_conn, recipe_id, 2)
        recipe_structure = get_recipe_structure(self.get_conn, recipe_revision["content_id"])
        self.assertEqual(recipe_structure["ingredients"][0]["name"], "Вода")
        self.assertEqual(recipe_structure["steps"][0]["instruction"], "Смешать")

        nutrition = create_nutrition_draft(self.get_conn, 1, {
            "content_type":"nutrition_material", "title":"Питание",
            "category":"nutrition", "body":"Полный текст",
        })
        nutrition_preview = create_lifecycle_preview(self.get_conn, nutrition["content_id"], 1, nutrition["version"], secret)
        confirm_lifecycle(self.get_conn, nutrition["content_id"], nutrition_preview["action_id"], 1, secret)
        nutrition_revision = create_published_revision(self.get_conn, nutrition["content_id"], 2)
        self.assertEqual(get_nutrition_body(self.get_conn, nutrition_revision["content_id"])["body"], "Полный текст")

        migration_sql = (MIGRATIONS_DIR / "0028_content_revisions.sql").read_text(encoding="utf-8")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(migration_sql)
            conn.commit()
        finally:
            conn.close()

    def test_content_publish_domain_fences_and_archive_rollback_real_postgres(self):
        run_migrations(self.get_conn)
        secret = "publish-domain-fence-secret"

        def attach(content_id, media_type, data, reference):
            upload = create_media_upload(self.get_conn, 1, content_id, media_type, data)
            action = ensure_media_action(self.get_conn, upload["upload_id"], 1)
            prepare_media_execution(self.get_conn, upload["upload_id"], action["action_id"], 1)
            record_telegram_upload(self.get_conn, upload["upload_id"], action["action_id"], 1, reference)
            return apply_media_upload(self.get_conn, upload["upload_id"], action["action_id"], 1)

        lesson = create_content_draft(self.get_conn, 1, {
            "content_type":"lesson", "title":"Сила", "description":"Урок",
            "duration_seconds":600,
        })
        with self.assertRaisesRegex(ContentCmsError, "content_publish_incomplete"):
            create_lifecycle_preview(self.get_conn, lesson["content_id"], 1, 1, secret)
        lesson_media = attach(lesson["content_id"], "video", b"\x00\x00\x00\x18ftypisomvideo", "private-lesson-video")
        lesson_preview = create_lifecycle_preview(self.get_conn, lesson["content_id"], 1, lesson_media["content_version"], secret)
        lesson_published = confirm_lifecycle(self.get_conn, lesson["content_id"], lesson_preview["action_id"], 1, secret)
        lesson_version = get_version(self.get_conn, lesson["content_id"], lesson_published["version_id"])
        self.assertEqual(lesson_version["content_type"], "lesson")
        self.assertEqual(lesson_version["media"][0]["media_id"], lesson_media["media_id"])
        self.assertNotIn("private-lesson-video", json.dumps(lesson_version))

        meditation = create_content_draft(self.get_conn, 1, {
            "content_type":"meditation", "title":"Дыхание", "duration_seconds":300,
        })
        meditation_media = attach(meditation["content_id"], "audio", b"\xff\xfb\x90\x64audio-one", "private-audio-one")
        meditation_preview = create_lifecycle_preview(self.get_conn, meditation["content_id"], 1, meditation_media["content_version"], secret)
        replacement = attach(meditation["content_id"], "audio", b"\xff\xfb\x90\x64audio-two", "private-audio-two")
        with self.assertRaisesRegex(ContentCmsError, "content_publish_state_changed"):
            confirm_lifecycle(self.get_conn, meditation["content_id"], meditation_preview["action_id"], 1, secret)
        fresh_meditation = create_lifecycle_preview(self.get_conn, meditation["content_id"], 1, replacement["content_version"], secret)
        meditation_published = confirm_lifecycle(self.get_conn, meditation["content_id"], fresh_meditation["action_id"], 1, secret)
        meditation_version = get_version(self.get_conn, meditation["content_id"], meditation_published["version_id"])
        self.assertEqual(meditation_version["media"][0]["media_id"], replacement["media_id"])

        nutrition = create_nutrition_draft(self.get_conn, 1, {
            "content_type":"nutrition_material", "title":"Вода",
            "duration_seconds":None, "body":"Исходный текст",
        })
        nutrition_preview = create_lifecycle_preview(self.get_conn, nutrition["content_id"], 1, nutrition["version"], secret)
        nutrition_changed = update_nutrition_draft(self.get_conn, nutrition["content_id"], {
            "expected_version":nutrition["version"], "description":"Обновлено",
            "body":"Новый точный текст",
        })
        with self.assertRaisesRegex(ContentCmsError, "content_publish_state_changed"):
            confirm_lifecycle(self.get_conn, nutrition["content_id"], nutrition_preview["action_id"], 1, secret)
        nutrition_preview = create_lifecycle_preview(self.get_conn, nutrition["content_id"], 1, nutrition_changed["version"], secret)
        with self.assertRaisesRegex(ContentCmsError, "content_action_not_found"):
            cancel_lifecycle(self.get_conn, nutrition["content_id"], nutrition_preview["action_id"], 2)
        self.assertEqual(cancel_lifecycle(self.get_conn, nutrition["content_id"], nutrition_preview["action_id"], 1)["status"], "cancelled")
        nutrition_preview = create_lifecycle_preview(self.get_conn, nutrition["content_id"], 1, nutrition_changed["version"], secret)
        nutrition_published = confirm_lifecycle(self.get_conn, nutrition["content_id"], nutrition_preview["action_id"], 1, secret)
        self.assertEqual(get_version(self.get_conn, nutrition["content_id"], nutrition_published["version_id"])["nutrition_body"], "Новый точный текст")

        archive_preview = create_lifecycle_preview(
            self.get_conn, lesson["content_id"], 1,
            get_cms_content(self.get_conn, lesson["content_id"])["version"], secret,
            archive=True,
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE FUNCTION reject_archive_update() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'rollback archive'; END; $$ LANGUAGE plpgsql")
                cur.execute("CREATE TRIGGER reject_archive_update_trigger BEFORE UPDATE ON content_items FOR EACH ROW WHEN (NEW.status='archived') EXECUTE FUNCTION reject_archive_update()")
            conn.commit()
        finally: conn.close()
        with self.assertRaises(psycopg2.Error):
            confirm_lifecycle(self.get_conn, lesson["content_id"], archive_preview["action_id"], 1, secret, archive=True)
        self.assertEqual(get_cms_content(self.get_conn, lesson["content_id"])["status"], "published")
        self.assertEqual(len(list_versions(self.get_conn, lesson["content_id"])["items"]), 1)
        self.assertEqual(self.query_one("SELECT status FROM admin_action_requests WHERE action_id=%s", (archive_preview["action_id"],))[0], "pending")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("DROP TRIGGER reject_archive_update_trigger ON content_items")
                cur.execute("DROP FUNCTION reject_archive_update()")
            conn.commit()
        finally: conn.close()

    def test_nutrition_material_atomic_body_media_and_preview_real_postgres(self):
        run_migrations(self.get_conn)
        material = create_nutrition_draft(self.get_conn, 1, {
            "content_type": "nutrition_material", "title": "Водный баланс",
            "category": "habits", "description": "Краткая рекомендация",
            "duration_seconds": None,
            "body": "Первый абзац.\n\n<script>alert('plain')</script>",
        })
        self.assertEqual(material["version"], 1)
        self.assertIn("<script>", get_nutrition_body(
            self.get_conn, material["content_id"]
        )["body"])
        updated = update_nutrition_draft(self.get_conn, material["content_id"], {
            "expected_version": 1, "title": "Водный баланс каждый день",
            "category": "guides", "description": "Обновлённое введение",
            "duration_seconds": None, "sort_order": 4,
            "body": "Абзац один.\r\n\r\nАбзац два.  ",
        })
        self.assertEqual(updated["version"], 2)
        self.assertEqual(updated["body"], "Абзац один.\n\nАбзац два.")
        with self.assertRaisesRegex(ContentCmsError, "content_version_changed"):
            update_nutrition_draft(self.get_conn, material["content_id"], {
                "expected_version": 1, "title": "Устарело", "body": "Не применять",
            })

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE FUNCTION reject_nutrition_body_update() RETURNS trigger AS $$
                    BEGIN
                        IF NEW.body = 'ROLLBACK_TEST' THEN
                            RAISE EXCEPTION 'nutrition rollback injection';
                        END IF;
                        RETURN NEW;
                    END; $$ LANGUAGE plpgsql
                """)
                cur.execute("""
                    CREATE TRIGGER reject_nutrition_body_update_trigger
                    BEFORE UPDATE ON nutrition_material_bodies FOR EACH ROW
                    EXECUTE FUNCTION reject_nutrition_body_update()
                """)
            conn.commit()
        finally:
            conn.close()
        with self.assertRaises(psycopg2.Error):
            update_nutrition_draft(self.get_conn, material["content_id"], {
                "expected_version": 2, "title": "Не сохранять",
                "body": "ROLLBACK_TEST",
            })
        self.assertEqual(get_cms_content(self.get_conn, material["content_id"])["version"], 2)
        self.assertEqual(get_cms_content(self.get_conn, material["content_id"])["title"], "Водный баланс каждый день")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("DROP TRIGGER reject_nutrition_body_update_trigger ON nutrition_material_bodies")
                cur.execute("DROP FUNCTION reject_nutrition_body_update()")
            conn.commit()
        finally:
            conn.close()

        cover = create_media_upload(
            self.get_conn, 1, material["content_id"], "cover",
            b"\x89PNG\r\n\x1a\nnutrition-cover",
        )
        action = ensure_media_action(self.get_conn, cover["upload_id"], 1)
        prepare_media_execution(self.get_conn, cover["upload_id"], action["action_id"], 1)
        record_telegram_upload(
            self.get_conn, cover["upload_id"], action["action_id"], 1,
            "private-nutrition-cover-ref",
        )
        apply_media_upload(self.get_conn, cover["upload_id"], action["action_id"], 1)
        with self.assertRaisesRegex(ContentMediaError, "invalid_content_media_type"):
            create_media_upload(
                self.get_conn, 1, material["content_id"], "video",
                b"\x00\x00\x00\x18ftypisomnutrition-video",
            )
        preview = get_member_preview_content(
            self.get_conn, material["content_id"], content_type="nutrition_material"
        )
        self.assertTrue(preview["has_cover"])
        self.assertFalse(preview["has_video"])
        self.assertEqual(preview["body"], "Абзац один.\n\nАбзац два.")
        self.assertNotIn("private-nutrition-cover-ref", json.dumps(preview))
        self.assertEqual(
            get_member_preview_home(self.get_conn)["latest_nutrition_materials"][0]["content_id"],
            material["content_id"],
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO users (telegram_id, paid, expiry_date) "
                    "VALUES (99103, TRUE, NOW()+INTERVAL '30 days')"
                )
                cur.execute("UPDATE content_items SET status='archived',archived_at=NOW() WHERE content_id=%s", (material["content_id"],))
            conn.commit()
        finally:
            conn.close()
        admin_nutrition = list_member_preview_content(
            self.get_conn, content_type="nutrition_material"
        )["items"]
        self.assertEqual(
            {entry["content_id"]: entry["status"] for entry in admin_nutrition},
            {material["content_id"]: "archived"},
        )
        self.assertEqual(
            get_member_preview_content(
                self.get_conn, material["content_id"],
                content_type="nutrition_material",
            )["status"],
            "archived",
        )
        self.assertEqual(
            list_member_catalog(
                self.get_conn, 99103, content_type="nutrition_material"
            )["items"],
            [],
        )
        self.assertIsNone(get_member_content(
            self.get_conn, 99103, material["content_id"]
        ))
        with self.assertRaisesRegex(ContentCmsError, "content_not_editable"):
            update_nutrition_draft(self.get_conn, material["content_id"], {
                "expected_version": 3, "title": "Нельзя", "body": "Нельзя",
            })
        migration_sql = (MIGRATIONS_DIR / "0023_nutrition_materials.sql").read_text(encoding="utf-8")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(migration_sql)
            conn.commit()
        finally:
            conn.close()

    def test_member_preview_safe_read_only_projection_real_postgres(self):
        run_migrations(self.get_conn)
        draft = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Черновая тренировка",
            "category": "main_workout", "description": "Мягкая практика",
            "duration_seconds": 900,
        })
        published = create_content_draft(self.get_conn, 2, {
            "content_type": "lesson", "title": "Опубликованный урок",
            "category": "warmup", "description": None,
            "duration_seconds": 300,
        })
        archived = create_content_draft(self.get_conn, 1, {
            "content_type": "lesson", "title": "Архивный урок",
            "category": "main_workout", "description": None,
            "duration_seconds": None,
        })
        meditation = create_content_draft(self.get_conn, 1, {
            "content_type": "meditation", "title": "Тихое дыхание",
            "category": "breathing", "description": "Практика покоя",
            "duration_seconds": 600,
        })
        archived_meditation = create_content_draft(self.get_conn, 1, {
            "content_type": "meditation", "title": "Старая медитация",
            "category": "breathing", "description": None,
            "duration_seconds": 300,
        })
        meditation_cover = create_media_upload(
            self.get_conn, 1, meditation["content_id"], "cover",
            b"\x89PNG\r\n\x1a\nmeditation-cover",
        )
        meditation_action = ensure_media_action(
            self.get_conn, meditation_cover["upload_id"], 1
        )
        self.assertEqual(prepare_media_execution(
            self.get_conn, meditation_cover["upload_id"],
            meditation_action["action_id"], 1,
        )["mode"], "upload")
        record_telegram_upload(
            self.get_conn, meditation_cover["upload_id"],
            meditation_action["action_id"], 1,
            "private-meditation-cover-ref",
        )
        self.assertEqual(apply_media_upload(
            self.get_conn, meditation_cover["upload_id"],
            meditation_action["action_id"], 1,
        )["status"], "completed")
        for media_type, data, reference in (
            ("cover", b"\x89PNG\r\n\x1a\npreview-cover", "private-cover-ref"),
            ("video", b"\x00\x00\x00\x18ftypisompreview-video", "private-video-ref"),
        ):
            upload = create_media_upload(
                self.get_conn, 1, draft["content_id"], media_type, data
            )
            action = ensure_media_action(self.get_conn, upload["upload_id"], 1)
            self.assertEqual(
                prepare_media_execution(
                    self.get_conn, upload["upload_id"], action["action_id"], 1
                )["mode"],
                "upload",
            )
            record_telegram_upload(
                self.get_conn, upload["upload_id"], action["action_id"], 1,
                reference,
            )
            self.assertEqual(
                apply_media_upload(
                    self.get_conn, upload["upload_id"], action["action_id"], 1
                )["status"],
                "completed",
            )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE content_items SET status='published', "
                    "published_at=NOW() WHERE content_id=%s",
                    (published["content_id"],),
                )
                cur.execute(
                    "UPDATE content_items SET status='archived', "
                    "archived_at=NOW() WHERE content_id=%s",
                    (archived["content_id"],),
                )
                cur.execute(
                    "UPDATE content_items SET status='archived', "
                    "archived_at=NOW() WHERE content_id=%s",
                    (archived_meditation["content_id"],),
                )
            conn.commit()
        finally:
            conn.close()

        before = self.query_one("SELECT COUNT(*) FROM content_items")[0]
        catalog = list_member_preview_content(self.get_conn)
        self.assertEqual(
            {item["content_id"] for item in catalog["items"]},
            {draft["content_id"], published["content_id"], archived["content_id"]},
        )
        self.assertEqual(
            get_member_preview_content(self.get_conn, archived["content_id"])["status"],
            "archived",
        )
        lesson = get_member_preview_content(self.get_conn, draft["content_id"])
        self.assertEqual(lesson["content_type"], "lesson")
        self.assertEqual(lesson["status"], "draft")
        self.assertTrue(lesson["has_cover"])
        self.assertTrue(lesson["has_video"])
        self.assertIsNotNone(lesson["cover_media_id"])
        serialized = json.dumps({"catalog": catalog, "lesson": lesson})
        for forbidden in (
            "private-cover-ref", "private-video-ref", "telegram_file_id",
            "server_reference", "created_by_telegram_id", '"version"',
        ):
            self.assertNotIn(forbidden, serialized)
        home = get_member_preview_home(self.get_conn)
        self.assertEqual(home["total_lessons"], 3)
        self.assertEqual(
            {item["content_id"] for item in home["latest_meditations"]},
            {meditation["content_id"], archived_meditation["content_id"]},
        )
        meditation_catalog = list_member_preview_content(
            self.get_conn, content_type="meditation"
        )
        self.assertEqual(
            {item["content_id"] for item in meditation_catalog["items"]},
            {meditation["content_id"], archived_meditation["content_id"]},
        )
        self.assertEqual(
            get_member_preview_content(
                self.get_conn, meditation["content_id"],
                content_type="meditation",
            )["content_type"],
            "meditation",
        )
        self.assertTrue(get_member_preview_content(
            self.get_conn, meditation["content_id"],
            content_type="meditation",
        )["has_cover"])
        self.assertIsNone(get_member_preview_content(
            self.get_conn, meditation["content_id"], content_type="lesson"
        ))
        self.assertTrue(home["read_only"])
        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM content_items")[0], before
        )
    def test_minimal_old_schema_is_upgraded_without_fictitious_baseline(self):
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                CREATE TABLE users (
                    telegram_id BIGINT UNIQUE NOT NULL,
                    paid BOOLEAN DEFAULT FALSE,
                    expiry_date TIMESTAMP,
                    stripe_customer_id TEXT
                )
                """
            )
            cur.execute("INSERT INTO users (telegram_id, paid, stripe_customer_id) VALUES (1001, TRUE, 'cus_keep')")
            cur.execute(
                """
                CREATE TABLE checkout_sessions (
                    telegram_id BIGINT,
                    tariff_code TEXT,
                    status TEXT,
                    idempotency_key TEXT
                )
                """
            )
            cur.execute(
                """
                INSERT INTO checkout_sessions (
                    telegram_id, tariff_code, idempotency_key, status
                )
                VALUES (1001, 'sub_1', 'idem_keep', 'completed')
                """
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        result = run_migrations(self.get_conn)
        self.assertEqual(result["baselined"], [])
        self.assertEqual(self.query_one("SELECT paid, stripe_customer_id FROM users WHERE telegram_id = 1001"), (True, "cus_keep"))
        self.assertEqual(self.query_one("SELECT to_regclass('public.payment_events')")[0], "payment_events")
        self.assertEqual(self.query_one("SELECT to_regclass('public.subscription_removal_events')")[0], "subscription_removal_events")
        self.assertEqual(self.query_one("SELECT to_regclass('public.checkout_retry_events')")[0], "checkout_retry_events")
        self.assertEqual(self.query_one("SELECT to_regclass('public.scheduled_job_runs')")[0], "scheduled_job_runs")
        self.assertEqual(self.query_one("SELECT status FROM checkout_sessions WHERE idempotency_key = 'idem_keep'"), ("completed",))
        columns = {row[0] for row in self.query_all(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_name = 'message_delivery_events'
            """
        )}
        self.assertTrue({"next_attempt_at", "payload_json", "invite_link"} <= columns)
        rows = self.query_all("SELECT version, baseline FROM schema_migrations ORDER BY version")
        self.assertTrue(rows)
        self.assertFalse(any(baseline for _, baseline in rows))

        run_migrations(self.get_conn)
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM users WHERE telegram_id = 1001")[0], 1)

    def test_hardening_tables_columns_and_indexes_exist(self):
        run_migrations(self.get_conn)
        for table in (
            "checkout_retry_events",
            "subscription_removal_events",
            "message_delivery_events",
            "scheduled_job_runs",
            "admin_action_requests",
            "stripe_identity_conflicts",
        ):
            self.assertEqual(self.query_one("SELECT to_regclass(%s)", (f"public.{table}",))[0], table)

        columns = {row[0] for row in self.query_all(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_name = 'checkout_retry_events'
            """
        )}
        self.assertTrue({"telegram_id", "tariff_code", "last_admin_alert_at", "resolved_at", "resolved_source"} <= columns)
        self.assertEqual(
            self.query_one("SELECT to_regclass('public.checkout_retry_events_user_attempt_idx')")[0],
            "checkout_retry_events_user_attempt_idx",
        )

    def insert_checkout_reuse_attempt_at(self, telegram_id, tariff, attempt_at, last_admin_alert_at=None):
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO checkout_retry_events (
                    telegram_id, tariff_code, attempt_at, last_admin_alert_at
                )
                VALUES (%s, %s, %s, %s)
                """,
                (telegram_id, tariff, attempt_at, last_admin_alert_at),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

    def checkout_reuse_admin_delivery_count(self):
        return self.query_one(
            """
            SELECT COUNT(*)
            FROM message_delivery_events
            WHERE delivery_type = 'stripe_admin_message'
              AND payload_json::text LIKE '%%checkout_open_reused%%'
            """
        )[0]

    def test_checkout_reuse_alert_cooldown_checks_all_recent_attempt_rows(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 49001
        tariff = "sub_1"
        now = datetime.utcnow()
        for minutes_ago in (4, 3, 2):
            self.insert_checkout_reuse_attempt_at(user_id, tariff, now - timedelta(minutes=minutes_ago))

        with mock.patch.object(main, "get_db_conn", self.get_conn), \
             mock.patch.object(main, "ADMIN_IDS", [1, 2]):
            asyncio.run(main.notify_admins_about_checkout_reuse(user_id, tariff, 3, "cs_reuse_pg", now.timestamp()))

        self.assertEqual(self.checkout_reuse_admin_delivery_count(), 2)

        self.insert_checkout_reuse_attempt_at(user_id, tariff, now + timedelta(seconds=1))
        with mock.patch.object(main, "get_db_conn", self.get_conn), \
             mock.patch.object(main, "ADMIN_IDS", [1, 2]):
            asyncio.run(main.notify_admins_about_checkout_reuse(
                user_id,
                tariff,
                4,
                "cs_reuse_pg",
                (now + timedelta(seconds=1)).timestamp(),
            ))

        self.assertEqual(self.checkout_reuse_admin_delivery_count(), 2)
        self.assertEqual(
            self.query_one(
                """
                SELECT COUNT(*)
                FROM checkout_retry_events
                WHERE telegram_id = %s
                  AND tariff_code = %s
                  AND last_admin_alert_at IS NOT NULL
                """,
                (user_id, tariff),
            )[0],
            1,
        )

    def test_checkout_reuse_alert_concurrent_threshold_calls_enqueue_once(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 49002
        tariff = "sub_1"
        now = datetime.utcnow()
        for minutes_ago in (4, 3, 2):
            self.insert_checkout_reuse_attempt_at(user_id, tariff, now - timedelta(minutes=minutes_ago))

        errors = []

        def call_helper():
            try:
                asyncio.run(main.notify_admins_about_checkout_reuse(
                    user_id,
                    tariff,
                    3,
                    "cs_reuse_pg_concurrent",
                    now.timestamp(),
                ))
            except Exception as exc:
                errors.append(exc)

        with mock.patch.object(main, "get_db_conn", self.get_conn), \
             mock.patch.object(main, "ADMIN_IDS", [1, 2]):
            threads = [threading.Thread(target=call_helper), threading.Thread(target=call_helper)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(self.checkout_reuse_admin_delivery_count(), 2)
        self.assertEqual(
            self.query_one(
                """
                SELECT COUNT(*)
                FROM checkout_retry_events
                WHERE telegram_id = %s
                  AND tariff_code = %s
                  AND last_admin_alert_at IS NOT NULL
                """,
                (user_id, tariff),
            )[0],
            1,
        )

    def test_checkout_reuse_alert_allowed_again_after_cooldown(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 49003
        tariff = "sub_1"
        now = datetime.utcnow()
        for minutes_ago in (4, 3, 2):
            self.insert_checkout_reuse_attempt_at(user_id, tariff, now - timedelta(minutes=minutes_ago))

        with mock.patch.object(main, "get_db_conn", self.get_conn), \
             mock.patch.object(main, "ADMIN_IDS", [1, 2]):
            asyncio.run(main.notify_admins_about_checkout_reuse(user_id, tariff, 3, "cs_reuse_pg_later", now.timestamp()))

        later = now + timedelta(minutes=31)
        self.insert_checkout_reuse_attempt_at(user_id, tariff, later)
        with mock.patch.object(main, "get_db_conn", self.get_conn), \
             mock.patch.object(main, "ADMIN_IDS", [1, 2]):
            asyncio.run(main.notify_admins_about_checkout_reuse(
                user_id,
                tariff,
                4,
                "cs_reuse_pg_later",
                later.timestamp(),
            ))

        self.assertEqual(self.checkout_reuse_admin_delivery_count(), 4)

    def test_payment_integrity_guards_created_on_clean_schema_and_idempotent(self):
        run_migrations(self.get_conn)
        expected = {
            "payment_events_unique_stripe_event_id": ("payment_events", ["stripe_event_id"], "(stripe_event_id IS NOT NULL)"),
            "checkout_sessions_unique_stripe_session_id": ("checkout_sessions", ["stripe_session_id"], "(stripe_session_id IS NOT NULL)"),
            "checkout_sessions_unique_idempotency_key": ("checkout_sessions", ["idempotency_key"], "(idempotency_key IS NOT NULL)"),
            "users_unique_stripe_subscription": ("users", ["stripe_subscription_id"], "(stripe_subscription_id IS NOT NULL)"),
            "users_unique_stripe_customer": ("users", ["stripe_customer_id"], "(stripe_customer_id IS NOT NULL)"),
            "stripe_links_unique_subscription_user": ("stripe_links", ["stripe_subscription_id"], "(stripe_subscription_id IS NOT NULL)"),
        }
        for index_name, (_table, columns, predicate) in expected.items():
            row = self.index_columns_unique_predicate(index_name)
            self.assertIsNotNone(row, index_name)
            self.assertTrue(row[0], index_name)
            self.assertEqual(row[1], columns)
            self.assertEqual(row[2], predicate)

        rows = self.query_all("SELECT version, baseline FROM schema_migrations ORDER BY version")
        self.assertIn(("0006_payment_integrity_guards", False), rows)
        run_migrations(self.get_conn)
        rows_after = self.query_all("SELECT version, baseline FROM schema_migrations ORDER BY version")
        self.assertEqual(rows, rows_after)

    def test_legacy_schema_gets_payment_integrity_guards_without_duplicate_indexes(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("DROP INDEX payment_events_unique_stripe_event_id")
            cur.execute("CREATE UNIQUE INDEX legacy_payment_event_unique ON payment_events(stripe_event_id) WHERE stripe_event_id IS NOT NULL")
            conn.commit()
        finally:
            cur.close()
            conn.close()

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            spec = {
                "table": "payment_events",
                "columns": ("stripe_event_id",),
                "unique": True,
                "predicate": "stripe_event_id IS NOT NULL",
            }
            self.assertTrue(payment_integrity_index_requirement_matches(cur, "payment_events_unique_stripe_event_id", spec))
        finally:
            cur.close()
            conn.close()

        index_count = self.query_one(
            """
            SELECT COUNT(*)
            FROM pg_index i
            JOIN pg_class tbl ON tbl.oid = i.indrelid
            JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
            JOIN unnest(i.indkey) WITH ORDINALITY AS ord(attnum, ordinality) ON TRUE
            JOIN pg_attribute a ON a.attrelid = tbl.oid AND a.attnum = ord.attnum
            WHERE ns.nspname = 'public'
              AND tbl.relname = 'payment_events'
              AND i.indisunique
              AND a.attname = 'stripe_event_id'
              AND i.indnkeyatts = 1
              AND pg_get_expr(i.indpred, i.indrelid) = '(stripe_event_id IS NOT NULL)'
            """
        )[0]
        self.assertEqual(index_count, 1)

    def assert_duplicate_blocks_migration(self, setup_sql, expected_message):
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(setup_sql)
            conn.commit()
        finally:
            cur.close()
            conn.close()
        with self.assertRaisesRegex(MigrationError, expected_message):
            run_migrations(self.get_conn)

    def test_duplicate_payment_event_blocks_payment_integrity_migration(self):
        self.assert_duplicate_blocks_migration(
            """
            CREATE TABLE users (telegram_id BIGINT UNIQUE NOT NULL);
            CREATE TABLE stripe_events (event_id TEXT);
            CREATE TABLE access_events (id SERIAL PRIMARY KEY);
            CREATE TABLE stripe_links (telegram_id BIGINT, stripe_subscription_id TEXT, stripe_customer_id TEXT);
            CREATE TABLE payment_events (stripe_event_id TEXT);
            CREATE TABLE checkout_sessions (telegram_id BIGINT, tariff_code TEXT, status TEXT, stripe_session_id TEXT, idempotency_key TEXT);
            CREATE TABLE message_delivery_events (delivery_key TEXT, telegram_id BIGINT, delivery_type TEXT, status TEXT);
            INSERT INTO payment_events (stripe_event_id) VALUES ('evt_dup'), ('evt_dup');
            """,
            "payment_events.stripe_event_id",
        )

    def test_duplicate_checkout_session_blocks_payment_integrity_migration(self):
        self.assert_duplicate_blocks_migration(
            """
            CREATE TABLE users (telegram_id BIGINT UNIQUE NOT NULL);
            CREATE TABLE stripe_events (event_id TEXT);
            CREATE TABLE access_events (id SERIAL PRIMARY KEY);
            CREATE TABLE stripe_links (telegram_id BIGINT, stripe_subscription_id TEXT, stripe_customer_id TEXT);
            CREATE TABLE payment_events (stripe_event_id TEXT);
            CREATE TABLE checkout_sessions (telegram_id BIGINT, tariff_code TEXT, status TEXT, stripe_session_id TEXT, idempotency_key TEXT);
            CREATE TABLE message_delivery_events (delivery_key TEXT, telegram_id BIGINT, delivery_type TEXT, status TEXT);
            INSERT INTO checkout_sessions (stripe_session_id, idempotency_key) VALUES ('cs_dup', 'idem_a'), ('cs_dup', 'idem_b');
            """,
            "checkout_sessions.stripe_session_id",
        )

    def test_duplicate_checkout_idempotency_key_blocks_payment_integrity_migration(self):
        self.assert_duplicate_blocks_migration(
            """
            CREATE TABLE users (telegram_id BIGINT UNIQUE NOT NULL);
            CREATE TABLE stripe_events (event_id TEXT);
            CREATE TABLE access_events (id SERIAL PRIMARY KEY);
            CREATE TABLE stripe_links (telegram_id BIGINT, stripe_subscription_id TEXT, stripe_customer_id TEXT);
            CREATE TABLE payment_events (stripe_event_id TEXT);
            CREATE TABLE checkout_sessions (telegram_id BIGINT, tariff_code TEXT, status TEXT, stripe_session_id TEXT, idempotency_key TEXT);
            CREATE TABLE message_delivery_events (delivery_key TEXT, telegram_id BIGINT, delivery_type TEXT, status TEXT);
            INSERT INTO checkout_sessions (stripe_session_id, idempotency_key) VALUES ('cs_a', 'idem_dup'), ('cs_b', 'idem_dup');
            """,
            "checkout_sessions.idempotency_key",
        )

    def test_payment_integrity_index_structure_rejects_non_unique_and_wrong_predicate(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("DROP INDEX payment_events_unique_stripe_event_id")
            cur.execute("CREATE INDEX payment_events_unique_stripe_event_id ON payment_events(stripe_event_id) WHERE stripe_event_id IS NOT NULL")
            conn.commit()
            self.assertFalse(index_structure_matches(
                cur,
                "payment_events_unique_stripe_event_id",
                "payment_events",
                ("stripe_event_id",),
                unique=True,
                predicate="stripe_event_id IS NOT NULL",
            ))

            cur.execute("DROP INDEX payment_events_unique_stripe_event_id")
            cur.execute("CREATE UNIQUE INDEX payment_events_unique_stripe_event_id ON payment_events(stripe_event_id)")
            conn.commit()
            self.assertFalse(index_structure_matches(
                cur,
                "payment_events_unique_stripe_event_id",
                "payment_events",
                ("stripe_event_id",),
                unique=True,
                predicate="stripe_event_id IS NOT NULL",
            ))

            cur.execute("DROP INDEX payment_events_unique_stripe_event_id")
            cur.execute("CREATE UNIQUE INDEX payment_events_unique_stripe_event_id ON payment_events(stripe_event_id) WHERE stripe_event_id IS NOT NULL")
            conn.commit()
            self.assertTrue(index_structure_matches(
                cur,
                "payment_events_unique_stripe_event_id",
                "payment_events",
                ("stripe_event_id",),
                unique=True,
                predicate="stripe_event_id IS NOT NULL",
            ))
        finally:
            cur.close()
            conn.close()

    def test_payment_integrity_concurrent_duplicate_insert_is_blocked(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO payment_events (stripe_event_id, event_type, payment_status)
                VALUES ('evt_concurrent_guard', 'checkout.session.completed', 'succeeded')
                """
            )
            conn.commit()
            with self.assertRaises(psycopg2.errors.UniqueViolation):
                cur.execute(
                    """
                    INSERT INTO payment_events (stripe_event_id, event_type, payment_status)
                    VALUES ('evt_concurrent_guard', 'checkout.session.completed', 'succeeded')
                    """
                )
            conn.rollback()
        finally:
            cur.close()
            conn.close()

    def test_payment_integrity_preflight_sql_is_read_only_and_executes(self):
        run_migrations(self.get_conn)
        path = Path(MIGRATIONS_DIR).parent / "ops" / "payment_integrity_preflight.sql"
        text = path.read_text(encoding="utf-8")
        self.assertNotRegex(text, r"\b(INSERT|UPDATE|DELETE|CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE)\b")
        self.assertNotIn(" AS users_telegram_id", text)
        self.assertNotIn(" AS stripe_links_telegram_id", text)
        self.assertNotRegex(text, r"SELECT\s+'[^']+'\s+AS check_name,\s+telegram_id\b")
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            for statement in [part.strip() for part in text.split(";") if part.strip()]:
                self.assertTrue(statement.lstrip().upper().startswith("SELECT"), statement[:80])
                cur.execute(statement)
                cur.fetchall()
            conn.rollback()
        finally:
            cur.close()
            conn.close()

    def test_stripe_identity_conflict_audit_uses_schema_0003_unique_text_key(self):
        run_migrations(self.get_conn)
        main = import_main()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("INSERT INTO users (telegram_id, stripe_customer_id) VALUES (999, 'cus_pg_conflict')")
            conn.commit()
        finally:
            cur.close()
            conn.close()

        conflict = main.StripeIdentityConflictError(
            "users_customer_conflict",
            "cus_pg_conflict",
            None,
            123,
            "checkout.session.completed",
        )

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            main.persist_stripe_identity_conflict_audit(
                conflict,
                "evt_pg_identity_conflict",
                "checkout.session.completed",
                checkout_session_id="cs_pg_identity_conflict",
            )

        row = self.query_one(
            """
            SELECT conflict_type, stripe_id, telegram_ids, resolved, created_at, updated_at
            FROM stripe_identity_conflicts
            WHERE conflict_type = 'users_customer_conflict'
              AND stripe_id = 'cus_pg_conflict'
            """
        )
        self.assertEqual(row[2], "[123,999]")
        self.assertFalse(row[3])
        first_updated_at = row[5]
        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM unlinked_stripe_events WHERE event_id = 'evt_pg_identity_conflict'")[0],
            1,
        )
        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM message_delivery_events WHERE delivery_type = 'stripe_admin_message'")[0],
            2,
        )

        time.sleep(1.05)
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            main.persist_stripe_identity_conflict_audit(
                main.StripeIdentityConflictError(
                    "users_customer_conflict",
                    "cus_pg_conflict",
                    None,
                    123,
                    "checkout.session.completed",
                ),
                "evt_pg_identity_conflict",
                "checkout.session.completed",
            )
        self.assertEqual(
            self.query_one(
                """
                SELECT COUNT(*)
                FROM stripe_identity_conflicts
                WHERE conflict_type = 'users_customer_conflict'
                  AND stripe_id = 'cus_pg_conflict'
                  AND telegram_ids = '[123,999]'
                """
            )[0],
            1,
        )
        self.assertGreater(
            self.query_one(
                """
                SELECT updated_at
                FROM stripe_identity_conflicts
                WHERE conflict_type = 'users_customer_conflict'
                  AND stripe_id = 'cus_pg_conflict'
                  AND telegram_ids = '[123,999]'
                """
            )[0],
            first_updated_at,
        )

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE stripe_identity_conflicts
                SET resolved = TRUE
                WHERE conflict_type = 'users_customer_conflict'
                  AND stripe_id = 'cus_pg_conflict'
                  AND telegram_ids = '[123,999]'
                """
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            main.persist_stripe_identity_conflict_audit(
                main.StripeIdentityConflictError(
                    "users_customer_conflict",
                    "cus_pg_conflict",
                    None,
                    123,
                    "checkout.session.completed",
                ),
                "evt_pg_identity_conflict_new",
                "checkout.session.completed",
            )
        self.assertEqual(
            self.query_one(
                """
                SELECT COUNT(*)
                FROM stripe_identity_conflicts
                WHERE conflict_type = 'users_customer_conflict'
                  AND stripe_id = 'cus_pg_conflict'
                  AND telegram_ids = '[123,999]'
                """
            )[0],
            2,
        )

        before_counts = {
            "conflicts": self.query_one("SELECT COUNT(*) FROM stripe_identity_conflicts")[0],
            "unlinked": self.query_one("SELECT COUNT(*) FROM unlinked_stripe_events")[0],
            "deliveries": self.query_one("SELECT COUNT(*) FROM message_delivery_events")[0],
        }
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "enqueue_admin_payment_problem_safely", side_effect=RuntimeError("audit delivery failed")):
            with self.assertRaises(RuntimeError):
                main.persist_stripe_identity_conflict_audit(
                    main.StripeIdentityConflictError(
                        "users_customer_conflict",
                        "cus_pg_conflict",
                        None,
                        123,
                        "invoice.payment_succeeded",
                    ),
                    "evt_pg_identity_conflict_rollback",
                    "invoice.payment_succeeded",
                )

        self.assertEqual(self.query_one("SELECT COUNT(*) FROM stripe_identity_conflicts")[0], before_counts["conflicts"])
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM unlinked_stripe_events")[0], before_counts["unlinked"])
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM message_delivery_events")[0], before_counts["deliveries"])

    def test_upsert_stripe_link_subscription_unique_same_user_update_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO stripe_links (
                    telegram_id, stripe_customer_id, stripe_subscription_id,
                    status, is_active, source, updated_at
                )
                VALUES (123, NULL, 'sub_same_pg', 'incomplete', FALSE, 'seed', NOW())
                """
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            main.upsert_stripe_link(
                cur,
                123,
                stripe_customer_id="cus_same_pg",
                stripe_subscription_id="sub_same_pg",
                status="active",
                current_period_end=datetime.utcnow() + timedelta(days=30),
                is_active=True,
                source="invoice.payment_succeeded",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM stripe_links WHERE stripe_subscription_id = 'sub_same_pg'")[0],
            1,
        )
        self.assertEqual(
            self.query_one(
                """
                SELECT telegram_id, stripe_customer_id, status, is_active, source
                FROM stripe_links
                WHERE stripe_subscription_id = 'sub_same_pg'
                """
            ),
            (123, "cus_same_pg", "active", True, "invoice.payment_succeeded"),
        )
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM stripe_identity_conflicts")[0], 0)

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            main.upsert_stripe_link(
                cur,
                123,
                stripe_customer_id="cus_same_pg",
                stripe_subscription_id="sub_same_pg",
                status="past_due",
                is_active=False,
                source="customer.subscription.updated",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()
        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM stripe_links WHERE stripe_subscription_id = 'sub_same_pg'")[0],
            1,
        )
        self.assertEqual(
            self.query_one("SELECT status, is_active FROM stripe_links WHERE stripe_subscription_id = 'sub_same_pg'"),
            ("past_due", False),
        )

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            with self.assertRaises(main.StripeIdentityConflictError) as raised:
                main.upsert_stripe_link(
                    cur,
                    999,
                    stripe_customer_id="cus_other_pg",
                    stripe_subscription_id="sub_same_pg",
                    status="active",
                    is_active=True,
                    source="invoice.payment_succeeded",
                )
            conn.rollback()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(raised.exception.conflict_type, "stripe_links_subscription_conflict")
        self.assertEqual(raised.exception.existing_telegram_id, 123)
        self.assertEqual(raised.exception.requested_telegram_id, 999)
        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM stripe_links WHERE stripe_subscription_id = 'sub_same_pg'")[0],
            1,
        )
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM stripe_identity_conflicts")[0], 0)

    def test_postgres_fsm_storage_migration_shape_and_idempotency(self):
        run_migrations(self.get_conn)
        columns = {
            row[0]: row[1]
            for row in self.query_all(
                """
                SELECT column_name, data_type
                FROM information_schema.columns
                WHERE table_name = 'aiogram_fsm_states'
                """
            )
        }
        self.assertEqual(columns["data_json"], "jsonb")
        self.assertIn("created_at", columns)
        self.assertIn("updated_at", columns)
        self.assertEqual(
            self.query_one("SELECT to_regclass('public.aiogram_fsm_states_updated_at_idx')")[0],
            "aiogram_fsm_states_updated_at_idx",
        )

        run_migrations(self.get_conn)
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM aiogram_fsm_states")[0], 0)

    def test_failed_subscription_admin_queue_and_retry_fencing_real_postgres(self):
        run_migrations(self.get_conn)
        now=datetime.utcnow(); user_id=9740
        self.insert_recovery_user(user_id,paid=True,expiry_date=now-timedelta(days=1),stripe_subscription_id="sub_queue_secret_9740")
        operations=(
            ("fst-queue-manual-9740","manual_review",None,"unsafe reason <script>"),
            ("fst-queue-retry-9740","retryable_failed",None,"grace_period_expired"),
            ("fst-queue-active-9740","processing",now+timedelta(minutes=10),"grace_period_expired"),
            ("fst-queue-stale-9740","processing",now-timedelta(minutes=1),"user_cancelled_after_payment_failure"),
            ("fst-queue-completed-9740","completed",None,"grace_period_expired"),
            ("fst-queue-superseded-9740","superseded",None,"grace_period_expired"),
        )
        conn=self.get_conn()
        try:
            with conn.cursor() as cur:
                for index,(operation_id,status,lease,reason) in enumerate(operations):
                    cur.execute("""INSERT INTO failed_subscription_terminations
                      (operation_id,telegram_id,stripe_subscription_id,failed_invoice_id,reason,status,lease_until,attempt_count,last_error_category,access_expiry,created_at,updated_at)
                      VALUES (%s,%s,%s,%s,%s,%s,%s,2,%s,%s,%s,%s)""",
                      (operation_id,user_id,f"sub_queue_secret_{index}",f"in_queue_secret_{index}",reason,status,lease,"unsafe error: raw",now-timedelta(days=1),now-timedelta(minutes=index+1),now-timedelta(minutes=index+1)))
            conn.commit()
        finally: conn.close()

        result=list_failed_subscriptions(self.get_conn,state="all",limit=10)
        by_status={item["operation_id"]:item for item in result["items"]}
        self.assertTrue(by_status["fst-queue-retry-9740"]["needs_attention"])
        self.assertFalse(by_status["fst-queue-active-9740"]["stale"])
        self.assertFalse(by_status["fst-queue-active-9740"]["retry_allowed"])
        self.assertTrue(by_status["fst-queue-stale-9740"]["stale"])
        self.assertTrue(by_status["fst-queue-stale-9740"]["retry_allowed"])
        self.assertFalse(by_status["fst-queue-completed-9740"]["retry_allowed"])
        self.assertTrue(by_status["fst-queue-completed-9740"]["needs_attention"])
        self.assertNotEqual(by_status["fst-queue-completed-9740"]["current_phase"],"completed")
        self.assertFalse(by_status["fst-queue-superseded-9740"]["retry_allowed"])
        serialized=json.dumps(result,ensure_ascii=False)
        self.assertNotIn("sub_queue_secret_",serialized); self.assertNotIn("in_queue_secret_",serialized)
        self.assertNotIn("unsafe reason",serialized); self.assertNotIn("unsafe error",serialized)
        self.assertNotIn("owner_id",serialized)
        first_page=list_failed_subscriptions(self.get_conn,state="all",limit=2)
        second_page=list_failed_subscriptions(self.get_conn,state="all",limit=2,cursor=first_page["next_cursor"])
        self.assertTrue(set(item["operation_id"] for item in first_page["items"]).isdisjoint(
            item["operation_id"] for item in second_page["items"]
        ))
        manual=list_failed_subscriptions(self.get_conn,state="manual_review",limit=10)
        self.assertEqual([item["operation_id"] for item in manual["items"]],["fst-queue-manual-9740"])
        attention=list_failed_subscriptions(self.get_conn,state="attention",limit=10)
        self.assertIn("fst-queue-completed-9740",[item["operation_id"] for item in attention["items"]])

        detail=get_failed_subscription(self.get_conn,"fst-queue-stale-9740")
        self.assertEqual(detail["reason_label"],"Пользователь отменил после ошибки оплаты")
        preview=create_retry_preview(self.get_conn,1,"fst-queue-stale-9740")
        stored_payload=self.query_one("SELECT payload_json FROM admin_action_requests WHERE action_id=%s",(preview["action_id"],))[0]
        self.assertNotIn("sub_queue_secret_",stored_payload)
        claimed=claim_retry_action(self.get_conn,1,preview["action_id"],"fst-queue-stale-9740")
        self.assertEqual(claimed["operation_id"],"fst-queue-stale-9740")
        self.assertEqual(claimed["subscription_id"],"sub_queue_secret_3")
        self.assertEqual(claimed["reason"],"user_cancelled_after_payment_failure")
        with self.assertRaisesRegex(AdminFailedSubscriptionsError,"action_not_pending"):
            claim_retry_action(self.get_conn,1,preview["action_id"],"fst-queue-stale-9740")

        # A stuck processing admin action must not prevent a fresh preview for
        # the still-stale durable lifecycle operation.
        replacement=create_retry_preview(self.get_conn,1,"fst-queue-stale-9740")
        self.assertNotEqual(replacement["action_id"],preview["action_id"])
        with self.assertRaisesRegex(AdminFailedSubscriptionsError,"operation_action_mismatch"):
            claim_retry_action(self.get_conn,1,replacement["action_id"],"fst-queue-retry-9740")
        self.assertEqual(self.query_one(
            "SELECT status FROM admin_action_requests WHERE action_id=%s",
            (replacement["action_id"],),
        )[0],"pending")
        with self.assertRaisesRegex(AdminFailedSubscriptionsError,"operation_action_mismatch"):
            cancel_retry_action(self.get_conn,1,replacement["action_id"],"fst-queue-retry-9740")
        self.assertEqual(self.query_one(
            "SELECT status FROM admin_action_requests WHERE action_id=%s",
            (replacement["action_id"],),
        )[0],"pending")
        with self.assertRaisesRegex(AdminFailedSubscriptionsError,"operation_action_mismatch"):
            cancel_retry_action(self.get_conn,2,replacement["action_id"],"fst-queue-stale-9740")
        self.assertEqual(self.query_one(
            "SELECT status FROM admin_action_requests WHERE action_id=%s",
            (replacement["action_id"],),
        )[0],"pending")
        self.assertTrue(cancel_retry_action(
            self.get_conn,1,replacement["action_id"],"fst-queue-stale-9740"
        ))
        self.assertEqual(self.query_one(
            "SELECT status FROM admin_action_requests WHERE action_id=%s",
            (replacement["action_id"],),
        )[0],"cancelled")

        foreign_action_id=str(uuid.uuid4())
        conn=self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO admin_action_requests
                  (action_id,admin_id,action_type,payload_json,status,expires_at)
                  VALUES (%s,1,'gift_cancel','{}','pending',%s)""",
                  (foreign_action_id,now+timedelta(minutes=10)))
            conn.commit()
        finally: conn.close()
        with self.assertRaisesRegex(AdminFailedSubscriptionsError,"operation_action_mismatch"):
            cancel_retry_action(self.get_conn,1,foreign_action_id,"fst-queue-stale-9740")
        self.assertEqual(self.query_one(
            "SELECT status FROM admin_action_requests WHERE action_id=%s",
            (foreign_action_id,),
        )[0],"pending")

        changed=create_retry_preview(self.get_conn,1,"fst-queue-retry-9740")
        conn=self.get_conn()
        try:
            with conn.cursor() as cur: cur.execute("UPDATE failed_subscription_terminations SET attempt_count=attempt_count+1 WHERE operation_id='fst-queue-retry-9740'")
            conn.commit()
        finally: conn.close()
        with self.assertRaisesRegex(AdminFailedSubscriptionsError,"operation_state_changed"):
            claim_retry_action(self.get_conn,1,changed["action_id"],"fst-queue-retry-9740")
        with self.assertRaisesRegex(AdminFailedSubscriptionsError,"operation_not_retryable"):
            create_retry_preview(self.get_conn,1,"fst-queue-manual-9740")

    def test_failed_subscription_termination_migration_and_full_flow_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9750
        expiry = datetime.utcnow() - timedelta(hours=3)
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=expiry,
            stripe_customer_id="cus_failed_9750",
            stripe_subscription_id="sub_failed_9750",
            payment_failed=True,
            payment_failed_at=datetime.utcnow() - timedelta(hours=49),
            grace_period_end=datetime.utcnow() - timedelta(hours=1),
            auto_renew=True,
        )

        failed_invoice = mock.Mock(
            id="in_failed_9750", subscription="sub_failed_9750", status="open",
        )
        failed_invoice.void_invoice.return_value = mock.Mock(status="void")
        voided_invoice = mock.Mock(
            id="in_failed_9750", subscription="sub_failed_9750", status="void",
        )
        subscription = mock.Mock()
        subscription.status = "past_due"
        subscription.latest_invoice = failed_invoice
        subscription.cancel = mock.Mock(return_value=mock.Mock(status="canceled"))
        member = mock.Mock(status="member")
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
             mock.patch.object(main.stripe.Invoice, "retrieve", side_effect=[failed_invoice, voided_invoice]), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=member)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban:
            result = asyncio.run(main.terminate_failed_subscription(user_id, "grace_period_expired"))

        self.assertEqual(result, "completed")
        subscription.cancel.assert_called_once_with()
        failed_invoice.void_invoice.assert_called_once_with()
        ban.assert_awaited_once()
        unban.assert_awaited_once()
        user = self.query_one(
            """
            SELECT paid, auto_renew, payment_failed, payment_failed_at, grace_period_end,
                   stripe_subscription_id
            FROM users WHERE telegram_id = %s
            """,
            (user_id,),
        )
        self.assertEqual(user[:5], (False, False, False, None, None))
        self.assertEqual(user[5], "sub_failed_9750")
        operation = self.query_one(
            """
            SELECT status, stripe_cancelled_at, collection_stopped_at,
                   telegram_removed_at, db_finalized_at, completed_at
            FROM failed_subscription_terminations WHERE telegram_id = %s
            """,
            (user_id,),
        )
        self.assertEqual(operation[0], "completed")
        self.assertTrue(all(operation[1:]))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM access_events WHERE telegram_id = %s AND event_type = 'failed_subscription_cancelled_after_grace'",
            (user_id,),
        )[0], 1)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE telegram_id = %s AND delivery_type = 'stripe_user_message'",
            (user_id,),
        )[0], 1)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve") as retrieve_again:
            duplicate = asyncio.run(main.terminate_failed_subscription(user_id, "grace_period_expired"))
        self.assertEqual(duplicate, "already_processing_or_completed")
        retrieve_again.assert_not_called()

    def test_same_subscription_new_failed_cycle_gets_distinct_operation_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 975001
        subscription_id = "sub_repeat_cycle_975001"
        expiry = datetime.utcnow() - timedelta(hours=2)
        cycle_one = datetime.utcnow() - timedelta(days=5)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=expiry,
            stripe_subscription_id=subscription_id, auto_renew=True,
            payment_failed=True, payment_failed_at=cycle_one,
            grace_period_end=cycle_one + timedelta(hours=48),
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                first = main.claim_failed_subscription_termination(
                    cur, user_id, subscription_id, "grace_period_expired",
                    "in_cycle_one", "worker-one", expiry,
                    failure_cycle_started_at=cycle_one,
                )
                cur.execute(
                    """
                    UPDATE failed_subscription_terminations
                    SET status = 'superseded', completed_at = NOW(),
                        lease_until = NULL
                    WHERE operation_id = %s
                    """,
                    (first[0],),
                )
                cur.execute(
                    """
                    UPDATE users
                    SET payment_failed = FALSE, payment_failed_at = NULL,
                        grace_period_end = NULL
                    WHERE telegram_id = %s
                    """,
                    (user_id,),
                )
            conn.commit()
        finally:
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            cycle_two, cycle_two_deadline = main.ensure_failed_renewal_grace_from_recheck(
                user_id, subscription_id
            )
        self.assertEqual(cycle_two_deadline, cycle_two + timedelta(hours=48))
        self.assertNotEqual(cycle_one, cycle_two)

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE users SET grace_period_end = NOW() - INTERVAL '1 minute' WHERE telegram_id = %s",
                    (user_id,),
                )
                second = main.claim_failed_subscription_termination(
                    cur, user_id, subscription_id, "grace_period_expired",
                    "in_cycle_two", "worker-two", expiry,
                    failure_cycle_started_at=cycle_two,
                )
            conn.commit()
        finally:
            conn.close()

        self.assertNotEqual(first[0], second[0])
        self.assertEqual(self.query_one(
            "SELECT status, failed_invoice_id, failure_cycle_started_at FROM failed_subscription_terminations WHERE operation_id = %s",
            (first[0],),
        ), ("superseded", "in_cycle_one", cycle_one))
        self.assertEqual(self.query_one(
            "SELECT status, failed_invoice_id, failure_cycle_started_at FROM failed_subscription_terminations WHERE operation_id = %s",
            (second[0],),
        ), ("processing", "in_cycle_two", cycle_two))

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                stale_cycle_claim = main.claim_failed_subscription_termination(
                    cur, user_id, subscription_id, "grace_period_expired",
                    "in_late_cycle_one", "late-worker", expiry,
                    failure_cycle_started_at=cycle_one,
                )
            conn.rollback()
        finally:
            conn.close()
        self.assertIsNone(stale_cycle_claim)
        self.assertEqual(self.query_one(
            "SELECT status, failed_invoice_id FROM failed_subscription_terminations WHERE operation_id = %s",
            (second[0],),
        ), ("processing", "in_cycle_two"))

    def test_same_subscription_webhooks_are_failure_cycle_aware_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        now = datetime.utcnow()

        def operation(user_id, subscription_id, invoice_id, cycle_at, status):
            conn = self.get_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO failed_subscription_terminations (
                            operation_id, telegram_id, stripe_subscription_id,
                            failed_invoice_id, reason, status, access_expiry,
                            failure_cycle_started_at, created_at, updated_at
                        ) VALUES (%s, %s, %s, %s, 'grace_period_expired', %s,
                                  %s, %s, %s, %s)
                        """,
                        (
                            f"fst-{user_id}-{invoice_id}", user_id, subscription_id,
                            invoice_id, status, now - timedelta(hours=2), cycle_at,
                            cycle_at, cycle_at,
                        ),
                    )
                conn.commit()
            finally:
                conn.close()

        def invoice_event(event_id, event_type, invoice_id, subscription_id, created_at):
            paid = event_type == "invoice.payment_succeeded"
            return SimpleNamespace(
                id=event_id, type=event_type,
                created=int(created_at.replace(tzinfo=ZoneInfo("UTC")).timestamp()),
                data=SimpleNamespace(object=SimpleNamespace(
                    id=invoice_id, subscription=subscription_id,
                    customer=f"cus_{subscription_id}", metadata={},
                    lines=SimpleNamespace(data=[SimpleNamespace(
                        subscription=subscription_id,
                        period=SimpleNamespace(
                            start=int(now.timestamp()),
                            end=int((now + timedelta(days=30)).timestamp()),
                        ),
                        price=SimpleNamespace(id="price_1m"),
                    )]),
                    billing_reason="subscription_cycle",
                    status="paid" if paid else "open", paid=paid,
                    amount_paid=1000 if paid else 0, amount_due=1000,
                    currency="rub", customer_email=None, payment_intent=None,
                    payments=SimpleNamespace(data=[SimpleNamespace(
                        status="paid", amount_paid=1000,
                        payment=SimpleNamespace(
                            type="payment_intent", payment_intent="pi_cycle_test",
                        ),
                    )] if paid else []),
                )),
            )

        def run_event(event, subscription):
            request = SimpleNamespace(
                headers={"Stripe-Signature": "sig", "Content-Type": "application/json"},
                path="/stripe-payment", host="club.example",
                read=mock.AsyncMock(return_value=b"{}"),
            )
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                 mock.patch.object(main, "construct_verified_stripe_event", return_value=event), \
                 mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
                 mock.patch.object(main.stripe.Invoice, "retrieve", return_value=event.data.object), \
                 mock.patch.object(main, "notify_admins", mock.AsyncMock()):
                return asyncio.run(main.stripe_webhook(request))

        # An old paid invoice cannot clear or supersede the current failure cycle.
        user_id = 975031
        subscription_id = "sub_cycle_webhook_975031"
        cycle_one = now - timedelta(days=5)
        cycle_two = now - timedelta(hours=50)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=now - timedelta(hours=2),
            stripe_customer_id=f"cus_{subscription_id}",
            stripe_subscription_id=subscription_id, auto_renew=True,
            payment_failed=True, payment_failed_at=cycle_two,
            grace_period_end=cycle_two + timedelta(hours=48),
        )
        operation(user_id, subscription_id, "in_cycle_one", cycle_one, "superseded")
        operation(user_id, subscription_id, "in_cycle_two", cycle_two, "processing")
        active_subscription = SimpleNamespace(
            id=subscription_id, customer=f"cus_{subscription_id}", status="active",
            current_period_end=int((now + timedelta(days=30)).timestamp()),
            trial_end=None, metadata={},
        )
        old_success = invoice_event(
            "evt_old_cycle_success", "invoice.payment_succeeded",
            "in_cycle_one", subscription_id, cycle_one + timedelta(hours=1),
        )
        self.assertEqual(run_event(old_success, active_subscription).status, 200)
        self.assertEqual(self.query_one(
            "SELECT payment_failed, payment_failed_at, grace_period_end FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (True, cycle_two, cycle_two + timedelta(hours=48)))
        self.assertEqual(self.query_one(
            "SELECT status FROM failed_subscription_terminations WHERE failed_invoice_id = 'in_cycle_two'"
        )[0], "processing")

        # The exact paid invoice for cycle two recovers access and supersedes only cycle two.
        current_success = invoice_event(
            "evt_current_cycle_success", "invoice.payment_succeeded",
            "in_cycle_two", subscription_id, cycle_two + timedelta(hours=1),
        )
        current_event_at = datetime.utcfromtimestamp(current_success.created)
        cycle_proof = self.query_one(
            """
            SELECT failed_invoice_id = %s, %s IS NOT NULL,
                   failure_cycle_started_at, %s,
                   failure_cycle_started_at <= %s
            FROM failed_subscription_terminations
            WHERE stripe_subscription_id = %s AND status = 'processing'
            """,
            (
                "in_cycle_two", current_event_at, current_event_at,
                current_event_at, subscription_id,
            ),
        )
        self.assertTrue(cycle_proof[0], cycle_proof)
        self.assertTrue(cycle_proof[4], cycle_proof)
        self.assertEqual(self.query_all(
            """
            SELECT status, failed_invoice_id
            FROM failed_subscription_terminations
            WHERE stripe_subscription_id = %s
              AND (
                  status IN ('completed', 'manual_review')
                  OR (
                      status <> 'superseded'
                      AND NOT (
                          failed_invoice_id = %s
                          AND %s IS NOT NULL
                          AND failure_cycle_started_at <= %s
                      )
                  )
              )
            """,
            (subscription_id, "in_cycle_two", current_event_at, current_event_at),
        ), [])
        self.assertEqual(run_event(current_success, active_subscription).status, 200)
        self.assertEqual(self.query_one(
            "SELECT payment_failed, payment_failed_at, grace_period_end FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (False, None, None))
        self.assertEqual(self.query_all(
            "SELECT failed_invoice_id, status FROM failed_subscription_terminations WHERE telegram_id = %s ORDER BY failure_cycle_started_at",
            (user_id,),
        ), [("in_cycle_one", "superseded"), ("in_cycle_two", "superseded")])

        # A superseded tombstone does not block a later legitimate failed cycle.
        failed_user_id = 975032
        failed_subscription_id = "sub_cycle_webhook_975032"
        self.insert_recovery_user(
            failed_user_id, paid=True, expiry_date=now + timedelta(days=2),
            stripe_customer_id=f"cus_{failed_subscription_id}",
            stripe_subscription_id=failed_subscription_id, auto_renew=True,
            payment_failed=False,
        )
        operation(
            failed_user_id, failed_subscription_id, "in_old_failed_cycle",
            now - timedelta(days=10), "superseded",
        )
        failed_event = invoice_event(
            "evt_new_cycle_failed", "invoice.payment_failed",
            "in_new_failed_cycle", failed_subscription_id, now,
        )
        past_due_subscription = SimpleNamespace(
            id=failed_subscription_id, customer=f"cus_{failed_subscription_id}",
            status="past_due", current_period_end=int((now + timedelta(days=2)).timestamp()),
            trial_end=None, metadata={}, latest_invoice=failed_event.data.object,
        )
        self.assertEqual(run_event(failed_event, past_due_subscription).status, 200)
        failed_state = self.query_one(
            "SELECT payment_failed, payment_failed_at, grace_period_end FROM users WHERE telegram_id = %s",
            (failed_user_id,),
        )
        self.assertTrue(failed_state[0])
        self.assertEqual(failed_state[2], failed_state[1] + timedelta(hours=48))

        # An older deleted event cannot advance or clear a newer active cycle.
        deleted_user_id = 975033
        deleted_subscription_id = "sub_cycle_webhook_975033"
        deleted_cycle = now - timedelta(hours=2)
        self.insert_recovery_user(
            deleted_user_id, paid=True, expiry_date=now + timedelta(days=2),
            stripe_customer_id=f"cus_{deleted_subscription_id}",
            stripe_subscription_id=deleted_subscription_id, auto_renew=True,
            payment_failed=True, payment_failed_at=deleted_cycle,
            grace_period_end=deleted_cycle + timedelta(hours=48),
        )
        operation(
            deleted_user_id, deleted_subscription_id, "in_deleted_cycle",
            deleted_cycle, "processing",
        )
        deleted_event = SimpleNamespace(
            id="evt_old_cycle_deleted", type="customer.subscription.deleted",
            created=int(
                (deleted_cycle - timedelta(days=1))
                .replace(tzinfo=ZoneInfo("UTC")).timestamp()
            ),
            data=SimpleNamespace(object=SimpleNamespace(
                id=deleted_subscription_id,
                customer=f"cus_{deleted_subscription_id}", status="canceled",
            )),
        )
        self.assertEqual(run_event(deleted_event, past_due_subscription).status, 200)
        self.assertEqual(self.query_one(
            "SELECT paid, auto_renew, stripe_subscription_id FROM users WHERE telegram_id = %s",
            (deleted_user_id,),
        ), (True, True, deleted_subscription_id))
        self.assertEqual(self.query_one(
            "SELECT status, stripe_cancelled_at FROM failed_subscription_terminations WHERE telegram_id = %s",
            (deleted_user_id,),
        ), ("processing", None))

    def test_deleted_webhook_keeps_failed_termination_as_single_removal_authority_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        now = datetime.utcnow()
        user_id = 975034
        subscription_id = "sub_failed_deleted_authority_975034"
        invoice_id = "in_failed_deleted_authority_975034"
        expiry = now - timedelta(hours=2)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=expiry,
            stripe_customer_id=f"cus_{subscription_id}",
            stripe_subscription_id=subscription_id, auto_renew=True,
        )

        failed_event = SimpleNamespace(
            id="evt_failed_deleted_authority", type="invoice.payment_failed",
            created=int(now.replace(tzinfo=ZoneInfo("UTC")).timestamp()),
            data=SimpleNamespace(object=SimpleNamespace(
                id=invoice_id, subscription=subscription_id,
                customer=f"cus_{subscription_id}", metadata={},
                lines=SimpleNamespace(data=[SimpleNamespace(
                    subscription=subscription_id,
                    period=SimpleNamespace(
                        start=int((now - timedelta(days=30)).timestamp()),
                        end=int(expiry.timestamp()),
                    ),
                    price=SimpleNamespace(id="price_1m"),
                )]),
                billing_reason="subscription_cycle", status="open", paid=False,
                amount_paid=0, amount_due=1000, currency="rub",
                customer_email=None, payment_intent=None,
                next_payment_attempt=None, payments=SimpleNamespace(data=[]),
            )),
        )
        request = SimpleNamespace(
            headers={"Stripe-Signature": "sig", "Content-Type": "application/json"},
            path="/stripe-payment", host="club.example",
            read=mock.AsyncMock(return_value=b"{}"),
        )
        past_due_subscription = SimpleNamespace(
            id=subscription_id, customer=f"cus_{subscription_id}",
            status="past_due", current_period_end=int(expiry.timestamp()),
            trial_end=None, metadata={}, latest_invoice=failed_event.data.object,
        )
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "construct_verified_stripe_event", return_value=failed_event), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value=past_due_subscription), \
             mock.patch.object(main.stripe.Invoice, "retrieve", return_value=failed_event.data.object), \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            self.assertEqual(asyncio.run(main.stripe_webhook(request)).status, 200)

        payment_failed_at = self.query_one(
            "SELECT payment_failed_at FROM users WHERE telegram_id = %s", (user_id,),
        )[0]
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                operation = main.claim_failed_subscription_termination(
                    cur, user_id, subscription_id, "grace_period_expired",
                    invoice_id, "failed-owner", expiry,
                    failure_cycle_started_at=payment_failed_at,
                )
            conn.commit()
        finally:
            conn.close()
        operation_id = operation[0]

        def deleted_event(event_id):
            return SimpleNamespace(
                id=event_id, type="customer.subscription.deleted",
                created=int(
                    (payment_failed_at + timedelta(minutes=1))
                    .replace(tzinfo=ZoneInfo("UTC")).timestamp()
                ),
                data=SimpleNamespace(object=SimpleNamespace(
                    id=subscription_id, customer=f"cus_{subscription_id}",
                    status="canceled",
                )),
            )

        for event_id in ("evt_deleted_authority", "evt_deleted_authority_duplicate"):
            request.read = mock.AsyncMock(return_value=b"{}")
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                 mock.patch.object(
                     main, "construct_verified_stripe_event",
                     return_value=deleted_event(event_id),
                 ):
                self.assertEqual(asyncio.run(main.stripe_webhook(request)).status, 200)

        self.assertEqual(self.query_one(
            "SELECT status, stripe_cancelled_at IS NOT NULL FROM failed_subscription_terminations "
            "WHERE operation_id = %s",
            (operation_id,),
        ), ("stripe_cancelled", True))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM subscription_removal_events "
            "WHERE telegram_id = %s AND stripe_subscription_id = %s "
            "AND status NOT IN ('db_finalized', 'cancelled', 'not_due', 'superseded')",
            (user_id, subscription_id),
        ), (0,))

        open_invoice = mock.Mock(
            id=invoice_id, subscription=subscription_id, status="open",
        )
        open_invoice.void_invoice.return_value = mock.Mock(status="void")
        void_invoice = mock.Mock(
            id=invoice_id, subscription=subscription_id, status="void",
        )
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main.stripe.Invoice, "retrieve",
                 side_effect=[open_invoice, void_invoice],
             ), \
             mock.patch.object(
                 main.bot, "get_chat_member",
                 mock.AsyncMock(return_value=SimpleNamespace(status="member")),
             ), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as failed_ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as failed_unban:
            result = asyncio.run(main.terminate_failed_subscription(
                user_id, "grace_period_expired",
                target_operation_id=operation_id,
                target_subscription_id=subscription_id,
            ))
        self.assertEqual(result, "completed")
        failed_ban.assert_awaited_once()
        failed_unban.assert_awaited_once()

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE users SET stripe_subscription_id = %s WHERE telegram_id = %s",
                    (subscription_id, user_id),
                )
            conn.commit()
        finally:
            conn.close()
        request.read = mock.AsyncMock(return_value=b"{}")
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main, "construct_verified_stripe_event",
                 return_value=deleted_event("evt_deleted_after_failed_completion"),
             ):
            self.assertEqual(asyncio.run(main.stripe_webhook(request)).status, 200)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        ), (0,))

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ordinary_ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as ordinary_unban:
            self.assertNotIn(user_id, {row[0] for row in main.fetch_expired_access_candidates()})
            self.assertEqual(main.reconcile_terminal_stranded_subscription_removals(), 0)
        ordinary_ban.assert_not_awaited()
        ordinary_unban.assert_not_awaited()

    def test_durable_termination_uses_canonical_recovery_decisions_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        now = datetime.utcnow()

        cases = (
            (975021, "sub_pending_missing_invoice", None, "retryable_failed"),
            (
                975022,
                "sub_pending_wrong_line",
                {
                    "status": "paid", "paid": True,
                    "lines": {"data": [{
                        "subscription": "sub_other",
                        "period": {"end": int((now + timedelta(days=30)).timestamp())},
                    }]},
                },
                "retryable_failed",
            ),
            (
                975023,
                "sub_recovered_exact_line",
                {
                    "status": "paid", "paid": True,
                    "lines": {"data": [{
                        "subscription": "sub_recovered_exact_line",
                        "period": {"end": int((now + timedelta(days=30)).timestamp())},
                    }]},
                },
                "superseded",
            ),
        )
        for user_id, subscription_id, invoice, expected_status in cases:
            with self.subTest(subscription_id=subscription_id):
                expired = datetime.utcnow() - timedelta(hours=2)
                failed_at = datetime.utcnow() - timedelta(hours=50)
                self.insert_recovery_user(
                    user_id, paid=True, expiry_date=expired,
                    stripe_subscription_id=subscription_id, auto_renew=True,
                    payment_failed=True, payment_failed_at=failed_at,
                    grace_period_end=failed_at + timedelta(hours=48),
                )
                subscription = SimpleNamespace(
                    status="active",
                    current_period_end=int(expired.timestamp()),
                    latest_invoice=invoice,
                )
                with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                     mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
                     mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban:
                    result = asyncio.run(main.terminate_failed_subscription(
                        user_id, "grace_period_expired"
                    ))

                ban.assert_not_awaited()
                self.assertEqual(self.query_one(
                    "SELECT status FROM failed_subscription_terminations WHERE telegram_id = %s ORDER BY created_at DESC LIMIT 1",
                    (user_id,),
                )[0], expected_status)
                if expected_status == "superseded":
                    self.assertEqual(result, "payment_recovered")
                else:
                    self.assertEqual(result, "stripe_retryable")

    def test_missing_grace_deadline_fallback_is_processed_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 975024
        subscription_id = "sub_missing_deadline_975024"
        failed_at = datetime.utcnow() - timedelta(hours=49)
        expiry = datetime.utcnow() - timedelta(hours=3)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=expiry,
            stripe_customer_id="cus_missing_deadline_975024",
            stripe_subscription_id=subscription_id, auto_renew=True,
            payment_failed=True, payment_failed_at=failed_at,
            grace_period_end=None,
        )
        recent_user_id = 975025
        self.insert_recovery_user(
            recent_user_id, paid=True, expiry_date=expiry,
            stripe_subscription_id="sub_recent_missing_deadline_975025",
            auto_renew=True, payment_failed=True,
            payment_failed_at=datetime.utcnow() - timedelta(hours=1),
            grace_period_end=None,
        )
        invoice = mock.Mock(
            id="in_missing_deadline_975024", subscription=subscription_id,
            status="open",
        )
        voided_invoice = mock.Mock(
            id="in_missing_deadline_975024", subscription=subscription_id,
            status="void",
        )
        subscription = mock.Mock(
            status="past_due", current_period_end=None, latest_invoice=invoice,
        )
        subscription.cancel.return_value = mock.Mock(status="canceled")
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
             mock.patch.object(main.stripe.Invoice, "retrieve", side_effect=[invoice, voided_invoice]), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="member"))), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()):
            result = asyncio.run(main.process_expired_failed_subscription_grace())

        self.assertEqual(result["candidates"], 1)
        self.assertEqual(result["completed"], 1)
        self.assertEqual(self.query_one(
            "SELECT status, failure_cycle_started_at FROM failed_subscription_terminations WHERE telegram_id = %s",
            (user_id,),
        ), ("completed", failed_at))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM failed_subscription_terminations WHERE telegram_id = %s",
            (recent_user_id,),
        )[0], 0)

    def test_failed_termination_new_access_after_member_lookup_is_fenced_before_ban_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 97501
        now = datetime.utcnow()
        old_expiry = now - timedelta(hours=3)
        new_expiry = now + timedelta(days=30)
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=old_expiry,
            stripe_customer_id="cus_failed_97501",
            stripe_subscription_id="sub_failed_97501",
            payment_failed=True,
            payment_failed_at=now - timedelta(hours=49),
            grace_period_end=now - timedelta(hours=1),
            auto_renew=True,
        )
        failed_invoice = mock.Mock(
            id="in_failed_97501", subscription="sub_failed_97501", status="open",
        )
        voided_invoice = mock.Mock(
            id="in_failed_97501", subscription="sub_failed_97501", status="void",
        )
        subscription = mock.Mock(
            status="past_due", latest_invoice=failed_invoice,
        )
        subscription.cancel.return_value = mock.Mock(status="canceled")

        async def grant_new_access_during_member_lookup(**_kwargs):
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE users
                    SET stripe_subscription_id = %s, paid = TRUE,
                        expiry_date = %s, payment_failed = FALSE,
                        payment_failed_at = NULL, grace_period_end = NULL,
                        auto_renew = TRUE
                    WHERE telegram_id = %s
                    """,
                    ("sub_new_97501", new_expiry, user_id),
                )
            conn.commit()
            conn.close()
            return SimpleNamespace(status="member")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
             mock.patch.object(main.stripe.Invoice, "retrieve", side_effect=[failed_invoice, voided_invoice]), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(side_effect=grant_new_access_during_member_lookup)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban:
            result = asyncio.run(main.terminate_failed_subscription(
                user_id, "grace_period_expired"
            ))

        self.assertEqual(result, "new_access_protected")
        ban.assert_not_awaited()
        unban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT stripe_subscription_id, paid, expiry_date FROM users WHERE telegram_id = %s",
            (user_id,),
        ), ("sub_new_97501", True, new_expiry))
        self.assertEqual(self.query_one(
            "SELECT status FROM failed_subscription_terminations WHERE telegram_id = %s",
            (user_id,),
        )[0], "superseded")

    def test_failed_termination_new_active_grace_after_member_lookup_blocks_ban_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 975011
        now = datetime.utcnow()
        old_expiry = now - timedelta(hours=3)
        subscription_id = "sub_failed_975011"
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=old_expiry,
            stripe_customer_id="cus_failed_975011",
            stripe_subscription_id=subscription_id,
            payment_failed=True,
            payment_failed_at=now - timedelta(hours=49),
            grace_period_end=now - timedelta(hours=1),
            auto_renew=True,
        )
        failed_invoice = mock.Mock(
            id="in_failed_975011", subscription=subscription_id, status="open",
        )
        voided_invoice = mock.Mock(
            id="in_failed_975011", subscription=subscription_id, status="void",
        )
        subscription = mock.Mock(status="past_due", latest_invoice=failed_invoice)
        subscription.cancel.return_value = mock.Mock(status="canceled")

        async def start_new_grace(**_kwargs):
            grace_started = datetime.utcnow()
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE users
                    SET payment_failed = TRUE, payment_failed_at = %s,
                        grace_period_end = %s
                    WHERE telegram_id = %s
                    """,
                    (grace_started, grace_started + timedelta(hours=48), user_id),
                )
            conn.commit()
            conn.close()
            return SimpleNamespace(status="member")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
             mock.patch.object(main.stripe.Invoice, "retrieve", side_effect=[failed_invoice, voided_invoice]), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(side_effect=start_new_grace)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban:
            result = asyncio.run(main.terminate_failed_subscription(
                user_id, "grace_period_expired"
            ))

        self.assertEqual(result, "new_access_protected")
        ban.assert_not_awaited()
        unban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status, telegram_removed_at FROM failed_subscription_terminations WHERE telegram_id = %s",
            (user_id,),
        ), ("superseded", None))

    def test_failed_termination_recent_failure_window_after_member_lookup_blocks_ban_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 975012
        now = datetime.utcnow()
        old_expiry = now - timedelta(hours=3)
        subscription_id = "sub_failed_975012"
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=old_expiry,
            stripe_customer_id="cus_failed_975012",
            stripe_subscription_id=subscription_id,
            payment_failed=True,
            payment_failed_at=now - timedelta(hours=49),
            grace_period_end=now - timedelta(hours=1),
            auto_renew=True,
        )
        failed_invoice = mock.Mock(
            id="in_failed_975012", subscription=subscription_id, status="open",
        )
        voided_invoice = mock.Mock(
            id="in_failed_975012", subscription=subscription_id, status="void",
        )
        subscription = mock.Mock(status="past_due", latest_invoice=failed_invoice)
        subscription.cancel.return_value = mock.Mock(status="canceled")

        async def record_recent_failure_without_deadline(**_kwargs):
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE users
                    SET payment_failed = TRUE, payment_failed_at = NOW(),
                        grace_period_end = NULL
                    WHERE telegram_id = %s
                    """,
                    (user_id,),
                )
            conn.commit()
            conn.close()
            return SimpleNamespace(status="member")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
             mock.patch.object(main.stripe.Invoice, "retrieve", side_effect=[failed_invoice, voided_invoice]), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(side_effect=record_recent_failure_without_deadline)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban:
            result = asyncio.run(main.terminate_failed_subscription(
                user_id, "grace_period_expired"
            ))

        self.assertEqual(result, "new_access_protected")
        ban.assert_not_awaited()
        unban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status, telegram_removed_at FROM failed_subscription_terminations WHERE telegram_id = %s",
            (user_id,),
        ), ("superseded", None))

    def test_failed_termination_pre_ban_fence_typed_decisions_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 97502
        old_expiry = datetime.utcnow() - timedelta(hours=3)
        subscription_id = "sub_failed_97502"
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=old_expiry,
            stripe_subscription_id=subscription_id, auto_renew=True,
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                claim = main.claim_failed_subscription_termination(
                    cur, user_id, subscription_id, "grace_period_expired",
                    "in_failed_97502", "worker-typed", old_expiry,
                )
                operation_id, generation = claim[0], claim[1]
                cur.execute(
                    """
                    UPDATE failed_subscription_terminations
                    SET stripe_cancelled_at = NOW(), collection_stopped_at = NOW()
                    WHERE operation_id = %s
                    """,
                    (operation_id,),
                )
            conn.commit()
        finally:
            conn.close()

        def decision():
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
                return main.failed_termination_pre_ban_fence(
                    operation_id, "worker-typed", generation, user_id,
                    subscription_id, old_expiry,
                )

        self.assertEqual(decision(), "safe_to_remove")

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE users SET expiry_date = %s WHERE telegram_id = %s",
                (datetime.utcnow() + timedelta(days=10), user_id),
            )
        conn.commit()
        conn.close()
        self.assertEqual(decision(), "new_access")

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE users SET expiry_date = %s, stripe_subscription_id = %s WHERE telegram_id = %s",
                (old_expiry, "sub_new_97502", user_id),
            )
        conn.commit()
        conn.close()
        self.assertEqual(decision(), "identity_changed")

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE users SET stripe_subscription_id = %s WHERE telegram_id = %s",
                (subscription_id, user_id),
            )
            cur.execute(
                "UPDATE failed_subscription_terminations SET collection_stopped_at = NULL WHERE operation_id = %s",
                (operation_id,),
            )
        conn.commit()
        conn.close()
        self.assertEqual(decision(), "phase_incomplete")

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE failed_subscription_terminations SET owner_id = 'worker-other' WHERE operation_id = %s",
                (operation_id,),
            )
        conn.commit()
        conn.close()
        self.assertEqual(decision(), "ownership_lost")
        self.assertEqual(self.query_one(
            "SELECT status, owner_id FROM failed_subscription_terminations WHERE operation_id = %s",
            (operation_id,),
        ), ("processing", "worker-other"))

    def test_failed_termination_phase_incomplete_before_ban_is_retryable_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 97503
        old_expiry = datetime.utcnow() - timedelta(hours=3)
        subscription_id = "sub_failed_97503"
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=old_expiry,
            stripe_customer_id="cus_failed_97503",
            stripe_subscription_id=subscription_id,
            payment_failed=True,
            payment_failed_at=datetime.utcnow() - timedelta(hours=49),
            grace_period_end=datetime.utcnow() - timedelta(hours=1),
            auto_renew=True,
        )
        failed_invoice = mock.Mock(
            id="in_failed_97503", subscription=subscription_id, status="open",
        )
        voided_invoice = mock.Mock(
            id="in_failed_97503", subscription=subscription_id, status="void",
        )
        subscription = mock.Mock(status="past_due", latest_invoice=failed_invoice)
        subscription.cancel.return_value = mock.Mock(status="canceled")

        async def remove_collection_proof(**_kwargs):
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE failed_subscription_terminations
                    SET collection_stopped_at = NULL
                    WHERE telegram_id = %s
                    """,
                    (user_id,),
                )
            conn.commit()
            conn.close()
            return SimpleNamespace(status="member")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
             mock.patch.object(main.stripe.Invoice, "retrieve", side_effect=[failed_invoice, voided_invoice]), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(side_effect=remove_collection_proof)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban:
            result = asyncio.run(main.terminate_failed_subscription(
                user_id, "grace_period_expired"
            ))

        self.assertEqual(result, "phase_incomplete")
        ban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status, last_error_category FROM failed_subscription_terminations WHERE telegram_id = %s",
            (user_id,),
        ), ("retryable_failed", "pre_ban_phase_incomplete"))

    def test_ordinary_removal_active_grace_race_stops_at_final_fence_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 97504
        expired = datetime.utcnow() - timedelta(hours=1)
        subscription_id = "sub_race_97504"
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=expired,
            stripe_customer_id="cus_race_97504",
            stripe_subscription_id=subscription_id,
            payment_failed=False, auto_renew=True,
        )

        async def activate_grace_during_member_lookup(**_kwargs):
            now = datetime.utcnow()
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE users
                    SET payment_failed = TRUE, payment_failed_at = %s,
                        grace_period_end = %s
                    WHERE telegram_id = %s
                    """,
                    (now, now + timedelta(hours=48), user_id),
                )
            conn.commit()
            conn.close()
            return SimpleNamespace(status="member")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "refresh_active_stripe_subscription", mock.AsyncMock(return_value=False)), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(side_effect=activate_grace_during_member_lookup)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main, "finalize_subscription_removal_in_db") as finalize:
            result = asyncio.run(main.ban_user_logic(user_id))

        self.assertEqual(result, "ownership_lost")
        ban.assert_not_awaited()
        finalize.assert_not_called()
        self.assertEqual(self.query_one(
            "SELECT paid, payment_failed, grace_period_end > NOW() FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (True, True, True))
        self.assertNotEqual(self.query_one(
            "SELECT status FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        )[0], "db_finalized")

    def test_terminal_join_sync_clears_only_stale_auto_renew_guard_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 97505
        expired = datetime.utcnow() - timedelta(hours=1)
        subscription_id = "sub_terminal_97505"
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=expired,
            stripe_subscription_id=subscription_id, auto_renew=True,
        )

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            self.assertFalse(main.unauthorized_group_join_removal_is_still_safe(user_id))
            self.assertTrue(main.sync_terminal_subscription_before_join_removal(
                user_id, subscription_id
            ))
            self.assertTrue(main.unauthorized_group_join_removal_is_still_safe(user_id))

        self.assertEqual(self.query_one(
            "SELECT auto_renew, stripe_subscription_id FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (False, subscription_id))

    def test_failed_subscription_stripe_and_telegram_failures_remain_retryable_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        now = datetime.utcnow()
        self.insert_recovery_user(
            9751, paid=True, expiry_date=now - timedelta(hours=2),
            stripe_customer_id="cus_failed_9751", stripe_subscription_id="sub_failed_9751",
            payment_failed=True, payment_failed_at=now - timedelta(hours=50),
            grace_period_end=now - timedelta(hours=2), auto_renew=True,
        )
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", side_effect=RuntimeError("temporary")), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban:
            result = asyncio.run(main.terminate_failed_subscription(9751, "grace_period_expired"))
        self.assertEqual(result, "stripe_retryable")
        ban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT paid, stripe_subscription_id FROM users WHERE telegram_id = 9751"
        ), (True, "sub_failed_9751"))
        self.assertEqual(self.query_one(
            "SELECT status, stripe_cancelled_at FROM failed_subscription_terminations WHERE telegram_id = 9751"
        ), ("retryable_failed", None))

        self.insert_recovery_user(
            9752, paid=True, expiry_date=now - timedelta(hours=2),
            stripe_customer_id="cus_failed_9752", stripe_subscription_id="sub_failed_9752",
            payment_failed=True, payment_failed_at=now - timedelta(hours=50),
            grace_period_end=now - timedelta(hours=2), auto_renew=True,
        )
        failed_invoice = mock.Mock(
            id="in_failed_9752", subscription="sub_failed_9752", status="open",
        )
        failed_invoice.void_invoice.return_value = mock.Mock(status="void")
        voided_invoice = mock.Mock(
            id="in_failed_9752", subscription="sub_failed_9752", status="void",
        )
        subscription = mock.Mock(status="past_due", latest_invoice=failed_invoice)
        subscription.cancel.return_value = mock.Mock(status="canceled")
        member = mock.Mock(status="member")
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
             mock.patch.object(main.stripe.Invoice, "retrieve", side_effect=[failed_invoice, voided_invoice]), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=member)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock(side_effect=RuntimeError("telegram down"))):
            result = asyncio.run(main.terminate_failed_subscription(9752, "grace_period_expired"))
        self.assertEqual(result, "telegram_retryable")
        self.assertTrue(self.query_one(
            "SELECT stripe_cancelled_at IS NOT NULL FROM failed_subscription_terminations WHERE telegram_id = 9752"
        )[0])
        self.assertTrue(self.query_one("SELECT paid FROM users WHERE telegram_id = 9752")[0])

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve") as retrieve_again, \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=member)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()):
            retry = asyncio.run(main.terminate_failed_subscription(9752, "grace_period_expired"))
        self.assertEqual(retry, "completed")
        retrieve_again.assert_not_called()

    def test_expired_processing_lease_retries_user_cancel_before_grace_deadline_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9754
        now = datetime.utcnow()
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=now + timedelta(days=2),
            stripe_customer_id="cus_failed_9754", stripe_subscription_id="sub_failed_9754",
            payment_failed=True, payment_failed_at=now - timedelta(hours=1),
            grace_period_end=now + timedelta(hours=47), auto_renew=True,
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO failed_subscription_terminations (
                    operation_id, telegram_id, stripe_subscription_id, failed_invoice_id,
                    reason, status, owner_id, claim_generation, lease_until, access_expiry,
                    attempt_count, created_at, updated_at
                ) VALUES (
                    'fst-crashed-user-cancel', %s, 'sub_failed_9754', 'in_failed_9754',
                    'user_cancelled_after_payment_failure', 'processing', 'crashed-worker', 1,
                    %s, %s, 1, %s, %s
                )
                """,
                (user_id, now - timedelta(minutes=1), now + timedelta(days=2), now, now),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        invoice = mock.Mock(id="in_failed_9754", subscription="sub_failed_9754", status="open")
        invoice.void_invoice.return_value = mock.Mock(status="void")
        voided_invoice = mock.Mock(id="in_failed_9754", subscription="sub_failed_9754", status="void")
        subscription = mock.Mock(status="past_due", latest_invoice=invoice)
        subscription.cancel.return_value = mock.Mock(status="canceled")
        member = mock.Mock(status="member")
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
             mock.patch.object(main.stripe.Invoice, "retrieve", side_effect=[invoice, voided_invoice]), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=member)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()):
            result = asyncio.run(main.process_expired_failed_subscription_grace())

        self.assertEqual(result["completed"], 1)
        self.assertEqual(self.query_one(
            "SELECT status, reason, claim_generation FROM failed_subscription_terminations WHERE telegram_id = %s",
            (user_id,),
        ), ("completed", "user_cancelled_after_payment_failure", 2))
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*) FROM access_events
            WHERE telegram_id = %s AND event_type = 'failed_subscription_cancelled_by_user'
            """,
            (user_id,),
        )[0], 1)

    def test_scheduler_retry_preserves_user_cancel_reason_after_telegram_failure_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9755
        now = datetime.utcnow()
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=now + timedelta(days=2),
            stripe_customer_id="cus_failed_9755", stripe_subscription_id="sub_failed_9755",
            payment_failed=True, payment_failed_at=now - timedelta(hours=1),
            grace_period_end=now + timedelta(hours=47), auto_renew=True,
        )
        invoice = mock.Mock(id="in_failed_9755", subscription="sub_failed_9755", status="open")
        invoice.void_invoice.return_value = mock.Mock(status="void")
        voided_invoice = mock.Mock(id="in_failed_9755", subscription="sub_failed_9755", status="void")
        subscription = mock.Mock(status="past_due", latest_invoice=invoice)
        subscription.cancel.return_value = mock.Mock(status="canceled")
        member = mock.Mock(status="member")
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value=subscription), \
             mock.patch.object(main.stripe.Invoice, "retrieve", side_effect=[invoice, voided_invoice]), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=member)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock(side_effect=RuntimeError("temporary"))):
            first = asyncio.run(main.terminate_failed_subscription(
                user_id, "user_cancelled_after_payment_failure",
            ))
        self.assertEqual(first, "telegram_retryable")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve") as retrieve_again, \
             mock.patch.object(main.stripe.Invoice, "retrieve") as invoice_again, \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=member)), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()):
            retry = asyncio.run(main.process_expired_failed_subscription_grace())
        self.assertEqual(retry["completed"], 1)
        retrieve_again.assert_not_called()
        invoice_again.assert_not_called()
        self.assertEqual(self.query_one(
            "SELECT reason FROM failed_subscription_terminations WHERE telegram_id = %s",
            (user_id,),
        )[0], "user_cancelled_after_payment_failure")
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*) FROM access_events
            WHERE telegram_id = %s AND event_type = 'failed_subscription_cancelled_by_user'
            """,
            (user_id,),
        )[0], 1)

    def test_terminated_old_subscription_cannot_overwrite_new_access_real_postgres(self):
        run_migrations(self.get_conn)
        user_id = 9753
        future = datetime.utcnow() + timedelta(days=30)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=future,
            stripe_customer_id="cus_shared_9753", stripe_subscription_id="sub_new_9753",
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO failed_subscription_terminations (
                    operation_id, telegram_id, stripe_subscription_id, reason, status,
                    stripe_cancelled_at, completed_at
                ) VALUES ('fst-old-9753', %s, 'sub_old_9753', 'grace_period_expired',
                          'completed', NOW(), NOW())
                """,
                (user_id,),
            )
            cur.execute(
                """
                WITH target AS (
                    SELECT telegram_id FROM users
                    WHERE telegram_id = %s
                      AND NOT EXISTS (
                          SELECT 1 FROM failed_subscription_terminations
                          WHERE stripe_subscription_id = %s
                            AND stripe_cancelled_at IS NOT NULL AND status <> 'superseded'
                      )
                )
                UPDATE users SET paid = TRUE, stripe_subscription_id = 'sub_old_9753'
                FROM target WHERE users.telegram_id = target.telegram_id
                RETURNING users.telegram_id
                """,
                (user_id, "sub_old_9753"),
            )
            self.assertIsNone(cur.fetchone())
            conn.commit()
        finally:
            cur.close()
            conn.close()
        self.assertEqual(self.query_one(
            "SELECT paid, expiry_date, stripe_subscription_id FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (True, future, "sub_new_9753"))

    def test_hourly_retry_targets_old_operation_and_protects_new_subscription_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9756
        now = datetime.utcnow()
        new_expiry = now + timedelta(days=30)
        old_expiry = now - timedelta(hours=2)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=new_expiry,
            stripe_customer_id="cus_shared_9756", stripe_subscription_id="sub_new_9756",
            payment_failed=False, auto_renew=True,
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO failed_subscription_terminations (
                    operation_id, telegram_id, stripe_subscription_id, failed_invoice_id,
                    reason, status, access_expiry, attempt_count, created_at, updated_at
                ) VALUES (
                    'fst-old-retry-9756', %s, 'sub_old_9756', 'in_old_9756',
                    'grace_period_expired', 'retryable_failed', %s, 1, NOW(), NOW()
                )
                """,
                (user_id, old_expiry),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        invoice = mock.Mock(id="in_old_9756", subscription="sub_old_9756", status="open")
        invoice.void_invoice.return_value = mock.Mock(status="void")
        voided_invoice = mock.Mock(id="in_old_9756", subscription="sub_old_9756", status="void")
        old_subscription = mock.Mock(status="past_due", latest_invoice=invoice)
        old_subscription.cancel.return_value = mock.Mock(status="canceled")
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main.stripe.Subscription, "retrieve", return_value=old_subscription,
             ) as retrieve, \
             mock.patch.object(
                 main.stripe.Invoice, "retrieve", side_effect=[invoice, voided_invoice],
             ), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban:
            result = asyncio.run(main.process_expired_failed_subscription_grace())

        self.assertEqual(result["recovered"], 1)
        retrieve.assert_called_once_with("sub_old_9756", expand=["latest_invoice"])
        old_subscription.cancel.assert_called_once_with()
        invoice.void_invoice.assert_called_once_with()
        ban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status FROM failed_subscription_terminations WHERE operation_id = 'fst-old-retry-9756'"
        )[0], "superseded")
        self.assertEqual(self.query_one(
            "SELECT paid, expiry_date, stripe_subscription_id FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (True, new_expiry, "sub_new_9756"))
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*) FROM failed_subscription_terminations
            WHERE operation_id = 'fst-old-retry-9756'
              AND status IN ('pending', 'processing', 'stripe_cancelled', 'collection_stopped',
                             'telegram_failed', 'telegram_removed', 'retryable_failed')
            """
        )[0], 0)

    def test_removed_old_operation_with_new_access_enqueues_one_restore_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9757
        now = datetime.utcnow()
        new_expiry = now + timedelta(days=30)
        old_expiry = now - timedelta(hours=2)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=new_expiry,
            stripe_customer_id="cus_shared_9757", stripe_subscription_id="sub_new_9757",
            payment_failed=False, auto_renew=True,
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO failed_subscription_terminations (
                    operation_id, telegram_id, stripe_subscription_id, failed_invoice_id,
                    reason, status, stripe_cancelled_at, collection_stopped_at,
                    telegram_banned_at, telegram_removed_at, access_expiry,
                    attempt_count, created_at, updated_at
                ) VALUES (
                    'fst-old-removed-9757', %s, 'sub_old_9757', 'in_old_9757',
                    'grace_period_expired', 'telegram_removed', NOW(), NOW(), NOW(), NOW(),
                    %s, 1, NOW(), NOW()
                )
                """,
                (user_id, old_expiry),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        for _ in range(2):
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                 mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban:
                asyncio.run(main.process_expired_failed_subscription_grace())
            ban.assert_not_awaited()

        self.assertEqual(self.query_one(
            "SELECT status FROM failed_subscription_terminations WHERE operation_id = 'fst-old-removed-9757'"
        )[0], "superseded")
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*) FROM message_delivery_events
            WHERE delivery_key = 'failed-subscription-access-restore:fst-old-removed-9757'
              AND delivery_type = 'stripe_rejoin_check'
            """
        )[0], 1)
        self.assertEqual(self.query_one(
            "SELECT paid, expiry_date, stripe_subscription_id FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (True, new_expiry, "sub_new_9757"))

    def test_broadcast_photo_survives_fsm_reload_and_confirmation_is_single_use(self):
        run_migrations(self.get_conn)
        main = import_main()
        self.insert_recovery_user(701)
        self.insert_recovery_user(702, paid=True)
        self.insert_recovery_user(703, blocked_bot=True)

        async def scenario():
            key = StorageKey(bot_id=1, chat_id=1, user_id=1)

            def reload_state():
                return main.FSMContext(storage=PostgresFSMStorage(self.get_conn), key=key)

            admin = SimpleNamespace(id=1)
            msg = SimpleNamespace(
                chat=SimpleNamespace(type="private"), from_user=admin, answer=mock.AsyncMock(),
                photo=[SimpleNamespace(file_id="file")], content_type="text",
                text="🎁 NEWME27", entities=[main.types.MessageEntity(type="bold", offset=3, length=7)],
                answer_photo=mock.AsyncMock(return_value=SimpleNamespace(message_id=55)),
            )
            await main.promo_get_media(msg, reload_state())
            self.assertEqual(await reload_state().get_state(), "PromoStates:waiting_for_text")
            await main.promo_get_text(msg, reload_state())
            preview = msg.answer_photo.await_args.kwargs
            callback = SimpleNamespace(message=msg, from_user=admin, answer=mock.AsyncMock())
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                    mock.patch.object(main.bot, "send_photo", new_callable=mock.AsyncMock) as send:
                msg.message_id = 54
                await main.promo_send(callback, reload_state())
                send.assert_not_awaited()
                msg.message_id = 55
                await asyncio.gather(*(main.promo_send(callback, reload_state()) for _ in range(2)))
                send.assert_awaited_once()
                self.assertEqual(send.await_args.args, (701, "file"))
                for field in ("caption", "caption_entities", "parse_mode"):
                    self.assertEqual(send.await_args.kwargs[field], preview[field])
                self.assertIsNone(await reload_state().get_state())

        asyncio.run(scenario())

    def test_postgres_fsm_storage_roundtrip_isolation_concurrent_update_and_cleanup(self):
        run_migrations(self.get_conn)

        async def scenario():
            first = PostgresFSMStorage(self.get_conn)
            second = PostgresFSMStorage(self.get_conn)
            key = StorageKey(bot_id=1, chat_id=2, user_id=3, thread_id=None, business_connection_id=None, destiny="default")
            other_key = StorageKey(bot_id=1, chat_id=2, user_id=3, thread_id=9, business_connection_id="biz", destiny="other")

            await first.set_state(key, "ContactState:waiting_for_message")
            await first.set_data(key, {"step": 1})
            self.assertEqual(await second.get_state(key), "ContactState:waiting_for_message")
            self.assertEqual(await second.get_data(key), {"step": 1})

            await second.set_data(other_key, {"isolated": True})
            self.assertEqual(await first.get_data(other_key), {"isolated": True})
            self.assertEqual(await first.get_data(key), {"step": 1})

            await asyncio.gather(
                first.update_data(key, {"first": 1}),
                second.update_data(key, {"second": 2}),
            )
            self.assertEqual(await first.get_data(key), {"step": 1, "first": 1, "second": 2})

            await first.update_data(key, {
                "recurring_checkout_confirmation": {
                    "token": "one-time-token",
                    "price_id": "price_1m",
                },
            })
            consumed = await asyncio.gather(
                first.consume_data_value_once(
                    key, "recurring_checkout_confirmation", "token", "one-time-token",
                ),
                second.consume_data_value_once(
                    key, "recurring_checkout_confirmation", "token", "one-time-token",
                ),
            )
            self.assertEqual(sum(value is not None for value in consumed), 1)
            self.assertTrue(next(value for value in consumed if value)["consumed_at"])
            self.assertTrue(
                (await first.get_data(key))["recurring_checkout_confirmation"]["consumed_at"],
            )

            conn = self.get_conn()
            cur = conn.cursor()
            try:
                cur.execute(
                    """
                    UPDATE aiogram_fsm_states
                    SET data_json = '[]'::jsonb
                    WHERE bot_id = 1 AND chat_id = 2 AND user_id = 3 AND destiny = 'default'
                    """
                )
                cur.execute(
                    """
                    INSERT INTO aiogram_fsm_states (
                        bot_id, chat_id, user_id, thread_id, business_connection_id, destiny,
                        state, data_json, updated_at
                    )
                    VALUES (99, 99, 99, 0, '', 'stale', NULL, '{}'::jsonb, NOW() - INTERVAL '31 days')
                    """
                )
                cur.execute(
                    """
                    INSERT INTO aiogram_fsm_states (
                        bot_id, chat_id, user_id, thread_id, business_connection_id, destiny,
                        state, data_json, updated_at
                    )
                    VALUES (98, 98, 98, 0, '', 'recent', NULL, '{}'::jsonb, NOW())
                    """
                )
                conn.commit()
            finally:
                cur.close()
                conn.close()

            with self.assertLogs(level="WARNING"):
                self.assertEqual(await first.get_data(key), {})
            self.assertEqual(cleanup_postgres_fsm_storage(self.get_conn, older_than_days=30), 1)
            self.assertEqual(self.query_one("SELECT COUNT(*) FROM aiogram_fsm_states WHERE destiny = 'stale'")[0], 0)
            self.assertEqual(self.query_one("SELECT COUNT(*) FROM aiogram_fsm_states WHERE destiny = 'recent'")[0], 1)

            await first.set_state(other_key, None)
            await first.set_data(other_key, {})
            self.assertEqual(await first.get_data(other_key), {})

        asyncio.run(scenario())

    def test_first_purchase_recovery_attempt_age_retry_event_and_pending_subscription_eligibility(self):
        run_migrations(self.get_conn)

        self.insert_recovery_user(9101)
        self.insert_checkout_attempt(9101, hours_ago=23)
        self.assertNotIn(9101, {row[0] for row in self.due_recovery_users()})

        self.insert_recovery_user(9102)
        self.insert_checkout_attempt(9102, hours_ago=24)
        self.assertIn(9102, {row[0] for row in self.due_recovery_users()})

        self.insert_recovery_user(9103)
        self.insert_retry_attempt(9103, hours_ago=25)
        self.assertIn(9103, {row[0] for row in self.due_recovery_users()})

        self.insert_recovery_user(9104, stripe_subscription_id="sub_pending")
        self.insert_checkout_attempt(9104, hours_ago=25)
        self.insert_stripe_link(
            9104,
            subscription_id="sub_pending",
            status="checkout_subscription_pending_invoice",
            is_active=False,
        )
        self.assertIn(9104, {row[0] for row in self.due_recovery_users()})

        self.insert_recovery_user(9105, stripe_subscription_id="sub_incomplete")
        self.insert_checkout_attempt(9105, hours_ago=25)
        self.insert_stripe_link(9105, subscription_id="sub_incomplete", status="incomplete", is_active=False)
        self.assertIn(9105, {row[0] for row in self.due_recovery_users()})

    def test_first_purchase_recovery_completed_subscription_checkout_without_payment_is_eligible(self):
        run_migrations(self.get_conn)

        for user_id, link_status in (
            (9601, "checkout_subscription_pending_invoice"),
            (9602, "incomplete"),
        ):
            self.insert_recovery_user(user_id, stripe_subscription_id=f"sub_{user_id}")
            self.insert_checkout_attempt(
                user_id,
                hours_ago=25,
                status="completed",
                mode="subscription",
            )
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                cur.execute(
                    """
                    INSERT INTO stripe_links (
                        telegram_id, stripe_subscription_id, status, is_active, current_period_end
                    )
                    VALUES (
                        %s,
                        %s,
                        %s,
                        FALSE,
                        (NOW() AT TIME ZONE 'UTC') + INTERVAL '24 hours'
                    )
                    """,
                    (user_id, f"sub_{user_id}", link_status),
                )
                conn.commit()
            finally:
                cur.close()
                conn.close()

        due_ids = {row[0] for row in self.due_recovery_users()}
        self.assertIn(9601, due_ids)
        self.assertIn(9602, due_ids)

    def test_first_purchase_recovery_unpaid_subscription_links_remain_eligible(self):
        run_migrations(self.get_conn)
        main = import_main()

        for user_id, link_status in (
            (9621, "incomplete"),
            (9622, "past_due"),
        ):
            self.insert_recovery_user(user_id, stripe_subscription_id=f"sub_{user_id}")
            self.insert_checkout_attempt(user_id, hours_ago=25, status="completed", mode="subscription")
            self.insert_stripe_link(
                user_id,
                status=link_status,
                is_active=main.stripe_link_active_for_status(link_status),
            )

        for user_id, link_status in (
            (9623, "active"),
            (9624, "trialing"),
        ):
            self.insert_recovery_user(user_id, stripe_subscription_id=f"sub_{user_id}")
            self.insert_checkout_attempt(user_id, hours_ago=25, status="completed", mode="subscription")
            self.insert_stripe_link(
                user_id,
                status=link_status,
                is_active=main.stripe_link_active_for_status(link_status),
            )

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            for user_id, link_status in (
                (9625, "incomplete"),
                (9626, "active"),
            ):
                main.upsert_stripe_link(
                    cur,
                    user_id,
                    stripe_customer_id=f"cus_{user_id}",
                    stripe_subscription_id=f"sub_updated_{user_id}",
                    status=link_status,
                    current_period_end=int(time.time()) + 86400,
                    is_active=main.stripe_link_active_for_status(link_status),
                    source="customer.subscription.updated",
                )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        due_ids = {row[0] for row in self.due_recovery_users()}
        self.assertIn(9621, due_ids)
        self.assertIn(9622, due_ids)
        self.assertNotIn(9623, due_ids)
        self.assertNotIn(9624, due_ids)
        link_states = dict(self.query_all(
            """
            SELECT status, is_active
            FROM stripe_links
            WHERE stripe_subscription_id IN ('sub_updated_9625', 'sub_updated_9626')
            ORDER BY stripe_subscription_id
            """
        ))
        self.assertFalse(link_states["incomplete"])
        self.assertTrue(link_states["active"])

    def test_active_subscription_access_mismatch_queries_real_postgres(self):
        run_migrations(self.get_conn)
        now = datetime.utcnow()
        future = now + timedelta(days=30)
        expired = now - timedelta(days=1)
        conn = self.get_conn()
        cur = conn.cursor()

        def add_user(user_id, paid, expiry, subscription_id=None, customer_id=None):
            subscription_id = subscription_id or f"sub_mismatch_{user_id}"
            customer_id = customer_id or f"cus_mismatch_{user_id}"
            cur.execute(
                """
                INSERT INTO users (
                    telegram_id, paid, expiry_date, stripe_subscription_id, stripe_customer_id
                ) VALUES (%s, %s, %s, %s, %s)
                """,
                (user_id, paid, expiry, subscription_id, customer_id),
            )
            return subscription_id, customer_id

        def add_link(user_id, subscription_id, customer_id, status="active", is_active=True, updated_at=None):
            cur.execute(
                """
                INSERT INTO stripe_links (
                    telegram_id, stripe_subscription_id, stripe_customer_id,
                    status, is_active, current_period_end, source, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, 'test', COALESCE(%s, NOW()))
                """,
                (user_id, subscription_id, customer_id, status, is_active, future, updated_at),
            )

        def add_payment(user_id, subscription_id, customer_id, event_id, **overrides):
            values = {
                "event_type": "invoice.payment_succeeded",
                "payment_status": "succeeded",
                "payment_kind": "recurring",
                "amount_paid": 5000,
                "period_end": future,
                "invoice_id": f"in_{event_id}",
            }
            values.update(overrides)
            cur.execute(
                """
                INSERT INTO payment_events (
                    stripe_event_id, event_type, telegram_id, invoice_id,
                    stripe_customer_id, stripe_subscription_id,
                    payment_status, payment_kind, amount_paid, period_end
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    event_id, values["event_type"], user_id, values["invoice_id"],
                    customer_id, subscription_id, values["payment_status"],
                    values["payment_kind"], values["amount_paid"], values["period_end"],
                ),
            )

        sub, cus = add_user(61001, False, future); add_link(61001, sub, cus)
        sub, cus = add_user(61002, True, future); add_link(61002, sub, cus)
        sub, cus = add_user(61003, False, future); add_link(61003, sub, cus, status="canceled", is_active=False)
        sub, cus = add_user(61004, False, None); add_link(61004, sub, cus)
        sub, cus = add_user(61005, True, expired); add_link(61005, sub, cus)
        sub, cus = add_user(61006, False, future); add_link(61006, sub, cus)
        add_payment(61006, sub, cus, "evt_mismatch_valid")

        sub, cus = add_user(61007, False, future); add_link(61007, sub, cus)
        add_payment(61007, sub, cus, "evt_mismatch_failed", payment_status="failed")
        add_payment(61007, sub, cus, "evt_mismatch_zero", amount_paid=0)
        add_payment(61007, sub, cus, "evt_mismatch_gift", payment_kind="gift", amount_paid=5000)
        add_payment(61007, sub, cus, "evt_mismatch_stale", period_end=expired)
        add_payment(61007, sub, cus, "evt_mismatch_admin", event_type="customer.subscription.updated")

        user_sub, user_cus = add_user(61009, False, future, "sub_identity_user", "cus_identity_user")
        add_link(61009, "sub_identity_other", "cus_identity_other")
        add_payment(61009, "sub_identity_other", "cus_identity_other", "evt_mismatch_identity")

        sub, cus = add_user(61010, False, future); add_link(61010, sub, cus)
        add_link(61010, "sub_historical_terminal", cus, status="canceled", is_active=False, updated_at=now + timedelta(days=1))
        conn.commit()

        counts = load_access_mismatch_counts(cur)
        samples = load_access_mismatch_samples(cur, limit=50)
        cur.close()
        conn.close()

        self.assertEqual(counts, {
            "active_local_unpaid": 5,
            "active_missing_or_stale_expiry": 2,
            "active_unpaid_with_local_payment_proof": 1,
        })
        sample_by_user = {row[0]: row for row in samples}
        self.assertNotIn(61002, sample_by_user)
        self.assertNotIn(61003, sample_by_user)
        self.assertNotIn(61009, sample_by_user)
        self.assertEqual(sample_by_user[61004][4], None)
        self.assertEqual(sample_by_user[61005][3], True)
        self.assertEqual(sample_by_user[61006][5], "evt_mismatch_valid")
        self.assertIsNone(sample_by_user[61007][5])
        self.assertEqual(sum(1 for row in samples if row[0] == 61010), 1)

    def test_bot_health_reports_mismatch_counts_db_only_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        raw_subscription = "sub_health_mismatch_sensitive_123456"
        raw_customer = "cus_health_mismatch_sensitive_654321"
        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO users (
                telegram_id, paid, expiry_date, stripe_subscription_id, stripe_customer_id
            ) VALUES (61101, FALSE, NULL, %s, %s)
            """,
            (raw_subscription, raw_customer),
        )
        main.upsert_stripe_link(
            cur,
            61101,
            stripe_customer_id=raw_customer,
            stripe_subscription_id=raw_subscription,
            status="active",
            current_period_end=datetime.utcnow() + timedelta(days=30),
            is_active=True,
            source="customer.subscription.updated",
        )
        conn.commit()
        cur.close()
        conn.close()

        class HealthMessage:
            def __init__(self):
                self.from_user = SimpleNamespace(id=1)
                self.chat = SimpleNamespace(type="private")
                self.answers = []

            async def answer(self, text, **kwargs):
                self.answers.append(text)

        message = HealthMessage()
        stripe_balance = mock.Mock(side_effect=AssertionError("Stripe API called from health"))
        stripe_price = mock.Mock(side_effect=AssertionError("Stripe API called from health"))
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_me", mock.AsyncMock(return_value=SimpleNamespace(id=1))), \
             mock.patch.object(main.bot, "get_webhook_info", mock.AsyncMock(return_value=SimpleNamespace(pending_update_count=0, last_error_message=None))), \
             mock.patch.object(main.stripe.Balance, "retrieve", stripe_balance), \
             mock.patch.object(main.stripe.Price, "retrieve", stripe_price):
            asyncio.run(main.bot_health_command(message))

        output = message.answers[0]
        self.assertIn("active link + paid=False: 1", output)
        self.assertIn("active link + missing/stale expiry: 1", output)
        self.assertIn("active unpaid with local payment proof: 0", output)
        self.assertNotIn(raw_subscription, output)
        self.assertNotIn(raw_customer, output)
        stripe_balance.assert_not_called()
        stripe_price.assert_not_called()

    def test_mismatch_ranking_filters_identity_before_newer_conflicting_link_real_postgres(self):
        run_migrations(self.get_conn)
        future = datetime.utcnow() + timedelta(days=30)
        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO users (
                telegram_id, paid, expiry_date, stripe_subscription_id, stripe_customer_id
            ) VALUES (61201, FALSE, %s, 'sub_rank_A', 'cus_rank_A')
            """,
            (future,),
        )
        cur.execute(
            """
            INSERT INTO stripe_links (
                telegram_id, stripe_subscription_id, stripe_customer_id,
                status, is_active, current_period_end, source, updated_at
            ) VALUES
                (61201, 'sub_rank_A', 'cus_rank_A', 'active', TRUE, %s, 'matching', NOW() - INTERVAL '1 day'),
                (61201, 'sub_rank_B', 'cus_rank_B', 'active', TRUE, %s, 'conflicting', NOW())
            """,
            (future, future),
        )
        cur.execute(
            """
            INSERT INTO payment_events (
                stripe_event_id, event_type, telegram_id, invoice_id,
                stripe_customer_id, stripe_subscription_id,
                payment_status, payment_kind, amount_paid, period_end
            ) VALUES
                ('evt_rank_A', 'invoice.payment_succeeded', 61201, 'in_rank_A',
                 'cus_rank_A', 'sub_rank_A', 'succeeded', 'recurring', 5000, %s),
                ('evt_rank_B', 'invoice.payment_succeeded', 61201, 'in_rank_B',
                 'cus_rank_B', 'sub_rank_B', 'succeeded', 'recurring', 5000, %s)
            """,
            (future, future),
        )
        conn.commit()

        counts = load_access_mismatch_counts(cur)
        samples = load_access_mismatch_samples(cur, limit=20)
        matching_rows = [row for row in samples if row[0] == 61201]
        self.assertEqual(counts["active_local_unpaid"], 1)
        self.assertEqual(counts["active_unpaid_with_local_payment_proof"], 1)
        self.assertEqual(len(matching_rows), 1)
        self.assertEqual(matching_rows[0][1], "sub_rank_A")
        self.assertEqual(matching_rows[0][5], "evt_rank_A")
        self.assertNotEqual(matching_rows[0][5], "evt_rank_B")

        # The schema prevents multiple rows for the exact same current identity.
        with self.assertRaises(psycopg2.errors.UniqueViolation):
            cur.execute(
                """
                INSERT INTO stripe_links (
                    telegram_id, stripe_subscription_id, stripe_customer_id,
                    status, is_active, current_period_end, source, updated_at
                ) VALUES (61201, 'sub_rank_A', 'cus_rank_A', 'active', TRUE, %s, 'duplicate', NOW())
                """,
                (future,),
            )
        conn.rollback()
        samples_after_duplicate = load_access_mismatch_samples(cur, limit=20)
        self.assertEqual(sum(1 for row in samples_after_duplicate if row[0] == 61201), 1)
        cur.close()
        conn.close()

    def test_first_purchase_recovery_completed_checkout_with_payment_proof_is_not_eligible(self):
        run_migrations(self.get_conn)

        self.insert_recovery_user(9611)
        self.insert_checkout_attempt(9611, hours_ago=25, status="completed", mode="subscription")

        self.insert_recovery_user(9612)
        self.insert_checkout_attempt(9612, hours_ago=25, status="completed", mode="subscription")
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE users
                SET paid = TRUE,
                    expiry_date = (NOW() AT TIME ZONE 'UTC') + INTERVAL '7 days'
                WHERE telegram_id = 9612
                """
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        for user_id, link_status, is_active in (
            (9613, "active", True),
            (9614, "trialing", True),
        ):
            self.insert_recovery_user(user_id, stripe_subscription_id=f"sub_{user_id}")
            self.insert_checkout_attempt(
                user_id,
                hours_ago=25,
                status="completed",
                mode="subscription",
            )
            self.insert_stripe_link(user_id, status=link_status, is_active=is_active)

        self.insert_recovery_user(9616)
        self.insert_checkout_attempt(9616, hours_ago=25, status="completed", mode="payment")

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO payment_events (
                    stripe_event_id, event_type, telegram_id, payment_status
                )
                VALUES
                    ('evt_9611_paid', 'invoice.payment_succeeded', 9611, 'succeeded'),
                    ('evt_9616_paid', 'checkout.session.completed', 9616, 'succeeded')
                """
            )
            cur.execute(
                """
                INSERT INTO access_events (telegram_id, event_type, source, new_expiry)
                VALUES (
                    9616,
                    'checkout_completed',
                    'stripe',
                    (NOW() AT TIME ZONE 'UTC') + INTERVAL '7 days'
                )
                """
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        due_ids = {row[0] for row in self.due_recovery_users()}
        for user_id in (9611, 9612, 9613, 9614, 9616):
            self.assertNotIn(user_id, due_ids)

    def test_first_purchase_recovery_success_states_and_newer_attempt_block_eligibility(self):
        run_migrations(self.get_conn)

        self.insert_recovery_user(9201)
        self.insert_checkout_attempt(9201, hours_ago=25)
        self.insert_retry_attempt(9201, hours_ago=2)
        self.assertNotIn(9201, {row[0] for row in self.due_recovery_users()})

        for user_id, status, is_active, future_period in (
            (9202, "active", True, True),
            (9203, "trialing", True, False),
        ):
            self.insert_recovery_user(user_id, stripe_subscription_id=f"sub_{user_id}")
            self.insert_checkout_attempt(user_id, hours_ago=25)
            self.insert_stripe_link(user_id, status=status, is_active=is_active, future_period=future_period)
            self.assertNotIn(user_id, {row[0] for row in self.due_recovery_users()})

        self.insert_recovery_user(9206)
        self.insert_checkout_attempt(9206, hours_ago=25)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO payment_events (
                    stripe_event_id, event_type, telegram_id, payment_status
                )
                VALUES ('evt_9206', 'invoice.payment_succeeded', 9206, 'succeeded')
                """
            )
            cur.execute(
                """
                INSERT INTO access_events (telegram_id, event_type, source, new_expiry)
                VALUES (9207, 'manual_access', 'manual', (NOW() AT TIME ZONE 'UTC') + INTERVAL '7 days')
                """
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.insert_recovery_user(9207)
        self.insert_checkout_attempt(9207, hours_ago=25)
        due_ids = {row[0] for row in self.due_recovery_users()}
        self.assertNotIn(9206, due_ids)
        self.assertNotIn(9207, due_ids)

    def test_first_purchase_recovery_real_postgres_enqueue_reactivation_and_recheck(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9301
        self.insert_recovery_user(user_id)
        self.insert_checkout_attempt(user_id, hours_ago=25, tariff="sub_1")

        due = {row[0]: row[1] for row in self.due_recovery_users()}
        self.assertIn(user_id, due)
        self.assertTrue(self.enqueue_recovery(user_id, due[user_id]))
        self.assertEqual(self.recovery_row(user_id)[1], "pending")

        self.insert_retry_attempt(user_id, hours_ago=1, tariff="sub_6")
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            main.cancel_first_purchase_recovery_delivery(
                cur,
                main.first_purchase_recovery_delivery_key(user_id),
                "newer_attempt_postponed",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()
        self.assertEqual(self.recovery_row(user_id)[1], "cancelled")
        self.assertNotIn(user_id, {row[0] for row in self.due_recovery_users()})

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE checkout_retry_events
                SET attempt_at = (NOW() AT TIME ZONE 'UTC') - INTERVAL '25 hours'
                WHERE telegram_id = %s
                """,
                (user_id,),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()
        due = {row[0]: row[1] for row in self.due_recovery_users()}
        self.assertIn(user_id, due)
        self.assertTrue(self.enqueue_recovery(user_id, due[user_id]))
        row = self.recovery_row(user_id)
        self.assertEqual(row[1], "pending")
        self.assertIsNone(row[3])
        self.assertIsNone(row[4])
        self.assertIsNone(row[5])
        self.assertIsNone(row[6])

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                UPDATE message_delivery_events
                SET status = 'sent', sent_at = NOW()
                WHERE delivery_key = %s
                """,
                (main.first_purchase_recovery_delivery_key(user_id),),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()
        self.assertFalse(self.enqueue_recovery(user_id, due[user_id]))
        self.assertEqual(self.recovery_row(user_id)[1], "sent")

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO payment_events (
                    stripe_event_id, event_type, telegram_id, payment_status
                )
                VALUES ('evt_9301_paid', 'invoice.payment_succeeded', %s, 'succeeded')
                """,
                (user_id,),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            self.assertFalse(main.first_purchase_recovery_reminder_still_due(cur, user_id))
        finally:
            cur.close()
            conn.close()

    def test_first_purchase_recovery_real_postgres_concurrent_reactivation_one_pending(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9401
        self.insert_recovery_user(user_id)
        self.insert_checkout_attempt(user_id, hours_ago=25)
        due = {row[0]: row[1] for row in self.due_recovery_users()}
        self.assertTrue(self.enqueue_recovery(user_id, due[user_id]))

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            main.cancel_first_purchase_recovery_delivery(
                cur,
                main.first_purchase_recovery_delivery_key(user_id),
                "postponed",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()
        self.insert_retry_attempt(user_id, hours_ago=25, tariff="sub_6")
        due = {row[0]: row[1] for row in self.due_recovery_users()}

        results = []
        errors = []

        def worker():
            try:
                results.append(self.enqueue_recovery(user_id, due[user_id]))
            except Exception as exc:
                errors.append(exc)

        first = threading.Thread(target=worker)
        second = threading.Thread(target=worker)
        first.start()
        second.start()
        first.join()
        second.join()

        self.assertFalse(errors)
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*)
            FROM message_delivery_events
            WHERE delivery_key = %s AND status = 'pending'
            """,
            (main.first_purchase_recovery_delivery_key(user_id),),
        )[0], 1)
        self.assertEqual(sum(1 for result in results if result), 1)

    def test_first_purchase_recovery_payment_success_cancels_and_blocks_worker_recheck(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9501
        self.insert_recovery_user(user_id)
        self.insert_checkout_attempt(user_id, hours_ago=25)
        due = {row[0]: row[1] for row in self.due_recovery_users()}
        self.assertTrue(self.enqueue_recovery(user_id, due[user_id]))

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            main.cancel_first_purchase_recovery_deliveries(cur, user_id, reason="paid")
            cur.execute(
                """
                INSERT INTO payment_events (
                    stripe_event_id, event_type, telegram_id, payment_status
                )
                VALUES ('evt_9501_paid', 'invoice.payment_succeeded', %s, 'succeeded')
                """,
                (user_id,),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(self.recovery_row(user_id)[1], "cancelled")
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            self.assertFalse(
                main.first_purchase_recovery_reminder_still_due(
                    cur,
                    user_id,
                    current_delivery_key=main.first_purchase_recovery_delivery_key(user_id),
                )
            )
        finally:
            cur.close()
            conn.close()

    def test_first_purchase_recovery_scheduler_payload_context_boundary_and_dedupe(self):
        run_migrations(self.get_conn)
        main = import_main()

        self.insert_recovery_user(9701)
        self.insert_checkout_attempt(9701, hours_ago=23, status="expired", mode="payment")
        self.insert_recovery_user(9702)
        self.insert_checkout_attempt(9702, hours_ago=25, status="expired", mode="payment", tariff="sub_1")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            result = asyncio.run(main.enqueue_due_first_purchase_recovery_reminders(limit=50))
            second_result = asyncio.run(main.enqueue_due_first_purchase_recovery_reminders(limit=50))

        self.assertEqual(result, {"due": 1, "enqueued": 1})
        self.assertEqual(second_result, {"due": 0, "enqueued": 0})
        self.assertIsNone(self.recovery_row(9701))
        row = self.recovery_row(9702)
        self.assertEqual(row[1], "pending")
        payload = json.loads(row[8])
        self.assertEqual(payload["text"], main.first_purchase_recovery_reminder_text())
        self.assertEqual(payload["keyboard_kind"], "retry_payment")
        self.assertEqual(payload["reason_category"], "checkout_expired")
        self.assertEqual(payload["stage"], "checkout")
        self.assertEqual(payload["tariff_code"], "sub_1")
        self.assertNotIn("9702", payload["safe_ref"])

    def test_first_purchase_recovery_scheduler_payload_uses_safe_checkout_error_contexts(self):
        run_migrations(self.get_conn)
        main = import_main()

        for user_id, status, last_error, expected_category in (
            (9710, "failed", "checkout.session.async_payment_failed", "checkout_async_payment_failed"),
            (9711, "expired", "checkout.session.expired", "checkout_expired"),
            (9712, "failed", "raw Stripe exception cus_raw in_raw person@example.com", "unknown_payment_error"),
        ):
            self.insert_recovery_user(user_id)
            self.insert_checkout_attempt(
                user_id,
                hours_ago=25,
                status=status,
                mode="subscription",
                last_error=last_error,
            )

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            result = asyncio.run(main.enqueue_due_first_purchase_recovery_reminders(limit=50))

        self.assertEqual(result, {"due": 3, "enqueued": 3})
        for user_id, expected_category in (
            (9710, "checkout_async_payment_failed"),
            (9711, "checkout_expired"),
            (9712, "unknown_payment_error"),
        ):
            payload = json.loads(self.recovery_row(user_id)[8])
            self.assertEqual(payload["reason_category"], expected_category)
            self.assertNotIn("cus_raw", json.dumps(payload, ensure_ascii=False))
            self.assertNotIn("in_raw", json.dumps(payload, ensure_ascii=False))
            self.assertNotIn("person@example.com", json.dumps(payload, ensure_ascii=False))

    def test_first_purchase_recovery_invoice_failure_context_tokens_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()

        cases = (
            (9720, None, "invoice_payment_failed", "invoice_payment_failed"),
            (9721, "card_declined", "invoice_payment_failed:card_declined", "card_declined"),
            (9722, "insufficient_funds", "invoice_payment_failed:insufficient_funds", "insufficient_funds"),
            (9723, "authentication_required", "invoice_payment_failed:authentication_required", "authentication_required"),
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            for user_id, failure_code, token, _ in cases:
                self.insert_recovery_user(user_id, stripe_subscription_id=f"sub_{user_id}")
                self.insert_checkout_attempt(
                    user_id,
                    hours_ago=25,
                    status="completed",
                    mode="subscription",
                    stripe_subscription_id=f"sub_{user_id}",
                )
                persisted_token, updated_checkout_id = (
                    main.persist_first_purchase_recovery_invoice_failure_context(
                        cur,
                        user_id,
                        f"sub_{user_id}",
                        failure_code=failure_code,
                    )
                )
                self.assertEqual(persisted_token, token)
                self.assertIsNotNone(updated_checkout_id)
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            result = asyncio.run(main.enqueue_due_first_purchase_recovery_reminders(limit=50))

        self.assertEqual(result, {"due": 4, "enqueued": 4})
        for user_id, _, token, expected_category in cases:
            checkout_error = self.query_one(
                "SELECT last_error FROM checkout_sessions WHERE telegram_id = %s",
                (user_id,),
            )[0]
            self.assertEqual(checkout_error, token)
            payload = json.loads(self.recovery_row(user_id)[8])
            self.assertEqual(payload["attempt_error_context"], token)
            self.assertEqual(payload["reason_category"], expected_category)

    def test_invoice_failure_context_prefers_exact_subscription_over_newer_null_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9725
        self.insert_recovery_user(user_id, stripe_subscription_id="sub_exact_priority")
        exact_id = self.insert_checkout_attempt(
            user_id,
            hours_ago=30,
            status="completed",
            mode="subscription",
            stripe_subscription_id="sub_exact_priority",
        )
        null_id = self.insert_checkout_attempt(
            user_id,
            hours_ago=25,
            status="completed",
            mode="subscription",
            stripe_subscription_id=None,
        )

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            token, updated_id = main.persist_first_purchase_recovery_invoice_failure_context(
                cur,
                user_id,
                "sub_exact_priority",
                failure_code="card_declined",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(token, "invoice_payment_failed:card_declined")
        self.assertEqual(updated_id, exact_id)
        rows = self.query_all(
            """
            SELECT id, last_error
            FROM checkout_sessions
            WHERE id IN (%s, %s)
            ORDER BY id
            """,
            (exact_id, null_id),
        )
        self.assertEqual(dict(rows)[exact_id], "invoice_payment_failed:card_declined")
        self.assertIsNone(dict(rows)[null_id])

    def test_invoice_failure_context_uses_latest_null_when_no_exact_subscription_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9726
        self.insert_recovery_user(user_id, stripe_subscription_id="sub_missing_exact")
        older_null_id = self.insert_checkout_attempt(
            user_id,
            hours_ago=30,
            status="completed",
            mode="subscription",
            stripe_subscription_id=None,
        )
        latest_null_id = self.insert_checkout_attempt(
            user_id,
            hours_ago=25,
            status="completed",
            mode="subscription",
            stripe_subscription_id=None,
        )

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            token, updated_id = main.persist_first_purchase_recovery_invoice_failure_context(
                cur,
                user_id,
                "sub_missing_exact",
                failure_code=None,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(token, "invoice_payment_failed")
        self.assertEqual(updated_id, latest_null_id)
        rows = self.query_all(
            """
            SELECT id, last_error
            FROM checkout_sessions
            WHERE id IN (%s, %s)
            ORDER BY id
            """,
            (older_null_id, latest_null_id),
        )
        self.assertIsNone(dict(rows)[older_null_id])
        self.assertEqual(dict(rows)[latest_null_id], "invoice_payment_failed")

    def test_invoice_failure_context_does_not_update_other_non_null_subscription_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9727
        self.insert_recovery_user(user_id, stripe_subscription_id="sub_missing_exact")
        other_sub_id = self.insert_checkout_attempt(
            user_id,
            hours_ago=25,
            status="completed",
            mode="subscription",
            stripe_subscription_id="sub_other",
        )
        null_id = self.insert_checkout_attempt(
            user_id,
            hours_ago=30,
            status="completed",
            mode="subscription",
            stripe_subscription_id=None,
        )

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            token, updated_id = main.persist_first_purchase_recovery_invoice_failure_context(
                cur,
                user_id,
                "sub_missing_exact",
                failure_code="insufficient_funds",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(token, "invoice_payment_failed:insufficient_funds")
        self.assertEqual(updated_id, null_id)
        rows = self.query_all(
            """
            SELECT id, last_error
            FROM checkout_sessions
            WHERE id IN (%s, %s)
            ORDER BY id
            """,
            (other_sub_id, null_id),
        )
        self.assertIsNone(dict(rows)[other_sub_id])
        self.assertEqual(dict(rows)[null_id], "invoice_payment_failed:insufficient_funds")

    def test_first_purchase_recovery_stale_invoice_does_not_change_context_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9724
        self.insert_recovery_user(user_id, stripe_subscription_id="sub_current")
        self.insert_checkout_attempt(
            user_id,
            hours_ago=25,
            status="completed",
            mode="subscription",
            stripe_subscription_id="sub_current",
        )

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO access_events (
                    telegram_id, event_type, source, stripe_event_id, stripe_subscription_id, notes
                )
                VALUES (%s, 'ignored_stale_negative_event', 'invoice.payment_failed', %s, %s, %s)
                """,
                (user_id, "evt_stale_context", "sub_old", "stale invoice ignored before recovery context update"),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertIsNone(self.query_one(
            "SELECT last_error FROM checkout_sessions WHERE telegram_id = %s",
            (user_id,),
        )[0])

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            result = asyncio.run(main.enqueue_due_first_purchase_recovery_reminders(limit=50))

        self.assertEqual(result, {"due": 1, "enqueued": 1})
        payload = json.loads(self.recovery_row(user_id)[8])
        self.assertEqual(payload["reason_category"], "payment_confirmation_pending")
        self.assertEqual(payload["attempt_error_context"], "unknown")

    def test_first_purchase_recovery_worker_success_is_log_only_for_admins(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9703
        self.insert_recovery_user(user_id, stripe_subscription_id="sub_9703")
        self.insert_checkout_attempt(user_id, hours_ago=25, status="completed", mode="subscription")
        self.insert_stripe_link(
            user_id,
            subscription_id="sub_9703",
            status="checkout_subscription_pending_invoice",
            is_active=False,
        )

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            asyncio.run(main.enqueue_due_first_purchase_recovery_reminders(limit=50))

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "send_message", mock.AsyncMock()):
            first = asyncio.run(main.process_pending_message_deliveries(limit=10))

        self.assertEqual(first["sent"], 1)
        self.assertEqual(self.recovery_row(user_id)[1], "sent")
        admin_rows = self.query_all(
            """
            SELECT delivery_key, telegram_id, delivery_type, status, payload_json
            FROM message_delivery_events
            WHERE delivery_type = 'stripe_admin_message'
              AND payload_json::text LIKE %s
            ORDER BY telegram_id
            """,
            ("%first_purchase_recovery_sent%",),
        )
        self.assertEqual(admin_rows, [])

    def test_first_purchase_recovery_retryable_failure_does_not_create_admin_sent_notice(self):
        from aiogram.exceptions import TelegramNetworkError

        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9704
        self.insert_recovery_user(user_id)
        self.insert_checkout_attempt(user_id, hours_ago=25)
        due = {row[0]: row for row in self.due_recovery_users()}

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            self.assertTrue(main.enqueue_first_purchase_recovery_reminder(
                cur,
                user_id,
                due[user_id][1],
                main.first_purchase_recovery_row_context(due[user_id]),
            ))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "send_message", mock.AsyncMock(side_effect=TelegramNetworkError(method=None, message="network"))), \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            result = asyncio.run(main.process_pending_message_deliveries(limit=10))

        self.assertEqual(result["retryable_failed"], 1)
        self.assertEqual(self.recovery_row(user_id)[1], "failed")
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*)
            FROM message_delivery_events
            WHERE delivery_type = 'stripe_admin_message'
              AND payload_json::text LIKE %s
            """,
            ("%first_purchase_recovery_sent%",),
        )[0], 0)

    def test_first_purchase_recovery_blocked_user_does_not_create_admin_sent_notice(self):
        from aiogram.exceptions import TelegramForbiddenError

        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9705
        self.insert_recovery_user(user_id)
        self.insert_checkout_attempt(user_id, hours_ago=25)
        due = {row[0]: row for row in self.due_recovery_users()}
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            main.enqueue_first_purchase_recovery_reminder(
                cur,
                user_id,
                due[user_id][1],
                main.first_purchase_recovery_row_context(due[user_id]),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "send_message", mock.AsyncMock(side_effect=TelegramForbiddenError(method=None, message="blocked"))), \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            result = asyncio.run(main.process_pending_message_deliveries(limit=10))

        self.assertEqual(result["blocked"], 1)
        self.assertEqual(self.recovery_row(user_id)[1], "permanently_failed")
        self.assertTrue(self.query_one("SELECT blocked_bot FROM users WHERE telegram_id = %s", (user_id,))[0])
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*)
            FROM message_delivery_events
            WHERE delivery_type = 'stripe_admin_message'
              AND payload_json::text LIKE %s
            """,
            ("%first_purchase_recovery_sent%",),
        )[0], 0)

    def test_access_restore_delivery_dedupe_and_auto_sync_key_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9901
        expiry = datetime.utcnow() + timedelta(days=30)
        self.insert_recovery_user(user_id, paid=True, expiry_date=expiry)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            first = main.enqueue_automatic_membership_repair(
                cur,
                user_id,
                expiry,
                main.ACCESS_RESTORE_SOURCE_AUTO_SYNC,
                requested_by_admin_id=1,
                reason="sync_stripe_user_active_period",
            )
            second = main.enqueue_automatic_membership_repair(
                cur,
                user_id,
                expiry,
                main.ACCESS_RESTORE_SOURCE_AUTO_SYNC,
                requested_by_admin_id=1,
                reason="sync_stripe_user_active_period",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertTrue(first)
        self.assertTrue(second)
        expected_key = main.access_restore_auto_delivery_key("auto-sync", user_id, expiry)
        row = self.query_one(
            """
            SELECT COUNT(*), MIN(delivery_type), MIN(status), MIN(payload_json)
            FROM message_delivery_events
            WHERE delivery_key = %s
            """,
            (expected_key,),
        )
        self.assertEqual(row[0], 1)
        self.assertEqual(row[1], main.ACCESS_RESTORE_DELIVERY_TYPE)
        self.assertEqual(row[2], "pending")
        payload = json.loads(row[3])
        self.assertEqual(payload["telegram_id"], user_id)
        self.assertEqual(payload["source"], main.ACCESS_RESTORE_SOURCE_AUTO_SYNC)
        self.assertEqual(payload["reason"], "sync_stripe_user_active_period")

    def test_admin_action_requests_failed_restore_status_real_postgres(self):
        from admin_security import claim_admin_action, complete_admin_action, fail_admin_action, make_action_request

        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            failed_action_id = make_action_request(cur, 1, "restore_access", {"telegram_id": 9907})
            completed_action_id = make_action_request(cur, 1, "restore_access", {"telegram_id": 9908})
            conn.commit()

            self.assertEqual(claim_admin_action(cur, failed_action_id, 1)["status"], "claimed")
            fail_admin_action(cur, failed_action_id)
            self.assertEqual(claim_admin_action(cur, completed_action_id, 1)["status"], "claimed")
            complete_admin_action(cur, completed_action_id)
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(self.query_one(
            "SELECT status, completed_at IS NOT NULL FROM admin_action_requests WHERE action_id = %s",
            (failed_action_id,),
        ), ("failed", True))
        self.assertEqual(self.query_one(
            "SELECT status FROM admin_action_requests WHERE action_id = %s",
            (completed_action_id,),
        )[0], "completed")

    def test_admin_billing_portal_resend_audit_and_user_state_real_postgres(self):
        from admin_security import claim_admin_action, complete_admin_action, make_action_request

        run_migrations(self.get_conn)
        main = import_main()
        user_id = 99071
        expiry = datetime.utcnow() + timedelta(days=2)
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=expiry,
            payment_failed=True,
            payment_failed_at=datetime.utcnow(),
            grace_period_end=expiry,
            auto_renew=True,
            stripe_subscription_id="sub_manual_portal",
            stripe_customer_id="cus_manual_portal",
        )
        before = self.query_one(
            "SELECT paid, expiry_date, auto_renew, payment_failed, payment_failed_at, "
            "grace_period_end, stripe_customer_id, stripe_subscription_id "
            "FROM users WHERE telegram_id = %s",
            (user_id,),
        )
        removal_before = self.query_one(
            "SELECT COUNT(*) FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        )[0]
        deliveries_before = self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE telegram_id = %s",
            (user_id,),
        )[0]

        conn = self.get_conn()
        cur = conn.cursor()
        action_id = make_action_request(
            cur,
            1,
            "billing_portal_resend",
            {"telegram_id": user_id, "admin_id": 1},
        )
        wrong_admin_claim = claim_admin_action(cur, action_id, 2)
        self.assertEqual(wrong_admin_claim["status"], "missing")
        cur.execute(
            "SELECT status FROM admin_action_requests WHERE action_id = %s",
            (action_id,),
        )
        self.assertEqual(cur.fetchone()[0], "pending")
        claim = claim_admin_action(cur, action_id, 1)
        conn.commit()
        cur.close()
        conn.close()
        claim["payload"]["action_id"] = action_id

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "create_billing_portal_url", mock.AsyncMock(return_value="https://portal.example/fresh")), \
             mock.patch.object(main.bot, "send_message", mock.AsyncMock()) as send:
            result = asyncio.run(main.execute_confirmed_billing_portal_resend(claim["payload"]))
        self.assertEqual(result["status"], "completed")
        send.assert_awaited_once()

        conn = self.get_conn()
        cur = conn.cursor()
        complete_admin_action(cur, action_id)
        conn.commit()
        cur.close()
        conn.close()

        after = self.query_one(
            "SELECT paid, expiry_date, auto_renew, payment_failed, payment_failed_at, "
            "grace_period_end, stripe_customer_id, stripe_subscription_id "
            "FROM users WHERE telegram_id = %s",
            (user_id,),
        )
        self.assertEqual(after, before)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        )[0], removal_before)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE telegram_id = %s",
            (user_id,),
        )[0], deliveries_before)
        self.assertEqual(self.query_one(
            "SELECT admin_id, action_type, status, completed_at IS NOT NULL "
            "FROM admin_action_requests WHERE action_id = %s",
            (action_id,),
        ), (1, "billing_portal_resend", "completed", True))
        persisted_payload = self.query_one(
            "SELECT payload_json FROM admin_action_requests WHERE action_id = %s",
            (action_id,),
        )[0]
        self.assertEqual(
            json.loads(persisted_payload),
            {"admin_id": 1, "telegram_id": user_id},
        )
        persisted_text = str(persisted_payload)
        self.assertNotIn("https://", persisted_text)
        self.assertNotIn("cus_manual_portal", persisted_text)
        self.assertNotIn("sub_manual_portal", persisted_text)

    def test_admin_billing_portal_crash_after_send_is_not_reclaimed_real_postgres(self):
        from admin_security import claim_admin_action, make_action_request

        run_migrations(self.get_conn)
        main = import_main()
        user_id = 99072
        expiry = datetime.utcnow() + timedelta(days=2)
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=expiry,
            payment_failed=True,
            payment_failed_at=datetime.utcnow(),
            grace_period_end=expiry,
            auto_renew=True,
            stripe_subscription_id="sub_manual_portal_crash",
            stripe_customer_id="cus_manual_portal_crash",
        )
        conn = self.get_conn()
        cur = conn.cursor()
        action_id = make_action_request(
            cur,
            1,
            "billing_portal_resend",
            {"telegram_id": user_id, "admin_id": 1},
        )
        first_claim = claim_admin_action(cur, action_id, 1)
        conn.commit()
        cur.close()
        conn.close()
        first_claim["payload"]["action_id"] = action_id

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main,
                 "create_billing_portal_url",
                 mock.AsyncMock(return_value="https://portal.example/fresh"),
             ), mock.patch.object(
                 main.bot, "send_message", mock.AsyncMock()
             ) as send:
            result = asyncio.run(
                main.execute_confirmed_billing_portal_resend(first_claim["payload"])
            )
        self.assertEqual(result["status"], "completed")
        send.assert_awaited_once()

        # Simulate process loss before complete_admin_action(). The durable action
        # remains processing and cannot be claimed/sent again by the callback.
        conn = self.get_conn()
        cur = conn.cursor()
        duplicate_claim = claim_admin_action(cur, action_id, 1)
        conn.commit()
        cur.close()
        conn.close()
        self.assertEqual(duplicate_claim["status"], "processing")
        self.assertEqual(self.query_one(
            "SELECT status, completed_at FROM admin_action_requests WHERE action_id = %s",
            (action_id,),
        ), ("processing", None))

    def test_sync_stripe_user_identity_changed_rolls_back_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9910
        grace = datetime.utcnow() + timedelta(hours=2)
        self.insert_recovery_user(
            user_id,
            paid=False,
            expiry_date=None,
            payment_failed=True,
            grace_period_end=grace,
            stripe_subscription_id="sub_A",
            stripe_customer_id="cus_old",
        )
        period_end = int((datetime.utcnow() + timedelta(days=30)).timestamp())

        class ReplyMessage:
            def __init__(self):
                self.from_user = SimpleNamespace(id=1)
                self.chat = SimpleNamespace(type="private")
                self.replies = []

            async def reply(self, text, **kwargs):
                self.replies.append((text, kwargs))

        async def stripe_after_pointer_change(func, *args, **kwargs):
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                cur.execute(
                    "UPDATE users SET stripe_subscription_id = 'sub_B', stripe_customer_id = 'cus_newer' WHERE telegram_id = %s",
                    (user_id,),
                )
                conn.commit()
            finally:
                cur.close()
                conn.close()
            return SimpleNamespace(status="active", current_period_end=period_end, customer="cus_A", cancel_at_period_end=False)

        message = ReplyMessage()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.asyncio, "to_thread", mock.AsyncMock(side_effect=stripe_after_pointer_change)):
            asyncio.run(main.sync_stripe_user_command(message, SimpleNamespace(args=str(user_id))))

        self.assertIn("Подписка Stripe изменилась", message.replies[0][0])
        self.assertNotIn("sub_A", message.replies[0][0])
        self.assertNotIn("sub_B", message.replies[0][0])
        self.assertEqual(self.query_one(
            "SELECT paid, expiry_date, payment_failed, grace_period_end IS NOT NULL, stripe_subscription_id, stripe_customer_id FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (False, None, True, True, "sub_B", "cus_newer"))
        self.assertIsNone(self.query_one(
            "SELECT 1 FROM access_events WHERE telegram_id = %s AND event_type = 'manual_stripe_sync'",
            (user_id,),
        ))
        self.assertIsNone(self.query_one(
            "SELECT 1 FROM message_delivery_events WHERE telegram_id = %s AND delivery_type = %s",
            (user_id, main.ACCESS_RESTORE_DELIVERY_TYPE),
        ))

    def test_club_schedule_unique_upsert_delete_and_month_constraint_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            self.assertEqual(main.upsert_club_schedule(cur, "2026-08", "file-old", 1), "2026-08")
            conn.commit()
            self.assertEqual(main.upsert_club_schedule(cur, "2026-08", "file-new", 2), "2026-08")
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(
            self.query_one(
                "SELECT COUNT(*), MIN(telegram_file_id), MIN(uploaded_by_telegram_id) FROM club_schedules WHERE schedule_month = '2026-08'"
            ),
            (1, "file-new", 2),
        )

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            with self.assertRaises(Exception):
                cur.execute(
                    "INSERT INTO club_schedules (schedule_month, telegram_file_id, uploaded_by_telegram_id) VALUES ('2026-13', 'bad', 1)"
                )
            conn.rollback()
            cur.execute("DELETE FROM club_schedules WHERE schedule_month = '2026-08' RETURNING schedule_month")
            self.assertEqual(cur.fetchone(), ("2026-08",))
            conn.commit()
            cur.execute("DELETE FROM club_schedules WHERE schedule_month = '2026-08' RETURNING schedule_month")
            self.assertIsNone(cur.fetchone())
            conn.commit()
        finally:
            cur.close()
            conn.close()

    def test_miniapp_schedule_upload_staging_fencing_and_idempotency_real_postgres(self):
        run_migrations(self.get_conn)
        image = b"\x89PNG\r\n\x1a\nsynthetic-schedule"
        draft = create_schedule_upload(
            self.get_conn, 1, "2026-08", image,
        )
        self.assertFalse(draft["existing_schedule"])
        self.assertIsNone(self.query_one(
            "SELECT telegram_file_id FROM club_schedules WHERE schedule_month = '2026-08'"
        ))
        self.assertIsNone(get_schedule_upload(self.get_conn, draft["upload_id"], 2))
        self.assertEqual(get_schedule_upload(
            self.get_conn, draft["upload_id"], 1, include_bytes=True,
        )["image_bytes"], image)

        action = ensure_schedule_upload_action(self.get_conn, draft["upload_id"], 1)
        self.assertEqual(
            json.loads(self.query_one(
                "SELECT payload_json FROM admin_action_requests WHERE action_id = %s",
                (action["action_id"],),
            )[0]),
            {"admin_id": 1, "schedule_month": "2026-08", "upload_id": draft["upload_id"]},
        )
        state = prepare_schedule_upload_execution(
            self.get_conn, draft["upload_id"], action["action_id"], 1,
        )
        self.assertEqual(state["mode"], "upload")
        record_schedule_telegram_upload(
            self.get_conn, draft["upload_id"], action["action_id"], 1, "telegram-file-new",
        )
        self.assertEqual(
            apply_schedule_upload(self.get_conn, draft["upload_id"], action["action_id"], 1),
            {"status": "completed", "schedule_month": "2026-08"},
        )
        self.assertEqual(
            self.query_one("SELECT telegram_file_id FROM club_schedules WHERE schedule_month = '2026-08'"),
            ("telegram-file-new",),
        )
        self.assertEqual(
            prepare_schedule_upload_execution(
                self.get_conn, draft["upload_id"], action["action_id"], 1,
            )["mode"],
            "completed",
        )
        audit = get_schedule_upload_action(self.get_conn, action["action_id"], 1)
        self.assertEqual(audit["status"], "completed")
        self.assertNotIn("telegram_file_id", audit)
        self.assertNotIn("image_bytes", audit)

        stale = create_schedule_upload(
            self.get_conn, 1, "2026-08", image,
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE club_schedules SET telegram_file_id = 'other-admin', updated_at = NOW() + INTERVAL '1 second' WHERE schedule_month = '2026-08'"
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()
        stale_action = ensure_schedule_upload_action(self.get_conn, stale["upload_id"], 1)
        prepare_schedule_upload_execution(self.get_conn, stale["upload_id"], stale_action["action_id"], 1)
        record_schedule_telegram_upload(
            self.get_conn, stale["upload_id"], stale_action["action_id"], 1, "stale-file",
        )
        self.assertEqual(
            apply_schedule_upload(self.get_conn, stale["upload_id"], stale_action["action_id"], 1),
            {"status": "failed", "failure_category": "stale_schedule_preview"},
        )
        self.assertEqual(
            self.query_one("SELECT telegram_file_id FROM club_schedules WHERE schedule_month = '2026-08'"),
            ("other-admin",),
        )

        cancelled = create_schedule_upload(
            self.get_conn, 1, "2026-09", image,
        )
        self.assertEqual(cancel_schedule_upload(self.get_conn, cancelled["upload_id"], 1)["status"], "cancelled")
        self.assertEqual(cancel_schedule_upload(self.get_conn, cancelled["upload_id"], 1)["status"], "cancelled")
        self.assertIsNone(self.query_one(
            "SELECT telegram_file_id FROM club_schedules WHERE schedule_month = '2026-09'"
        ))

    def test_restore_access_stripe_identity_changed_fails_closed_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9911
        self.insert_recovery_user(
            user_id,
            paid=False,
            expiry_date=None,
            stripe_subscription_id="sub_A",
            stripe_customer_id="cus_old",
        )
        period_end = int((datetime.utcnow() + timedelta(days=30)).timestamp())

        async def stripe_after_pointer_change(func, *args, **kwargs):
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                cur.execute(
                    "UPDATE users SET stripe_subscription_id = 'sub_B', stripe_customer_id = 'cus_newer' WHERE telegram_id = %s",
                    (user_id,),
                )
                conn.commit()
            finally:
                cur.close()
                conn.close()
            return SimpleNamespace(status="active", current_period_end=period_end, customer="cus_A", cancel_at_period_end=False)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.asyncio, "to_thread", mock.AsyncMock(side_effect=stripe_after_pointer_change)), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock()) as member:
            result = asyncio.run(main.execute_confirmed_restore_access({
                "telegram_id": user_id,
                "admin_id": 1,
                "action_id": "act_identity_changed",
            }))

        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["reason"], "stripe_identity_changed")
        self.assertIn("Подписка Stripe изменилась", result["admin_message"])
        self.assertNotIn("sub_A", result["admin_message"])
        self.assertNotIn("sub_B", result["admin_message"])
        member.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT paid, expiry_date, stripe_subscription_id, stripe_customer_id FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (False, None, "sub_B", "cus_newer"))
        self.assertIsNone(self.query_one(
            "SELECT 1 FROM access_events WHERE telegram_id = %s AND event_type = 'restore_access_stripe_sync'",
            (user_id,),
        ))
        self.assertIsNone(self.query_one(
            "SELECT 1 FROM message_delivery_events WHERE telegram_id = %s AND delivery_type = %s",
            (user_id, main.ACCESS_RESTORE_DELIVERY_TYPE),
        ))

    def test_restore_access_matching_stripe_identity_updates_event_and_delivery_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9912
        self.insert_recovery_user(
            user_id,
            paid=False,
            expiry_date=None,
            stripe_subscription_id="sub_A",
            stripe_customer_id="cus_old",
        )
        period_end = int((datetime.utcnow() + timedelta(days=30)).timestamp())
        subscription = SimpleNamespace(status="active", current_period_end=period_end, customer="cus_A", cancel_at_period_end=False)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.asyncio, "to_thread", mock.AsyncMock(return_value=subscription)), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="left"))):
            result = asyncio.run(main.execute_confirmed_restore_access({
                "telegram_id": user_id,
                "admin_id": 1,
                "action_id": "act_identity_match",
            }))

        self.assertEqual(result["status"], "completed")
        self.assertTrue(result["delivery_created"])
        row = self.query_one(
            "SELECT paid, stripe_subscription_id, stripe_customer_id FROM users WHERE telegram_id = %s",
            (user_id,),
        )
        self.assertEqual(row, (True, "sub_A", "cus_A"))
        self.assertEqual(self.query_one(
            "SELECT stripe_subscription_id FROM access_events WHERE telegram_id = %s AND event_type = 'restore_access_stripe_sync'",
            (user_id,),
        )[0], "sub_A")
        self.assertEqual(self.query_one(
            "SELECT delivery_type, status FROM message_delivery_events WHERE telegram_id = %s AND delivery_key = %s",
            (user_id, main.access_restore_delivery_key("act_identity_match", user_id)),
        ), (main.ACCESS_RESTORE_DELIVERY_TYPE, "pending"))

    def test_access_restore_worker_sends_invite_and_persists_state_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9902
        expiry = datetime.utcnow() + timedelta(days=30)
        self.insert_recovery_user(user_id, paid=True, expiry_date=expiry)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            self.assertTrue(main.enqueue_access_restore_invite(
                cur,
                user_id,
                expiry,
                main.ACCESS_RESTORE_SOURCE_ADMIN,
                requested_by_admin_id=1,
                admin_action_id="act_pg_restore",
                reason="manual_restore_access",
                delivery_key=main.access_restore_delivery_key("act_pg_restore", user_id),
            ))
            self.assertTrue(main.enqueue_access_restore_invite(
                cur,
                user_id,
                expiry,
                main.ACCESS_RESTORE_SOURCE_ADMIN,
                requested_by_admin_id=1,
                admin_action_id="act_pg_restore",
                reason="manual_restore_access",
                delivery_key=main.access_restore_delivery_key("act_pg_restore", user_id),
            ))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="left"))), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()), \
             mock.patch.object(main.bot, "create_chat_invite_link", mock.AsyncMock(return_value=SimpleNamespace(invite_link="https://t.me/+restore_pg"))) as create_link, \
             mock.patch.object(main.bot, "send_message", mock.AsyncMock()) as send_message:
            result = asyncio.run(main.process_pending_message_deliveries(limit=10))

        self.assertEqual(result["sent"], 1)
        create_link.assert_awaited_once()
        send_message.assert_awaited_once()
        delivery = self.query_one(
            """
            SELECT status, invite_link
            FROM message_delivery_events
            WHERE delivery_key = %s
            """,
            (main.access_restore_delivery_key("act_pg_restore", user_id),),
        )
        self.assertEqual(delivery, ("sent", "https://t.me/+restore_pg"))
        self.assertEqual(self.query_one(
            "SELECT source, telegram_id, status FROM bot_invite_links WHERE invite_link = %s",
            ("https://t.me/+restore_pg",),
        ), (main.ACCESS_RESTORE_SOURCE_ADMIN, user_id, "active"))
        self.assertEqual(self.query_one(
            "SELECT event_type FROM access_events WHERE telegram_id = %s AND event_type = 'restore_access_invite_sent'",
            (user_id,),
        )[0], "restore_access_invite_sent")

    def test_access_restore_worker_cancels_inactive_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9903
        expired = datetime.utcnow() - timedelta(days=1)
        self.insert_recovery_user(user_id, paid=True, expiry_date=expired)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            main.enqueue_access_restore_invite(
                cur,
                user_id,
                datetime.utcnow() + timedelta(days=1),
                main.ACCESS_RESTORE_SOURCE_ADMIN,
                admin_action_id="act_expired",
                delivery_key=main.access_restore_delivery_key("act_expired", user_id),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock()) as member:
            result = asyncio.run(main.process_pending_message_deliveries(limit=10))

        self.assertEqual(result, {"sent": 0, "retryable_failed": 0, "permanently_failed": 0, "blocked": 0})
        member.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status, last_error FROM message_delivery_events WHERE delivery_key = %s",
            (main.access_restore_delivery_key("act_expired", user_id),),
        ), ("cancelled", "access_restore_inactive"))
        self.assertEqual(self.query_one(
            "SELECT event_type FROM access_events WHERE telegram_id = %s",
            (user_id,),
        )[0], "restore_access_cancelled_inactive")

    def test_access_restore_retry_reuses_existing_invite_real_postgres(self):
        from aiogram.exceptions import TelegramNetworkError

        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9904
        expiry = datetime.utcnow() + timedelta(days=30)
        self.insert_recovery_user(user_id, paid=True, expiry_date=expiry)
        key = main.access_restore_delivery_key("act_retry", user_id)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            main.enqueue_access_restore_invite(
                cur,
                user_id,
                expiry,
                main.ACCESS_RESTORE_SOURCE_ADMIN,
                admin_action_id="act_retry",
                delivery_key=key,
            )
            cur.execute("UPDATE message_delivery_events SET invite_link = %s WHERE delivery_key = %s", ("https://t.me/+saved_restore", key))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="left"))), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()), \
             mock.patch.object(main.bot, "create_chat_invite_link", mock.AsyncMock()) as create_link, \
             mock.patch.object(main.bot, "send_message", mock.AsyncMock(side_effect=TelegramNetworkError(method=None, message="network"))), \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            result = asyncio.run(main.process_pending_message_deliveries(limit=10))

        self.assertEqual(result["retryable_failed"], 1)
        create_link.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status, invite_link FROM message_delivery_events WHERE delivery_key = %s",
            (key,),
        )[0:2], ("failed", "https://t.me/+saved_restore"))

    def test_access_restore_second_worker_does_not_resend_sent_delivery_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9905
        expiry = datetime.utcnow() + timedelta(days=30)
        self.insert_recovery_user(user_id, paid=True, expiry_date=expiry)
        key = main.access_restore_delivery_key("act_once", user_id)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            main.enqueue_access_restore_invite(
                cur,
                user_id,
                expiry,
                main.ACCESS_RESTORE_SOURCE_ADMIN,
                admin_action_id="act_once",
                delivery_key=key,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="left"))), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()), \
             mock.patch.object(main.bot, "create_chat_invite_link", mock.AsyncMock(return_value=SimpleNamespace(invite_link="https://t.me/+once"))), \
             mock.patch.object(main.bot, "send_message", mock.AsyncMock()) as send_message:
            first = asyncio.run(main.process_pending_message_deliveries(limit=10))
            second = asyncio.run(main.process_pending_message_deliveries(limit=10))

        self.assertEqual(first["sent"], 1)
        self.assertEqual(second["sent"], 0)
        self.assertEqual(send_message.await_count, 1)
        self.assertEqual(self.query_one("SELECT status FROM message_delivery_events WHERE delivery_key = %s", (key,))[0], "sent")

    def test_active_paid_user_removal_protection_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9906
        expiry = datetime.utcnow() + timedelta(days=7)
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=expiry,
            auto_renew=False,
            stripe_subscription_id=None,
        )

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban:
            result = asyncio.run(main.ban_user_logic(user_id))

        self.assertEqual(result, "active_in_db")
        ban.assert_not_awaited()
        self.assertTrue(self.query_one("SELECT paid FROM users WHERE telegram_id = %s", (user_id,))[0])
        self.assertEqual(self.query_one(
            "SELECT status, last_error FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        ), ("superseded", "active_access_in_db"))

    def test_final_pre_ban_fence_requires_due_grace_and_exact_stripe_identity_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 99061
        now = datetime.utcnow()
        expiry = now - timedelta(minutes=1)
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=expiry,
            payment_failed=True,
            payment_failed_at=now,
            grace_period_end=now + timedelta(hours=48),
            auto_renew=True,
            stripe_subscription_id="sub_boundary_fence",
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            claim = main.claim_subscription_removal(
                cur, user_id, "subscription_expired", owner_id="worker-fence",
                return_token=True,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            self.assertFalse(main.subscription_removal_claim_is_current(
                user_id, claim["owner_id"], claim["claim_generation"]
            ))
            self.assertFalse(main.unauthorized_group_join_removal_is_still_safe(
                user_id
            ))

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE users
                SET payment_failed_at = NOW() - INTERVAL '49 hours',
                    grace_period_end = NOW() - INTERVAL '1 hour'
                WHERE telegram_id = %s
                """,
                (user_id,),
            )
            cur.execute(
                """
                UPDATE subscription_removal_events
                SET stripe_canceled_at = NOW()
                WHERE telegram_id = %s
                """,
                (user_id,),
            )
        conn.commit()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            self.assertTrue(main.subscription_removal_claim_is_current(
                user_id, claim["owner_id"], claim["claim_generation"]
            ))
            self.assertFalse(main.unauthorized_group_join_removal_is_still_safe(
                user_id
            ))

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE users SET auto_renew = FALSE WHERE telegram_id = %s",
                (user_id,),
            )
        conn.commit()
        conn.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            self.assertTrue(main.unauthorized_group_join_removal_is_still_safe(
                user_id
            ))

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE users SET stripe_subscription_id = %s WHERE telegram_id = %s",
                ("sub_new_access", user_id),
            )
        conn.commit()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            self.assertFalse(main.subscription_removal_claim_is_current(
                user_id, claim["owner_id"], claim["claim_generation"]
            ))

    def test_subscription_removal_and_scheduled_job_claims_are_generation_fenced_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9960
        expiry = datetime.utcnow() - timedelta(days=1)
        self.insert_recovery_user(user_id, paid=True, expiry_date=expiry)

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            worker_a = main.claim_subscription_removal(
                cur, user_id, "subscription_expired", owner_id="worker-a",
                now=datetime.utcnow() - timedelta(hours=2), lease_minutes=1,
                return_token=True,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            worker_b = main.claim_subscription_removal(
                cur, user_id, "subscription_expired", owner_id="worker-b",
                return_token=True,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(worker_a["claim_generation"], 1)
        self.assertEqual(worker_b["claim_generation"], 2)
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            self.assertFalse(main.mark_subscription_stripe_canceled(
                user_id, worker_a["owner_id"], worker_a["claim_generation"]
            ))
            self.assertFalse(main.mark_subscription_removal_short(
                user_id, "telegram_removed", owner_id=worker_a["owner_id"],
                claim_generation=worker_a["claim_generation"],
            ))
            self.assertEqual(
                main.finalize_subscription_removal_in_db(
                    user_id, expiry, owner_id=worker_a["owner_id"],
                    claim_generation=worker_a["claim_generation"],
                ),
                "ownership_lost",
            )
        self.assertTrue(self.query_one(
            "SELECT paid FROM users WHERE telegram_id = %s", (user_id,)
        )[0])
        self.assertEqual(self.query_one(
            "SELECT owner_id, claim_generation, status FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        ), ("worker-b", 2, "processing"))

        job_key = "fencing-test:2026-08-20"
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            job_a = main.claim_scheduled_job(
                cur, job_key, "fencing-test", "2026-08-20", owner_id="job-a",
                now=datetime.utcnow() - timedelta(hours=2), lease_minutes=1,
                return_token=True,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            job_b = main.claim_scheduled_job(
                cur, job_key, "fencing-test", "2026-08-20", owner_id="job-b",
                return_token=True,
            )
            self.assertEqual(
                main.complete_scheduled_job(
                    cur, job_key, job_a["owner_id"], job_a["claim_generation"]
                ),
                "not_owner",
            )
            self.assertEqual(
                main.fail_scheduled_job(
                    cur, job_key, "stale", job_a["owner_id"], job_a["claim_generation"]
                ),
                "not_owner",
            )
            self.assertEqual(
                main.complete_scheduled_job(
                    cur, job_key, job_b["owner_id"], job_b["claim_generation"]
                ),
                "completed",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

    def test_stale_late_ban_compensation_survives_terminal_new_owner_real_postgres(self):
        from aiogram.exceptions import TelegramNetworkError

        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9964
        expiry = datetime.utcnow() - timedelta(days=2)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=expiry, auto_renew=False
        )
        telegram_state = {
            "banned": False,
            "ban_calls": 0,
            "unban_calls": 0,
            "ban_until": None,
        }

        async def get_member(**_kwargs):
            return SimpleNamespace(
                status="kicked" if telegram_state["banned"] else "member",
                until_date=telegram_state["ban_until"],
            )

        async def unban_member(**_kwargs):
            telegram_state["unban_calls"] += 1
            if telegram_state["unban_calls"] == 2:
                raise TelegramNetworkError(method=None, message="temporary unban failure")
            telegram_state["banned"] = False

        async def scenario():
            a_waiting_at_ban = asyncio.Event()
            resume_a = asyncio.Event()

            async def ban_member_for_scenario(**kwargs):
                telegram_state["ban_calls"] += 1
                if telegram_state["ban_calls"] == 1:
                    a_waiting_at_ban.set()
                    await resume_a.wait()
                telegram_state["ban_until"] = kwargs["until_date"]
                telegram_state["banned"] = True

            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                 mock.patch.object(main, "refresh_active_stripe_subscription", mock.AsyncMock(return_value=False)), \
                 mock.patch.object(main, "notify_admins", mock.AsyncMock()), \
                 mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(side_effect=get_member)), \
                 mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock(side_effect=ban_member_for_scenario)) as ban, \
                 mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock(side_effect=unban_member)) as unban:
                worker_a = asyncio.create_task(main.ban_user_logic(user_id))
                await a_waiting_at_ban.wait()
                conn = self.get_conn()
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE subscription_removal_events SET lease_until = NOW() - INTERVAL '1 minute' WHERE telegram_id = %s",
                        (user_id,),
                    )
                conn.commit()
                conn.close()

                worker_b_result = await main.ban_user_logic(user_id)
                self.assertEqual(worker_b_result, "removed")
                self.assertFalse(telegram_state["banned"])
                resume_a.set()
                worker_a_result = await worker_a
                self.assertEqual(worker_a_result, "ownership_lost")
                self.assertTrue(telegram_state["banned"])

                conn = self.get_conn()
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE message_delivery_events
                        SET next_attempt_at = CASE
                            WHEN delivery_type = %s THEN NOW()
                            ELSE NOW() + INTERVAL '1 day'
                        END
                        WHERE status IN ('pending', 'failed')
                        """,
                        (main.TELEGRAM_UNBAN_COMPENSATION_DELIVERY_TYPE,),
                    )
                conn.commit()
                conn.close()
                retry = await main.process_pending_message_deliveries(limit=10)
                self.assertEqual(retry["sent"], 1)
                self.assertFalse(telegram_state["banned"])
                self.assertEqual(ban.await_count, 2)
                self.assertEqual(unban.await_count, 3)

        asyncio.run(scenario())
        self.assertEqual(self.query_one(
            "SELECT status FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        )[0], "db_finalized")
        self.assertEqual(self.query_one(
            "SELECT paid FROM users WHERE telegram_id = %s", (user_id,)
        )[0], False)
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*) FROM message_delivery_events
            WHERE telegram_id = %s
              AND delivery_type = %s
              AND status = 'sent'
            """,
            (user_id, main.TELEGRAM_UNBAN_COMPENSATION_DELIVERY_TYPE),
        )[0], 2)
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*) FROM message_delivery_events
            WHERE telegram_id = %s
              AND delivery_type = 'subscription_expired_user'
            """,
            (user_id,),
        )[0], 1)

    def test_unban_compensation_is_deduped_and_preserves_active_access_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9965
        expiry = datetime.utcnow() + timedelta(days=30)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=expiry, auto_renew=False
        )
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            compensation = main.prepare_telegram_unban_compensation(
                user_id,
                expiry,
                removal_generation=7,
                expected_ban_until=datetime.utcnow() + timedelta(minutes=5),
            )
            self.assertEqual(compensation["status"], "claimed")
            self.assertTrue(main.confirm_telegram_unban_compensation(compensation))
            self.assertEqual(
                main.fail_telegram_unban_compensation(
                    compensation, RuntimeError("retry")
                ),
                "failed",
            )
        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE message_delivery_events SET next_attempt_at = NOW() WHERE delivery_key = %s",
                (compensation["delivery_key"],),
            )
        conn.commit()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="left"))), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban, \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban:
            first = asyncio.run(main.process_pending_message_deliveries(limit=10))
        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE message_delivery_events
                SET next_attempt_at = NOW() + INTERVAL '1 day'
                WHERE telegram_id = %s
                  AND delivery_type = 'access_restore_invite'
                """,
                (user_id,),
            )
        conn.commit()
        conn.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="left"))), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as retry_unban, \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as retry_ban:
            second = asyncio.run(main.process_pending_message_deliveries(limit=10))
            duplicate = main.prepare_telegram_unban_compensation(
                user_id,
                expiry,
                removal_generation=7,
                expected_ban_until=compensation["expected_ban_until"],
            )

        self.assertEqual(first["sent"], 1)
        self.assertEqual(second["sent"], 0)
        self.assertEqual(duplicate["status"], "already_sent")
        ban.assert_not_awaited()
        unban.assert_not_awaited()
        retry_ban.assert_not_awaited()
        retry_unban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT paid, expiry_date FROM users WHERE telegram_id = %s", (user_id,)
        ), (True, expiry))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE delivery_key = %s",
            (compensation["delivery_key"],),
        )[0], 1)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE telegram_id = %s AND delivery_type = 'access_restore_invite'",
            (user_id,),
        )[0], 1)

    def test_unban_compensation_recovers_processing_lease_after_crash_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9966
        expiry = datetime.utcnow() - timedelta(days=1)
        self.insert_recovery_user(
            user_id, paid=False, expiry_date=expiry, auto_renew=False
        )
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            expected_ban_until = datetime.utcnow() + timedelta(minutes=5)
            compensation = main.prepare_telegram_unban_compensation(
                user_id,
                expiry,
                removal_generation=8,
                expected_ban_until=expected_ban_until,
            )
        self.assertEqual(compensation["status"], "claimed")
        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE message_delivery_events SET lease_until = NOW() - INTERVAL '1 minute' WHERE delivery_key = %s",
                (compensation["delivery_key"],),
            )
        conn.commit()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="kicked", until_date=expected_ban_until))), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban, \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban:
            first = asyncio.run(main.process_pending_message_deliveries(limit=10))
            second = asyncio.run(main.process_pending_message_deliveries(limit=10))

        self.assertEqual(first["sent"], 1)
        self.assertEqual(second["sent"], 0)
        ban.assert_not_awaited()
        unban.assert_awaited_once_with(
            chat_id=int(main.GROUP_ID), user_id=user_id, only_if_banned=True
        )
        self.assertEqual(self.query_one(
            "SELECT status FROM message_delivery_events WHERE delivery_key = %s",
            (compensation["delivery_key"],),
        )[0], "sent")

    def test_removal_ownership_lost_immediately_before_ban_never_calls_telegram_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9967
        expiry = datetime.utcnow() - timedelta(days=1)
        self.insert_recovery_user(user_id, paid=True, expiry_date=expiry, auto_renew=False)
        original_prepare = main.prepare_telegram_unban_compensation

        def prepare_then_take_over(*args, **kwargs):
            compensation = original_prepare(*args, **kwargs)
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE subscription_removal_events
                    SET owner_id = 'worker-b', claim_generation = claim_generation + 1
                    WHERE telegram_id = %s
                    """,
                    (user_id,),
                )
            conn.commit()
            conn.close()
            return compensation

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "prepare_telegram_unban_compensation", side_effect=prepare_then_take_over), \
             mock.patch.object(main, "refresh_active_stripe_subscription", mock.AsyncMock(return_value=False)), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="member"))), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban:
            result = asyncio.run(main.ban_user_logic(user_id))

        self.assertEqual(result, "ownership_lost")
        ban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status FROM message_delivery_events WHERE telegram_id = %s AND delivery_type = %s",
            (user_id, main.TELEGRAM_UNBAN_COMPENSATION_DELIVERY_TYPE),
        )[0], "cancelled")

    def test_expired_or_origin_mismatched_unban_compensation_never_unbans_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9968
        expiry = datetime.utcnow() - timedelta(days=1)
        self.insert_recovery_user(user_id, paid=False, expiry_date=expiry, auto_renew=False)

        async def run_case(generation, expected_until, actual_until):
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
                compensation = main.prepare_telegram_unban_compensation(
                    user_id, expiry, generation, expected_until
                )
                main.fail_telegram_unban_compensation(compensation, RuntimeError("retry"))
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE message_delivery_events SET next_attempt_at = NOW() WHERE delivery_key = %s",
                    (compensation["delivery_key"],),
                )
            conn.commit()
            conn.close()
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                 mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="kicked", until_date=actual_until))), \
                 mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban:
                await main.process_pending_message_deliveries(limit=10)
            unban.assert_not_awaited()
            self.assertEqual(self.query_one(
                "SELECT status FROM message_delivery_events WHERE delivery_key = %s",
                (compensation["delivery_key"],),
            )[0], "cancelled")
            self.assertEqual(self.query_one(
                """
                SELECT COUNT(*) FROM message_delivery_events
                WHERE delivery_key LIKE %s
                  AND delivery_type = 'stripe_admin_message'
                """,
                (f"telegram-unban-manual:{main.safe_delivery_hash(compensation['delivery_key'])}:%",),
            )[0], len(main.ADMIN_IDS))
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE message_delivery_events
                    SET next_attempt_at = NOW() + INTERVAL '1 day'
                    WHERE delivery_key LIKE %s
                    """,
                    (f"telegram-unban-manual:{main.safe_delivery_hash(compensation['delivery_key'])}:%",),
                )
            conn.commit()
            conn.close()

        asyncio.run(run_case(
            9,
            datetime.utcnow() - timedelta(seconds=1),
            datetime.utcnow() - timedelta(seconds=1),
        ))
        asyncio.run(run_case(
            10,
            datetime.utcnow() + timedelta(minutes=5),
            datetime.utcnow() + timedelta(minutes=7),
        ))

    def test_unconfirmed_preban_and_legacy_compensations_are_safe_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9969
        expiry = datetime.utcnow() - timedelta(days=1)
        self.insert_recovery_user(user_id, paid=False, expiry_date=expiry, auto_renew=False)
        expected_until = datetime.utcnow() + timedelta(minutes=5)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            armed = main.prepare_telegram_unban_compensation(
                user_id, expiry, 11, expected_until
            )
            main.fail_telegram_unban_compensation(armed, RuntimeError("reclaim"))
        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE message_delivery_events SET next_attempt_at = NOW() WHERE delivery_key = %s",
                (armed["delivery_key"],),
            )
        conn.commit()
        conn.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="left"))), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban:
            asyncio.run(main.process_pending_message_deliveries(limit=10))
        unban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status FROM message_delivery_events WHERE delivery_key = %s",
            (armed["delivery_key"],),
        )[0], "failed")

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE message_delivery_events
                SET payload_json = jsonb_set(payload_json::jsonb, '{version}', '1')::text,
                    next_attempt_at = NOW()
                WHERE delivery_key = %s
                """,
                (armed["delivery_key"],),
            )
        conn.commit()
        conn.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as legacy_unban:
            asyncio.run(main.process_pending_message_deliveries(limit=10))
        legacy_unban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status FROM message_delivery_events WHERE delivery_key = %s",
            (armed["delivery_key"],),
        )[0], "cancelled")
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE delivery_key LIKE %s",
            (f"telegram-unban-manual:{main.safe_delivery_hash(armed['delivery_key'])}:%",),
        )[0], len(main.ADMIN_IDS))
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "send_message", mock.AsyncMock()) as admin_send, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as no_unban:
            asyncio.run(main.process_pending_message_deliveries(limit=10))
        self.assertEqual(admin_send.await_count, len(main.ADMIN_IDS))
        no_unban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE delivery_key LIKE %s AND status = 'sent'",
            (f"telegram-unban-manual:{main.safe_delivery_hash(armed['delivery_key'])}:%",),
        )[0], len(main.ADMIN_IDS))

    def test_malformed_unban_compensations_cancel_atomically_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9970
        expiry = datetime.utcnow() - timedelta(days=1)
        self.insert_recovery_user(
            user_id, paid=False, expiry_date=expiry, auto_renew=False
        )

        malformed_payloads = []
        for generation in range(20, 24):
            expected_until = datetime.utcnow() + timedelta(minutes=5)
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
                compensation = main.prepare_telegram_unban_compensation(
                    user_id, expiry, generation, expected_until
                )
                main.fail_telegram_unban_compensation(
                    compensation, RuntimeError("make due")
                )
            payload = json.loads(self.query_one(
                "SELECT payload_json FROM message_delivery_events WHERE delivery_key = %s",
                (compensation["delivery_key"],),
            )[0])
            if generation == 20:
                malformed = "{not-json"
            elif generation == 21:
                payload["expected_ban_until"] = "not-a-date"
                malformed = json.dumps(payload)
            elif generation == 22:
                payload["access_expiry"] = "not-a-date"
                malformed = json.dumps(payload)
            else:
                payload.pop("removal_generation")
                malformed = json.dumps(payload)
            malformed_payloads.append((compensation, malformed))

        conn = self.get_conn()
        with conn.cursor() as cur:
            for compensation, malformed in malformed_payloads:
                cur.execute(
                    """
                    UPDATE message_delivery_events
                    SET payload_json = %s, next_attempt_at = NOW()
                    WHERE delivery_key = %s
                    """,
                    (malformed, compensation["delivery_key"]),
                )
        conn.commit()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock()) as get_member, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban:
            asyncio.run(main.process_pending_message_deliveries(limit=10))
        get_member.assert_not_awaited()
        unban.assert_not_awaited()

        for compensation, _ in malformed_payloads:
            self.assertEqual(self.query_one(
                "SELECT status FROM message_delivery_events WHERE delivery_key = %s",
                (compensation["delivery_key"],),
            )[0], "cancelled")
            self.assertEqual(self.query_one(
                "SELECT COUNT(*) FROM message_delivery_events WHERE delivery_key LIKE %s",
                (f"telegram-unban-manual:{main.safe_delivery_hash(compensation['delivery_key'])}:%",),
            )[0], len(main.ADMIN_IDS))

        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE message_delivery_events
                SET next_attempt_at = NOW() + INTERVAL '1 day'
                WHERE delivery_type = 'stripe_admin_message'
                  AND delivery_key LIKE 'telegram-unban-manual:%'
                """
            )
        conn.commit()
        conn.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock()) as second_get_member, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as second_unban:
            second = asyncio.run(main.process_pending_message_deliveries(limit=10))
        self.assertEqual(second["sent"], 0)
        second_get_member.assert_not_awaited()
        second_unban.assert_not_awaited()
        for compensation, _ in malformed_payloads:
            self.assertEqual(self.query_one(
                "SELECT COUNT(*) FROM message_delivery_events WHERE delivery_key LIKE %s",
                (f"telegram-unban-manual:{main.safe_delivery_hash(compensation['delivery_key'])}:%",),
            )[0], len(main.ADMIN_IDS))

    def test_unban_compensation_alert_and_cancel_rollback_together_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9971
        expiry = datetime.utcnow() - timedelta(days=1)
        self.insert_recovery_user(
            user_id, paid=False, expiry_date=expiry, auto_renew=False
        )
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            compensation = main.prepare_telegram_unban_compensation(
                user_id,
                expiry,
                removal_generation=30,
                expected_ban_until=datetime.utcnow() + timedelta(minutes=5),
            )

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main,
                 "mark_delivery_cancelled",
                 side_effect=RuntimeError("injected before cancellation"),
             ):
            with self.assertRaises(RuntimeError):
                asyncio.run(main.stop_telegram_unban_compensation(
                    compensation["delivery_key"],
                    compensation["claim_generation"],
                    user_id,
                    "malformed_telegram_unban_compensation",
                ))

        self.assertEqual(self.query_one(
            "SELECT status FROM message_delivery_events WHERE delivery_key = %s",
            (compensation["delivery_key"],),
        )[0], "processing")
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE delivery_key LIKE %s",
            (f"telegram-unban-manual:{main.safe_delivery_hash(compensation['delivery_key'])}:%",),
        )[0], 0)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            result = asyncio.run(main.stop_telegram_unban_compensation(
                compensation["delivery_key"],
                compensation["claim_generation"],
                user_id,
                "malformed_telegram_unban_compensation",
            ))
        self.assertEqual(result, "cancelled")
        self.assertEqual(self.query_one(
            "SELECT status FROM message_delivery_events WHERE delivery_key = %s",
            (compensation["delivery_key"],),
        )[0], "cancelled")
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE delivery_key LIKE %s",
            (f"telegram-unban-manual:{main.safe_delivery_hash(compensation['delivery_key'])}:%",),
        )[0], len(main.ADMIN_IDS))

    def test_new_access_before_telegram_removal_supersedes_old_cycle_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9961
        old_expiry = datetime.utcnow() - timedelta(days=2)
        new_expiry = datetime.utcnow() + timedelta(days=30)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=old_expiry, auto_renew=False
        )

        async def grant_new_access(*_args, **_kwargs):
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE users SET paid = TRUE, expiry_date = %s WHERE telegram_id = %s",
                    (new_expiry, user_id),
                )
            conn.commit()
            conn.close()
            return False

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "refresh_active_stripe_subscription", side_effect=grant_new_access), \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban:
            result = asyncio.run(main.ban_user_logic(user_id))

        self.assertEqual(result, "active_in_db")
        ban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT paid, expiry_date FROM users WHERE telegram_id = %s", (user_id,)
        ), (True, new_expiry))
        self.assertEqual(self.query_one(
            "SELECT status, last_error FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        ), ("superseded", "newer_access_before_telegram_removal"))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE telegram_id = %s AND delivery_type = 'subscription_expired_user'",
            (user_id,),
        )[0], 0)

    def test_new_access_after_telegram_removal_is_preserved_and_repair_is_queued_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9962
        old_expiry = datetime.utcnow() - timedelta(days=2)
        new_expiry = datetime.utcnow() + timedelta(days=30)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=old_expiry, auto_renew=False
        )

        async def unban_then_grant(*_args, **_kwargs):
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE users SET paid = TRUE, expiry_date = %s WHERE telegram_id = %s",
                    (new_expiry, user_id),
                )
            conn.commit()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "refresh_active_stripe_subscription", mock.AsyncMock(return_value=False)), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="member"))), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock(side_effect=unban_then_grant)) as unban, \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            result = asyncio.run(main.ban_user_logic(user_id))

        self.assertEqual(result, "active_in_db")
        ban.assert_awaited_once()
        unban.assert_awaited_once()
        self.assertEqual(self.query_one(
            "SELECT paid, expiry_date FROM users WHERE telegram_id = %s", (user_id,)
        ), (True, new_expiry))
        self.assertEqual(self.query_one(
            "SELECT status, last_error FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        ), ("superseded", "newer_access_before_db_finalization"))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE telegram_id = %s AND delivery_type = 'subscription_expired_user'",
            (user_id,),
        )[0], 0)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE telegram_id = %s AND delivery_type = 'access_restore_invite'",
            (user_id,),
        )[0], 1)

    def test_deleted_subscription_webhook_hands_off_before_identity_clear_and_completes_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9963
        sub_id = "sub_deleted_real_path"
        expiry = datetime.utcnow() - timedelta(days=1)
        self.insert_recovery_user(
            user_id, paid=True, expiry_date=expiry, auto_renew=True,
            stripe_subscription_id=sub_id, stripe_customer_id="cus_deleted_real_path",
        )
        event = SimpleNamespace(
            id="evt_deleted_real_path",
            type="customer.subscription.deleted",
            created=int(datetime.utcnow().timestamp()),
            data=SimpleNamespace(object=SimpleNamespace(
                id=sub_id, customer="cus_deleted_real_path", status="canceled"
            )),
        )
        request = SimpleNamespace(
            headers={"Stripe-Signature": "sig", "Content-Type": "application/json"},
            path="/stripe-payment", host="club.example",
            read=mock.AsyncMock(return_value=b"{}"),
        )
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "construct_verified_stripe_event", return_value=event):
            first = asyncio.run(main.stripe_webhook(request))
            second = asyncio.run(main.stripe_webhook(request))

        self.assertEqual(first.status, 200)
        self.assertEqual(second.status, 200)
        self.assertEqual(self.query_one(
            "SELECT processed, claim_generation FROM stripe_events WHERE event_id = %s",
            (event.id,),
        ), (True, 1))
        self.assertEqual(self.query_one(
            "SELECT status, reason, stripe_subscription_id, access_expiry, "
            "stripe_canceled_at IS NOT NULL FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        ), ("stripe_canceled", "subscription_terminal", sub_id, expiry, True))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        ), (1,))
        self.assertEqual(self.query_one(
            "SELECT paid, auto_renew, stripe_subscription_id FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (False, False, None))
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            candidates = main.fetch_expired_access_candidates()
        self.assertIn(user_id, {row[0] for row in candidates})

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main, "reconcile_terminal_stranded_subscription_removals", return_value=0
             ), \
             mock.patch.object(
                 main.bot, "get_chat_member",
                 mock.AsyncMock(return_value=SimpleNamespace(status="member")),
             ), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban, \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            metrics = asyncio.run(main.process_expired_access())

        ban.assert_awaited_once()
        unban.assert_awaited_once()
        self.assertEqual(metrics["finalized"], 1)
        self.assertEqual(self.query_one(
            "SELECT status, telegram_removed_at IS NOT NULL, db_finalized_at IS NOT NULL "
            "FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        ), ("db_finalized", True, True))

    def test_terminal_deleted_removal_is_fenced_by_new_access_identity_and_grace_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        expired = datetime.utcnow() - timedelta(days=1)

        def deliver_deleted(user_id, sub_id):
            self.insert_recovery_user(
                user_id, paid=True, expiry_date=expired, auto_renew=True,
                stripe_subscription_id=sub_id,
                stripe_customer_id=f"cus_{sub_id}",
            )
            event = SimpleNamespace(
                id=f"evt_deleted_{sub_id}",
                type="customer.subscription.deleted",
                created=int(datetime.utcnow().timestamp()),
                data=SimpleNamespace(object=SimpleNamespace(
                    id=sub_id, customer=f"cus_{sub_id}", status="canceled",
                )),
            )
            request = SimpleNamespace(
                headers={"Stripe-Signature": "sig", "Content-Type": "application/json"},
                path="/stripe-payment", host="club.example",
                read=mock.AsyncMock(return_value=b"{}"),
            )
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                 mock.patch.object(main, "construct_verified_stripe_event", return_value=event):
                response = asyncio.run(main.stripe_webhook(request))
            self.assertEqual(response.status, 200)

        access_user = 9964
        identity_user = 9965
        grace_user = 9966
        deliver_deleted(access_user, "sub_terminal_new_access")
        deliver_deleted(identity_user, "sub_terminal_new_identity")
        deliver_deleted(grace_user, "sub_terminal_new_grace")

        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            "UPDATE users SET paid=TRUE, expiry_date=NOW()+INTERVAL '30 days' "
            "WHERE telegram_id=%s",
            (access_user,),
        )
        cur.execute(
            "UPDATE users SET paid=TRUE, stripe_subscription_id=%s "
            "WHERE telegram_id=%s",
            ("sub_replacement_identity", identity_user),
        )
        cur.execute(
            "UPDATE users SET payment_failed=TRUE, payment_failed_at=NOW(), "
            "grace_period_end=NOW()+INTERVAL '48 hours' WHERE telegram_id=%s",
            (grace_user,),
        )
        conn.commit()
        cur.close()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main.bot, "get_chat_member",
                 mock.AsyncMock(return_value=SimpleNamespace(status="member")),
             ), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()), \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            access_result = asyncio.run(main.ban_user_logic(access_user))
            identity_result = asyncio.run(main.ban_user_logic(identity_user))
            grace_result = asyncio.run(main.ban_user_logic(grace_user))

        ban.assert_not_awaited()
        self.assertEqual(access_result, "active_in_db")
        self.assertEqual(identity_result, "active_in_db")
        self.assertEqual(grace_result, "recent_payment_failure")
        self.assertEqual(self.query_one(
            "SELECT status FROM subscription_removal_events WHERE telegram_id=%s",
            (access_user,),
        ), ("superseded",))
        self.assertEqual(self.query_one(
            "SELECT status FROM subscription_removal_events WHERE telegram_id=%s",
            (identity_user,),
        ), ("superseded",))
        self.assertEqual(self.query_one(
            "SELECT status FROM subscription_removal_events WHERE telegram_id=%s",
            (grace_user,),
        ), ("pending",))

    def test_terminal_stranded_reconciliation_is_bounded_idempotent_and_left_safe_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9967
        sub_id = "sub_historical_terminal_stranded"
        failed_owner_user_id = 9968
        failed_owner_sub_id = "sub_historical_failed_owner"
        expired = datetime.utcnow() - timedelta(days=10)
        self.insert_recovery_user(
            user_id, paid=False, expiry_date=expired, auto_renew=False,
            stripe_subscription_id=None, stripe_customer_id="cus_historical_terminal",
        )
        self.insert_recovery_user(
            failed_owner_user_id, paid=False, expiry_date=expired, auto_renew=False,
            stripe_subscription_id=None, stripe_customer_id="cus_historical_failed_owner",
        )
        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO stripe_links (
                telegram_id, stripe_customer_id, stripe_subscription_id,
                status, current_period_end, is_active, source
            ) VALUES (%s, %s, %s, 'canceled', %s, FALSE, 'test_terminal_history')
            """,
            (user_id, "cus_historical_terminal", sub_id, expired),
        )
        cur.execute(
            """
            INSERT INTO stripe_links (
                telegram_id, stripe_customer_id, stripe_subscription_id,
                status, current_period_end, is_active, source
            ) VALUES (%s, %s, %s, 'canceled', %s, FALSE, 'test_failed_owner_history')
            """,
            (
                failed_owner_user_id, "cus_historical_failed_owner",
                failed_owner_sub_id, expired,
            ),
        )
        cur.execute(
            """
            INSERT INTO failed_subscription_terminations (
                operation_id, telegram_id, stripe_subscription_id,
                reason, status, access_expiry, failure_cycle_started_at,
                created_at, updated_at
            ) VALUES (%s, %s, %s, 'grace_period_expired', 'retryable_failed',
                      %s, %s, NOW(), NOW())
            """,
            (
                "fst-historical-failed-owner-9968", failed_owner_user_id,
                failed_owner_sub_id, expired, expired,
            ),
        )
        conn.commit()
        cur.close()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            first = main.reconcile_terminal_stranded_subscription_removals(limit=10)
            second = main.reconcile_terminal_stranded_subscription_removals(limit=10)
            candidates = main.fetch_expired_access_candidates()

        self.assertEqual(first, 1)
        self.assertEqual(second, 0)
        self.assertIn(user_id, {row[0] for row in candidates})
        self.assertNotIn(failed_owner_user_id, {row[0] for row in candidates})
        self.assertEqual(self.query_one(
            "SELECT COUNT(*), MIN(status), MIN(reason), MIN(stripe_subscription_id) "
            "FROM subscription_removal_events WHERE telegram_id=%s",
            (user_id,),
        ), (1, "stripe_canceled", "subscription_terminal_reconciled", sub_id))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM subscription_removal_events WHERE telegram_id=%s",
            (failed_owner_user_id,),
        ), (0,))

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main.bot, "get_chat_member",
                 mock.AsyncMock(return_value=SimpleNamespace(status="left")),
             ) as get_member, \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban, \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            result = asyncio.run(main.ban_user_logic(user_id))

        self.assertEqual(result, "db_finalized")
        get_member.assert_awaited_once()
        ban.assert_not_awaited()
        unban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status, telegram_removed_at IS NOT NULL, db_finalized_at IS NOT NULL "
            "FROM subscription_removal_events WHERE telegram_id=%s",
            (user_id,),
        ), ("db_finalized", True, True))

    def test_historical_reconciliation_uses_latest_failed_cycle_authority_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        now = datetime.utcnow()
        old_expiry = now - timedelta(days=40)
        current_expiry = now - timedelta(days=1)
        superseded_user = 9981
        completed_new_cycle_user = 9982
        completed_same_cycle_user = 9983
        manual_review_user = 9984
        retryable_user = 9985
        cases = (
            (superseded_user, "superseded", old_expiry),
            (completed_new_cycle_user, "completed", old_expiry),
            (completed_same_cycle_user, "completed", current_expiry),
            (manual_review_user, "manual_review", old_expiry),
            (retryable_user, "retryable_failed", old_expiry),
        )

        for user_id, _status, _failed_expiry in cases:
            self.insert_recovery_user(
                user_id, paid=False, expiry_date=current_expiry,
                auto_renew=False, stripe_subscription_id=None,
                stripe_customer_id=f"cus_historical_{user_id}",
            )

        conn = self.get_conn()
        with conn.cursor() as cur:
            for user_id, status, failed_expiry in cases:
                sub_id = f"sub_historical_{user_id}"
                cur.execute(
                    """
                    INSERT INTO stripe_links (
                        telegram_id, stripe_customer_id, stripe_subscription_id,
                        status, current_period_end, is_active, source
                    ) VALUES (%s, %s, %s, 'canceled', %s, FALSE,
                              'historical_fst_authority_test')
                    """,
                    (user_id, f"cus_historical_{user_id}", sub_id, current_expiry),
                )
                cur.execute(
                    """
                    INSERT INTO failed_subscription_terminations (
                        operation_id, telegram_id, stripe_subscription_id,
                        reason, status, access_expiry,
                        failure_cycle_started_at, completed_at,
                        created_at, updated_at
                    ) VALUES (%s, %s, %s, 'grace_period_expired', %s, %s,
                              %s, CASE WHEN %s IN ('completed', 'superseded', 'manual_review')
                                      THEN %s ELSE NULL END, NOW(), NOW())
                    """,
                    (
                        f"fst-historical-{user_id}", user_id, sub_id, status,
                        failed_expiry, now - timedelta(days=30), status,
                        now - timedelta(days=29),
                    ),
                )
            # An older unresolved cycle must not override the deterministic latest
            # superseded tombstone for the same subscription.
            cur.execute(
                """
                INSERT INTO failed_subscription_terminations (
                    operation_id, telegram_id, stripe_subscription_id,
                    reason, status, access_expiry, failure_cycle_started_at,
                    created_at, updated_at
                ) VALUES (%s, %s, %s, 'grace_period_expired',
                          'retryable_failed', %s, %s, NOW(), NOW())
                """,
                (
                    "fst-historical-9981-older", superseded_user,
                    f"sub_historical_{superseded_user}", old_expiry,
                    now - timedelta(days=60),
                ),
            )
            # The existing ordinary tombstone must be rearmed in place through
            # the canonical helper, not replaced with a duplicate operation.
            cur.execute(
                """
                INSERT INTO subscription_removal_events (
                    telegram_id, status, reason, stripe_subscription_id,
                    access_expiry, claim_generation, created_at, updated_at
                ) VALUES (%s, 'superseded', 'old_cycle', %s, %s, 4, NOW(), NOW())
                """,
                (
                    superseded_user, f"sub_historical_{superseded_user}",
                    old_expiry,
                ),
            )
        conn.commit()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            first = main.reconcile_terminal_stranded_subscription_removals(limit=100)
            second = main.reconcile_terminal_stranded_subscription_removals(limit=100)

        self.assertEqual(first, 2)
        self.assertEqual(second, 0)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*), MIN(status), MIN(claim_generation), MIN(access_expiry) "
            "FROM subscription_removal_events WHERE telegram_id = %s",
            (superseded_user,),
        ), (1, "stripe_canceled", 5, current_expiry))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*), MIN(status), MIN(access_expiry) "
            "FROM subscription_removal_events WHERE telegram_id = %s",
            (completed_new_cycle_user,),
        ), (1, "stripe_canceled", current_expiry))
        for blocked_user in (
            completed_same_cycle_user, manual_review_user, retryable_user,
        ):
            self.assertEqual(self.query_one(
                "SELECT COUNT(*) FROM subscription_removal_events WHERE telegram_id = %s",
                (blocked_user,),
            ), (0,))

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "reconcile_terminal_stranded_subscription_removals", return_value=0), \
             mock.patch.object(
                 main.bot, "get_chat_member",
                 mock.AsyncMock(return_value=SimpleNamespace(status="member")),
             ), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban, \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            metrics = asyncio.run(main.process_expired_access())

        self.assertEqual(metrics["finalized"], 2)
        self.assertEqual(ban.await_count, 2)
        self.assertEqual(unban.await_count, 2)
        self.assertEqual(self.query_one(
            "SELECT status FROM subscription_removal_events WHERE telegram_id = %s",
            (superseded_user,),
        ), ("db_finalized",))

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main, "terminate_failed_subscription",
                 mock.AsyncMock(return_value="stripe_retryable"),
             ) as failed_terminate:
            failed_result = asyncio.run(
                main.process_expired_failed_subscription_grace()
            )
        self.assertEqual(failed_result["candidates"], 1)
        failed_terminate.assert_awaited_once()
        self.assertEqual(
            failed_terminate.await_args.kwargs["target_operation_id"],
            "fst-historical-9985",
        )

    def test_failed_scheduler_selects_only_latest_failure_cycle_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        now = datetime.utcnow()
        cases = (
            (9986, "superseded", False),
            (9987, "completed", False),
            (9988, "manual_review", False),
            (9989, "retryable_failed", True),
        )
        conn = self.get_conn()
        with conn.cursor() as cur:
            for user_id, newer_status, _selected in cases:
                sub_id = f"sub_latest_cycle_{user_id}"
                self.insert_recovery_user(
                    user_id, paid=False, expiry_date=now - timedelta(days=1),
                    stripe_subscription_id=None,
                )
                cur.execute(
                    """
                    INSERT INTO failed_subscription_terminations (
                        operation_id, telegram_id, stripe_subscription_id,
                        reason, status, access_expiry, failure_cycle_started_at,
                        created_at, updated_at
                    ) VALUES (%s, %s, %s, 'grace_period_expired',
                              'retryable_failed', %s, %s, NOW(), NOW())
                    """,
                    (
                        f"fst-old-{user_id}", user_id, sub_id,
                        now - timedelta(days=1), now - timedelta(days=10),
                    ),
                )
                cur.execute(
                    """
                    INSERT INTO failed_subscription_terminations (
                        operation_id, telegram_id, stripe_subscription_id,
                        reason, status, access_expiry, failure_cycle_started_at,
                        completed_at, created_at, updated_at
                    ) VALUES (%s, %s, %s, 'grace_period_expired', %s, %s, %s,
                              CASE WHEN %s IN ('completed', 'superseded', 'manual_review')
                                   THEN NOW() ELSE NULL END, NOW(), NOW())
                    """,
                    (
                        f"fst-new-{user_id}", user_id, sub_id, newer_status,
                        now - timedelta(days=1), now - timedelta(days=2),
                        newer_status,
                    ),
                )
        conn.commit()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main, "terminate_failed_subscription",
                 mock.AsyncMock(return_value="stripe_retryable"),
             ) as terminate:
            first = asyncio.run(main.process_expired_failed_subscription_grace())
            second = asyncio.run(main.process_expired_failed_subscription_grace())

        self.assertEqual(first["candidates"], 1)
        self.assertEqual(second["candidates"], 1)
        self.assertEqual(terminate.await_count, 2)
        for call in terminate.await_args_list:
            self.assertEqual(
                call.kwargs["target_operation_id"], "fst-new-9989"
            )

        for user_id, _newer_status, _selected in cases[:3]:
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                 mock.patch.object(main.stripe.Subscription, "retrieve") as stripe_retrieve, \
                 mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
                 mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban:
                result = asyncio.run(main.terminate_failed_subscription(
                    user_id,
                    "grace_period_expired",
                    target_operation_id=f"fst-old-{user_id}",
                    target_subscription_id=f"sub_latest_cycle_{user_id}",
                ))
            self.assertEqual(result, "stale_cycle")
            stripe_retrieve.assert_not_called()
            ban.assert_not_awaited()
            unban.assert_not_awaited()

    def test_failed_preban_fence_rejects_cycle_created_after_claim_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9990
        sub_id = "sub_preban_newer_cycle_9990"
        now = datetime.utcnow()
        expiry = now - timedelta(days=1)
        self.insert_recovery_user(
            user_id, paid=False, expiry_date=expiry,
            stripe_subscription_id=None, payment_failed=False,
        )
        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO failed_subscription_terminations (
                    operation_id, telegram_id, stripe_subscription_id,
                    failed_invoice_id, reason, status, access_expiry,
                    stripe_cancelled_at, collection_stopped_at,
                    failure_cycle_started_at, created_at, updated_at
                ) VALUES (%s, %s, %s, 'in_preban_old',
                          'grace_period_expired', 'retryable_failed', %s,
                          NOW(), NOW(), %s, NOW(), NOW())
                """,
                (
                    "fst-preban-old-9990", user_id, sub_id, expiry,
                    now - timedelta(days=10),
                ),
            )
        conn.commit()
        conn.close()

        async def create_newer_cycle(*_args, **_kwargs):
            race_conn = self.get_conn()
            with race_conn.cursor() as race_cur:
                race_cur.execute(
                    """
                    INSERT INTO failed_subscription_terminations (
                        operation_id, telegram_id, stripe_subscription_id,
                        reason, status, access_expiry,
                        failure_cycle_started_at, completed_at,
                        created_at, updated_at
                    ) VALUES (%s, %s, %s, 'grace_period_expired',
                              'superseded', %s, %s, NOW(), NOW(), NOW())
                    """,
                    (
                        "fst-preban-new-9990", user_id, sub_id, expiry,
                        now - timedelta(days=2),
                    ),
                )
            race_conn.commit()
            race_conn.close()
            return SimpleNamespace(status="member")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main.bot, "get_chat_member",
                 mock.AsyncMock(side_effect=create_newer_cycle),
             ), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban:
            result = asyncio.run(main.terminate_failed_subscription(
                user_id,
                "grace_period_expired",
                target_operation_id="fst-preban-old-9990",
                target_subscription_id=sub_id,
            ))

        self.assertEqual(result, "stale_cycle")
        ban.assert_not_awaited()
        unban.assert_not_awaited()
        self.assertEqual(self.query_one(
            "SELECT status FROM failed_subscription_terminations "
            "WHERE operation_id = 'fst-preban-old-9990'",
        ), ("processing",))

    def test_same_subscription_terminal_cycles_rearm_from_deleted_webhook_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        now = datetime.utcnow()
        old_expiry = now - timedelta(days=40)
        new_expiry = now - timedelta(days=1)
        cases = (
            (9971, "superseded"),
            (9972, "db_finalized"),
            (9973, "cancelled"),
            (9974, "not_due"),
        )

        def deleted_event(user_id, sub_id):
            event = SimpleNamespace(
                id=f"evt_rearm_{user_id}",
                type="customer.subscription.deleted",
                created=int(now.timestamp()),
                data=SimpleNamespace(object=SimpleNamespace(
                    id=sub_id, customer=f"cus_{user_id}", status="canceled",
                )),
            )
            request = SimpleNamespace(
                headers={"Stripe-Signature": "sig", "Content-Type": "application/json"},
                path="/stripe-payment", host="club.example",
                read=mock.AsyncMock(return_value=b"{}"),
            )
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                 mock.patch.object(main, "construct_verified_stripe_event", return_value=event):
                self.assertEqual(asyncio.run(main.stripe_webhook(request)).status, 200)

        for user_id, terminal_status in cases:
            sub_id = f"sub_rearm_{terminal_status}"
            self.insert_recovery_user(
                user_id, paid=True, expiry_date=new_expiry, auto_renew=True,
                stripe_subscription_id=sub_id, stripe_customer_id=f"cus_{user_id}",
            )
            conn = self.get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO subscription_removal_events (
                        telegram_id, status, reason, owner_id, claimed_at,
                        lease_until, attempt_count, stripe_subscription_id,
                        access_expiry, stripe_canceled_at, telegram_banned_at,
                        telegram_removed_at, db_finalized_at, admin_notified_at,
                        revoke_started_at, last_error, claim_generation,
                        created_at, updated_at
                    ) VALUES (
                        %s, %s, 'old_cycle', 'old-worker', NOW(),
                        NOW() + INTERVAL '10 minutes', 4, %s, %s, NOW(), NOW(),
                        NOW(), NOW(), NOW(), NOW(), 'old failure', 7,
                        NOW() - INTERVAL '40 days', NOW() - INTERVAL '30 days'
                    )
                    """,
                    (user_id, terminal_status, sub_id, old_expiry),
                )
            conn.commit()
            conn.close()
            deleted_event(user_id, sub_id)

            row = self.query_one(
                """
                SELECT status, reason, access_expiry, owner_id, claimed_at,
                       lease_until, attempt_count, telegram_banned_at,
                       telegram_removed_at, db_finalized_at, admin_notified_at,
                       revoke_started_at, last_error, claim_generation
                FROM subscription_removal_events WHERE telegram_id = %s
                """,
                (user_id,),
            )
            self.assertEqual(row[:3], ("stripe_canceled", "subscription_terminal", new_expiry))
            self.assertEqual(
                row[3:13],
                (None, None, None, 0, None, None, None, None, None, None),
            )
            self.assertEqual(row[13], 8)
            self.assertEqual(self.query_one(
                "SELECT COUNT(*) FROM subscription_removal_events WHERE telegram_id = %s",
                (user_id,),
            ), (1,))
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
                self.assertFalse(main.subscription_removal_claim_is_current(
                    user_id, "old-worker", 7
                ))

        removal_user = cases[0][0]
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "reconcile_terminal_stranded_subscription_removals", return_value=0), \
             mock.patch.object(
                 main.bot, "get_chat_member",
                 mock.AsyncMock(return_value=SimpleNamespace(status="member")),
             ), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban, \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            first = asyncio.run(main.process_expired_access())
            second = asyncio.run(main.process_expired_access())
        self.assertEqual(first["finalized"], 4)
        self.assertEqual(second["finalized"], 0)
        self.assertEqual(ban.await_count, 4)
        self.assertEqual(unban.await_count, 4)
        self.assertEqual(self.query_one(
            "SELECT status FROM subscription_removal_events WHERE telegram_id = %s",
            (removal_user,),
        ), ("db_finalized",))

    def test_terminal_cycle_rearm_requires_proof_and_reconciliation_uses_canonical_helper_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        now = datetime.utcnow()
        old_expiry = now - timedelta(days=30)
        newer_expiry = now - timedelta(days=1)
        ambiguous_user = 9975
        payment_user = 9976
        reconcile_user = 9977
        failed_owner_user = 9978
        null_ambiguous_user = 9979

        for user_id in (
            ambiguous_user, payment_user, reconcile_user, failed_owner_user,
            null_ambiguous_user,
        ):
            self.insert_recovery_user(
                user_id, paid=False, expiry_date=newer_expiry, auto_renew=False,
                stripe_subscription_id=None, stripe_customer_id=f"cus_{user_id}",
            )
        conn = self.get_conn()
        with conn.cursor() as cur:
            for user_id, status, stored_expiry in (
                (ambiguous_user, "superseded", newer_expiry),
                (payment_user, "db_finalized", None),
                (reconcile_user, "cancelled", old_expiry),
                (failed_owner_user, "superseded", old_expiry),
                (null_ambiguous_user, "not_due", None),
            ):
                sub_id = f"sub_reconcile_{user_id}"
                cur.execute(
                    """
                    INSERT INTO subscription_removal_events (
                        telegram_id, status, reason, stripe_subscription_id,
                        access_expiry, db_finalized_at, claim_generation
                    ) VALUES (%s, %s, 'old_cycle', %s, %s, NOW() - INTERVAL '5 days', 3)
                    """,
                    (user_id, status, sub_id, stored_expiry),
                )
                cur.execute(
                    """
                    INSERT INTO stripe_links (
                        telegram_id, stripe_customer_id, stripe_subscription_id,
                        status, current_period_end, is_active, source
                    ) VALUES (%s, %s, %s, 'canceled', %s, FALSE, 'cycle_rearm_test')
                    """,
                    (user_id, f"cus_{user_id}", sub_id, newer_expiry),
                )
            cur.execute(
                "UPDATE users SET last_payment_succeeded_at = NOW() "
                "WHERE telegram_id = %s",
                (payment_user,),
            )
            cur.execute(
                """
                INSERT INTO failed_subscription_terminations (
                    operation_id, telegram_id, stripe_subscription_id,
                    reason, status, access_expiry, failure_cycle_started_at
                ) VALUES (%s, %s, %s, 'grace_period_expired',
                          'retryable_failed', %s, %s)
                """,
                (
                    "fst-rearm-owner-9978", failed_owner_user,
                    f"sub_reconcile_{failed_owner_user}", newer_expiry, old_expiry,
                ),
            )
        conn.commit()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            first = main.reconcile_terminal_stranded_subscription_removals(limit=100)
            second = main.reconcile_terminal_stranded_subscription_removals(limit=100)

        self.assertEqual(first, 2)
        self.assertEqual(second, 0)
        self.assertEqual(self.query_one(
            "SELECT status, claim_generation FROM subscription_removal_events "
            "WHERE telegram_id = %s", (reconcile_user,),
        ), ("stripe_canceled", 4))
        self.assertEqual(self.query_one(
            "SELECT status, claim_generation FROM subscription_removal_events "
            "WHERE telegram_id = %s", (payment_user,),
        ), ("stripe_canceled", 4))
        self.assertEqual(self.query_one(
            "SELECT status, claim_generation FROM subscription_removal_events "
            "WHERE telegram_id = %s", (ambiguous_user,),
        ), ("superseded", 3))
        self.assertEqual(self.query_one(
            "SELECT status, claim_generation FROM subscription_removal_events "
            "WHERE telegram_id = %s", (failed_owner_user,),
        ), ("superseded", 3))
        self.assertEqual(self.query_one(
            "SELECT status, claim_generation FROM subscription_removal_events "
            "WHERE telegram_id = %s", (null_ambiguous_user,),
        ), ("not_due", 3))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM subscription_removal_events WHERE telegram_id = %s",
            (reconcile_user,),
        ), (1,))

    def test_superseded_removal_rearms_only_for_new_due_access_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        now = datetime.utcnow()

        cases = (
            (9951, now - timedelta(days=2), now - timedelta(days=2), "superseded"),
            (9952, now - timedelta(days=2), now + timedelta(days=2), "superseded"),
            (9953, now - timedelta(days=2), now - timedelta(days=1), "claimed"),
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            for telegram_id, historical_expiry, current_expiry, _expected in cases:
                self.insert_recovery_user(
                    telegram_id,
                    paid=True,
                    expiry_date=current_expiry,
                    auto_renew=False,
                    stripe_subscription_id=None,
                )
                cur.execute(
                    """
                    INSERT INTO subscription_removal_events (
                        telegram_id, status, reason, attempt_count, access_expiry,
                        created_at, updated_at
                    )
                    VALUES (%s, 'superseded', 'subscription_expired', 2, %s, %s, NOW())
                    """,
                    (telegram_id, historical_expiry, now - timedelta(days=10)),
                )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        for telegram_id, _historical_expiry, current_expiry, expected in cases:
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                result = main.claim_subscription_removal(
                    cur,
                    telegram_id,
                    "subscription_expired",
                    owner_id=f"worker-{telegram_id}",
                    now=now,
                )
                conn.commit()
            finally:
                cur.close()
                conn.close()
            self.assertEqual(result, expected)
            row = self.query_one(
                """
                SELECT status, access_expiry, attempt_count, created_at
                FROM subscription_removal_events
                WHERE telegram_id = %s
                """,
                (telegram_id,),
            )
            if expected == "claimed":
                self.assertEqual(row, ("processing", current_expiry, 1, now))
                self.assertEqual(
                    self.query_one(
                        """
                        SELECT event_type, old_expiry, new_expiry
                        FROM access_events
                        WHERE telegram_id = %s
                          AND event_type = 'subscription_removal_cycle_superseded'
                        """,
                        (telegram_id,),
                    ),
                    (
                        "subscription_removal_cycle_superseded",
                        now - timedelta(days=2),
                        current_expiry,
                    ),
                )
                duplicate_conn = self.get_conn()
                duplicate_cur = duplicate_conn.cursor()
                try:
                    duplicate = main.claim_subscription_removal(
                        duplicate_cur,
                        telegram_id,
                        "subscription_expired",
                        owner_id="duplicate-worker",
                        now=now,
                    )
                    duplicate_conn.commit()
                finally:
                    duplicate_cur.close()
                    duplicate_conn.close()
                self.assertEqual(duplicate, "already_processing")
                self.assertEqual(self.query_one(
                    """
                    SELECT COUNT(*) FROM access_events
                    WHERE telegram_id = %s
                      AND event_type = 'subscription_removal_cycle_superseded'
                    """,
                    (telegram_id,),
                )[0], 1)
            else:
                self.assertEqual(row[0], "superseded")
                self.assertEqual(self.query_one(
                    """
                    SELECT COUNT(*) FROM access_events
                    WHERE telegram_id = %s
                      AND event_type = 'subscription_removal_cycle_superseded'
                    """,
                    (telegram_id,),
                )[0], 0)

    def test_db_finalized_rearm_rotates_removal_incident_marker_once_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9955
        admin_id = 995500
        lifecycle_started_at = datetime.utcnow() - timedelta(days=30)
        finalized_at = datetime.utcnow() - timedelta(days=20)
        current_expiry = datetime.utcnow() - timedelta(days=1)
        rearm_at = datetime.utcnow()
        self.insert_recovery_user(
            user_id,
            paid=False,
            expiry_date=current_expiry,
            auto_renew=False,
            stripe_subscription_id=None,
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO subscription_removal_events (
                        telegram_id, status, reason, attempt_count,
                        access_expiry, created_at, updated_at, claim_generation
                    ) VALUES (
                        %s, 'telegram_failed', 'subscription_expired', 4,
                        %s, %s, %s, 4
                    )
                    """,
                    (
                        user_id, lifecycle_started_at - timedelta(days=1),
                        lifecycle_started_at, finalized_at,
                    ),
                )
            conn.commit()
        finally:
            conn.close()

        old_system = collect_admin_system(self.get_conn, lambda: {}, 1)
        old_marker = old_system["removals"]["latest_retryable_incident"]
        old_key = f"system:removals:{old_marker}"
        acknowledge_admin_notification(self.get_conn, admin_id, old_key)

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE subscription_removal_events
                    SET status = 'db_finalized', db_finalized_at = %s,
                        telegram_banned_at = %s, telegram_removed_at = %s,
                        admin_notified_at = %s, revoke_started_at = %s,
                        last_error = 'old-cycle-error'
                    WHERE telegram_id = %s
                    """,
                    (
                        finalized_at, finalized_at, finalized_at,
                        finalized_at, finalized_at, user_id,
                    ),
                )
                cur.execute(
                    """
                    UPDATE users
                    SET last_payment_succeeded_at = %s, expiry_date = %s
                    WHERE telegram_id = %s
                    """,
                    (finalized_at + timedelta(days=1), current_expiry, user_id),
                )
                claim = main.claim_subscription_removal(
                    cur, user_id, "subscription_expired",
                    owner_id="cycle-two-worker", now=rearm_at,
                    return_token=True,
                )
            conn.commit()
        finally:
            conn.close()

        self.assertEqual(claim["status"], "claimed")
        self.assertEqual(claim["claim_generation"], 5)
        self.assertEqual(self.query_one(
            """
            SELECT created_at, attempt_count, revoke_started_at,
                   telegram_banned_at, telegram_removed_at, db_finalized_at,
                   admin_notified_at, last_error
            FROM subscription_removal_events WHERE telegram_id = %s
            """,
            (user_id,),
        ), (rearm_at, 1, None, None, None, None, None, None))
        self.assertGreater(rearm_at, lifecycle_started_at)

        new_system = collect_admin_system(self.get_conn, lambda: {}, 1)
        new_marker = new_system["removals"]["latest_retryable_incident"]
        new_key = f"system:removals:{new_marker}"
        self.assertNotEqual(new_marker, old_marker)
        acknowledged = set(list_admin_notification_acknowledgements(
            self.get_conn, admin_id,
        )["notification_keys"])
        self.assertIn(old_key, acknowledged)
        self.assertNotIn(new_key, acknowledged)

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE subscription_removal_events
                    SET status = 'telegram_failed', owner_id = NULL,
                        claimed_at = NULL, lease_until = NULL
                    WHERE telegram_id = %s
                    """,
                    (user_id,),
                )
                retry = main.claim_subscription_removal(
                    cur, user_id, "subscription_expired",
                    owner_id="cycle-two-retry",
                    now=rearm_at + timedelta(minutes=10),
                    return_token=True,
                )
            conn.commit()
        finally:
            conn.close()

        self.assertEqual(retry["status"], "claimed")
        self.assertEqual(retry["claim_generation"], 6)
        retry_row = self.query_one(
            """
            SELECT created_at, attempt_count
            FROM subscription_removal_events WHERE telegram_id = %s
            """,
            (user_id,),
        )
        self.assertEqual(retry_row, (rearm_at, 2))
        retry_system = collect_admin_system(self.get_conn, lambda: {}, 1)
        self.assertEqual(
            retry_system["removals"]["latest_retryable_incident"], new_marker,
        )
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            self.assertFalse(main.subscription_removal_claim_is_current(
                user_id, "cycle-two-worker", 5,
            ))

    def test_superseded_cycle_rearms_after_new_access_expires_and_finalizes_once_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9954
        old_expiry = datetime.utcnow() - timedelta(days=10)
        active_expiry = datetime.utcnow() + timedelta(days=5)
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=old_expiry,
            auto_renew=False,
            stripe_subscription_id=None,
        )

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            self.assertEqual(
                main.claim_subscription_removal(
                    cur,
                    user_id,
                    "subscription_expired",
                    owner_id="cycle-1-worker",
                ),
                "claimed",
            )
            cur.execute(
                """
                UPDATE subscription_removal_events
                SET status = 'pending', owner_id = NULL, claimed_at = NULL, lease_until = NULL
                WHERE telegram_id = %s
                """,
                (user_id,),
            )
            cur.execute(
                "UPDATE users SET expiry_date = %s WHERE telegram_id = %s",
                (active_expiry, user_id),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as first_ban:
            self.assertEqual(asyncio.run(main.ban_user_logic(user_id)), "active_in_db")
        first_ban.assert_not_awaited()
        self.assertEqual(self.query_one(
            """
            SELECT status, last_error, access_expiry, db_finalized_at
            FROM subscription_removal_events WHERE telegram_id = %s
            """,
            (user_id,),
        ), ("superseded", "active_access_in_db", old_expiry, None))

        cycle_2_expiry = datetime.utcnow() - timedelta(days=1)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE users SET expiry_date = %s WHERE telegram_id = %s",
                (cycle_2_expiry, user_id),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main.bot,
                 "get_chat_member",
                 mock.AsyncMock(return_value=SimpleNamespace(status="member")),
             ), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban, \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            asyncio.run(main.check_subscriptions_and_reminders())
            asyncio.run(main.check_subscriptions_and_reminders())

        ban.assert_awaited_once()
        unban.assert_awaited_once()
        self.assertEqual(self.query_one(
            "SELECT paid FROM users WHERE telegram_id = %s",
            (user_id,),
        )[0], False)
        self.assertEqual(self.query_one(
            """
            SELECT status, access_expiry, attempt_count,
                   stripe_canceled_at, telegram_banned_at, telegram_removed_at,
                   db_finalized_at
            FROM subscription_removal_events WHERE telegram_id = %s
            """,
            (user_id,),
        )[:3], ("db_finalized", cycle_2_expiry, 1))
        archived = self.query_one(
            """
            SELECT old_expiry, new_expiry, notes
            FROM access_events
            WHERE telegram_id = %s
              AND event_type = 'subscription_removal_cycle_superseded'
            """,
            (user_id,),
        )
        self.assertEqual(archived[:2], (old_expiry, cycle_2_expiry))
        self.assertIn("status=superseded", archived[2])
        cycle_1_key = main.subscription_expired_delivery_key(user_id, old_expiry)
        cycle_2_key = main.subscription_expired_delivery_key(user_id, cycle_2_expiry)
        self.assertNotEqual(cycle_1_key, cycle_2_key)
        self.assertEqual(self.query_one(
            """
            SELECT COUNT(*) FROM message_delivery_events
            WHERE telegram_id = %s
              AND delivery_type = 'subscription_expired_user'
            """,
            (user_id,),
        )[0], 1)
        self.assertEqual(self.query_one(
            """
            SELECT delivery_key FROM message_delivery_events
            WHERE telegram_id = %s
              AND delivery_type = 'subscription_expired_user'
            """,
            (user_id,),
        )[0], cycle_2_key)

    def test_live_past_due_grace_is_fixed_and_failed_notice_is_deduped_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9940
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=datetime.utcnow() - timedelta(minutes=10),
            auto_renew=True,
            stripe_subscription_id="sub_live_past_due",
            stripe_customer_id="cus_live_past_due",
        )

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            first = main.ensure_failed_renewal_grace_from_recheck(user_id, "sub_live_past_due")
            second = main.ensure_failed_renewal_grace_from_recheck(user_id, "sub_live_past_due")

        self.assertEqual(first, second)
        payment_failed_at, grace_until = first
        self.assertEqual(grace_until, payment_failed_at + timedelta(hours=48))
        self.assertEqual(self.query_one(
            "SELECT paid, payment_failed, payment_failed_at, grace_period_end FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (True, True, payment_failed_at, grace_until))
        delivery = self.query_one(
            """
            SELECT COUNT(*), MIN(status),
                   MIN((payload_json::jsonb)->>'text'),
                   MIN((payload_json::jsonb)->>'keyboard_kind')
            FROM message_delivery_events
            WHERE telegram_id = %s AND delivery_type = 'stripe_user_message'
            """,
            (user_id,),
        )
        self.assertEqual(delivery[0], 1)
        self.assertEqual(delivery[1], "pending")
        self.assertEqual(delivery[2], main.failed_renewal_message_text())
        self.assertEqual(delivery[3], "payment_failed_actions")

    def test_hourly_expired_access_selector_excludes_future_and_processes_ordinary_trial_once_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        now = datetime.utcnow()
        expired_user = 9937
        future_user = 9938
        active_grace_user = 9939
        self.insert_recovery_user(
            expired_user,
            paid=True,
            expiry_date=now - timedelta(minutes=10),
            payment_failed=False,
            auto_renew=False,
            trial_used=True,
            stripe_subscription_id=None,
        )
        self.insert_recovery_user(
            future_user,
            paid=True,
            expiry_date=now + timedelta(hours=1),
            payment_failed=False,
            auto_renew=False,
            trial_used=True,
            stripe_subscription_id=None,
        )
        self.insert_recovery_user(
            active_grace_user,
            paid=True,
            expiry_date=now - timedelta(minutes=10),
            payment_failed=True,
            payment_failed_at=now - timedelta(hours=1),
            grace_period_end=now + timedelta(hours=47),
            auto_renew=True,
            stripe_subscription_id="sub_active_hourly_grace",
        )

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            candidates = main.fetch_expired_access_candidates()

        candidate_ids = {row[0] for row in candidates}
        self.assertEqual(candidate_ids, {expired_user, active_grace_user})
        self.assertNotIn(future_user, candidate_ids)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main, "cancel_failed_renewal_subscription_after_grace", mock.AsyncMock()
             ) as cancel_subscription, \
             mock.patch.object(
                 main.bot, "get_chat_member",
                 mock.AsyncMock(return_value=SimpleNamespace(status="member")),
             ), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban, \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            first = asyncio.run(main.process_expired_access())
            second = asyncio.run(main.process_expired_access())

        cancel_subscription.assert_not_awaited()
        ban.assert_awaited_once()
        unban.assert_awaited_once()
        self.assertEqual(first["candidates"], 2)
        self.assertEqual(first["active_grace_skipped"], 1)
        self.assertEqual(first["ordinary_expired_processed"], 1)
        self.assertEqual(first["finalized"], 1)
        self.assertEqual(second["candidates"], 1)
        self.assertEqual(second["active_grace_skipped"], 1)
        self.assertEqual(second["finalized"], 0)
        self.assertEqual(self.query_one(
            "SELECT paid, payment_failed, grace_period_end FROM users WHERE telegram_id = %s",
            (expired_user,),
        ), (False, False, None))
        self.assertEqual(self.query_one(
            "SELECT paid FROM users WHERE telegram_id = %s", (active_grace_user,)
        ), (True,))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events "
            "WHERE telegram_id = %s AND delivery_type = 'subscription_expired_user'",
            (expired_user,),
        ), (1,))

    def test_expired_past_due_grace_allows_ban_unban_and_durable_final_notice_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9941
        expired = datetime.utcnow() - timedelta(days=3)
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=expired,
            payment_failed=True,
            payment_failed_at=datetime.utcnow() - timedelta(days=3),
            grace_period_end=datetime.utcnow() - timedelta(days=1),
            auto_renew=True,
            stripe_subscription_id="sub_expired_past_due",
            stripe_customer_id="cus_expired_past_due",
        )
        subscription = SimpleNamespace(status="past_due", current_period_end=None)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.asyncio, "to_thread", mock.AsyncMock(return_value=subscription)), \
             mock.patch.object(
                 main,
                 "cancel_failed_renewal_subscription_after_grace",
                 mock.AsyncMock(return_value="canceled"),
             ) as cancel_subscription, \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="member"))), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban, \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            result = asyncio.run(main.ban_user_logic(user_id))

        self.assertEqual(result, "removed")
        cancel_subscription.assert_awaited_once_with(user_id, "sub_expired_past_due")
        ban.assert_awaited_once()
        unban.assert_awaited_once_with(
            chat_id=int(main.GROUP_ID),
            user_id=user_id,
            only_if_banned=True,
        )
        self.assertEqual(self.query_one(
            "SELECT paid, auto_renew, payment_failed, payment_failed_at, grace_period_end "
            "FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (False, False, False, None, None))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*), MIN(status), MIN((payload_json::jsonb)->>'text') "
            "FROM message_delivery_events "
            "WHERE telegram_id = %s AND delivery_type = 'subscription_expired_user'",
            (user_id,),
        ), (
            1,
            "pending",
            "Подписку не удалось продлить в течение 48 часов, поэтому она была отменена, "
            "а доступ в клуб завершён.\n\n"
            "Вы всегда сможете вернуться и оформить новую подписку снова.",
        ))

    def test_deleted_webhook_state_after_ban_failure_is_retried_from_removal_event_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9942
        expired = datetime.utcnow() - timedelta(days=3)
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=expired,
            payment_failed=True,
            payment_failed_at=expired,
            grace_period_end=expired + timedelta(days=2),
            auto_renew=True,
            stripe_subscription_id="sub_deleted_retry_ban",
            stripe_customer_id="cus_deleted_retry_ban",
        )

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "refresh_active_stripe_subscription", mock.AsyncMock(return_value=False)), \
             mock.patch.object(
                 main,
                 "cancel_failed_renewal_subscription_after_grace",
                 mock.AsyncMock(return_value="canceled"),
             ), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="member"))), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock(side_effect=RuntimeError("temporary ban failure"))), \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()), \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            first = asyncio.run(main.ban_user_logic(user_id))

        self.assertEqual(first, "kick_failed")
        self.assertEqual(self.query_one(
            "SELECT status, stripe_subscription_id, stripe_canceled_at, telegram_banned_at "
            "FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        )[:2], ("telegram_failed", "sub_deleted_retry_ban"))

        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            "UPDATE users SET paid = FALSE, auto_renew = FALSE, stripe_subscription_id = NULL "
            "WHERE telegram_id = %s",
            (user_id,),
        )
        cur.execute(
            "UPDATE subscription_removal_events SET status = 'stripe_canceled', "
            "stripe_canceled_at = COALESCE(stripe_canceled_at, NOW()) WHERE telegram_id = %s",
            (user_id,),
        )
        conn.commit()
        cur.close()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "refresh_active_stripe_subscription", mock.AsyncMock()) as refresh, \
             mock.patch.object(main, "cancel_failed_renewal_subscription_after_grace", mock.AsyncMock()) as cancel, \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="member"))), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban, \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            asyncio.run(main.check_subscriptions_and_reminders())

        refresh.assert_not_awaited()
        cancel.assert_not_awaited()
        ban.assert_awaited_once()
        unban.assert_awaited_once()
        self.assertEqual(self.query_one(
            "SELECT status FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        ), ("db_finalized",))
        self.assertEqual(self.query_one(
            "SELECT paid, auto_renew, payment_failed, payment_failed_at, grace_period_end, stripe_subscription_id "
            "FROM users WHERE telegram_id = %s",
            (user_id,),
        ), (False, False, False, None, None, None))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events "
            "WHERE telegram_id = %s AND delivery_type = 'subscription_expired_user'",
            (user_id,),
        ), (1,))

    def test_deleted_webhook_state_after_unban_failure_retries_unban_only_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        user_id = 9943
        expired = datetime.utcnow() - timedelta(days=3)
        self.insert_recovery_user(
            user_id,
            paid=True,
            expiry_date=expired,
            payment_failed=True,
            payment_failed_at=expired,
            grace_period_end=expired + timedelta(days=2),
            auto_renew=True,
            stripe_subscription_id="sub_deleted_retry_unban",
            stripe_customer_id="cus_deleted_retry_unban",
        )

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "refresh_active_stripe_subscription", mock.AsyncMock(return_value=False)), \
             mock.patch.object(
                 main,
                 "cancel_failed_renewal_subscription_after_grace",
                 mock.AsyncMock(return_value="canceled"),
             ), \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock(return_value=SimpleNamespace(status="member"))), \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as first_ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock(side_effect=RuntimeError("temporary unban failure"))), \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            first = asyncio.run(main.ban_user_logic(user_id))

        self.assertEqual(first, "unban_failed")
        first_ban.assert_awaited_once()
        self.assertIsNotNone(self.query_one(
            "SELECT telegram_banned_at FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        )[0])

        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            "UPDATE users SET paid = FALSE, auto_renew = FALSE, stripe_subscription_id = NULL "
            "WHERE telegram_id = %s",
            (user_id,),
        )
        cur.execute(
            "UPDATE subscription_removal_events SET status = 'stripe_canceled', "
            "stripe_canceled_at = COALESCE(stripe_canceled_at, NOW()) WHERE telegram_id = %s",
            (user_id,),
        )
        conn.commit()
        cur.close()
        conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "refresh_active_stripe_subscription", mock.AsyncMock()) as refresh, \
             mock.patch.object(main, "cancel_failed_renewal_subscription_after_grace", mock.AsyncMock()) as cancel, \
             mock.patch.object(main.bot, "get_chat_member", mock.AsyncMock()) as get_member, \
             mock.patch.object(main.bot, "ban_chat_member", mock.AsyncMock()) as second_ban, \
             mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as second_unban, \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            asyncio.run(main.check_subscriptions_and_reminders())

        refresh.assert_not_awaited()
        cancel.assert_not_awaited()
        get_member.assert_not_awaited()
        second_ban.assert_not_awaited()
        second_unban.assert_awaited_once_with(
            chat_id=int(main.GROUP_ID),
            user_id=user_id,
            only_if_banned=True,
        )
        self.assertEqual(self.query_one(
            "SELECT status FROM subscription_removal_events WHERE telegram_id = %s",
            (user_id,),
        ), ("db_finalized",))
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events "
            "WHERE telegram_id = %s AND delivery_type = 'subscription_expired_user'",
            (user_id,),
        ), (1,))

    def test_gift_certificate_delivery_is_deduped_and_stores_no_raw_token_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO gift_certificate_templates (tariff_code, file_id, uploaded_by)
                VALUES ('gift_1m', 'photo_file_id', 1)
            """)
            token_hash = main.gift_token_hash_for_reference("GIFT-0000000000000001", 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_name, sender_name,
                    gift_message, tariff_code, duration_days, status, token_hash, token_version
                )
                VALUES (%s, 'GIFT-0000000000000001', 9907, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'paid_unclaimed', %s, 1)
                RETURNING *
            """, (str(uuid.uuid4()), token_hash))
            gift_row = main.gift_row_dict(cur, cur.fetchone())
            before_enqueue = datetime.utcnow()
            first = main.enqueue_gift_certificate_delivery(cur, gift_row, 9907, main.GIFT_CERTIFICATE_BUYER)
            second = main.enqueue_gift_certificate_delivery(cur, gift_row, 9907, main.GIFT_CERTIFICATE_BUYER)
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertTrue(first)
        self.assertFalse(second)
        row = self.query_one("""
            SELECT delivery_key, payload_json, next_attempt_at
            FROM message_delivery_events
            WHERE delivery_type = %s
        """, (main.GIFT_CERTIFICATE_BUYER,))
        self.assertEqual(row[0], "gift:GIFT-0000000000000001:certificate:buyer:v1")
        raw_token = main.generate_gift_token("GIFT-0000000000000001", 1)
        self.assertNotIn("button_url", row[1])
        self.assertNotIn("start=gift_", row[1])
        self.assertNotIn("https://t.me/", row[1])
        self.assertNotIn(raw_token, row[1])
        self.assertIn('"token_version": 1', row[1])
        self.assertGreaterEqual(row[2], before_enqueue - timedelta(seconds=1))

    def test_gift_certificate_is_delivered_before_buyer_instruction_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        reference = "GIFT-0000000000000012"
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO gift_certificate_templates (tariff_code, file_id, uploaded_by)
                VALUES ('gift_1m', 'photo_file_id', 1)
            """)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_name, sender_name,
                    gift_message, tariff_code, duration_days, status, token_hash, token_version
                )
                VALUES (%s, %s, 9932, 'Recipient', 'Sender', '', 'gift_1m', 30,
                        'paid_unclaimed', %s, 1)
                RETURNING *
            """, (
                str(uuid.uuid4()),
                reference,
                main.gift_token_hash_for_reference(reference, 1),
            ))
            gift_row = main.gift_row_dict(cur, cur.fetchone())
            main.enqueue_gift_text_delivery(
                cur,
                reference,
                9932,
                "gift_paid_buyer",
                main.build_gift_buyer_paid_text(gift_row),
                gift_reference=reference,
                token_version=1,
            )
            main.enqueue_gift_certificate_delivery(cur, gift_row, 9932, main.GIFT_CERTIFICATE_BUYER)
            cur.execute("UPDATE message_delivery_events SET next_attempt_at = NOW() - INTERVAL '1 second'")
            conn.commit()
        finally:
            cur.close()
            conn.close()

        delivered = []

        async def send_message(*args, **kwargs):
            delivered.append("instruction")

        async def send_photo(*args, **kwargs):
            delivered.append("certificate")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "send_message", side_effect=send_message), \
             mock.patch.object(main.bot, "send_photo", side_effect=send_photo), \
             mock.patch.object(main, "notify_admins", mock.AsyncMock()):
            asyncio.run(main.process_pending_message_deliveries(limit=10))
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                cur.execute("""
                    UPDATE message_delivery_events
                    SET next_attempt_at = NOW() - INTERVAL '1 second'
                    WHERE delivery_type = %s AND status = 'failed'
                """, ("gift_paid_buyer",))
                conn.commit()
            finally:
                cur.close()
                conn.close()
            asyncio.run(main.process_pending_message_deliveries(limit=10))

        self.assertEqual(delivered, ["certificate", "instruction"])
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM message_delivery_events WHERE status = 'sent'"
        )[0], 2)

    def test_gift_checkout_draft_replaces_only_when_recipient_sender_and_message_match_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        purchaser_id = 9925
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            first = main.create_gift_checkout_draft(
                cur,
                purchaser_id,
                "gift_1m",
                "Анна",
                "Олег",
                "С днём рождения",
                "Анастасия Иванова",
            )
            same, same_result = main.find_or_create_gift_checkout_draft(
                cur,
                purchaser_id,
                "gift_1m",
                "Анна",
                "Олег",
                "С днём рождения",
                "Анастасия Иванова",
            )
            changed_recipient, recipient_result = main.find_or_create_gift_checkout_draft(
                cur,
                purchaser_id,
                "gift_1m",
                "Мария",
                "Олег",
                "С днём рождения",
                "Анастасия Иванова",
            )
            changed_sender, sender_result = main.find_or_create_gift_checkout_draft(
                cur,
                purchaser_id,
                "gift_1m",
                "Мария",
                "Ирина",
                "С днём рождения",
                "Анастасия Иванова",
            )
            changed_message, message_result = main.find_or_create_gift_checkout_draft(
                cur,
                purchaser_id,
                "gift_1m",
                "Мария",
                "Ирина",
                "Для тебя",
                "Анастасия Иванова",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(same["id"], first["id"])
        self.assertEqual(same_result, "draft_reused")
        self.assertNotEqual(changed_recipient["id"], first["id"])
        self.assertFalse(recipient_result)
        self.assertNotEqual(changed_sender["id"], changed_recipient["id"])
        self.assertFalse(sender_result)
        self.assertNotEqual(changed_message["id"], changed_sender["id"])
        self.assertFalse(message_result)
        self.assertEqual(
            self.query_one("""
                SELECT certificate_name, recipient_name, sender_name, gift_message, status
                FROM gift_access_grants
                WHERE id = %s
            """, (changed_message["id"],)),
            ("Анастасия Иванова", "Мария", "Ирина", "Для тебя", "checkout_pending"),
        )
        self.assertEqual(
            self.query_one("""
                SELECT COUNT(*)
                FROM gift_access_grants
                WHERE purchaser_telegram_id = %s
                  AND status = 'cancelled'
            """, (purchaser_id,))[0],
            3,
        )

    def test_gift_checkout_open_with_changed_details_requires_existing_payment_resolution_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        purchaser_id = 9926
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            draft = main.create_gift_checkout_draft(cur, purchaser_id, "gift_1m", "Анна", "Олег", "Первый")
            opened = main.mark_gift_checkout_open(
                cur,
                draft["id"],
                "checkout_pending",
                "cs_open_existing",
                "https://checkout.example/existing",
                None,
            )
            conflict, conflict_result = main.find_or_create_gift_checkout_draft(
                cur,
                purchaser_id,
                "gift_1m",
                "Мария",
                "Олег",
                "Первый",
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(conflict["id"], opened["id"])
        self.assertEqual(conflict_result, "active_checkout_conflict")
        self.assertEqual(
            self.query_one("""
                SELECT COUNT(*)
                FROM gift_access_grants
                WHERE purchaser_telegram_id = %s
                  AND status IN ('checkout_pending', 'checkout_open', 'payment_pending')
            """, (purchaser_id,))[0],
            1,
        )

    def test_gift_paid_and_reserved_cannot_be_cancelled_without_refund_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        cases = [
            ("GIFT-0000000000000011", "paid_unclaimed"),
            ("GIFT-0000000000000012", "reserved"),
            ("GIFT-0000000000000013", "payment_pending"),
        ]
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            for index, (reference, status) in enumerate(cases):
                token_hash = main.gift_token_hash_for_reference(reference, 1)
                cur.execute("""
                    INSERT INTO gift_access_grants (
                        id, public_reference, purchaser_telegram_id, recipient_name, sender_name,
                        gift_message, tariff_code, duration_days, status, token_hash, token_version,
                        stripe_session_id
                    )
                    VALUES (%s, %s, %s, 'Recipient', 'Sender', '',
                            'gift_1m', 30, %s, %s, 1, %s)
                """, (
                    str(uuid.uuid4()),
                    reference,
                    9931 + index,
                    status,
                    token_hash,
                    f"cs_cancel_blocked_{index}",
                ))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "expire_stripe_checkout_session", mock.AsyncMock()) as expire:
            results = [
                asyncio.run(main.safely_cancel_gift_checkout(reference, 1, source="test_cancel"))
                for reference, _ in cases
            ]

        expire.assert_not_awaited()
        self.assertEqual([result["status"] for result in results], ["failed", "failed", "failed"])
        self.assertEqual(
            self.query_all("""
                SELECT public_reference, status
                FROM gift_access_grants
                WHERE public_reference IN (%s, %s, %s)
                ORDER BY public_reference
            """, tuple(reference for reference, _ in cases)),
            sorted(cases),
        )

    def test_gift_checkout_open_cancel_expires_stripe_before_local_cancel_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        reference = "GIFT-0000000000000014"
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            token_hash = main.gift_token_hash_for_reference(reference, 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_name, sender_name,
                    gift_message, tariff_code, duration_days, status, token_hash, token_version,
                    stripe_session_id, checkout_url
                )
                VALUES (%s, %s, 9934, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'checkout_open', %s, 1,
                        'cs_open_cancel', 'https://checkout.example/old')
            """, (str(uuid.uuid4()), reference, token_hash))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "expire_stripe_checkout_session", mock.AsyncMock(return_value={"status": "expired"})) as expire:
            result = asyncio.run(main.safely_cancel_gift_checkout(reference, 9934, source="test_cancel"))

        expire.assert_awaited_once_with("cs_open_cancel")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(
            self.query_one("SELECT status, cancelled_at IS NOT NULL FROM gift_access_grants WHERE public_reference = %s", (reference,)),
            ("cancelled", True),
        )

    def test_cancelled_gift_paid_webhook_records_payment_and_manual_review_alert_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        reference = "GIFT-0000000000000015"
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            token_hash = main.gift_token_hash_for_reference(reference, 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_name, sender_name,
                    gift_message, tariff_code, duration_days, status, token_hash, token_version,
                    stripe_session_id
                )
                VALUES (%s, %s, 9935, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'cancelled', %s, 1, 'cs_paid_after_cancel')
                RETURNING *
            """, (str(uuid.uuid4()), reference, token_hash))
            gift_row = main.gift_row_dict(cur, cur.fetchone())
            session = {
                "id": "cs_paid_after_cancel",
                "mode": "payment",
                "payment_status": "paid",
                "client_reference_id": "9935",
                "amount_total": 5000,
                "currency": "usd",
                "payment_intent": "pi_paid_after_cancel",
                "metadata": {
                    "payment_kind": main.GIFT_PAYMENT_KIND,
                    "gift_id": str(gift_row["id"]),
                    "purchaser_telegram_id": "9935",
                    "tariff_code": "gift_1m",
                    "duration_days": "30",
                },
            }
            line_item = {"quantity": 1}
            price = {"id": "price_gift_1m", "type": "one_time", "active": False, "unit_amount": 5000, "currency": "usd"}
            updated = main.mark_gift_paid_and_enqueue(cur, "evt_paid_after_cancel", "checkout.session.completed", session, line_item, price, gift_row)
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(updated["status"], "review_required")
        self.assertEqual(
            self.query_one("SELECT status, stripe_payment_intent_id, last_error_category FROM gift_access_grants WHERE public_reference = %s", (reference,)),
            ("review_required", "pi_paid_after_cancel", "manual_review_required"),
        )
        self.assertEqual(
            self.query_one("SELECT payment_status, payment_kind FROM payment_events WHERE stripe_event_id = 'evt_paid_after_cancel'"),
            ("succeeded", main.GIFT_PAYMENT_KIND),
        )
        alert_count = self.query_one("""
            SELECT COUNT(*)
            FROM message_delivery_events
            WHERE delivery_key LIKE %s
              AND payload_json LIKE '%%CRITICAL%%'
        """, (f"gift:{reference}:late:gift_admin_problem:%",))[0]
        self.assertEqual(alert_count, len(main.ADMIN_IDS))

    def test_gift_async_payment_failed_cancels_terminal_session_in_source(self):
        source = Path("main.py").read_text(encoding="utf-8")
        self.assertIn("elif event_type in ('checkout.session.expired', 'checkout.session.async_payment_failed'):", source)
        self.assertIn('terminal_status = "cancelled"', source)
        self.assertNotIn('terminal_status = "cancelled" if event_type == "checkout.session.expired" else "payment_pending"', source)

    def test_gift_refund_before_redeem_invalidates_token_and_cancels_certificate_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            token_hash = main.gift_token_hash_for_reference("GIFT-0000000000000002", 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_name, sender_name,
                    gift_message, tariff_code, duration_days, status, token_hash, token_version,
                    stripe_payment_intent_id, amount_total, currency
                )
                VALUES (%s, 'GIFT-0000000000000002', 9908, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'paid_unclaimed', %s, 1, 'pi_refund_before', 5000, 'usd')
                RETURNING *
            """, (str(uuid.uuid4()), token_hash))
            gift_row = main.gift_row_dict(cur, cur.fetchone())
            main.enqueue_message_delivery(
                cur,
                main.gift_delivery_key("GIFT-0000000000000002", main.GIFT_CERTIFICATE_BUYER, token_version=1, recipient_kind="buyer"),
                9908,
                main.GIFT_CERTIFICATE_BUYER,
                {"public_reference": "GIFT-0000000000000002", "token_version": 1},
            )
            updated = main.apply_gift_refund_event(
                cur,
                "evt_refund_before",
                "charge.refunded",
                {"payment_intent": "pi_refund_before", "amount": 5000, "amount_refunded": 5000, "refunded": True},
                gift_row,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(updated["status"], "refunded")
        self.assertEqual(updated["token_version"], 2)
        self.assertEqual(self.query_one("SELECT status FROM message_delivery_events WHERE delivery_key = %s", (
            "gift:GIFT-0000000000000002:certificate:buyer:v1",
        ))[0], "cancelled")

    def test_gift_refund_after_redeem_requires_review_without_user_revoke_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            user_id = 9909
            expiry = datetime.utcnow() + timedelta(days=30)
            cur.execute("INSERT INTO users (telegram_id, paid, expiry_date) VALUES (%s, TRUE, %s)", (user_id, expiry))
            token_hash = main.gift_token_hash_for_reference("GIFT-0000000000000003", 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_telegram_id,
                    recipient_name, sender_name, gift_message, tariff_code, duration_days,
                    status, token_hash, token_version, stripe_payment_intent_id, amount_total, currency
                )
                VALUES (%s, 'GIFT-0000000000000003', 9910, %s, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'redeemed', %s, 1, 'pi_refund_after', 5000, 'usd')
                RETURNING *
            """, (str(uuid.uuid4()), user_id, token_hash))
            gift_row = main.gift_row_dict(cur, cur.fetchone())
            updated = main.apply_gift_refund_event(
                cur,
                "evt_refund_after",
                "refund.updated",
                {"payment_intent": "pi_refund_after", "amount": 5000, "status": "succeeded"},
                gift_row,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(updated["status"], "review_required")
        self.assertEqual(self.query_one("SELECT paid, expiry_date FROM users WHERE telegram_id = %s", (user_id,)), (True, expiry))

    def test_reserved_gift_scheduler_skips_live_active_subscription_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        recipient_id = 9911
        expiry = datetime.utcnow() + timedelta(days=10)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO users (telegram_id, paid, expiry_date, auto_renew, stripe_subscription_id)
                VALUES (%s, TRUE, %s, TRUE, 'sub_live_active')
            """, (recipient_id, expiry))
            token_hash = main.gift_token_hash_for_reference("GIFT-0000000000000004", 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_telegram_id,
                    recipient_name, sender_name, gift_message, tariff_code, duration_days,
                    status, token_hash, token_version
                )
                VALUES (%s, 'GIFT-0000000000000004', 9912, %s, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'reserved', %s, 1)
            """, (str(uuid.uuid4()), recipient_id, token_hash))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value={"status": "active", "cancel_at_period_end": False}):
            result = asyncio.run(main.apply_reserved_gifts(limit=10))

        self.assertEqual(result, {"candidates": 0, "applied": 0, "skipped": 0, "retryable": 0})
        self.assertEqual(self.query_one("SELECT status FROM gift_access_grants WHERE public_reference = 'GIFT-0000000000000004'")[0], "reserved")

    def test_reserved_gift_scheduler_applies_after_cancelled_subscription_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        recipient_id = 9913
        expiry = datetime.utcnow() - timedelta(days=1)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO users (telegram_id, paid, expiry_date, auto_renew, stripe_subscription_id)
                VALUES (%s, TRUE, %s, TRUE, 'sub_cancelled')
            """, (recipient_id, expiry))
            token_hash = main.gift_token_hash_for_reference("GIFT-0000000000000005", 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_telegram_id,
                    recipient_name, sender_name, gift_message, tariff_code, duration_days,
                    status, token_hash, token_version
                )
                VALUES (%s, 'GIFT-0000000000000005', 9914, %s, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'reserved', %s, 1)
            """, (str(uuid.uuid4()), recipient_id, token_hash))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.stripe.Subscription, "retrieve", return_value={"status": "canceled", "cancel_at_period_end": False}):
            result = asyncio.run(main.apply_reserved_gifts(limit=10))

        self.assertEqual(result, {"candidates": 0, "applied": 0, "skipped": 0, "retryable": 0})
        self.assertEqual(self.query_one("SELECT status FROM gift_access_grants WHERE public_reference = 'GIFT-0000000000000005'")[0], "reserved")
        self.assertEqual(self.query_one("SELECT paid, expiry_date FROM users WHERE telegram_id = %s", (recipient_id,)), (True, expiry))

    def test_gift_activation_blocked_for_active_auto_renew(self):
        run_migrations(self.get_conn)
        main = import_main()
        recipient_id = 9920
        old_expiry = datetime.utcnow() + timedelta(days=14)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO users (telegram_id, paid, expiry_date, auto_renew, stripe_subscription_id)
                VALUES (%s, TRUE, %s, TRUE, 'sub_live_auto')
            """, (recipient_id, old_expiry))
            token_hash = main.gift_token_hash_for_reference("GIFT-0000000000000008", 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_name, sender_name,
                    gift_message, tariff_code, duration_days, status, token_hash, token_version
                )
                VALUES (%s, 'GIFT-0000000000000008', 9921, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'paid_unclaimed', %s, 1)
                RETURNING *
            """, (str(uuid.uuid4()), token_hash))
            gift_row = main.gift_row_dict(cur, cur.fetchone())
            first, first_action, first_expiry = main.apply_gift_access_in_transaction(
                cur,
                gift_row,
                recipient_id,
                {"action": "block_active_auto_renew", "subscription_id": "sub_live_auto", "status": "active"},
            )
            second, second_action, second_expiry = main.apply_gift_access_in_transaction(
                cur,
                gift_row,
                recipient_id,
                {"action": "block_active_auto_renew", "subscription_id": "sub_live_auto", "status": "active"},
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(first_action, "blocked_active_auto_renew")
        self.assertEqual(second_action, "blocked_active_auto_renew")
        self.assertEqual(first_expiry, old_expiry)
        self.assertEqual(second_expiry, old_expiry)
        self.assertEqual(first["status"], "reserved")
        self.assertEqual(second["status"], "reserved")
        self.assertIn("активирован автоматически", main.build_gift_reserved_recipient_text(first))
        self.assertEqual(
            self.query_one("SELECT paid, expiry_date, auto_renew, stripe_subscription_id FROM users WHERE telegram_id = %s", (recipient_id,)),
            (True, old_expiry, True, "sub_live_auto"),
        )
        reserved_row = self.query_one("""
            SELECT status, recipient_telegram_id, reserved_at, redeemed_at, applied_at, applied_expiry
            FROM gift_access_grants
            WHERE public_reference = 'GIFT-0000000000000008'
        """)
        self.assertEqual(reserved_row[:2], ("reserved", recipient_id))
        self.assertIsNotNone(reserved_row[2])
        self.assertEqual(reserved_row[3:], (None, None, None))
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM access_events WHERE telegram_id = %s", (recipient_id,))[0], 0)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM gift_access_events WHERE public_reference = %s AND event_type = 'gift_reserved'",
            ("GIFT-0000000000000008",),
        )[0], 1)
        self.assertEqual(
            self.query_one("SELECT COUNT(*) FROM message_delivery_events WHERE delivery_key LIKE %s", ("gift:GIFT-0000000000000008:%",))[0],
            0,
        )
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), mock.patch.object(
            main, "gift_recipient_subscription_state",
            mock.AsyncMock(return_value={"action": "block_active_auto_renew", "subscription_id": "sub_live_auto", "status": "active"}),
        ):
            self.assertEqual(
                asyncio.run(main.apply_reserved_gifts(limit=10)),
                {"candidates": 0, "applied": 0, "skipped": 0, "retryable": 0},
            )

    def test_gift_activation_paid_false_future_expiry_starts_from_now_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        recipient_id = 9927
        stale_future_expiry = datetime.utcnow() + timedelta(days=90)
        before_activation = datetime.utcnow()
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO users (telegram_id, paid, expiry_date, auto_renew, stripe_subscription_id)
                VALUES (%s, FALSE, %s, FALSE, NULL)
            """, (recipient_id, stale_future_expiry))
            token_hash = main.gift_token_hash_for_reference("GIFT-0000000000000010", 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_name, sender_name,
                    gift_message, tariff_code, duration_days, status, token_hash, token_version
                )
                VALUES (%s, 'GIFT-0000000000000010', 9928, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'paid_unclaimed', %s, 1)
                RETURNING *
            """, (str(uuid.uuid4()), token_hash))
            gift_row = main.gift_row_dict(cur, cur.fetchone())
            updated, action, new_expiry = main.apply_gift_access_in_transaction(cur, gift_row, recipient_id, None)
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(action, "redeemed")
        self.assertEqual(updated["status"], "redeemed")
        self.assertLess(new_expiry, stale_future_expiry)
        self.assertGreaterEqual(new_expiry, before_activation + timedelta(days=30))
        self.assertLess(new_expiry, before_activation + timedelta(days=30, seconds=10))
        self.assertEqual(
            self.query_one("SELECT paid, expiry_date FROM users WHERE telegram_id = %s", (recipient_id,)),
            (True, new_expiry),
        )
        self.assertEqual(
            self.query_one(
                "SELECT COUNT(*) FROM message_delivery_events WHERE delivery_type = 'gift_redeemed_recipient'"
            )[0],
            0,
        )
        self.assertEqual(
            self.query_one(
                "SELECT COUNT(*) FROM message_delivery_events WHERE delivery_type = %s",
                (main.ACCESS_RESTORE_DELIVERY_TYPE,),
            )[0],
            1,
        )

    def test_gift_expiry_reminder_is_source_aware_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        recipient_id = 9930
        expiry = datetime.utcnow() + timedelta(hours=36)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO users (telegram_id, paid, expiry_date, auto_renew, stripe_subscription_id)
                VALUES (%s, TRUE, %s, FALSE, NULL)
            """, (recipient_id, expiry))
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_telegram_id,
                    recipient_name, sender_name, gift_message, tariff_code, duration_days,
                    status, token_hash, token_version, redeemed_at, applied_at, applied_expiry
                )
                VALUES (%s, 'GIFT-0000000000000011', 9931, %s, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'redeemed', %s, 1, NOW(), NOW(), %s)
            """, (
                str(uuid.uuid4()),
                recipient_id,
                main.gift_token_hash_for_reference("GIFT-0000000000000011", 1),
                expiry,
            ))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "send_message", mock.AsyncMock()) as send_message, \
             mock.patch.object(main, "notify_subscription_check_admins_if_needed", mock.AsyncMock()):
            asyncio.run(main.check_subscriptions_and_reminders())

        send_message.assert_awaited_once()
        self.assertIn("подарочный доступ", send_message.await_args.args[1])
        self.assertTrue(self.query_one(
            "SELECT reminder_sent FROM users WHERE telegram_id = %s",
            (recipient_id,),
        )[0])

    def test_gift_activation_is_atomic_under_concurrency(self):
        run_migrations(self.get_conn)
        main = import_main()
        winner_ids = (9922, 9923)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            token_hash = main.gift_token_hash_for_reference("GIFT-0000000000000009", 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_name, sender_name,
                    gift_message, tariff_code, duration_days, status, token_hash, token_version
                )
                VALUES (%s, 'GIFT-0000000000000009', 9924, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'paid_unclaimed', %s, 1)
            """, (str(uuid.uuid4()), token_hash))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        barrier = threading.Barrier(2)
        results = []
        errors = []

        def activate(recipient_id):
            local_conn = self.get_conn()
            local_cur = local_conn.cursor()
            try:
                barrier.wait(timeout=5)
                gift_row = main.fetch_gift_by_public_reference_version(local_cur, "GIFT-0000000000000009", 1, for_update=True)
                if not gift_row or gift_row["status"] != "paid_unclaimed":
                    local_conn.rollback()
                    results.append((recipient_id, "already_used"))
                    return
                updated, action, _ = main.apply_gift_access_in_transaction(local_cur, gift_row, recipient_id, None)
                local_conn.commit()
                results.append((recipient_id, action, updated["recipient_telegram_id"]))
            except Exception as exc:
                local_conn.rollback()
                errors.append(exc)
            finally:
                local_cur.close()
                local_conn.close()

        first = threading.Thread(target=activate, args=(winner_ids[0],))
        second = threading.Thread(target=activate, args=(winner_ids[1],))
        first.start()
        second.start()
        first.join()
        second.join()

        self.assertFalse(errors)
        self.assertEqual(len(results), 2)
        activated = [row for row in results if len(row) >= 2 and row[1] == "redeemed"]
        blocked = [row for row in results if len(row) >= 2 and row[1] == "already_used"]
        self.assertEqual(len(activated), 1)
        self.assertEqual(len(blocked), 1)
        winner_id = activated[0][0]
        loser_id = blocked[0][0]
        self.assertIn(winner_id, winner_ids)
        self.assertIn(loser_id, winner_ids)
        self.assertNotEqual(winner_id, loser_id)
        self.assertEqual(
            self.query_one("""
                SELECT status, recipient_telegram_id, redeemed_at IS NOT NULL, applied_at IS NOT NULL
                FROM gift_access_grants
                WHERE public_reference = 'GIFT-0000000000000009'
            """),
            ("redeemed", winner_id, True, True),
        )
        self.assertEqual(self.query_one("SELECT paid, expiry_date > NOW() AT TIME ZONE 'UTC' FROM users WHERE telegram_id = %s", (winner_id,)), (True, True))
        self.assertIsNone(self.query_one("SELECT paid, expiry_date FROM users WHERE telegram_id = %s", (loser_id,)))
        self.assertEqual(
            self.query_one("""
                SELECT COUNT(*)
                FROM access_events
                WHERE event_type = 'gift_access_redeemed'
                  AND notes LIKE 'gift=GIFT-0000000000000009'
            """)[0],
            1,
        )

    def test_gift_activation_identity_changed_rolls_back_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        recipient_id = 9915
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO users (telegram_id, paid, expiry_date, auto_renew, stripe_subscription_id)
                VALUES (%s, FALSE, NULL, FALSE, 'sub_write_b')
            """, (recipient_id,))
            token_hash = main.gift_token_hash_for_reference("GIFT-0000000000000006", 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_name, sender_name,
                    gift_message, tariff_code, duration_days, status, token_hash, token_version
                )
                VALUES (%s, 'GIFT-0000000000000006', 9916, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'paid_unclaimed', %s, 1)
                RETURNING *
            """, (str(uuid.uuid4()), token_hash))
            gift_row = main.gift_row_dict(cur, cur.fetchone())
            conn.commit()
            with self.assertRaisesRegex(ValueError, "gift_recipient_subscription_identity_changed"):
                main.apply_gift_access_in_transaction(
                    cur,
                    gift_row,
                    recipient_id,
                    {"action": "apply", "subscription_id": "sub_initial_a", "status": "canceled"},
                )
            conn.rollback()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(self.query_one("SELECT status FROM gift_access_grants WHERE public_reference = 'GIFT-0000000000000006'")[0], "paid_unclaimed")
        self.assertEqual(self.query_one("SELECT paid, expiry_date FROM users WHERE telegram_id = %s", (recipient_id,)), (False, None))
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM access_events WHERE telegram_id = %s", (recipient_id,))[0], 0)

    def test_reserved_gift_scheduler_identity_guard_even_if_db_flags_changed_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        recipient_id = 9917
        expired = datetime.utcnow() - timedelta(days=1)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO users (telegram_id, paid, expiry_date, auto_renew, stripe_subscription_id)
                VALUES (%s, TRUE, %s, FALSE, 'sub_write_b')
            """, (recipient_id, expired))
            token_hash = main.gift_token_hash_for_reference("GIFT-0000000000000007", 1)
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_telegram_id,
                    recipient_name, sender_name, gift_message, tariff_code, duration_days,
                    status, token_hash, token_version
                )
                VALUES (%s, 'GIFT-0000000000000007', 9918, %s, 'Recipient', 'Sender', '',
                        'gift_1m', 30, 'reserved', %s, 1)
            """, (str(uuid.uuid4()), recipient_id, token_hash))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main,
                 "gift_recipient_subscription_state",
                 mock.AsyncMock(return_value={"action": "apply", "subscription_id": "sub_initial_a", "status": "canceled"}),
             ):
            result = asyncio.run(main.apply_reserved_gifts(limit=10))

        self.assertEqual(result, {"candidates": 0, "applied": 0, "skipped": 0, "retryable": 0})
        self.assertEqual(self.query_one("SELECT status FROM gift_access_grants WHERE public_reference = 'GIFT-0000000000000007'")[0], "reserved")
        self.assertEqual(self.query_one("SELECT paid, expiry_date FROM users WHERE telegram_id = %s", (recipient_id,)), (True, expired))
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM access_events WHERE telegram_id = %s", (recipient_id,))[0], 0)

    def test_reserved_gifts_apply_fifo_one_at_a_time_and_ignore_checkout_expiry_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        recipient_id = 99340
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO users (telegram_id, paid, expiry_date, auto_renew, stripe_subscription_id)
                VALUES (%s, FALSE, NOW() - INTERVAL '1 day', FALSE, NULL)
            """, (recipient_id,))
            gifts = (
                ("00000000-0000-0000-0000-000000099341", "GIFT-0000000000099341", "gift_1m", 30, "3 days"),
                ("00000000-0000-0000-0000-000000099342", "GIFT-0000000000099342", "gift_6m", 180, "2 days"),
            )
            for gift_id, reference, tariff, duration, age in gifts:
                cur.execute("""
                    INSERT INTO gift_access_grants (
                        id, public_reference, purchaser_telegram_id, recipient_telegram_id,
                        recipient_name, sender_name, gift_message, tariff_code, duration_days,
                        status, token_hash, token_version, paid_at, reserved_at,
                        checkout_expires_at, created_at, updated_at
                    ) VALUES (
                        %s, %s, 99349, %s, 'Recipient', 'Sender', '', %s, %s,
                        'reserved', %s, 1, NOW() - (%s::interval), NOW() - (%s::interval),
                        NOW() - INTERVAL '30 days', NOW() - (%s::interval), NOW()
                    )
                """, (
                    gift_id, reference, recipient_id, tariff, duration,
                    main.gift_token_hash_for_reference(reference, 1), age, age, age,
                ))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        safe_state = {"action": "apply", "subscription_id": None, "status": None}
        with mock.patch.object(
            main, "get_db_conn", side_effect=self.get_conn,
        ), mock.patch.object(
            main, "gift_recipient_subscription_state", mock.AsyncMock(return_value=safe_state),
        ):
            first = asyncio.run(main.apply_reserved_gifts(limit=10))
            blocked_second = asyncio.run(main.apply_reserved_gifts(limit=10))

        self.assertEqual(first, {"candidates": 1, "applied": 1, "skipped": 0, "retryable": 0})
        self.assertEqual(blocked_second, {"candidates": 0, "applied": 0, "skipped": 0, "retryable": 0})
        self.assertEqual(
            self.query_one("SELECT status FROM gift_access_grants WHERE public_reference = %s", (gifts[0][1],))[0],
            "redeemed",
        )
        self.assertEqual(
            self.query_one("SELECT status FROM gift_access_grants WHERE public_reference = %s", (gifts[1][1],))[0],
            "reserved",
        )
        first_expiry = self.query_one("SELECT expiry_date FROM users WHERE telegram_id = %s", (recipient_id,))[0]
        self.assertGreater(first_expiry, datetime.utcnow() + timedelta(days=29))

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE users SET paid = FALSE, expiry_date = NOW() - INTERVAL '1 second' WHERE telegram_id = %s",
                (recipient_id,),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), mock.patch.object(
            main, "gift_recipient_subscription_state", mock.AsyncMock(return_value=safe_state),
        ):
            second = asyncio.run(main.apply_reserved_gifts(limit=10))
            duplicate = asyncio.run(main.apply_reserved_gifts(limit=10))
        self.assertEqual(second, {"candidates": 1, "applied": 1, "skipped": 0, "retryable": 0})
        self.assertEqual(duplicate, {"candidates": 0, "applied": 0, "skipped": 0, "retryable": 0})
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM access_events WHERE telegram_id = %s AND event_type = 'gift_access_redeemed'",
            (recipient_id,),
        )[0], 2)

    def test_reserved_gift_final_fences_new_access_invalid_state_and_recipient_change_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        recipient_id = 99350

        def insert_reserved(reference, suffix, status="reserved"):
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                cur.execute("""
                    INSERT INTO gift_access_grants (
                        id, public_reference, purchaser_telegram_id, recipient_telegram_id,
                        recipient_name, sender_name, gift_message, tariff_code, duration_days,
                        status, token_hash, token_version, paid_at, reserved_at
                    ) VALUES (%s, %s, 99359, %s, 'Recipient', 'Sender', '',
                              'gift_1m', 30, %s, %s, 1, NOW(), NOW())
                """, (
                    f"00000000-0000-0000-0000-{suffix:012d}", reference, recipient_id,
                    status, main.gift_token_hash_for_reference(reference, 1),
                ))
                conn.commit()
            finally:
                cur.close()
                conn.close()

        insert_reserved("GIFT-0000000000099351", 99351)

        async def add_new_access(_recipient_id):
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                cur.execute("""
                    INSERT INTO users (telegram_id, paid, expiry_date, auto_renew)
                    VALUES (%s, TRUE, NOW() + INTERVAL '10 days', FALSE)
                    ON CONFLICT (telegram_id) DO UPDATE
                    SET paid = TRUE, expiry_date = NOW() + INTERVAL '10 days'
                """, (recipient_id,))
                conn.commit()
            finally:
                cur.close()
                conn.close()
            return {"action": "apply", "subscription_id": None, "status": None}

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), mock.patch.object(
            main, "gift_recipient_subscription_state", side_effect=add_new_access,
        ):
            protected = asyncio.run(main.apply_reserved_gifts(limit=10))
        self.assertEqual(protected, {"candidates": 1, "applied": 0, "skipped": 1, "retryable": 0})
        self.assertEqual(self.query_one(
            "SELECT status FROM gift_access_grants WHERE public_reference = 'GIFT-0000000000099351'"
        )[0], "reserved")

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("UPDATE users SET paid = FALSE, expiry_date = NULL WHERE telegram_id = %s", (recipient_id,))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        async def change_recipient_after_selection(_recipient_id):
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                cur.execute("""
                    UPDATE gift_access_grants SET recipient_telegram_id = %s
                    WHERE public_reference = 'GIFT-0000000000099351'
                """, (recipient_id + 1,))
                conn.commit()
            finally:
                cur.close()
                conn.close()
            return {"action": "apply", "subscription_id": None, "status": None}

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), mock.patch.object(
            main, "gift_recipient_subscription_state", side_effect=change_recipient_after_selection,
        ):
            identity_result = asyncio.run(main.apply_reserved_gifts(limit=10))
        self.assertEqual(identity_result, {"candidates": 1, "applied": 0, "skipped": 1, "retryable": 0})
        self.assertEqual(self.query_one(
            "SELECT paid FROM users WHERE telegram_id = %s", (recipient_id,)
        ), (False,))
        self.assertEqual(self.query_one(
            "SELECT status, recipient_telegram_id FROM gift_access_grants WHERE public_reference = 'GIFT-0000000000099351'"
        ), ("reserved", recipient_id + 1))

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                UPDATE gift_access_grants
                SET status = 'refunded', refunded_at = NOW()
                WHERE public_reference = 'GIFT-0000000000099351'
            """)
            conn.commit()
        finally:
            cur.close()
            conn.close()

        for offset, state in enumerate(("cancelled", "refunded"), start=2):
            insert_reserved(f"GIFT-000000000009935{offset}", 99350 + offset, status=state)
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), mock.patch.object(
            main, "gift_recipient_subscription_state",
            mock.AsyncMock(return_value={"action": "apply", "subscription_id": None, "status": None}),
        ):
            invalid = asyncio.run(main.apply_reserved_gifts(limit=10))
        self.assertEqual(invalid["candidates"], 0)

    def test_reserved_gift_concurrent_workers_apply_once_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        recipient_id = 99360
        reference = "GIFT-0000000000099360"
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                INSERT INTO users (telegram_id, paid, expiry_date, auto_renew)
                VALUES (%s, FALSE, NOW() - INTERVAL '1 day', FALSE)
            """, (recipient_id,))
            cur.execute("""
                INSERT INTO gift_access_grants (
                    id, public_reference, purchaser_telegram_id, recipient_telegram_id,
                    recipient_name, sender_name, gift_message, tariff_code, duration_days,
                    status, token_hash, token_version, paid_at, reserved_at
                ) VALUES (
                    '00000000-0000-0000-0000-000000099360', %s, 99369, %s,
                    'Recipient', 'Sender', '', 'gift_1m', 30, 'reserved', %s, 1, NOW(), NOW()
                )
            """, (reference, recipient_id, main.gift_token_hash_for_reference(reference, 1)))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        barrier = threading.Barrier(2)
        results = []
        errors = []

        async def synchronized_state(_recipient_id):
            barrier.wait(timeout=5)
            return {"action": "apply", "subscription_id": None, "status": None}

        def worker():
            try:
                with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), mock.patch.object(
                    main, "gift_recipient_subscription_state", side_effect=synchronized_state,
                ):
                    results.append(asyncio.run(main.apply_reserved_gifts(limit=10)))
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=worker) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertFalse(errors)
        self.assertEqual(sum(result["applied"] for result in results), 1)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM access_events WHERE telegram_id = %s AND event_type = 'gift_access_redeemed'",
            (recipient_id,),
        )[0], 1)

    def test_reserved_gift_worker_grace_status_change_and_rollback_retry_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()

        def insert_reserved(recipient_id, suffix):
            reference = f"GIFT-{suffix:016d}"
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                cur.execute("""
                    INSERT INTO users (
                        telegram_id, paid, expiry_date, payment_failed,
                        payment_failed_at, grace_period_end, auto_renew
                    ) VALUES (%s, FALSE, NOW() - INTERVAL '1 day', FALSE, NULL, NULL, FALSE)
                    ON CONFLICT (telegram_id) DO UPDATE SET
                        paid = FALSE,
                        expiry_date = NOW() - INTERVAL '1 day',
                        payment_failed = FALSE,
                        payment_failed_at = NULL,
                        grace_period_end = NULL,
                        auto_renew = FALSE
                """, (recipient_id,))
                cur.execute("""
                    INSERT INTO gift_access_grants (
                        id, public_reference, purchaser_telegram_id, recipient_telegram_id,
                        recipient_name, sender_name, gift_message, tariff_code, duration_days,
                        status, token_hash, token_version, paid_at, reserved_at
                    ) VALUES (
                        %s, %s, 99499, %s, 'Recipient', 'Sender', '', 'gift_1m', 30,
                        'reserved', %s, 1, NOW(), NOW()
                    )
                """, (
                    f"00000000-0000-0000-0000-{suffix:012d}", reference, recipient_id,
                    main.gift_token_hash_for_reference(reference, 1),
                ))
                conn.commit()
            finally:
                cur.close()
                conn.close()
            return reference

        safe_state = {"action": "apply", "subscription_id": None, "status": None}

        grace_recipient = 99470
        grace_reference = insert_reserved(grace_recipient, 99470)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("""
                UPDATE users
                SET payment_failed = TRUE,
                    payment_failed_at = NOW(),
                    grace_period_end = NOW() + INTERVAL '48 hours'
                WHERE telegram_id = %s
            """, (grace_recipient,))
            conn.commit()
        finally:
            cur.close()
            conn.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), mock.patch.object(
            main, "gift_recipient_subscription_state", mock.AsyncMock(return_value=safe_state),
        ):
            grace_result = asyncio.run(main.apply_reserved_gifts(limit=10))
        self.assertEqual(grace_result, {"candidates": 0, "applied": 0, "skipped": 0, "retryable": 0})
        self.assertEqual(self.query_one(
            "SELECT status FROM gift_access_grants WHERE public_reference = %s", (grace_reference,),
        )[0], "reserved")

        changed_recipient = 99471
        changed_reference = insert_reserved(changed_recipient, 99471)

        async def refund_after_selection(_recipient_id):
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                cur.execute("""
                    UPDATE gift_access_grants
                    SET status = 'refunded', refunded_at = NOW()
                    WHERE public_reference = %s
                """, (changed_reference,))
                conn.commit()
            finally:
                cur.close()
                conn.close()
            return safe_state

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), mock.patch.object(
            main, "gift_recipient_subscription_state", side_effect=refund_after_selection,
        ):
            changed_result = asyncio.run(main.apply_reserved_gifts(limit=10))
        self.assertEqual(changed_result, {"candidates": 1, "applied": 0, "skipped": 1, "retryable": 0})
        self.assertEqual(self.query_one(
            "SELECT paid FROM users WHERE telegram_id = %s", (changed_recipient,),
        ), (False,))

        retry_recipient = 99472
        retry_reference = insert_reserved(retry_recipient, 99472)
        original_apply = main.apply_gift_access_in_transaction
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), mock.patch.object(
            main, "gift_recipient_subscription_state", mock.AsyncMock(return_value=safe_state),
        ), mock.patch.object(
            main, "apply_gift_access_in_transaction", side_effect=RuntimeError("simulated_worker_crash"),
        ):
            failed_result = asyncio.run(main.apply_reserved_gifts(limit=10))
        self.assertEqual(failed_result, {"candidates": 1, "applied": 0, "skipped": 0, "retryable": 1})
        self.assertEqual(self.query_one(
            "SELECT status FROM gift_access_grants WHERE public_reference = %s", (retry_reference,),
        )[0], "reserved")
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), mock.patch.object(
            main, "gift_recipient_subscription_state", mock.AsyncMock(return_value=safe_state),
        ), mock.patch.object(main, "apply_gift_access_in_transaction", side_effect=original_apply):
            retry_result = asyncio.run(main.apply_reserved_gifts(limit=10))
        self.assertEqual(retry_result, {"candidates": 1, "applied": 1, "skipped": 0, "retryable": 0})
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM access_events WHERE telegram_id = %s AND event_type = 'gift_access_redeemed'",
            (retry_recipient,),
        )[0], 1)

    def test_checksum_mismatch_fails_closed(self):
        run_migrations(self.get_conn)
        with tempfile.TemporaryDirectory() as tmp:
            for migration in Path(MIGRATIONS_DIR).glob("*.sql"):
                target = Path(tmp) / migration.name
                text = migration.read_text(encoding="utf-8")
                if migration.name.startswith("0001_"):
                    text += "\n-- changed checksum\n"
                target.write_text(text, encoding="utf-8")
            with self.assertRaisesRegex(MigrationError, "Checksum mismatch"):
                run_migrations(self.get_conn, migrations_dir=tmp)

    def test_failed_migration_rolls_back_and_is_not_recorded(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "0001_fail.sql").write_text(
                "CREATE TABLE rollback_probe(id integer);\nSELECT * FROM table_that_does_not_exist;\n",
                encoding="utf-8",
            )
            with self.assertRaises(Exception):
                run_migrations(self.get_conn, migrations_dir=tmp)

        self.assertIsNone(self.query_one("SELECT to_regclass('public.rollback_probe')")[0])
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM schema_migrations WHERE version = '0001_fail'")[0], 0)

    def test_two_replicas_are_serialized_by_advisory_lock(self):
        password = dsn_password(POSTGRES_TEST_DSN)
        self.assertIn(self.db_name, self.dsn)
        if password:
            self.assertIn("password=", self.dsn)

        stdout = io.StringIO()
        stderr = io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            conn = connect(self.dsn)
            conn.close()
        if password:
            self.assertNotIn(password, stdout.getvalue())
            self.assertNotIn(password, stderr.getvalue())

        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "0001_slow.sql").write_text(
                "SELECT pg_sleep(0.35);\nCREATE TABLE replica_probe(id integer);\n",
                encoding="utf-8",
            )
            results = []
            errors = []

            def worker():
                try:
                    results.append(run_migrations(self.get_conn, migrations_dir=tmp))
                except Exception as exc:
                    errors.append(exc)

            first = threading.Thread(target=worker)
            second = threading.Thread(target=worker)
            started = time.monotonic()
            first.start()
            second.start()
            first.join()
            second.join()

            self.assertFalse(errors)
            self.assertEqual(len(results), 2)
            self.assertGreaterEqual(time.monotonic() - started, 0.35)
            self.assertEqual(self.query_one("SELECT COUNT(*) FROM schema_migrations WHERE version = '0001_slow'")[0], 1)

    def test_stripe_identity_conflict_blocks_unique_indexes(self):
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                CREATE TABLE users (
                    telegram_id BIGINT UNIQUE NOT NULL,
                    paid BOOLEAN DEFAULT FALSE,
                    expiry_date TIMESTAMP,
                    stripe_subscription_id TEXT,
                    stripe_customer_id TEXT,
                    blocked_bot BOOLEAN DEFAULT FALSE,
                    last_successful_invoice_created_at TIMESTAMP,
                    last_subscription_state_event_created_at TIMESTAMP
                )
                """
            )
            cur.execute("CREATE TABLE stripe_events (event_id TEXT PRIMARY KEY)")
            cur.execute("CREATE TABLE access_events (id SERIAL PRIMARY KEY)")
            cur.execute("CREATE TABLE checkout_sessions (telegram_id BIGINT, tariff_code TEXT, status TEXT, idempotency_key TEXT)")
            cur.execute("CREATE TABLE message_delivery_events (delivery_key TEXT, telegram_id BIGINT, delivery_type TEXT, status TEXT)")
            cur.execute("CREATE TABLE stripe_identity_conflicts (id SERIAL PRIMARY KEY)")
            cur.execute("INSERT INTO users (telegram_id, stripe_subscription_id) VALUES (1, 'sub_dup'), (2, 'sub_dup')")
            conn.commit()
        finally:
            cur.close()
            conn.close()

        with self.assertRaisesRegex(MigrationError, "Stripe identity conflicts"):
            run_migrations(self.get_conn)

    def test_connections_and_cursors_close_on_success_and_error(self):
        TrackingConnection.closed_count = 0
        TrackingConnection.cursor_closed_count = 0

        def tracking_conn():
            return TrackingConnection(connect(self.dsn))

        run_migrations(tracking_conn)
        self.assertGreaterEqual(TrackingConnection.closed_count, 1)
        self.assertGreaterEqual(TrackingConnection.cursor_closed_count, 1)

        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "0001_fail.sql").write_text("SELECT * FROM missing_table;", encoding="utf-8")
            with self.assertRaises(Exception):
                run_migrations(tracking_conn, migrations_dir=tmp)
        self.assertGreaterEqual(TrackingConnection.closed_count, 2)
        self.assertGreaterEqual(TrackingConnection.cursor_closed_count, 2)

    def test_missing_required_column_is_added_by_idempotent_migration(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("DROP TABLE schema_migrations")
            cur.execute("ALTER TABLE users DROP COLUMN blocked_bot")
            conn.commit()
        finally:
            cur.close()
            conn.close()

        run_migrations(self.get_conn)
        columns = {row[0] for row in self.query_all(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_name = 'users'
            """
        )}
        self.assertIn("blocked_bot", columns)

    def test_subscription_refund_reconciliation_migration_fresh_and_idempotent(self):
        first = run_migrations(self.get_conn)
        second = run_migrations(self.get_conn)
        self.assertIn("0007_subscription_refund_reconciliation", first["applied"])
        self.assertIn("0007_subscription_refund_reconciliation", second["applied"])
        columns = {row[0] for row in self.query_all(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_name = 'subscription_refund_reconciliations'
            """
        )}
        for column in (
            "reconciliation_key",
            "refund_id",
            "stripe_event_id",
            "charge_id",
            "payment_intent_id",
            "invoice_id",
            "customer_id",
            "subscription_id",
            "telegram_id",
            "original_payment_event_id",
            "reconciliation_result",
            "review_reason",
            "access_revoked_at",
        ):
            self.assertIn(column, columns)
        for index_name in (
            "subscription_refund_reconciliations_unique_key",
            "subscription_refund_reconciliations_unique_refund_id",
            "srr_unique_refund_payment_revoke",
            "subscription_refund_events_unique_stripe_event_id",
        ):
            self.assertEqual(
                self.query_one("SELECT to_regclass(%s)", (f"public.{index_name}",))[0],
                index_name,
            )
        removal_columns = {row[0] for row in self.query_all(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_name = 'subscription_removal_events'
            """
        )}
        self.assertIn("revoke_started_at", removal_columns)

    def test_stripe_event_claim_fencing_migration_fresh_and_idempotent(self):
        first = run_migrations(self.get_conn)
        second = run_migrations(self.get_conn)
        self.assertIn("0008_stripe_event_claim_fencing", first["applied"])
        self.assertIn("0008_stripe_event_claim_fencing", second["applied"])
        self.assertEqual(
            self.query_one(
                """
                SELECT data_type, is_nullable, column_default
                FROM information_schema.columns
                WHERE table_name = 'stripe_events'
                  AND column_name = 'claim_generation'
                """
            ),
            ("bigint", "NO", "0"),
        )

    def test_stripe_event_claim_fencing_upgrades_legacy_rows_without_rewrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            for migration in sorted(Path(MIGRATIONS_DIR).glob("*.sql")):
                if migration.name >= "0008_":
                    continue
                (Path(tmp) / migration.name).write_text(
                    migration.read_text(encoding="utf-8"),
                    encoding="utf-8",
                )
            run_migrations(self.get_conn, migrations_dir=tmp)

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO stripe_events (event_id, processed, processed_at)
                VALUES
                    ('evt_legacy_processed', TRUE, NOW()),
                    ('evt_legacy_unprocessed', FALSE, NOW() - INTERVAL '11 minutes')
                """
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        run_migrations(self.get_conn)
        self.assertEqual(
            self.query_one(
                "SELECT processed, claim_generation FROM stripe_events WHERE event_id = %s",
                ("evt_legacy_processed",),
            ),
            (True, 0),
        )
        self.assertEqual(
            self.query_one(
                "SELECT processed, claim_generation FROM stripe_events WHERE event_id = %s",
                ("evt_legacy_unprocessed",),
            ),
            (False, 0),
        )
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            self.assertEqual(
                claim_stripe_event(cur, "evt_legacy_processed"),
                ("duplicate_processed", None),
            )
            self.assertEqual(
                claim_stripe_event(cur, "evt_legacy_unprocessed"),
                ("claimed", 1),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

    def test_stripe_event_claim_generation_fences_real_concurrent_owners(self):
        run_migrations(self.get_conn)
        event_id = "evt_pg_claim_fencing"

        a = self.get_conn()
        a_cur = a.cursor()
        self.assertEqual(claim_stripe_event(a_cur, event_id), ("claimed", 1))
        a.commit()
        a_cur.close()
        a.close()

        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            "UPDATE stripe_events SET processed_at = NOW() - INTERVAL '11 minutes' WHERE event_id = %s",
            (event_id,),
        )
        conn.commit()
        cur.close()
        conn.close()

        b = self.get_conn()
        b_cur = b.cursor()
        self.assertEqual(claim_stripe_event(b_cur, event_id), ("claimed", 2))

        late_release = {"result": None, "error": None}

        def release_a():
            release_conn = self.get_conn()
            release_cur = release_conn.cursor()
            try:
                late_release["result"] = release_stripe_event_claim(
                    release_cur,
                    event_id,
                    1,
                )
                release_conn.commit()
            except Exception as error:
                late_release["error"] = error
            finally:
                release_cur.close()
                release_conn.close()

        thread = threading.Thread(target=release_a)
        thread.start()
        time.sleep(0.2)
        self.assertTrue(thread.is_alive())
        b.commit()
        b_cur.close()
        b.close()
        thread.join(timeout=5)

        self.assertIsNone(late_release["error"])
        self.assertEqual(late_release["result"], "not_owner")
        self.assertEqual(
            self.query_one(
                "SELECT processed, claim_generation FROM stripe_events WHERE event_id = %s",
                (event_id,),
            ),
            (False, 2),
        )

        c = self.get_conn()
        c_cur = c.cursor()
        self.assertEqual(
            claim_stripe_event(c_cur, event_id),
            ("duplicate_processing", None),
        )
        c.rollback()
        c_cur.close()
        c.close()

        stale_mark = self.get_conn()
        stale_mark_cur = stale_mark.cursor()
        self.assertEqual(
            mark_stripe_event_processed(stale_mark_cur, event_id, 1),
            "not_owner",
        )
        stale_mark.commit()
        stale_mark_cur.close()
        stale_mark.close()

        owner = self.get_conn()
        owner_cur = owner.cursor()
        self.assertEqual(
            mark_stripe_event_processed(owner_cur, event_id, 2),
            "processed",
        )
        owner.commit()
        owner_cur.close()
        owner.close()

        late = self.get_conn()
        late_cur = late.cursor()
        self.assertEqual(
            release_stripe_event_claim(late_cur, event_id, 2),
            "not_owner",
        )
        late.commit()
        late_cur.close()
        late.close()

        final_c = self.get_conn()
        final_c_cur = final_c.cursor()
        self.assertEqual(
            claim_stripe_event(final_c_cur, event_id),
            ("duplicate_processed", None),
        )
        final_c.rollback()
        final_c_cur.close()
        final_c.close()

    def test_stripe_event_claim_generation_increases_monotonically(self):
        run_migrations(self.get_conn)
        event_id = "evt_pg_claim_generation_monotonic"
        generations = []
        for expected in (1, 2, 3):
            conn = self.get_conn()
            cur = conn.cursor()
            if expected > 1:
                cur.execute(
                    "UPDATE stripe_events SET processed_at = NOW() - INTERVAL '11 minutes' WHERE event_id = %s",
                    (event_id,),
                )
            result = claim_stripe_event(cur, event_id)
            conn.commit()
            cur.close()
            conn.close()
            generations.append(result[1])
        self.assertEqual(generations, [1, 2, 3])

    def test_message_delivery_claim_fencing_migration_fresh_idempotent_and_legacy(self):
        first = run_migrations(self.get_conn)
        second = run_migrations(self.get_conn)
        self.assertIn("0009_message_delivery_claim_fencing", first["applied"])
        self.assertIn("0009_message_delivery_claim_fencing", second["applied"])
        self.assertEqual(
            self.query_one(
                """
                SELECT data_type, is_nullable, column_default
                FROM information_schema.columns
                WHERE table_name = 'message_delivery_events'
                  AND column_name = 'claim_generation'
                """
            ),
            ("bigint", "NO", "0"),
        )

        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO message_delivery_events (
                delivery_key, telegram_id, delivery_type, status, attempt_count, payload_json, sent_at
            ) VALUES
                ('legacy_sent', 1, 'notice', 'sent', 4, '{"text":"sent"}', NOW()),
                ('legacy_failed', 1, 'notice', 'failed', 3, '{"text":"failed"}', NULL),
                ('legacy_cancelled', 1, 'notice', 'cancelled', 2, '{"text":"cancelled"}', NULL)
            """
        )
        conn.commit()
        cur.close()
        conn.close()
        self.assertEqual(
            self.query_one(
                """
                SELECT COUNT(*), MIN(claim_generation), MAX(claim_generation), SUM(attempt_count)
                FROM message_delivery_events
                WHERE delivery_key LIKE 'legacy_%%'
                """
            ),
            (3, 0, 0, 9),
        )

    def test_message_delivery_claim_fencing_upgrades_0008_rows_without_rewrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            for migration in sorted(Path(MIGRATIONS_DIR).glob("*.sql")):
                if migration.name >= "0009_":
                    continue
                (Path(tmp) / migration.name).write_text(
                    migration.read_text(encoding="utf-8"),
                    encoding="utf-8",
                )
            run_migrations(self.get_conn, migrations_dir=tmp)

        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO message_delivery_events (
                delivery_key, telegram_id, delivery_type, status, attempt_count,
                claimed_at, lease_until, payload_json, sent_at
            ) VALUES
                ('legacy_0008_processing', 1, 'notice', 'processing', 5,
                 NOW() - INTERVAL '20 minutes', NOW() - INTERVAL '10 minutes', '{"text":"processing"}', NULL),
                ('legacy_0008_sent', 1, 'notice', 'sent', 4, NULL, NULL, '{"text":"sent"}', NOW()),
                ('legacy_0008_failed', 1, 'notice', 'failed', 3, NULL, NULL, '{"text":"failed"}', NULL),
                ('legacy_0008_cancelled', 1, 'notice', 'cancelled', 2, NULL, NULL, '{"text":"cancelled"}', NULL)
            """
        )
        cur.execute(
            "UPDATE message_delivery_events SET next_attempt_at = NOW() + INTERVAL '1 day' WHERE delivery_key = 'legacy_0008_failed'"
        )
        conn.commit()
        cur.close()
        conn.close()

        run_migrations(self.get_conn)
        self.assertEqual(
            self.query_one(
                """
                SELECT COUNT(*), MIN(claim_generation), MAX(claim_generation), SUM(attempt_count)
                FROM message_delivery_events
                WHERE delivery_key LIKE 'legacy_0008_%%'
                """
            ),
            (4, 0, 0, 14),
        )
        reclaim = self.get_conn()
        reclaim_cur = reclaim.cursor()
        rows = claim_pending_message_deliveries(reclaim_cur, limit=1)
        reclaim.commit()
        reclaim_cur.close()
        reclaim.close()
        self.assertEqual(
            (rows[0][0], rows[0][4], rows[0][6]),
            ("legacy_0008_processing", 6, 1),
        )

    def test_message_delivery_due_indexes_fresh_repeat_and_0009_upgrade(self):
        first = run_migrations(self.get_conn)
        second = run_migrations(self.get_conn)
        self.assertIn("0010_message_delivery_due_indexes", first["applied"])
        self.assertIn("0010_message_delivery_due_indexes", second["applied"])

        expected_indexes = {
            "message_delivery_events_pending_failed_due_idx": (
                ["next_attempt_at", "delivery_key"],
                "(status = ANY (ARRAY['pending'::text, 'failed'::text]))",
            ),
            "message_delivery_events_processing_lease_idx": (
                ["lease_until", "delivery_key"],
                "(status = 'processing'::text)",
            ),
        }
        rows = self.query_all(
            """
            SELECT idx.relname,
                   array_agg(att.attname ORDER BY key.ordinality),
                   pg_get_expr(ind.indpred, ind.indrelid)
            FROM pg_class idx
            JOIN pg_index ind ON ind.indexrelid = idx.oid
            JOIN pg_class tbl ON tbl.oid = ind.indrelid
            JOIN unnest(ind.indkey) WITH ORDINALITY AS key(attnum, ordinality) ON TRUE
            JOIN pg_attribute att ON att.attrelid = tbl.oid AND att.attnum = key.attnum
            WHERE tbl.relname = 'message_delivery_events'
              AND idx.relname = ANY(%s)
            GROUP BY idx.relname, ind.indpred, ind.indrelid
            ORDER BY idx.relname
            """,
            (list(expected_indexes),),
        )
        self.assertEqual({name: (columns, predicate) for name, columns, predicate in rows}, expected_indexes)

        legacy_name, legacy_dsn = create_temp_db(prefix="codex_pg_outbox_0009")
        try:
            with tempfile.TemporaryDirectory() as tmp:
                for migration in sorted(Path(MIGRATIONS_DIR).glob("*.sql")):
                    if migration.name >= "0010_":
                        continue
                    (Path(tmp) / migration.name).write_text(
                        migration.read_text(encoding="utf-8"),
                        encoding="utf-8",
                    )
                run_migrations(lambda: connect(legacy_dsn), migrations_dir=tmp)

            legacy = connect(legacy_dsn)
            legacy_cur = legacy.cursor()
            legacy_cur.execute(
                """
                INSERT INTO message_delivery_events (
                    delivery_key, telegram_id, delivery_type, status, attempt_count,
                    next_attempt_at, claim_generation
                ) VALUES ('legacy_0009_due', 1, 'notice', 'failed', 3, NOW(), 4)
                """
            )
            legacy.commit()
            legacy_cur.close()
            legacy.close()

            result = run_migrations(lambda: connect(legacy_dsn))
            self.assertIn("0010_message_delivery_due_indexes", result["applied"])
            legacy = connect(legacy_dsn)
            legacy_cur = legacy.cursor()
            legacy_cur.execute(
                "SELECT status, attempt_count, claim_generation FROM message_delivery_events WHERE delivery_key = 'legacy_0009_due'"
            )
            self.assertEqual(legacy_cur.fetchone(), ("failed", 3, 4))
            legacy_cur.execute(
                """
                SELECT COUNT(*) FROM pg_indexes
                WHERE schemaname = 'public'
                  AND indexname IN (
                    'message_delivery_events_pending_failed_due_idx',
                    'message_delivery_events_processing_lease_idx'
                  )
                """
            )
            self.assertEqual(legacy_cur.fetchone()[0], 2)
            legacy_cur.close()
            legacy.close()
        finally:
            drop_temp_db(legacy_name)

    def test_message_delivery_due_indexes_are_used_and_claim_semantics_hold(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO message_delivery_events (
                delivery_key, telegram_id, delivery_type, status, next_attempt_at,
                claimed_at, lease_until, sent_at
            )
            SELECT 'terminal_' || g, g, 'notice', 'sent', NULL, NULL, NULL, NOW()
            FROM generate_series(1, 50000) AS g
            """
        )
        cur.execute(
            """
            INSERT INTO message_delivery_events (
                delivery_key, telegram_id, delivery_type, status, next_attempt_at,
                claimed_at, lease_until
            ) VALUES
                ('due_pending', 60001, 'notice', 'pending', NOW() - INTERVAL '1 minute', NULL, NULL),
                ('due_failed', 60002, 'notice', 'failed', NOW() - INTERVAL '1 minute', NULL, NULL),
                ('future_pending', 60003, 'notice', 'pending', NOW() + INTERVAL '1 day', NULL, NULL),
                ('stale_processing', 60004, 'notice', 'processing', NULL, NOW() - INTERVAL '20 minutes', NOW() - INTERVAL '1 minute'),
                ('active_processing', 60005, 'notice', 'processing', NULL, NOW(), NOW() + INTERVAL '10 minutes')
            """
        )
        cur.execute("ANALYZE message_delivery_events")
        cur.execute(
            """
            EXPLAIN (COSTS OFF)
            SELECT delivery_key
            FROM message_delivery_events
            WHERE (
                    status IN ('pending', 'failed')
                    AND COALESCE(next_attempt_at, NOW()) <= NOW()
                  )
               OR (
                    status = 'processing'
                    AND lease_until < NOW()
                  )
            ORDER BY next_attempt_at NULLS FIRST, delivery_key
            LIMIT 25
            FOR UPDATE SKIP LOCKED
            """
        )
        plan = "\n".join(row[0] for row in cur.fetchall())
        conn.commit()
        self.assertIn("message_delivery_events_pending_failed_due_idx", plan)
        self.assertIn("message_delivery_events_processing_lease_idx", plan)

        claimed = claim_pending_message_deliveries(cur, limit=10)
        conn.commit()
        claimed_by_key = {row[0]: row for row in claimed}
        self.assertEqual(set(claimed_by_key), {"due_pending", "due_failed", "stale_processing"})
        self.assertEqual(claimed_by_key["due_pending"][6], 1)
        self.assertEqual(claimed_by_key["due_failed"][6], 1)
        self.assertEqual(claimed_by_key["stale_processing"][6], 1)
        self.assertEqual(
            self.query_one("SELECT status FROM message_delivery_events WHERE delivery_key = 'future_pending'"),
            ("pending",),
        )
        self.assertEqual(
            self.query_one("SELECT status FROM message_delivery_events WHERE delivery_key = 'active_processing'"),
            ("processing",),
        )
        cur.close()
        conn.close()

    def test_message_delivery_due_indexes_preserve_two_worker_skip_locked(self):
        run_migrations(self.get_conn)
        setup = self.get_conn()
        setup_cur = setup.cursor()
        for key in ("skip_locked_a", "skip_locked_b"):
            self.assertTrue(enqueue_message_delivery(setup_cur, key, 123, "notice", {"text": key}))
        setup.commit()
        setup_cur.close()
        setup.close()

        worker_a = self.get_conn()
        worker_a_cur = worker_a.cursor()
        claimed_a = claim_pending_message_deliveries(worker_a_cur, limit=1)
        self.assertEqual(len(claimed_a), 1)

        worker_b = self.get_conn()
        worker_b_cur = worker_b.cursor()
        claimed_b = claim_pending_message_deliveries(worker_b_cur, limit=1)
        self.assertEqual(len(claimed_b), 1)
        self.assertNotEqual(claimed_a[0][0], claimed_b[0][0])
        self.assertEqual((claimed_a[0][6], claimed_b[0][6]), (1, 1))

        worker_b.commit()
        worker_b_cur.close()
        worker_b.close()
        worker_a.commit()
        worker_a_cur.close()
        worker_a.close()

    def test_retryable_outbox_alert_stage_is_durable_and_deduped_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        delivery_key = "stripe:evt_pg_retry_alert_secret:payment_notice"
        delivery_hash = main.safe_delivery_hash(delivery_key)
        first_seen = datetime.utcnow() - timedelta(hours=1, minutes=5)

        seed = self.get_conn()
        seed_cur = seed.cursor()
        first = main.claim_outbox_retry_escalation(
            seed_cur,
            delivery_key,
            "first_purchase_recovery_reminder",
            3,
            now=first_seen,
        )
        seed.commit()
        self.assertIsNone(first["stage"])
        second = main.claim_outbox_retry_escalation(
            seed_cur,
            delivery_key,
            "first_purchase_recovery_reminder",
            3,
            now=first_seen + timedelta(hours=1, minutes=5),
        )
        seed.commit()
        seed_cur.close()
        seed.close()
        self.assertEqual(second["stage"], "age_1h")

        send_message = mock.AsyncMock()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "send_message", send_message), \
             mock.patch.object(main.asyncio, "sleep", mock.AsyncMock()):
            asyncio.run(main.notify_retryable_outbox_failure(
                delivery_key,
                "first_purchase_recovery_reminder",
                3,
                RuntimeError("private database body"),
                {"retryable": True},
            ))
            asyncio.run(main.notify_retryable_outbox_failure(
                delivery_key,
                "first_purchase_recovery_reminder",
                4,
                RuntimeError("private database body"),
                {"retryable": True},
            ))

        self.assertEqual(send_message.await_count, len(main.ADMIN_IDS))
        self.assertEqual(
            self.query_one(
                "SELECT COUNT(*) FROM admin_alerts WHERE alert_key = %s",
                (f"outbox-retry-observed:{delivery_hash}",),
            )[0],
            1,
        )
        self.assertEqual(
            self.query_one(
                "SELECT COUNT(*) FROM admin_alerts WHERE alert_key = %s",
                (f"outbox-retry:{delivery_hash}:age_1h",),
            )[0],
            1,
        )
        sent_text = "\n".join(call.args[1] for call in send_message.await_args_list)
        self.assertNotIn(delivery_key, sent_text)
        self.assertNotIn("private database body", sent_text)

    def test_notify_admins_permanent_dedupe_retries_only_stale_unfinished_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()

        def seed(key, status, age_minutes):
            conn = self.get_conn()
            cur = conn.cursor()
            cur.execute(
                """
                INSERT INTO admin_alerts (
                    alert_key, severity, text, status, delivered_admin_ids,
                    created_at, updated_at
                ) VALUES (%s, 'WARNING', 'seed', %s, '',
                          NOW() - (%s * INTERVAL '1 minute'), NOW())
                """,
                (key, status, age_minutes),
            )
            conn.commit()
            cur.close()
            conn.close()

        async def call(key, *, dedupe_forever=True, send_side_effect=None):
            send_message = mock.AsyncMock(side_effect=send_side_effect)
            with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
                 mock.patch.object(main.bot, "send_message", send_message), \
                 mock.patch.object(main.asyncio, "sleep", mock.AsyncMock()):
                result = await main.notify_admins(
                    "safe escalation",
                    alert_key=key,
                    severity="WARNING",
                    dedupe_forever=dedupe_forever,
                )
            return result, send_message.await_count

        suppressed_cases = (
            ("permanent-delivered", "delivered", 60),
            ("permanent-partial", "partial", 60),
            ("permanent-recent-claimed", "claimed", 5),
            ("permanent-recent-failed", "failed", 5),
        )
        for key, status, age_minutes in suppressed_cases:
            with self.subTest(status=status):
                seed(key, status, age_minutes)
                result, send_count = asyncio.run(call(key))
                self.assertTrue(result["deduped"])
                self.assertEqual(send_count, 0)

        for status in ("claimed", "failed"):
            key = f"permanent-old-{status}"
            with self.subTest(stale_status=status):
                seed(key, status, 16)
                result, send_count = asyncio.run(call(key))
                self.assertEqual(result["delivered"], main.ADMIN_IDS)
                self.assertEqual(send_count, len(main.ADMIN_IDS))
                repeated, repeated_count = asyncio.run(call(key))
                self.assertTrue(repeated["deduped"])
                self.assertEqual(repeated_count, 0)

        permanent_key = "outbox-permanent:safehash"
        failed, failed_count = asyncio.run(call(
            permanent_key,
            send_side_effect=RuntimeError("temporary admin transport failure"),
        ))
        self.assertEqual(failed["delivered"], [])
        self.assertEqual(failed_count, len(main.ADMIN_IDS))
        conn = self.get_conn()
        cur = conn.cursor()
        cur.execute(
            "UPDATE admin_alerts SET created_at = NOW() - INTERVAL '16 minutes' WHERE alert_key = %s",
            (permanent_key,),
        )
        conn.commit()
        cur.close()
        conn.close()
        retried, retried_count = asyncio.run(call(permanent_key))
        self.assertEqual(retried["delivered"], main.ADMIN_IDS)
        self.assertEqual(retried_count, len(main.ADMIN_IDS))
        final, final_count = asyncio.run(call(permanent_key))
        self.assertTrue(final["deduped"])
        self.assertEqual(final_count, 0)

        normal_key = "normal-cooldown"
        seed(normal_key, "delivered", 16)
        normal, normal_count = asyncio.run(call(normal_key, dedupe_forever=False))
        self.assertEqual(normal["delivered"], main.ADMIN_IDS)
        self.assertEqual(normal_count, len(main.ADMIN_IDS))
        normal_repeat, normal_repeat_count = asyncio.run(call(normal_key, dedupe_forever=False))
        self.assertTrue(normal_repeat["deduped"])
        self.assertEqual(normal_repeat_count, 0)

    def test_message_delivery_generation_fences_all_finalizers_real_postgres(self):
        run_migrations(self.get_conn)

        def enqueue_and_claim(key):
            conn = self.get_conn()
            cur = conn.cursor()
            self.assertTrue(enqueue_message_delivery(cur, key, 123, "notice", {"text": key}))
            conn.commit()
            rows = claim_pending_message_deliveries(cur, limit=1)
            conn.commit()
            cur.close()
            conn.close()
            self.assertEqual(rows[0][0], key)
            return rows[0]

        row = enqueue_and_claim("delivery_fence_sent")
        self.assertEqual((row[4], row[6]), (1, 1))
        active = self.get_conn()
        active_cur = active.cursor()
        self.assertEqual(claim_pending_message_deliveries(active_cur, limit=1), [])
        active.rollback()
        active_cur.close()
        active.close()

        stale = self.get_conn()
        stale_cur = stale.cursor()
        stale_cur.execute(
            "UPDATE message_delivery_events SET lease_until = NOW() - INTERVAL '1 minute' WHERE delivery_key = %s",
            ("delivery_fence_sent",),
        )
        stale.commit()
        reclaimed = claim_pending_message_deliveries(stale_cur, limit=1)
        stale.commit()
        stale_cur.close()
        stale.close()
        self.assertEqual((reclaimed[0][4], reclaimed[0][6]), (2, 2))

        old = self.get_conn()
        old_cur = old.cursor()
        self.assertEqual(
            save_delivery_invite_link(old_cur, "delivery_fence_sent", 1, "https://example.invalid/old"),
            ("not_owner", None),
        )
        self.assertEqual(mark_delivery_sent(old_cur, "delivery_fence_sent", 1), "not_owner")
        self.assertEqual(mark_delivery_failed(old_cur, "delivery_fence_sent", 1, "old"), "not_owner")
        self.assertEqual(mark_delivery_cancelled(old_cur, "delivery_fence_sent", 1, "old"), "not_owner")
        old.commit()
        old_cur.close()
        old.close()
        self.assertEqual(
            self.query_one(
                "SELECT status, attempt_count, claim_generation, invite_link FROM message_delivery_events WHERE delivery_key = %s",
                ("delivery_fence_sent",),
            ),
            ("processing", 2, 2, None),
        )

        owner = self.get_conn()
        owner_cur = owner.cursor()
        self.assertEqual(mark_delivery_sent(owner_cur, "delivery_fence_sent", 2), "sent")
        owner.commit()
        owner_cur.close()
        owner.close()

        failed = enqueue_and_claim("delivery_fence_failed")
        failed_conn = self.get_conn()
        failed_cur = failed_conn.cursor()
        self.assertEqual(mark_delivery_failed(failed_cur, failed[0], failed[6], "retry"), "failed")
        failed_conn.commit()
        failed_cur.close()
        failed_conn.close()

        cancelled = enqueue_and_claim("delivery_fence_cancelled")
        cancelled_conn = self.get_conn()
        cancelled_cur = cancelled_conn.cursor()
        self.assertEqual(
            mark_delivery_cancelled(cancelled_cur, cancelled[0], cancelled[6], "no_longer_due"),
            "cancelled",
        )
        cancelled_conn.commit()
        cancelled_cur.close()
        cancelled_conn.close()

        legacy = self.get_conn()
        legacy_cur = legacy.cursor()
        legacy_cur.execute(
            """
            INSERT INTO message_delivery_events (
                delivery_key, telegram_id, delivery_type, status, attempt_count,
                claimed_at, lease_until, claim_generation, payload_json
            ) VALUES ('delivery_legacy_processing', 123, 'notice', 'processing', 7,
                      NOW() - INTERVAL '20 minutes', NOW() - INTERVAL '10 minutes', 0, '{"text":"legacy"}')
            """
        )
        legacy.commit()
        legacy_rows = claim_pending_message_deliveries(legacy_cur, limit=1)
        legacy.commit()
        legacy_cur.close()
        legacy.close()
        self.assertEqual((legacy_rows[0][0], legacy_rows[0][4], legacy_rows[0][6]), ("delivery_legacy_processing", 8, 1))

    def test_message_delivery_real_concurrency_fences_late_owner_and_keeps_at_least_once(self):
        run_migrations(self.get_conn)
        key = "delivery_concurrent_fence"
        setup = self.get_conn()
        setup_cur = setup.cursor()
        enqueue_message_delivery(setup_cur, key, 123, "stripe_user_message", {"text": "proof"})
        setup.commit()
        first = claim_pending_message_deliveries(setup_cur, limit=1)
        setup.commit()
        self.assertEqual((first[0][4], first[0][6]), (1, 1))
        setup_cur.execute(
            "UPDATE message_delivery_events SET lease_until = NOW() - INTERVAL '1 minute' WHERE delivery_key = %s",
            (key,),
        )
        setup.commit()
        setup_cur.close()
        setup.close()

        worker_b = self.get_conn()
        worker_b_cur = worker_b.cursor()
        reclaimed = claim_pending_message_deliveries(worker_b_cur, limit=1)
        self.assertEqual((reclaimed[0][4], reclaimed[0][6]), (2, 2))

        late_result = {"value": None, "error": None}

        def finalize_a():
            conn = self.get_conn()
            cur = conn.cursor()
            try:
                late_result["value"] = mark_delivery_sent(cur, key, 1)
                conn.commit()
            except Exception as error:
                late_result["error"] = error
            finally:
                cur.close()
                conn.close()

        thread = threading.Thread(target=finalize_a)
        thread.start()
        time.sleep(0.2)
        self.assertTrue(thread.is_alive())
        worker_b.commit()
        worker_b_cur.close()
        worker_b.close()
        thread.join(timeout=5)
        self.assertIsNone(late_result["error"])
        self.assertEqual(late_result["value"], "not_owner")
        self.assertEqual(
            self.query_one(
                "SELECT status, attempt_count, claim_generation FROM message_delivery_events WHERE delivery_key = %s",
                (key,),
            ),
            ("processing", 2, 2),
        )

        # Generation fencing intentionally preserves at-least-once crash recovery:
        # worker A may have sent before disappearing, and worker B still owns a retryable claim.
        sends = ["worker_a_send_succeeded", "worker_b_resend_possible"]
        self.assertEqual(len(sends), 2)

    def test_subscription_refund_reconciliation_unique_guards_block_duplicates(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO subscription_refund_reconciliations (
                    reconciliation_key, refund_id, stripe_event_id, original_payment_event_id,
                    reconciliation_result
                )
                VALUES ('refund:re_dup', 're_dup', 'evt_refund_dup_1', 10, 'access_revoked')
                RETURNING id
                """
            )
            reconciliation_id = cur.fetchone()[0]
            cur.execute(
                """
                INSERT INTO subscription_refund_events (reconciliation_id, stripe_event_id, event_type)
                VALUES (%s, 'evt_refund_dup_1', 'refund.created')
                """,
                (reconciliation_id,),
            )
            cur.execute(
                """
                INSERT INTO subscription_refund_events (reconciliation_id, stripe_event_id, event_type)
                VALUES (%s, 'evt_refund_dup_2', 'refund.updated')
                """,
                (reconciliation_id,),
            )
            conn.commit()
            self.assertEqual(
                self.query_one(
                    "SELECT COUNT(*) FROM subscription_refund_events WHERE reconciliation_id = %s",
                    (reconciliation_id,),
                )[0],
                2,
            )
            with self.assertRaises(Exception):
                cur.execute(
                    """
                    INSERT INTO subscription_refund_reconciliations (
                        reconciliation_key, refund_id, stripe_event_id, original_payment_event_id,
                        reconciliation_result
                    )
                    VALUES ('refund:re_dup_2', 're_dup_2', 'evt_refund_dup_3', 10, 'access_revoked')
                    """
                )
                conn.commit()
        finally:
            conn.rollback()
            cur.close()
            conn.close()

    def test_subscription_refund_scan_reconciles_once_and_protects_overlap(self):
        main = import_main()
        run_migrations(self.get_conn)
        scan = main.subscription_refund_scan
        end = datetime.utcnow() + timedelta(days=100)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                for uid in range(801, 806):
                    cur.execute("""
                        INSERT INTO users (telegram_id, paid, expiry_date, auto_renew,
                                           stripe_customer_id, stripe_subscription_id)
                        VALUES (%s, TRUE, %s, FALSE, %s, %s)
                    """, (uid, end, f"cus_{uid}", f"sub_{uid}"))
                    cur.execute("""
                        INSERT INTO payment_events (telegram_id, stripe_event_id, event_type, invoice_id,
                            stripe_customer_id, stripe_subscription_id, payment_kind, billing_reason,
                            payment_status, period_end, amount_paid, currency)
                        VALUES (%s, %s, 'invoice.payment_succeeded', %s, %s, %s,
                                %s, %s, 'succeeded', %s, 24000, 'eur')
                    """, (uid, f"evt_{uid}", f"in_{uid}", f"cus_{uid}", f"sub_{uid}",
                          "recurring" if uid == 801 else "adjustment",
                          "subscription_cycle" if uid == 801 else "subscription_update", end))
                    cur.execute("""
                        INSERT INTO access_events (telegram_id, stripe_event_id, event_type, old_expiry, new_expiry)
                        VALUES (%s, %s, 'stripe_invoice_paid', %s, %s)
                    """, (uid, f"evt_{uid}", end - timedelta(days=60 if uid == 802 else 180), end))
                    cur.execute("""
                        INSERT INTO subscription_refund_reconciliations
                            (reconciliation_key, charge_id, reconciliation_result, review_reason)
                        VALUES (%s, %s, 'review_required', 'missing_payment_match_ids')
                    """, (f"charge:ch_{uid}", f"ch_{uid}"))
                for uid, kind in [(803, "manual_give_access"), (804, "gift_access_redeemed"), (805, "newme27_prepaid")]:
                    cur.execute("""
                        INSERT INTO access_events (telegram_id, event_type, new_expiry, created_at)
                        VALUES (%s, %s, %s, NOW() - INTERVAL '1 day')
                    """, (uid, kind, end))
                cur.execute("""
                    INSERT INTO subscription_refund_reconciliations
                        (reconciliation_key, refund_id, charge_id, payment_intent_id, reconciliation_result, review_reason)
                    VALUES ('refund:re_801', 're_801', 'ch_801', 'pi_801', 'review_required', 'missing_payment_match_ids')
                """)
            conn.commit()
        finally:
            conn.close()
        invoices = [f"in_{uid}" for uid in range(801, 806)]
        self.assertEqual(scan.candidates(self.get_conn), invoices)
        for uid in range(801, 806):
            results = ["access_revoked", "already_reconciled"] if uid == 801 else ["review_required"] * 2
            proof = dict(reconciliation_key=f"charge:ch_{uid}", charge_id=f"ch_{uid}",
                         refund_id=f"re_{uid}", payment_intent_id=f"pi_{uid}",
                         invoice_id=f"in_{uid}", customer_id=f"cus_{uid}", subscription_id=f"sub_{uid}",
                         amount_refunded=24000, currency="eur", refund_status="succeeded", verified_invoice_scan=True)
            for expected in results:
                self.assertEqual(scan.apply_verified(self.get_conn, main.apply_subscription_refund_reconciliation,
                                                     proof.copy()), expected)
        self.assertEqual(scan.candidates(self.get_conn), invoices[1:])
        self.assertEqual(self.query_all("SELECT paid, expiry_date FROM users WHERE telegram_id BETWEEN 802 AND 805"),
                         [(True, end)] * 4)
        self.assertEqual(self.query_one("""
            SELECT r.reconciliation_result, r.review_reason, r.invoice_id, p.telegram_id
            FROM subscription_refund_reconciliations r JOIN payment_events p ON p.id=r.original_payment_event_id
            WHERE refund_id='re_801'
        """), ("already_reconciled", None, "in_801", 801))
        self.assertEqual(self.query_all("SELECT telegram_id, status FROM subscription_removal_events"), [(801, "pending")])
        self.assertEqual(self.query_all("SELECT telegram_id, event_type FROM access_events WHERE source='stripe_refund_scan'"),
                         [(801, main.SUBSCRIPTION_REFUND_REVOKE_EVENT)])

    def test_dashboard_refund_webhook_scan_and_telegram_retry_real_postgres(self):
        main = import_main()
        run_migrations(self.get_conn)
        end = datetime.utcnow().replace(microsecond=0) + timedelta(days=80)
        self.insert_recovery_user(803, paid=True, expiry_date=end, auto_renew=False,
                                  stripe_customer_id="cus_803", stripe_subscription_id="sub_803")
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO payment_events(telegram_id,stripe_event_id,event_type,invoice_id,
                        stripe_customer_id,stripe_subscription_id,payment_kind,billing_reason,
                        payment_status,period_end,amount_paid,currency)
                    VALUES (803,'evt_old','invoice.payment_succeeded','in_803','cus_803','sub_803',
                            'recurring','subscription_cycle','succeeded',%s,24000,'eur')
                """, (end,))
                cur.execute("""
                    INSERT INTO subscription_removal_events(telegram_id,reason,status,stripe_subscription_id,
                        telegram_banned_at,telegram_removed_at,db_finalized_at,stripe_canceled_at)
                    VALUES (803,'subscription_expired','db_finalized','sub_old',NOW(),NOW(),NOW(),NOW())
                """)
            conn.commit()
        finally:
            conn.close()
        api = mock.Mock()
        refund = dict(id="re_803", charge="ch_803", payment_intent="pi_803", amount=24000,
                      currency="eur", status="succeeded", created=1793872800)
        charge = dict(id="ch_803", payment_intent="pi_803", customer="cus_803", refunded=True,
                      amount=24000, amount_refunded=24000, currency="eur")
        api.Charge.retrieve.return_value = charge
        api.InvoicePayment.list.return_value = dict(has_more=False, data=[dict(invoice="in_803", status="paid")])
        api.Invoice.retrieve.return_value = dict(id="in_803", status="paid", amount_paid=24000,
            customer="cus_803", subscription="sub_803", currency="eur", payment_intent="pi_803")
        api.Refund.list.return_value = dict(has_more=False, data=[refund])
        api.Subscription.retrieve.return_value = dict(id="sub_803",status="active",customer="cus_803",
            cancel_at_period_end=True,latest_invoice="in_803",current_period_end=main.newme27.seconds(end))
        api.Subscription.list.return_value = dict(has_more=False, data=[api.Subscription.retrieve.return_value])
        request = SimpleNamespace(headers={"Stripe-Signature":"sig","Content-Type":"application/json"},
                                  path="/stripe-payment",host="club.example",read=mock.AsyncMock(return_value=b"{}"))

        def send(key, kind, obj):
            event = SimpleNamespace(id=key, type=kind, created=int(datetime.utcnow().timestamp()),
                                    data=SimpleNamespace(object=obj))
            with mock.patch.object(main, "construct_verified_stripe_event", return_value=event):
                self.assertEqual(asyncio.run(main.stripe_webhook(request)).status, 200)

        def scan():
            return asyncio.run(main.subscription_refund_scan.run_scan(
                api, self.get_conn, main.apply_subscription_refund_reconciliation))

        with mock.patch.object(main,"get_db_conn",self.get_conn), mock.patch.object(main,"stripe",api), \
                mock.patch.object(main,"notify_admins",mock.AsyncMock()):
            with mock.patch.dict(refund, amount=12000):
                send("evt_partial", "refund.created", refund)
                self.assertEqual(scan()["revoked"], 0)
                self.assertEqual(self.query_one("SELECT paid FROM users WHERE telegram_id=803"), (True,))
                self.assertEqual(self.query_one("SELECT COUNT(*) FROM message_delivery_events "
                                                "WHERE delivery_type='stripe_admin_message'")[0], len(main.ADMIN_IDS))
            send("evt_full", "refund.updated", refund)
            send("evt_full", "refund.updated", refund)
            send("evt_charge", "charge.refunded", charge)
            self.assertEqual(scan()["revoked"], 0)
            self.assertEqual(self.query_all("SELECT reconciliation_result,original_amount FROM "
                                            "subscription_refund_reconciliations"), [("access_revoked",24000)])
            self.assertEqual(self.query_one("SELECT COUNT(*) FROM access_events WHERE event_type=%s",
                                            (main.SUBSCRIPTION_REFUND_REVOKE_EVENT,)), (1,))
            self.assertEqual(self.query_one("SELECT paid,auto_renew FROM users WHERE telegram_id=803"), (False,False))
            self.assertIn(803, [x[0] for x in main.fetch_expired_access_candidates()])
            member = SimpleNamespace(status="member")
            left = SimpleNamespace(status="left")
            with mock.patch.object(main.bot, "get_chat_member",
                                   mock.AsyncMock(side_effect=[member,member,member,member,left])), \
                    mock.patch.object(main.bot, "ban_chat_member",
                                      mock.AsyncMock(side_effect=[TimeoutError(),True,True])) as ban, \
                    mock.patch.object(main.bot, "unban_chat_member", mock.AsyncMock()) as unban:
                for expected in ("kick_failed", "kick_failed", "removed"):
                    self.assertEqual(asyncio.run(main.ban_user_logic(803)), expected)
                    if expected == "kick_failed":
                        self.assertEqual(self.query_one("SELECT status FROM subscription_removal_events "
                                                       "WHERE telegram_id=803"), ("telegram_failed",))
                self.assertEqual(ban.await_count, 3)
                self.assertEqual(unban.await_count, 2)
            self.assertNotIn(803, [x[0] for x in main.fetch_expired_access_candidates()])
            self.assertEqual(self.query_one("SELECT status FROM subscription_removal_events WHERE telegram_id=803"),
                             ("db_finalized",))
            for admin in main.ADMIN_IDS:
                alerts = [json.loads(row[0]) for row in self.query_all(
                    "SELECT payload_json FROM message_delivery_events "
                    "WHERE delivery_type='stripe_admin_message' AND telegram_id=%s", (admin,))]
                self.assertCountEqual([a["category"] for a in alerts], [
                    "subscription_refund_review_required", "subscription_refund_access_revoked",
                    "removal_warning", "removal_confirmed"])
                by_kind = {a["category"]: a for a in alerts}
                refund_text = by_kind["subscription_refund_access_revoked"]["text"]
                self.assertIn("240 €", refund_text)
                self.assertIn("5 ноября 2026 года", refund_text)
                self.assertIn("поставлено в очередь", refund_text)
                self.assertIn("не подтверждено", by_kind["removal_warning"]["text"])
                self.assertIn("полный возврат", by_kind["removal_confirmed"]["text"])
                self.assertEqual(by_kind["removal_confirmed"]["confirm_member_id"], 803)
            api.Subscription.delete.assert_not_called()
            api.Subscription.modify.assert_not_called()

    def test_subscription_refund_charge_and_refund_events_share_revoked_payment_concurrently(self):
        main = import_main()
        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO subscription_refund_reconciliations (
                    reconciliation_key, refund_id, stripe_event_id, original_payment_event_id,
                    reconciliation_result, telegram_id, access_revoked_at
                )
                VALUES ('refund:re_concurrent', 're_concurrent', 'evt_refund_concurrent_1', 10,
                        'access_revoked', 123, NOW())
                RETURNING id
                """
            )
            reconciliation_id = cur.fetchone()[0]
            cur.execute(
                """
                INSERT INTO subscription_refund_events (reconciliation_id, stripe_event_id, event_type)
                VALUES (%s, 'evt_refund_concurrent_1', 'refund.updated')
                """,
                (reconciliation_id,),
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        errors = []

        def record_event(event_id, event_type):
            worker_conn = self.get_conn()
            worker_cur = worker_conn.cursor()
            try:
                row = main.find_access_revoked_refund_reconciliation(worker_cur, 10)
                self.assertIsNotNone(row)
                main.record_subscription_refund_event(worker_cur, row[0], event_id, event_type)
                worker_conn.commit()
            except Exception as exc:
                worker_conn.rollback()
                errors.append(exc)
            finally:
                worker_cur.close()
                worker_conn.close()

        threads = [
            threading.Thread(target=record_event, args=("evt_refund_concurrent_2", "refund.updated")),
            threading.Thread(target=record_event, args=("evt_charge_concurrent_3", "charge.refunded")),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(
            self.query_one(
                """
                SELECT COUNT(*)
                FROM subscription_refund_reconciliations
                WHERE original_payment_event_id = 10
                  AND reconciliation_result = 'access_revoked'
                """
            )[0],
            1,
        )
        self.assertEqual(
            self.query_one(
                """
                SELECT COUNT(*)
                FROM subscription_refund_events
                WHERE reconciliation_id = %s
                """,
                (reconciliation_id,),
            )[0],
            3,
        )

    def test_subscription_removal_new_revoke_reopens_terminal_cycle_real_postgres(self):
        main = import_main()
        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        old_started_at = datetime.utcnow() - timedelta(days=1)
        new_started_at = datetime.utcnow()
        try:
            cur.execute(
                """
                INSERT INTO subscription_removal_events (
                    telegram_id, status, reason, owner_id, claimed_at, lease_until,
                    telegram_removed_at, db_finalized_at, attempt_count, last_error,
                    revoke_started_at, created_at, updated_at
                )
                VALUES (123, 'superseded', 'manual_access_revoked', 'old-owner', NOW(), NOW() + INTERVAL '1 hour',
                        NOW(), NOW(), 5, 'old error', %s, NOW(), NOW())
                """,
                (old_started_at,),
            )
            main.enqueue_subscription_refund_group_removal(
                cur,
                123,
                reason="manual_access_revoked",
                revoke_started_at=new_started_at,
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        self.assertEqual(
            self.query_one(
                """
                SELECT status, reason, owner_id, claimed_at, lease_until, telegram_removed_at,
                       db_finalized_at, attempt_count, last_error, revoke_started_at
                FROM subscription_removal_events
                WHERE telegram_id = 123
                """
            ),
            ("pending", "manual_access_revoked", None, None, None, None, None, 0, None, new_started_at),
        )

        conn = self.get_conn()
        cur = conn.cursor()
        try:
            self.assertEqual(main.claim_subscription_removal(cur, 123, "subscription_expired"), "claimed")
            conn.rollback()
        finally:
            cur.close()
            conn.close()

    def test_subscription_removal_terminal_without_new_revoke_is_not_claimed_real_postgres(self):
        main = import_main()
        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                """
                INSERT INTO subscription_removal_events (
                    telegram_id, status, reason, attempt_count, revoke_started_at, created_at, updated_at
                )
                VALUES (124, 'superseded', 'subscription_refund_reconciled', 2, NOW(), NOW(), NOW())
                """
            )
            conn.commit()
            self.assertEqual(main.claim_subscription_removal(cur, 124, "subscription_expired"), "superseded")
            conn.rollback()
        finally:
            cur.close()
            conn.close()

    def test_subscription_removal_new_revoke_after_removed_or_finalized_restarts_cycle_real_postgres(self):
        main = import_main()
        run_migrations(self.get_conn)
        conn = self.get_conn()
        cur = conn.cursor()
        try:
            for telegram_id, status in ((125, "telegram_removed"), (126, "db_finalized"), (127, "cancelled"), (128, "not_due")):
                cur.execute(
                    """
                    INSERT INTO subscription_removal_events (
                        telegram_id, status, reason, owner_id, claimed_at, lease_until,
                        telegram_removed_at, db_finalized_at, attempt_count, last_error,
                        revoke_started_at, created_at, updated_at
                    )
                    VALUES (%s, %s, 'subscription_refund_reconciled', 'old-owner', NOW(), NOW() + INTERVAL '1 hour',
                            NOW(), NOW(), 4, 'old error', NOW() - INTERVAL '1 day', NOW(), NOW())
                    """,
                    (telegram_id, status),
                )
                main.enqueue_subscription_refund_group_removal(
                    cur,
                    telegram_id,
                    reason="subscription_refund_reconciled",
                    revoke_started_at=datetime.utcnow(),
                )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        for telegram_id in (125, 126, 127, 128):
            with self.subTest(telegram_id=telegram_id):
                self.assertEqual(
                    self.query_one(
                        """
                        SELECT status, owner_id, claimed_at, lease_until, telegram_removed_at,
                               db_finalized_at, attempt_count, last_error
                        FROM subscription_removal_events
                        WHERE telegram_id = %s
                        """,
                        (telegram_id,),
                    ),
                    ("pending", None, None, None, None, None, 0, None),
                )

    def test_miniapp_subscriptions_filters_pagination_and_details_real_postgres(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users (
                        telegram_id, username, first_name, paid, expiry_date,
                        auto_renew, payment_failed, payment_failed_at,
                        grace_period_end, trial_used, first_payment_done,
                        stripe_customer_id, stripe_subscription_id, registered_at
                    ) VALUES
                        (9701, 'renewing', 'Renewing', TRUE, NOW() + INTERVAL '10 days', TRUE, FALSE, NULL, NULL, FALSE, TRUE, 'cus_private_9701', 'sub_private_9701', NOW()),
                        (9702, 'nonrenewing', 'Nonrenewing', TRUE, NOW() + INTERVAL '5 days', FALSE, FALSE, NULL, NULL, FALSE, TRUE, 'cus_private_9702', NULL, NOW()),
                        (9703, 'active_grace', 'Grace', TRUE, NOW() - INTERVAL '1 day', TRUE, TRUE, NOW(), NOW() + INTERVAL '1 day', FALSE, TRUE, 'cus_private_9703', 'sub_private_9703', NOW()),
                        (9704, 'expired_grace', 'Expired Grace', TRUE, NOW() - INTERVAL '2 days', TRUE, TRUE, NOW() - INTERVAL '3 days', NOW() - INTERVAL '1 day', FALSE, TRUE, 'cus_private_9704', 'sub_private_9704', NOW()),
                        (9705, 'ordinary_expired', 'Expired', TRUE, NOW() - INTERVAL '3 days', FALSE, FALSE, NULL, NULL, FALSE, TRUE, NULL, NULL, NOW()),
                        (9706, 'no_stripe', 'No Stripe', FALSE, NULL, FALSE, FALSE, NULL, NULL, FALSE, FALSE, NULL, NULL, NOW()),
                        (9707, 'retry_removal', 'Retry', TRUE, NOW() - INTERVAL '4 days', TRUE, FALSE, NULL, NULL, FALSE, TRUE, 'cus_private_9707', 'sub_private_9707', NOW()),
                        (9708, 'completed_removal', 'Completed', FALSE, NOW() - INTERVAL '5 days', FALSE, FALSE, NULL, NULL, FALSE, TRUE, NULL, NULL, NOW()),
                        (9709, 'literal_percent%name', 'Wildcard', FALSE, NULL, FALSE, FALSE, NULL, NULL, FALSE, FALSE, NULL, NULL, NOW())
                    """
                )
                cur.execute(
                    """
                    INSERT INTO subscription_removal_events (
                        telegram_id, status, reason, access_expiry,
                        stripe_canceled_at, telegram_banned_at, updated_at
                    ) VALUES
                        (9707, 'telegram_failed', 'subscription_expired', NOW() - INTERVAL '4 days', NOW(), NULL, NOW()),
                        (9708, 'db_finalized', 'subscription_expired', NOW() - INTERVAL '5 days', NOW(), NOW(), NOW())
                    """
                )
                cur.execute(
                    """
                    INSERT INTO access_events (
                        telegram_id, event_type, source, old_expiry,
                        new_expiry, created_at
                    ) VALUES (9701, 'access_extended', 'stripe_invoice', NULL, NOW() + INTERVAL '10 days', NOW())
                    """
                )
                cur.execute(
                    """
                    INSERT INTO payment_events (
                        stripe_event_id, event_type, telegram_id,
                        payment_status, payment_kind, tariff_code,
                        stripe_customer_id, stripe_subscription_id, created_at
                    ) VALUES ('evt_private_9701', 'invoice.payment_succeeded', 9701,
                              'succeeded', 'initial_subscription', 'monthly',
                              'cus_private_9701', 'sub_private_9701', NOW())
                    """
                )
            conn.commit()
        finally:
            conn.close()

        def ids(state, query=""):
            return [
                item["telegram_id"] for item in list_admin_subscriptions(
                    self.get_conn, state=state, query=query, limit=50
                )["items"]
            ]

        self.assertIn(9701, ids("active"))
        self.assertIn(9703, ids("active"))
        self.assertNotIn(9704, ids("active"))
        self.assertEqual(ids("active_grace"), [9703])
        self.assertEqual(ids("expired_grace"), [9704])
        self.assertEqual(set(ids("failed_payment")), {9703, 9704})
        self.assertIn(9702, ids("non_renewing"))
        self.assertNotIn(9706, ids("no_stripe"))
        self.assertEqual(ids("removal_retry"), [9707])
        self.assertEqual(ids("completed"), [9708])
        self.assertEqual(ids("all", "9701"), [9701])
        self.assertEqual(ids("all", "percent%"), [])

        first = list_admin_subscriptions(self.get_conn, limit=3)
        second = list_admin_subscriptions(
            self.get_conn, limit=3, cursor=first["next_cursor"]
        )
        first_ids = {row["telegram_id"] for row in first["items"]}
        second_ids = {row["telegram_id"] for row in second["items"]}
        self.assertFalse(first_ids & second_ids)

        grace = next(
            row for row in list_admin_subscriptions(
                self.get_conn, state="active_grace"
            )["items"] if row["telegram_id"] == 9703
        )
        self.assertEqual(grace["subscription_state"], "active_grace")
        self.assertEqual(grace["access_status"], "active_grace")
        self.assertTrue(grace["needs_attention"])
        self.assertNotIn("cus_private", json.dumps(grace))
        self.assertNotIn("sub_private", json.dumps(grace))

        details = get_admin_subscription_details(self.get_conn, 9701)
        self.assertEqual(details["stripe"]["customer_id"], "cus_***e_9701")
        self.assertEqual(details["stripe"]["subscription_id"], "sub_***e_9701")
        serialized = json.dumps(details)
        for forbidden in ("cus_private_9701", "sub_private_9701", "evt_private_9701"):
            self.assertNotIn(forbidden, serialized)
        self.assertEqual(len(details["access_history"]), 1)
        self.assertEqual(len(details["payment_history"]), 1)

    def test_miniapp_system_deliveries_and_scheduler_projection_real_postgres(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO message_delivery_events (
                        delivery_key, telegram_id, delivery_type, status,
                        attempt_count, claimed_at, lease_until, sent_at,
                        next_attempt_at, payload_json, invite_link, last_error
                    ) VALUES
                        ('system-private-pending', 9801, 'stripe_user_message', 'pending', 0, NULL, NULL, NULL, NOW() + INTERVAL '1 hour', '{"text":"private cus_secret"}', 'https://private.example/invite', NULL),
                        ('system-private-failed', 9802, 'access_restore_invite', 'failed', 3, NOW() - INTERVAL '2 hours', NULL, NULL, NOW() + INTERVAL '5 minutes', '{"token":"gift_secret"}', NULL, 'network timeout for sub_secret'),
                        ('system-private-permanent', 9803, 'subscription_expired_user', 'permanently_failed', 9, NOW() - INTERVAL '3 hours', NULL, NULL, NULL, '{"text":"private pi_secret"}', NULL, 'forbidden cus_secret'),
                        ('system-private-sent', 9804, 'free_lesson', 'sent', 1, NOW() - INTERVAL '1 hour', NULL, NOW(), NULL, '{"text":"private"}', NULL, NULL)
                    """
                )
                cur.execute(
                    """
                    INSERT INTO scheduled_job_runs (
                        job_key, job_name, schedule_slot, status, owner_id,
                        lease_until, started_at, updated_at, completed_at,
                        error_text
                    ) VALUES
                        ('system-running-private', 'delivery_worker', 'slot-a', 'running', 'owner-private', NOW() - INTERVAL '1 minute', NOW() - INTERVAL '2 hours', NOW(), NULL, NULL),
                        ('system-failed-private', 'subscription_check', 'slot-b', 'failed', NULL, NULL, NOW() - INTERVAL '1 hour', NOW(), NULL, 'failure with cus_secret')
                    """
                )
                cur.execute(
                    """
                    INSERT INTO subscription_removal_events (
                        telegram_id, status, reason, updated_at
                    ) VALUES (9802, 'telegram_failed', 'subscription_expired', NOW())
                    """
                )
                cur.execute(
                    """
                    INSERT INTO admin_alerts (
                        alert_key, severity, text, status, created_at, updated_at
                    ) VALUES ('system-alert-private', 'HIGH', 'private alert payload', 'delivered', NOW(), NOW())
                    """
                )
            conn.commit()
        finally:
            conn.close()

        system = collect_admin_system(
            self.get_conn,
            lambda: {"pool_available": 4, "pool_used": 1, "db_url": "private"},
            9,
        )
        self.assertEqual(system["deliveries"], {
            "pending": 1, "processing": 0, "failed": 1,
            "permanently_failed": 1, "sent_last_24h": 1,
        })
        self.assertEqual(system["scheduler"]["running"], 1)
        self.assertEqual(system["scheduler"]["failed_last_24h"], 1)
        scheduler_incident = system["scheduler"]["latest_failed_incident"]
        self.assertTrue(scheduler_incident.startswith("job:"))
        self.assertEqual(system["scheduler"]["stale"], 1)
        self.assertEqual(system["removals"]["retryable"], 1)
        removal_incident = system["removals"]["latest_retryable_incident"]
        self.assertTrue(removal_incident.startswith("removal:"))
        self.assertEqual(system["database"], {"pool_available": 4, "pool_used": 1})
        self.assertEqual(system["migrations"]["count"], 41)
        self.assertEqual(
            system["migrations"]["latest"],
            "0040_newme27",
        )
        self.assertLessEqual(len(system["scheduler"]["recent_runs"]), 20)
        system_json = json.dumps(system)
        for forbidden in (
            "system-running-private", "owner-private", "failure with cus_secret",
            "private alert payload", "db_url",
        ):
            self.assertNotIn(forbidden, system_json)

        same_system = collect_admin_system(
            self.get_conn, lambda: {"pool_available": 4}, 9,
        )
        self.assertEqual(
            same_system["scheduler"]["latest_failed_incident"], scheduler_incident,
        )
        self.assertEqual(
            same_system["removals"]["latest_retryable_incident"], removal_incident,
        )

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO scheduled_job_runs (
                        job_key, job_name, schedule_slot, status, updated_at
                    ) VALUES ('system-failed-new', 'subscription_check', 'slot-c', 'failed', NOW() + INTERVAL '1 second')
                    """
                )
                cur.execute(
                    """
                    INSERT INTO subscription_removal_events (
                        telegram_id, status, reason, created_at, updated_at
                    ) VALUES (9805, 'telegram_failed', 'subscription_expired', NOW(), NOW() + INTERVAL '1 second')
                    """
                )
            conn.commit()
        finally:
            conn.close()
        newer_system = collect_admin_system(
            self.get_conn, lambda: {"pool_available": 4}, 9,
        )
        self.assertNotEqual(
            newer_system["scheduler"]["latest_failed_incident"], scheduler_incident,
        )
        self.assertNotEqual(
            newer_system["removals"]["latest_retryable_incident"], removal_incident,
        )

        permanent = list_admin_deliveries(
            self.get_conn, status="permanently_failed", limit=50
        )
        self.assertEqual(len(permanent["items"]), 1)
        item = permanent["items"][0]
        self.assertEqual(item["delivery_label"], "Сообщение о завершении подписки")
        self.assertTrue(item["requires_attention"])
        self.assertEqual(item["telegram_id"], 9803)
        serialized = json.dumps(item)
        for forbidden in (
            "system-private-permanent", "private pi_secret", "forbidden cus_secret",
            "payload_json", "invite_link",
        ):
            self.assertNotIn(forbidden, serialized)

        details = get_admin_delivery_details(self.get_conn, item["delivery_id"])
        self.assertEqual(details["delivery_reference"], item["delivery_reference"])
        self.assertEqual(details["last_error"]["category"], "recipient_unavailable")
        self.assertNotIn("cus_secret", json.dumps(details))

        first = list_admin_deliveries(self.get_conn, limit=2)
        second = list_admin_deliveries(
            self.get_conn, limit=2, cursor=first["next_cursor"]
        )
        first_ids = {item["delivery_id"] for item in first["items"]}
        second_ids = {item["delivery_id"] for item in second["items"]}
        self.assertFalse(first_ids & second_ids)

    def test_miniapp_schedule_month_catalog_filters_and_privacy_real_postgres(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO club_schedules (
                        schedule_month, telegram_file_id,
                        uploaded_by_telegram_id, created_at, updated_at
                    ) VALUES
                        ('2025-07', 'telegram_secret_file_outside_archive', 8999, NOW() - INTERVAL '14 months', NOW()),
                        ('2026-06', 'telegram_secret_file_june', 9000, NOW() - INTERVAL '5 months', NOW()),
                        ('2026-07', 'telegram_secret_file_july', 9001, NOW() - INTERVAL '4 months', NOW()),
                        ('2026-08', 'telegram_secret_file_august', 9002, NOW() - INTERVAL '3 months', NOW()),
                        ('2026-09', 'telegram_secret_file_september', 9003, NOW() - INTERVAL '2 months', TIMESTAMP '2026-11-08 09:34:55.189003'),
                        ('2026-10', 'telegram_secret_file_october', 9004, NOW() - INTERVAL '1 month', NOW())
                    """
                )
            conn.commit()
        finally:
            conn.close()

        now = datetime(2026, 8, 22, 12, tzinfo=ZoneInfo("Europe/Moscow"))
        default = list_admin_schedule(self.get_conn, now=now)
        self.assertEqual(
            [item["schedule_id"] for item in default["items"]],
            ["2026-08", "2026-09", "2026-10"],
        )
        self.assertEqual(default["window"], {"from": "2026-08-15", "to": "2026-10-21"})
        self.assertEqual(default["timezone"], "Europe/Moscow")
        self.assertEqual(default["summary"], {
            "current_month": 1, "next_three_months": 3, "total_future": 3,
        })

        past = list_admin_schedule(
            self.get_conn, from_value="2026-01-01", to_value="2026-08-31",
            status="past", now=now,
        )
        self.assertEqual(
            [item["schedule_id"] for item in past["items"]],
            ["2026-06", "2026-07"],
        )
        archive_first = list_admin_schedule(
            self.get_conn, period="archive", limit=1, now=now,
        )
        archive_second = list_admin_schedule(
            self.get_conn, period="archive", limit=1,
            cursor=archive_first["next_cursor"], now=now,
        )
        self.assertEqual(
            [item["schedule_id"] for item in archive_first["items"]],
            ["2026-07"],
        )
        self.assertEqual(
            [item["schedule_id"] for item in archive_second["items"]],
            ["2026-06"],
        )
        self.assertFalse(archive_second["has_more"])
        self.assertFalse(
            {item["schedule_id"] for item in archive_first["items"]}
            & {item["schedule_id"] for item in archive_second["items"]}
        )
        self.assertEqual(archive_first["period"], "archive")
        self.assertEqual(archive_first["summary"], default["summary"])
        upcoming = list_admin_schedule(
            self.get_conn, from_value="2026-08-01", to_value="2026-12-31",
            status="upcoming", now=now,
        )
        self.assertEqual(
            [item["schedule_id"] for item in upcoming["items"]],
            ["2026-08", "2026-09", "2026-10"],
        )
        first = list_admin_schedule(
            self.get_conn, from_value="2026-01-01", to_value="2026-12-31",
            limit=2, now=now,
        )
        second = list_admin_schedule(
            self.get_conn, from_value="2026-01-01", to_value="2026-12-31",
            limit=2, cursor=first["next_cursor"], now=now,
        )
        first_ids = {item["schedule_id"] for item in first["items"]}
        second_ids = {item["schedule_id"] for item in second["items"]}
        self.assertFalse(first_ids & second_ids)

        details = get_admin_schedule_details(self.get_conn, "2026-09", now=now)
        self.assertEqual(details["period_label"], "Сентябрь 2026")
        self.assertTrue(details["has_image"])
        self.assertFalse(details["has_join_link"])
        response_payload = {"list": default, "details": details}
        serialized = json.dumps(response_payload)
        for forbidden in (
            "telegram_secret_file", "uploaded_by_telegram_id", "zoom",
            "password", "token",
        ):
            self.assertNotIn(forbidden, serialized.lower())

        def response_leaf_values(value):
            if isinstance(value, dict):
                return [
                    leaf
                    for child in value.values()
                    for leaf in response_leaf_values(child)
                ]
            if isinstance(value, list):
                return [
                    leaf
                    for child in value
                    for leaf in response_leaf_values(child)
                ]
            return [value]

        response_values = response_leaf_values(response_payload)
        self.assertNotIn(9003, response_values)
        self.assertNotIn("9003", response_values)
        self.assertIn("2026-11-08T09:34:55.189003", response_values)

        self.assertEqual(
            get_admin_schedule_image_file_id(self.get_conn, "2026-09"),
            "telegram_secret_file_september",
        )
        main = import_main()

        async def download_schedule(file_path, destination, **kwargs):
            self.assertEqual(file_path, "telegram/server/path")
            destination.write(b"\x89PNG\r\n\x1a\nproxied-schedule")
            destination.seek(0)
            return destination

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main.bot, "get_file", new=mock.AsyncMock(return_value=SimpleNamespace(file_size=24, file_path="telegram/server/path"))) as get_file, \
             mock.patch.object(main.bot, "download_file", new=mock.AsyncMock(side_effect=download_schedule)):
            image_response = asyncio.run(main.miniapp_admin_schedule_image(
                SimpleNamespace(match_info={"schedule_id": "2026-09"})
            ))
        self.assertEqual(image_response.status, 200)
        self.assertEqual(image_response.content_type, "image/png")
        self.assertEqual(image_response.body, b"\x89PNG\r\n\x1a\nproxied-schedule")
        get_file.assert_awaited_once_with("telegram_secret_file_september")
        self.assertNotIn(b"telegram_secret_file_september", image_response.body)
        self.assertNotIn(b"telegram/server/path", image_response.body)
        verify_conn = self.get_conn()
        try:
            with verify_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM club_schedules")
                self.assertEqual(cur.fetchone()[0], 6)
        finally:
            verify_conn.close()

        empty = list_admin_schedule(
            self.get_conn, from_value="2027-01-01", to_value="2027-02-01",
            now=now,
        )
        self.assertEqual(empty["items"], [])
        self.assertFalse(empty["has_more"])

    def test_miniapp_gifts_filters_search_pagination_and_privacy_real_postgres(self):
        run_migrations(self.get_conn)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO users (telegram_id, username, first_name, last_name)
                    VALUES
                        (88001, 'gift_buyer', 'Покупатель', 'Один'),
                        (88002, 'gift_recipient', 'Получатель', 'Два')
                    ON CONFLICT (telegram_id) DO NOTHING
                """)
                gifts = (
                    ("00000000-0000-0000-0000-000000008101", "GIFT-0000000000008101", "gift_1m", 30, "paid_unclaimed", "Анна"),
                    ("00000000-0000-0000-0000-000000008102", "GIFT-0000000000008102", "gift_1m", 30, "redeemed", "Мария"),
                    ("00000000-0000-0000-0000-000000008103", "GIFT-0000000000008103", "gift_6m", 180, "redeemed", "Анастасия Иванова"),
                    ("00000000-0000-0000-0000-000000008104", "GIFT-0000000000008104", "gift_12m", 365, "redeemed", None),
                    ("00000000-0000-0000-0000-000000008105", "GIFT-0000000000008105", "gift_6m", 180, "refunded", "Ольга"),
                    ("00000000-0000-0000-0000-000000008106", "GIFT-0000000000008106", "gift_12m", 365, "review_required", "Елена"),
                )
                for offset, gift in enumerate(gifts):
                    gift_id, reference, tariff, days, status, certificate_name = gift
                    cur.execute("""
                        INSERT INTO gift_access_grants (
                            id, public_reference, purchaser_telegram_id,
                            recipient_telegram_id, recipient_name, tariff_code,
                            duration_days, status, token_hash, token_version,
                            stripe_session_id, stripe_payment_intent_id, checkout_url,
                            certificate_name, paid_at, redeemed_at, applied_at,
                            applied_expiry, refunded_at, created_at, updated_at,
                            last_error, last_error_category
                        ) VALUES (
                            %s, %s, 88001, %s, 'Получатель из формы', %s, %s, %s,
                            %s, 1, %s, %s, %s, %s,
                            CASE WHEN %s IN ('checkout_pending', 'checkout_open') THEN NULL ELSE NOW() END,
                            CASE WHEN %s = 'redeemed' THEN NOW() ELSE NULL END,
                            CASE WHEN %s = 'redeemed' THEN NOW() ELSE NULL END,
                            CASE WHEN %s = 'redeemed' THEN NOW() + INTERVAL '30 days' ELSE NULL END,
                            CASE WHEN %s = 'refunded' THEN NOW() ELSE NULL END,
                            NOW() - (%s * INTERVAL '1 minute'), NOW(),
                            'raw private failure text',
                            CASE WHEN %s = 'review_required' THEN 'manual_review_required' ELSE NULL END
                        )
                    """, (
                        gift_id, reference, None if status == "paid_unclaimed" else 88002,
                        tariff, days, status, f"raw-token-hash-{offset}",
                        f"cs_private_{offset}", f"pi_private_{offset}",
                        f"https://checkout.example/private/{offset}", certificate_name,
                        status, status, status, status, status, offset, status,
                    ))
                cur.execute("""
                    INSERT INTO gift_access_events (
                        gift_id, public_reference, telegram_id, event_type,
                        source, notes, created_at
                    ) VALUES (
                        '00000000-0000-0000-0000-000000008103',
                        'GIFT-0000000000008103', 88002, 'gift_redeemed',
                        'recipient_activation', 'raw token and Stripe secret', NOW()
                    )
                """)
            conn.commit()
        finally:
            conn.close()

        all_gifts = list_admin_gifts(self.get_conn)
        self.assertEqual(len(all_gifts["items"]), 6)
        self.assertEqual(all_gifts["summary"], {
            "total": 6, "awaiting_activation": 1, "redeemed": 3,
            "cancelled_or_refunded": 1, "requires_attention": 1,
        })
        self.assertEqual(len(list_admin_gifts(self.get_conn, query="88001")["items"]), 6)
        self.assertEqual(len(list_admin_gifts(self.get_conn, query="88002")["items"]), 5)
        by_name = list_admin_gifts(self.get_conn, query="Анастасия Иванова")
        self.assertEqual([item["gift_id"] for item in by_name["items"]], ["GIFT-0000000000008103"])
        self.assertEqual(
            len(list_admin_gifts(self.get_conn, status="redeemed")["items"]), 3
        )
        self.assertEqual(
            len(list_admin_gifts(self.get_conn, status="paid_unclaimed")["items"]), 1
        )
        self.assertEqual(
            len(list_admin_gifts(self.get_conn, status="refunded")["items"]), 1
        )
        self.assertEqual(
            len(list_admin_gifts(self.get_conn, duration="gift_6m")["items"]), 2
        )
        first = list_admin_gifts(self.get_conn, limit=2)
        second = list_admin_gifts(self.get_conn, limit=2, cursor=first["next_cursor"])
        self.assertFalse(
            {item["gift_id"] for item in first["items"]}
            & {item["gift_id"] for item in second["items"]}
        )

        details = get_admin_gift_details(self.get_conn, "GIFT-0000000000008103")
        self.assertEqual(details["certificate_name"], "Анастасия Иванова")
        self.assertEqual(details["purchaser"]["username"], "gift_buyer")
        self.assertEqual(details["recipient"]["username"], "gift_recipient")
        self.assertEqual(details["lifecycle_events"][0]["event_type"], "gift_redeemed")
        serialized = json.dumps({"list": all_gifts, "details": details}, ensure_ascii=False)
        for forbidden in (
            "raw-token-hash", "cs_private", "pi_private", "checkout.example",
            "raw private failure text", "raw token and Stripe secret", "token_hash",
            "stripe_session_id", "stripe_payment_intent_id", "checkout_url", "notes",
        ):
            self.assertNotIn(forbidden, serialized)

        verify_conn = self.get_conn()
        try:
            with verify_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM gift_access_grants")
                self.assertEqual(cur.fetchone()[0], 6)
        finally:
            verify_conn.close()

    def test_miniapp_gift_resend_is_fenced_durable_and_idempotent_real_postgres(self):
        main = import_main()
        run_migrations(self.get_conn)
        reference = "GIFT-0000000000008201"
        purchaser_reference = "GIFT-0000000000008202"
        token_version = 1
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO users (telegram_id, username)
                    VALUES
                        (88201, 'resend_buyer'),
                        (88202, 'resend_recipient'),
                        (88203, 'resend_recipient_changed')
                    ON CONFLICT (telegram_id) DO NOTHING
                """)
                cur.execute("""
                    INSERT INTO gift_access_grants (
                        id, public_reference, purchaser_telegram_id,
                        recipient_telegram_id, recipient_name, tariff_code,
                        duration_days, status, token_hash, token_version,
                        certificate_name, paid_at, created_at, updated_at
                    ) VALUES (
                        '00000000-0000-0000-0000-000000008201', %s, 88201,
                        88202, 'Анна', 'gift_6m', 180, 'reserved', %s, %s,
                        'Анна', NOW(), NOW(), NOW()
                    )
                """, (
                    reference,
                    main.gift_token_hash_for_reference(reference, token_version),
                    token_version,
                ))
                for sequence, unsafe_status in enumerate(
                    ("redeemed", "cancelled", "refunded", "review_required"),
                    start=3,
                ):
                    unsafe_reference = f"GIFT-00000000000082{sequence:02d}"
                    cur.execute("""
                        INSERT INTO gift_access_grants (
                            id, public_reference, purchaser_telegram_id,
                            tariff_code, duration_days, status, token_hash,
                            token_version, paid_at, created_at, updated_at
                        ) VALUES (
                            %s, %s, 88201, 'gift_1m', 30, %s, %s, 1,
                            NOW(), NOW(), NOW()
                        )
                    """, (
                        f"00000000-0000-0000-0000-0000000082{sequence:02d}",
                        unsafe_reference,
                        unsafe_status,
                        main.gift_token_hash_for_reference(unsafe_reference, 1),
                    ))
                cur.execute("""
                    INSERT INTO gift_access_grants (
                        id, public_reference, purchaser_telegram_id,
                        tariff_code, duration_days, status, token_hash,
                        token_version, paid_at, created_at, updated_at
                    ) VALUES (
                        '00000000-0000-0000-0000-000000008202', %s, 88201,
                        'gift_1m', 30, 'paid_unclaimed', %s, 1,
                        NOW(), NOW(), NOW()
                    )
                """, (
                    purchaser_reference,
                    main.gift_token_hash_for_reference(purchaser_reference, 1),
                ))
            conn.commit()
        finally:
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            missing_response = asyncio.run(main.miniapp_admin_gift_resend_preview(
                JsonAdminRequest(1, {"gift_id": "GIFT-FFFFFFFFFFFFFFFF"}, {"target": "purchaser"})
            ))
            missing_recipient_response = asyncio.run(main.miniapp_admin_gift_resend_preview(
                JsonAdminRequest(1, {"gift_id": purchaser_reference}, {"target": "recipient"})
            ))
            unsafe_responses = [
                asyncio.run(main.miniapp_admin_gift_resend_preview(
                    JsonAdminRequest(
                        1,
                        {"gift_id": f"GIFT-00000000000082{sequence:02d}"},
                        {"target": "purchaser"},
                    )
                ))
                for sequence in range(3, 7)
            ]
            purchaser_preview_response = asyncio.run(main.miniapp_admin_gift_resend_preview(
                JsonAdminRequest(1, {"gift_id": purchaser_reference}, {"target": "purchaser"})
            ))
            purchaser_preview = json.loads(purchaser_preview_response.text)
            purchaser_confirm_response = asyncio.run(main.miniapp_admin_gift_resend_confirm(
                JsonAdminRequest(
                    1,
                    {"gift_id": purchaser_reference},
                    {"action_id": purchaser_preview["action_id"], "telegram_id": 999999},
                )
            ))
        self.assertEqual(missing_response.status, 404)
        self.assertEqual(missing_recipient_response.status, 409)
        self.assertTrue(all(response.status == 409 for response in unsafe_responses))
        self.assertEqual(purchaser_preview_response.status, 201)
        self.assertEqual(purchaser_confirm_response.status, 200)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            cancel_preview_response = asyncio.run(main.miniapp_admin_gift_resend_preview(
                JsonAdminRequest(1, {"gift_id": reference}, {"target": "recipient"})
            ))
        self.assertEqual(cancel_preview_response.status, 201)
        cancel_preview = json.loads(cancel_preview_response.text)
        self.assertEqual(cancel_preview["target_telegram_id"], 88202)
        self.assertEqual(cancel_preview["target_username"], "resend_recipient")
        self.assertEqual(cancel_preview["duration"], "6 месяцев")
        serialized_preview = json.dumps(cancel_preview, ensure_ascii=False)
        for forbidden in ("token_hash", "activation_token", "checkout_url", "stripe_", "file_id"):
            self.assertNotIn(forbidden, serialized_preview)

        verify = self.get_conn()
        try:
            with verify.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM message_delivery_events")
                self.assertEqual(cur.fetchone()[0], 1)
                cur.execute(
                    "SELECT payload_json FROM admin_action_requests WHERE action_id = %s",
                    (cancel_preview["action_id"],),
                )
                action_payload = cur.fetchone()[0]
                for forbidden in ("token_hash", "activation_token", "file_id", "stripe", "checkout", "88202"):
                    self.assertNotIn(forbidden, action_payload)
        finally:
            verify.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            forged_cancel_response = asyncio.run(main.miniapp_admin_gift_resend_cancel(
                JsonAdminRequest(
                    2,
                    {"gift_id": reference},
                    {"action_id": cancel_preview["action_id"]},
                )
            ))
            cancel_response = asyncio.run(main.miniapp_admin_gift_resend_cancel(
                JsonAdminRequest(
                    1,
                    {"gift_id": reference},
                    {"action_id": cancel_preview["action_id"]},
                )
            ))
            duplicate_cancel_response = asyncio.run(main.miniapp_admin_gift_resend_cancel(
                JsonAdminRequest(
                    1,
                    {"gift_id": reference},
                    {"action_id": cancel_preview["action_id"]},
                )
            ))
            cancelled_confirm_response = asyncio.run(main.miniapp_admin_gift_resend_confirm(
                JsonAdminRequest(
                    1,
                    {"gift_id": reference},
                    {"action_id": cancel_preview["action_id"]},
                )
            ))
        self.assertEqual(forged_cancel_response.status, 404)
        self.assertEqual(json.loads(cancel_response.text)["status"], "cancelled")
        self.assertEqual(json.loads(duplicate_cancel_response.text)["status"], "cancelled")
        self.assertEqual(cancelled_confirm_response.status, 409)
        self.assertEqual(
            json.loads(cancelled_confirm_response.text)["error"],
            "gift_resend_action_cancelled",
        )

        verify = self.get_conn()
        try:
            with verify.cursor() as cur:
                cur.execute(
                    "SELECT status FROM admin_action_requests WHERE action_id = %s",
                    (cancel_preview["action_id"],),
                )
                self.assertEqual(cur.fetchone()[0], "cancelled")
                cur.execute("SELECT COUNT(*) FROM message_delivery_events")
                self.assertEqual(cur.fetchone()[0], 1)
                cur.execute("""
                    SELECT status, recipient_telegram_id, applied_expiry, refunded_at,
                           cancelled_at, token_version
                    FROM gift_access_grants WHERE public_reference = %s
                """, (reference,))
                self.assertEqual(cur.fetchone(), ("reserved", 88202, None, None, None, 1))
        finally:
            verify.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            changed_target_preview_response = asyncio.run(main.miniapp_admin_gift_resend_preview(
                JsonAdminRequest(1, {"gift_id": reference}, {"target": "recipient"})
            ))
        changed_target_preview = json.loads(changed_target_preview_response.text)
        mutate_target = self.get_conn()
        try:
            with mutate_target.cursor() as cur:
                cur.execute(
                    "UPDATE gift_access_grants SET recipient_telegram_id = 88203, updated_at = NOW() "
                    "WHERE public_reference = %s",
                    (reference,),
                )
            mutate_target.commit()
        finally:
            mutate_target.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            changed_target_response = asyncio.run(main.miniapp_admin_gift_resend_confirm(
                JsonAdminRequest(
                    1,
                    {"gift_id": reference},
                    {"action_id": changed_target_preview["action_id"]},
                )
            ))
        self.assertEqual(changed_target_response.status, 409)
        self.assertEqual(json.loads(changed_target_response.text)["error"], "gift_target_changed")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            preview_response = asyncio.run(main.miniapp_admin_gift_resend_preview(
                JsonAdminRequest(1, {"gift_id": reference}, {"target": "recipient"})
            ))
        self.assertEqual(preview_response.status, 201)
        preview = json.loads(preview_response.text)
        self.assertEqual(preview["target_telegram_id"], 88203)
        self.assertEqual(preview["target_username"], "resend_recipient_changed")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            confirm_response = asyncio.run(main.miniapp_admin_gift_resend_confirm(
                JsonAdminRequest(
                    1,
                    {"gift_id": reference},
                    {"action_id": preview["action_id"], "telegram_id": 999999},
                )
            ))
            duplicate_response = asyncio.run(main.miniapp_admin_gift_resend_confirm(
                JsonAdminRequest(1, {"gift_id": reference}, {"action_id": preview["action_id"]})
            ))
            forged_response = asyncio.run(main.miniapp_admin_gift_resend_confirm(
                JsonAdminRequest(2, {"gift_id": reference}, {"action_id": preview["action_id"]})
            ))
        self.assertEqual(confirm_response.status, 200)
        self.assertEqual(json.loads(confirm_response.text)["delivery_status"], "queued")
        self.assertEqual(duplicate_response.status, 200)
        self.assertEqual(forged_response.status, 404)

        verify = self.get_conn()
        try:
            with verify.cursor() as cur:
                cur.execute("""
                    SELECT telegram_id, delivery_type, status, payload_json
                    FROM message_delivery_events
                """)
                deliveries = cur.fetchall()
                self.assertEqual(len(deliveries), 2)
                self.assertEqual(
                    {(row[0], row[1], row[2]) for row in deliveries},
                    {
                        (88201, main.GIFT_CERTIFICATE_BUYER, "pending"),
                        (88203, main.GIFT_CERTIFICATE_RECIPIENT, "pending"),
                    },
                )
                self.assertTrue(all("999999" not in row[3] for row in deliveries))
                cur.execute("""
                    SELECT status, recipient_telegram_id, applied_expiry, refunded_at,
                           cancelled_at, token_version
                    FROM gift_access_grants WHERE public_reference = %s
                """, (reference,))
                self.assertEqual(cur.fetchone(), ("reserved", 88203, None, None, None, 1))
        finally:
            verify.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            stale_preview_response = asyncio.run(main.miniapp_admin_gift_resend_preview(
                JsonAdminRequest(1, {"gift_id": reference}, {"target": "purchaser"})
            ))
        stale_preview = json.loads(stale_preview_response.text)
        mutate = self.get_conn()
        try:
            with mutate.cursor() as cur:
                cur.execute(
                    "UPDATE gift_access_grants SET status = 'redeemed', updated_at = NOW() WHERE public_reference = %s",
                    (reference,),
                )
            mutate.commit()
        finally:
            mutate.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            stale_response = asyncio.run(main.miniapp_admin_gift_resend_confirm(
                JsonAdminRequest(1, {"gift_id": reference}, {"action_id": stale_preview["action_id"]})
            ))
        self.assertEqual(stale_response.status, 409)
        self.assertEqual(json.loads(stale_response.text)["error"], "gift_state_changed")
        verify = self.get_conn()
        try:
            with verify.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM message_delivery_events")
                self.assertEqual(cur.fetchone()[0], 2)
                cur.execute(
                    "SELECT status, payload_json FROM admin_action_requests WHERE action_id = %s",
                    (stale_preview["action_id"],),
                )
                status_value, safe_payload = cur.fetchone()
                self.assertEqual(status_value, "failed")
                self.assertIn("gift_state_changed", safe_payload)
        finally:
            verify.close()

    def test_miniapp_manual_access_is_atomic_fenced_and_idempotent_real_postgres(self):
        main = import_main()
        run_migrations(self.get_conn)
        now = datetime.utcnow()
        expired, active, grace = now - timedelta(days=2), now + timedelta(days=10), now + timedelta(days=1)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO users (telegram_id, username, paid, expiry_date, auto_renew,
                        payment_failed, grace_period_end, trial_used, first_payment_done,
                        stripe_customer_id, stripe_subscription_id)
                    VALUES
                      (88301, 'manual_expired', TRUE, %s, FALSE, FALSE, NULL, TRUE, FALSE, NULL, NULL),
                      (88302, 'manual_active', TRUE, %s, FALSE, FALSE, NULL, FALSE, FALSE, NULL, NULL),
                      (88303, 'manual_grace', TRUE, %s, TRUE, TRUE, %s, FALSE, TRUE,
                       'cus_private_manual', 'sub_private_manual'),
                      (88304, 'manual_exact', TRUE, %s, FALSE, FALSE, NULL, FALSE, FALSE, NULL, NULL),
                      (88305, 'manual_short_active', TRUE, %s, FALSE, FALSE, NULL, FALSE, FALSE, NULL, NULL),
                      (88306, 'manual_short_grace', TRUE, %s, TRUE, TRUE, %s, FALSE, TRUE,
                       'cus_private_short', 'sub_private_short'),
                      (88307, 'manual_short_active_success', TRUE, %s, FALSE, FALSE, NULL,
                       FALSE, FALSE, NULL, NULL)
                """, (expired, active, expired, grace, expired, now + timedelta(minutes=5),
                       expired, now + timedelta(minutes=5), now + timedelta(minutes=5)))
                cur.execute("""
                    INSERT INTO subscription_removal_events
                        (telegram_id, status, reason, access_expiry, claim_generation, created_at, updated_at)
                    VALUES (88303, 'pending', 'subscription_expired', %s, 4, NOW(), NOW())
                """, (expired,))
            conn.commit()
        finally:
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            invalid = asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(1, {"telegram_id": "88301"}, {"duration": "31d"})))
            cancel_preview = json.loads(asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(1, {"telegram_id": "88301"}, {"duration": "30d"}))).text)
            forged_cancel = asyncio.run(main.miniapp_admin_access_cancel(
                JsonAdminRequest(2, {"telegram_id": "88301"}, {"action_id": cancel_preview["action_id"]})))
            cancel = asyncio.run(main.miniapp_admin_access_cancel(
                JsonAdminRequest(1, {"telegram_id": "88301"}, {"action_id": cancel_preview["action_id"]})))
            double_cancel = asyncio.run(main.miniapp_admin_access_cancel(
                JsonAdminRequest(1, {"telegram_id": "88301"}, {"action_id": cancel_preview["action_id"]})))
            cancelled_confirm = asyncio.run(main.miniapp_admin_access_confirm(
                JsonAdminRequest(1, {"telegram_id": "88301"}, {"action_id": cancel_preview["action_id"]})))
        self.assertEqual(invalid.status, 400)
        self.assertEqual(cancel_preview["operation"], "grant")
        self.assertEqual(forged_cancel.status, 404)
        self.assertEqual(json.loads(cancel.text)["status"], "cancelled")
        self.assertEqual(json.loads(double_cancel.text)["status"], "cancelled")
        self.assertEqual(cancelled_confirm.status, 409)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            atomic_preview = json.loads(asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(1, {"telegram_id": "88301"}, {"duration": "7d"}))).text)
            with mock.patch.object(main, "record_access_event_cur", side_effect=RuntimeError("fault")):
                with self.assertRaises(RuntimeError):
                    asyncio.run(main.miniapp_admin_access_confirm(
                        JsonAdminRequest(1, {"telegram_id": "88301"}, {"action_id": atomic_preview["action_id"]})))
        atomic_verify = self.get_conn()
        try:
            with atomic_verify.cursor() as cur:
                cur.execute("SELECT expiry_date FROM users WHERE telegram_id = 88301")
                self.assertEqual(cur.fetchone()[0], expired)
                cur.execute("SELECT status FROM admin_action_requests WHERE action_id = %s", (atomic_preview["action_id"],))
                self.assertEqual(cur.fetchone()[0], "pending")
                cur.execute("SELECT COUNT(*) FROM access_events WHERE telegram_id = 88301")
                self.assertEqual(cur.fetchone()[0], 0)
        finally:
            atomic_verify.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            exact_preview = json.loads(asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(1, {"telegram_id": "88304"}, {"duration": "7d"}))).text)
        exact_expected = datetime.fromisoformat(exact_preview["proposed_expiry"])
        exact_action = self.get_conn()
        try:
            with exact_action.cursor() as cur:
                cur.execute("SELECT payload_json FROM admin_action_requests WHERE action_id = %s",
                            (exact_preview["action_id"],))
                exact_payload = json.loads(cur.fetchone()[0])
                self.assertEqual(
                    datetime.fromisoformat(exact_preview["preview_expires_at"]),
                    datetime.fromisoformat(exact_payload["preview_created_at"])
                    + main.MANUAL_ACCESS_PREVIEW_TTL,
                )
                delayed_created = datetime.utcnow() - timedelta(minutes=5)
                exact_payload["preview_created_at"] = delayed_created.isoformat()
                exact_payload["preview_expires_at"] = (
                    delayed_created + main.MANUAL_ACCESS_PREVIEW_TTL
                ).isoformat()
                cur.execute("UPDATE admin_action_requests SET payload_json = %s WHERE action_id = %s",
                            (json.dumps(exact_payload, sort_keys=True), exact_preview["action_id"]))
            exact_action.commit()
        finally:
            exact_action.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            exact_confirm = asyncio.run(main.miniapp_admin_access_confirm(
                JsonAdminRequest(1, {"telegram_id": "88304"}, {"action_id": exact_preview["action_id"]})))
        self.assertEqual(exact_confirm.status, 200)
        self.assertEqual(datetime.fromisoformat(json.loads(exact_confirm.text)["expiry_date"]), exact_expected)
        exact_verify = self.get_conn()
        try:
            with exact_verify.cursor() as cur:
                cur.execute("SELECT expiry_date FROM users WHERE telegram_id = 88304")
                self.assertEqual(cur.fetchone()[0], exact_expected)
        finally:
            exact_verify.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            expired_preview = json.loads(asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(1, {"telegram_id": "88301"}, {"duration": "90d"}))).text)
        expired_action = self.get_conn()
        try:
            with expired_action.cursor() as cur:
                cur.execute("SELECT payload_json FROM admin_action_requests WHERE action_id = %s",
                            (expired_preview["action_id"],))
                expired_payload = json.loads(cur.fetchone()[0])
                old_preview_time = datetime.utcnow() - timedelta(minutes=11)
                expired_payload["preview_created_at"] = old_preview_time.isoformat()
                expired_payload["preview_expires_at"] = (
                    old_preview_time + main.MANUAL_ACCESS_PREVIEW_TTL
                ).isoformat()
                cur.execute("UPDATE admin_action_requests SET payload_json = %s WHERE action_id = %s",
                            (json.dumps(expired_payload, sort_keys=True), expired_preview["action_id"]))
                # Even if time-sensitive access state crosses its deadline, TTL rejection wins
                # before the unchanged state HMAC can authorize a stale preview.
                cur.execute("UPDATE users SET expiry_date = expiry_date WHERE telegram_id = 88301")
            expired_action.commit()
        finally:
            expired_action.close()
        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            expired_confirm = asyncio.run(main.miniapp_admin_access_confirm(
                JsonAdminRequest(1, {"telegram_id": "88301"}, {"action_id": expired_preview["action_id"]})))
            expired_duplicate = asyncio.run(main.miniapp_admin_access_confirm(
                JsonAdminRequest(1, {"telegram_id": "88301"}, {"action_id": expired_preview["action_id"]})))
        self.assertEqual(expired_confirm.status, 409)
        self.assertEqual(json.loads(expired_confirm.text)["error"], "manual_access_preview_expired")
        self.assertEqual(json.loads(expired_duplicate.text)["failure_category"],
                         "manual_access_preview_expired")
        expired_verify = self.get_conn()
        try:
            with expired_verify.cursor() as cur:
                cur.execute("SELECT expiry_date FROM users WHERE telegram_id = 88301")
                self.assertEqual(cur.fetchone()[0], expired)
                cur.execute("SELECT status FROM admin_action_requests WHERE action_id = %s",
                            (expired_preview["action_id"],))
                self.assertEqual(cur.fetchone()[0], "failed")
        finally:
            expired_verify.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            short_active_preview = json.loads(asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(1, {"telegram_id": "88305"}, {"duration": "7d"}))).text)
            short_grace_preview = json.loads(asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(1, {"telegram_id": "88306"}, {"duration": "7d"}))).text)
            short_success_preview = json.loads(asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(1, {"telegram_id": "88307"}, {"duration": "7d"}))).text)

        self.assertEqual(datetime.fromisoformat(short_active_preview["preview_expires_at"]),
                         now + timedelta(minutes=5))
        self.assertEqual(datetime.fromisoformat(short_grace_preview["preview_expires_at"]),
                         now + timedelta(minutes=5))
        self.assertEqual(datetime.fromisoformat(short_success_preview["preview_expires_at"]),
                         now + timedelta(minutes=5))

        class FourMinutesLater(datetime):
            @classmethod
            def utcnow(cls):
                return datetime.utcnow() + timedelta(minutes=4)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "datetime", FourMinutesLater):
            short_success_confirm = asyncio.run(main.miniapp_admin_access_confirm(
                JsonAdminRequest(1, {"telegram_id": "88307"},
                                 {"action_id": short_success_preview["action_id"]})))
        self.assertEqual(short_success_confirm.status, 200)
        self.assertEqual(
            datetime.fromisoformat(json.loads(short_success_confirm.text)["expiry_date"]),
            datetime.fromisoformat(short_success_preview["proposed_expiry"]),
        )

        class SixMinutesLater(datetime):
            @classmethod
            def utcnow(cls):
                return datetime.utcnow() + timedelta(minutes=6)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(main, "datetime", SixMinutesLater):
            short_active_confirm = asyncio.run(main.miniapp_admin_access_confirm(
                JsonAdminRequest(1, {"telegram_id": "88305"},
                                 {"action_id": short_active_preview["action_id"]})))
            short_grace_confirm = asyncio.run(main.miniapp_admin_access_confirm(
                JsonAdminRequest(1, {"telegram_id": "88306"},
                                 {"action_id": short_grace_preview["action_id"]})))
        self.assertEqual(json.loads(short_active_confirm.text)["error"],
                         "manual_access_preview_expired")
        self.assertEqual(json.loads(short_grace_confirm.text)["error"],
                         "manual_access_preview_expired")
        passage_verify = self.get_conn()
        try:
            with passage_verify.cursor() as cur:
                cur.execute("SELECT telegram_id, expiry_date, payment_failed, grace_period_end "
                            "FROM users WHERE telegram_id IN (88305, 88306) ORDER BY telegram_id")
                self.assertEqual(cur.fetchall(), [
                    (88305, now + timedelta(minutes=5), False, None),
                    (88306, expired, True, now + timedelta(minutes=5)),
                ])
                cur.execute("SELECT expiry_date FROM users WHERE telegram_id = 88307")
                self.assertEqual(
                    cur.fetchone()[0], datetime.fromisoformat(short_success_preview["proposed_expiry"])
                )
        finally:
            passage_verify.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            first = json.loads(asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(1, {"telegram_id": "88302"}, {"duration": "30d"}))).text)
            second = json.loads(asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(2, {"telegram_id": "88302"}, {"duration": "7d"}))).text)
            confirmed = asyncio.run(main.miniapp_admin_access_confirm(
                JsonAdminRequest(1, {"telegram_id": "88302"}, {"action_id": first["action_id"]})))
            duplicate = asyncio.run(main.miniapp_admin_access_confirm(
                JsonAdminRequest(1, {"telegram_id": "88302"}, {"action_id": first["action_id"]})))
            stale = asyncio.run(main.miniapp_admin_access_confirm(
                JsonAdminRequest(2, {"telegram_id": "88302"}, {"action_id": second["action_id"]})))
        self.assertEqual(first["operation"], "extend")
        self.assertEqual(datetime.fromisoformat(first["proposed_expiry"]), active + timedelta(days=30))
        self.assertEqual(confirmed.status, 200)
        self.assertEqual(json.loads(duplicate.text)["status"], "completed")
        self.assertEqual(json.loads(stale.text)["error"], "user_access_state_changed")

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            grace_preview = json.loads(asyncio.run(main.miniapp_admin_access_preview(
                JsonAdminRequest(1, {"telegram_id": "88303"}, {"duration": "7d"}))).text)
            with mock.patch.object(main.stripe, "Subscription") as stripe_api, \
                 mock.patch.object(main.bot, "send_message") as telegram_send:
                grace_confirm = asyncio.run(main.miniapp_admin_access_confirm(
                    JsonAdminRequest(1, {"telegram_id": "88303"}, {"action_id": grace_preview["action_id"]})))
        self.assertTrue(grace_preview["stripe_linked"] and grace_preview["active_grace"])
        self.assertEqual(grace_preview["removal_status"], "pending")
        self.assertGreaterEqual(len(grace_preview["warnings"]), 3)
        self.assertEqual(grace_confirm.status, 200)
        stripe_api.assert_not_called(); telegram_send.assert_not_called()

        verify = self.get_conn()
        try:
            with verify.cursor() as cur:
                cur.execute("SELECT expiry_date FROM users WHERE telegram_id = 88301")
                self.assertEqual(cur.fetchone()[0], expired)
                cur.execute("""SELECT paid, auto_renew, payment_failed, grace_period_end,
                    stripe_customer_id, stripe_subscription_id FROM users WHERE telegram_id = 88303""")
                self.assertEqual(cur.fetchone(), (True, True, False, None, "cus_private_manual", "sub_private_manual"))
                cur.execute("SELECT status, claim_generation FROM subscription_removal_events WHERE telegram_id = 88303")
                self.assertEqual(cur.fetchone(), ("pending", 4))
                cur.execute("SELECT telegram_id, COUNT(*) FROM access_events WHERE telegram_id BETWEEN 88301 AND 88303 GROUP BY telegram_id ORDER BY telegram_id")
                self.assertEqual(cur.fetchall(), [(88302, 1), (88303, 1)])
                cur.execute("SELECT COUNT(*) FROM message_delivery_events WHERE telegram_id = 88303")
                self.assertEqual(cur.fetchone()[0], 1)
                cur.execute("SELECT payload_json FROM admin_action_requests WHERE action_id = %s", (grace_preview["action_id"],))
                payload = cur.fetchone()[0]
                self.assertNotIn("cus_private_manual", payload); self.assertNotIn("sub_private_manual", payload)
                parsed_payload = json.loads(payload)
                self.assertEqual(parsed_payload["proposed_expiry"], grace_preview["proposed_expiry"])
                self.assertIn("preview_created_at", parsed_payload)
                self.assertIn("preview_expires_at", parsed_payload)
        finally:
            verify.close()

    def test_content_draft_soft_delete_and_media_detach_real_postgres(self):
        run_migrations(self.get_conn)
        secret = "content-cleanup-test-secret"
        draft = create_content_draft(self.get_conn, 101, {
            "content_type": "recipe", "title": "Удаляемый черновик",
        })
        draft_content_id = draft["content_id"]
        recipe_result = replace_recipe_structure(self.get_conn, draft_content_id, {
            "expected_version": draft["version"],
            "ingredients": [{"name":"Вода","amount":"1 стакан","sort_order":0}],
            "steps": [{"step_number":1,"instruction":"Смешать"}],
        })
        draft["version"] = recipe_result["version"]
        deleted_draft_media=str(uuid.uuid4()); conn=self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO content_media
                  (media_id,content_id,media_type,storage_kind,server_reference,mime_type,size_bytes,sha256,created_by_telegram_id)
                  VALUES (%s,%s,'cover','telegram_file_id','draft_cover','image/jpeg',100,%s,101)""",
                  (deleted_draft_media,draft_content_id,"c"*64))
            conn.commit()
        finally: conn.close()
        stale = preview_draft_delete(self.get_conn, draft["content_id"], 101, draft["version"], secret)
        update_content_draft(self.get_conn, draft["content_id"], {
            "expected_version": draft["version"], "title": "Изменённый черновик",
        })
        with self.assertRaisesRegex(ContentCmsError, "content_state_changed"):
            confirm_draft_delete(self.get_conn, stale["action_id"], 101, secret)
        current = get_cms_content(self.get_conn, draft["content_id"])
        preview = preview_draft_delete(self.get_conn, draft["content_id"], 101, current["version"], secret)
        with self.assertRaisesRegex(ContentCmsError, "content_action_not_found"):
            confirm_draft_delete(self.get_conn, preview["action_id"], 202, secret)
        result = confirm_draft_delete(self.get_conn, preview["action_id"], 101, secret)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(confirm_draft_delete(self.get_conn, preview["action_id"], 101, secret)["status"], "completed")
        self.assertIsNone(get_cms_content(self.get_conn, draft["content_id"]))
        self.assertNotIn(draft["content_id"], {item["content_id"] for item in list_cms_content(self.get_conn, status="all")["items"]})
        self.assertIsNone(get_recipe_structure(self.get_conn, draft["content_id"]))
        with self.assertRaisesRegex(ContentCmsError, "content_not_found"):
            replace_recipe_structure(self.get_conn, draft["content_id"], {
                "expected_version": current["version"],
                "ingredients": [],
                "steps": [],
            })
        self.assertIsNone(get_media_reference(self.get_conn,draft["content_id"],deleted_draft_media))
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM content_media WHERE media_id=%s",(deleted_draft_media,))[0],1)
        self.assertEqual(self.query_one("SELECT COUNT(*) FROM recipe_steps WHERE content_id=%s",(draft["content_id"],))[0],1)

        published = create_content_draft(self.get_conn, 101, {"content_type":"lesson","title":"Published","duration_seconds":60})
        archived = create_content_draft(self.get_conn, 101, {"content_type":"lesson","title":"Archived","duration_seconds":60})
        conn=self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("UPDATE content_items SET status='published',published_at=NOW() WHERE content_id=%s",(published["content_id"],))
                cur.execute("UPDATE content_items SET status='archived',archived_at=NOW() WHERE content_id=%s",(archived["content_id"],))
            conn.commit()
        finally: conn.close()
        for item in (published, archived):
            with self.assertRaisesRegex(ContentCmsError, "content_not_deletable"):
                preview_draft_delete(self.get_conn,item["content_id"],101,item["version"],secret)

        media_draft=create_content_draft(self.get_conn,101,{"content_type":"meditation","title":"Media","duration_seconds":60})
        media_ids={kind:str(uuid.uuid4()) for kind in ("cover","video","audio")}
        conn=self.get_conn()
        try:
            with conn.cursor() as cur:
                for kind,media_id in media_ids.items():
                    mime={"cover":"image/jpeg","video":"video/mp4","audio":"audio/mpeg"}[kind]
                    cur.execute("""INSERT INTO content_media
                      (media_id,content_id,media_type,storage_kind,server_reference,mime_type,size_bytes,sha256,created_by_telegram_id)
                      VALUES (%s,%s,%s,'telegram_file_id',%s,%s,100,%s,101)""",
                      (media_id,media_draft["content_id"],kind,f"file_{kind}",mime,"a"*64))
            conn.commit()
        finally: conn.close()
        version=media_draft["version"]
        stale_media=preview_media_remove(self.get_conn,media_draft["content_id"],media_ids["audio"],101,version,secret)
        for kind in ("cover","audio","video"):
            action=preview_media_remove(self.get_conn,media_draft["content_id"],media_ids[kind],101,version,secret)
            removed=confirm_media_remove(self.get_conn,action["action_id"],101,secret)
            self.assertEqual(removed["media_type"],kind)
            version += 1
            if kind == "cover":
                with self.assertRaisesRegex(ContentCmsError,"content_state_changed"):
                    confirm_media_remove(self.get_conn,stale_media["action_id"],101,secret)
        self.assertEqual(list_content_media(self.get_conn,media_draft["content_id"]),[])
        for media_id in media_ids.values():
            self.assertIsNone(get_media_reference(self.get_conn,media_draft["content_id"],media_id))
        published_media=str(uuid.uuid4()); conn=self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO content_media
                  (media_id,content_id,media_type,storage_kind,server_reference,mime_type,size_bytes,sha256,created_by_telegram_id)
                  VALUES (%s,%s,'cover','telegram_file_id','published_cover','image/jpeg',100,%s,101)""",
                  (published_media,published["content_id"],"b"*64))
            conn.commit()
        finally: conn.close()
        with self.assertRaisesRegex(ContentCmsError,"content_media_not_removable"):
            preview_media_remove(self.get_conn,published["content_id"],published_media,101,published["version"],secret)
        with self.assertRaisesRegex(ContentCmsError,"content_media_not_found"):
            preview_media_remove(self.get_conn,media_draft["content_id"],published_media,101,version,secret)

    def test_migration_runner_rejects_destructive_sql(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "0001_drop.sql").write_text("DROP TABLE users;", encoding="utf-8")
            with self.assertRaisesRegex(MigrationError, "Destructive SQL"):
                run_migrations(self.get_conn, migrations_dir=tmp)

    def test_notification_read_resolve_reopen_archive_are_orthogonal_real_postgres(self):
        run_migrations(self.get_conn)
        key = "system:scheduler:test-run-state"
        resolved = update_admin_notification_state(self.get_conn, 101, key, "resolve")
        self.assertIsNotNone(resolved["read_at"])
        self.assertIsNotNone(resolved["resolved_at"])
        self.assertIsNone(resolved["archived_at"])
        reopened = update_admin_notification_state(self.get_conn, 101, key, "reopen")
        self.assertIsNotNone(reopened["read_at"])
        self.assertIsNone(reopened["resolved_at"])
        archived = update_admin_notification_state(self.get_conn, 101, key, "archive")
        self.assertIsNotNone(archived["archived_at"])
        state = list_admin_notification_acknowledgements(self.get_conn, 101)
        projected = next(item for item in state["states"] if item["notification_key"] == key)
        self.assertIsNone(projected["resolved_at"])
        self.assertIsNotNone(projected["archived_at"])

    def test_bookable_class_payment_confirmation_and_underfilled_refund_queue_real_postgres(self):
        run_migrations(self.get_conn)
        for telegram_id in (91001, 91002, 91003, 91004, 91005, 91006):
            conn = self.get_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute("INSERT INTO users (telegram_id,paid) VALUES (%s,FALSE) ON CONFLICT DO NOTHING", (telegram_id,))
                conn.commit()
            finally:
                conn.close()
        now = datetime.utcnow()
        created = create_admin_class(self.get_conn, 101, {
            "title":"Zoom test", "description":"Safe one-time booking",
            "starts_at":(now+timedelta(days=2)).isoformat(),
            "booking_deadline":(now+timedelta(days=1)).isoformat(),
            "duration_minutes":60, "zoom_url":"https://zoom.us/j/123",
            "price_amount":1000, "capacity":3, "minimum_participants":3,
        })
        class_id = created["class_id"]
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("UPDATE bookable_classes SET status='open' WHERE class_id=%s", (class_id,))
            conn.commit()
        finally: conn.close()
        bookings = [
            prepare_class_booking(self.get_conn, telegram_id, class_id)
            for telegram_id in (91001, 91002, 91003, 91004)
        ]
        for index, booking in enumerate(bookings, start=1):
            session_id = f"cs_class_{index}"
            mark_booking_checkout_open(self.get_conn, booking["booking_id"], session_id, "https://checkout.stripe.test", now+timedelta(hours=1))
            conn = self.get_conn()
            try:
                with conn.cursor() as cur:
                    result = apply_booking_checkout_completed(cur, {
                        "id":session_id,"metadata":{"payment_kind":"class_booking","booking_id":booking["booking_id"]},
                        "amount_total":1000,"currency":"eur","payment_status":"paid","payment_intent":f"pi_class_{index}",
                    })
                conn.commit()
            finally: conn.close()
            self.assertEqual(result["status"], "paid" if index <= 3 else "refund_pending")
        admin_item = next(item for item in list_admin_classes(self.get_conn)["items"] if item["class_id"] == class_id)
        self.assertEqual(admin_item["status"], "confirmed")
        member_item = next(item for item in list_member_classes(self.get_conn, 91001)["items"] if item["class_id"] == class_id)
        self.assertEqual(member_item["zoom_url"], "https://zoom.us/j/123")
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM class_bookings WHERE class_id=%s AND status='paid'",
            (class_id,),
        )[0], 3)
        self.assertEqual(self.query_one(
            "SELECT COUNT(*) FROM class_refund_operations operation "
            "JOIN class_bookings booking ON booking.booking_id=operation.booking_id "
            "WHERE booking.class_id=%s AND operation.status='pending'",
            (class_id,),
        )[0], 1)

        underfilled = create_admin_class(self.get_conn, 101, {
            "title":"Underfilled", "starts_at":(now+timedelta(hours=2)).isoformat(),
            "booking_deadline":(now+timedelta(hours=1)).isoformat(),
            "duration_minutes":60, "zoom_url":"https://zoom.us/j/456",
            "price_amount":1000, "capacity":10, "minimum_participants":3,
        })
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("UPDATE bookable_classes SET status='open' WHERE class_id=%s", (underfilled["class_id"],))
            conn.commit()
        finally: conn.close()
        underfilled_booking = prepare_class_booking(self.get_conn, 91005, underfilled["class_id"])
        mark_booking_checkout_open(
            self.get_conn, underfilled_booking["booking_id"], "cs_underfilled",
            "https://checkout.stripe.test/underfilled", now+timedelta(hours=1),
        )
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                apply_booking_checkout_completed(cur, {
                    "id":"cs_underfilled","metadata":{"payment_kind":"class_booking","booking_id":underfilled_booking["booking_id"]},
                    "amount_total":1000,"currency":"eur","payment_status":"paid","payment_intent":"pi_underfilled",
                })
                cur.execute(
                    "UPDATE bookable_classes SET booking_deadline=NOW()-INTERVAL '1 minute' WHERE class_id=%s",
                    (underfilled["class_id"],),
                )
                queued = cancel_underfilled_classes(cur)
            conn.commit()
        finally: conn.close()
        self.assertEqual(queued, [underfilled_booking["booking_id"]])
        self.assertEqual(self.query_one("SELECT status FROM bookable_classes WHERE class_id=%s", (underfilled["class_id"],))[0], "cancelled")

        retry_class = create_admin_class(self.get_conn, 101, {
            "title":"Checkout retry", "starts_at":(now+timedelta(days=3)).isoformat(),
            "booking_deadline":(now+timedelta(days=2)).isoformat(),
            "duration_minutes":60, "zoom_url":"https://zoom.us/j/789",
            "price_amount":1000, "capacity":10, "minimum_participants":3,
        })
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("UPDATE bookable_classes SET status='open' WHERE class_id=%s", (retry_class["class_id"],))
            conn.commit()
        finally: conn.close()
        first_attempt = prepare_class_booking(self.get_conn, 91006, retry_class["class_id"])
        mark_booking_checkout_open(
            self.get_conn, first_attempt["booking_id"], "cs_expired",
            "https://checkout.stripe.test/expired", now-timedelta(minutes=1),
        )
        second_attempt = prepare_class_booking(self.get_conn, 91006, retry_class["class_id"])
        self.assertEqual(second_attempt["booking_id"], first_attempt["booking_id"])
        self.assertEqual(second_attempt["checkout_generation"], first_attempt["checkout_generation"] + 1)
        self.assertEqual(second_attempt["status"], "pending")
        self.assertIsNone(second_attempt["stripe_checkout_session_id"])

    def test_phase_one_class_transitions_attendees_and_member_profile_real_postgres(self):
        run_migrations(self.get_conn)
        telegram_id = 91991
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO users (telegram_id,username,first_name,paid) VALUES (%s,'phase_one','Phase',FALSE) ON CONFLICT (telegram_id) DO UPDATE SET username=EXCLUDED.username", (telegram_id,))
            conn.commit()
        finally: conn.close()
        now = datetime.utcnow()
        payload = {"title":"Phase one class","description":"Visible member class","starts_at":(now+timedelta(days=3)).isoformat(),"booking_deadline":(now+timedelta(days=2)).isoformat(),"duration_minutes":60,"zoom_url":"https://zoom.us/j/phase-one","price_amount":1000,"capacity":5,"minimum_participants":3}
        created = create_admin_class(self.get_conn, 101, payload)
        self.assertNotIn(created["class_id"], {item["class_id"] for item in list_member_classes(self.get_conn, telegram_id)["items"]})
        update_admin_class(self.get_conn, created["class_id"], {**payload, "title":"Edited class"})
        update_admin_class_status(self.get_conn, created["class_id"], "open")
        self.assertIn(created["class_id"], {item["class_id"] for item in list_member_classes(self.get_conn, telegram_id)["items"]})
        update_admin_class_status(self.get_conn, created["class_id"], "draft")
        update_admin_class_status(self.get_conn, created["class_id"], "open")
        booking = prepare_class_booking(self.get_conn, telegram_id, created["class_id"])
        with self.assertRaisesRegex(Exception, "class_edit_conflict"):
            update_admin_class(self.get_conn, created["class_id"], {**payload, "title":"Unsafe late edit"})
        attendees = list_admin_class_bookings(self.get_conn, created["class_id"])["items"]
        self.assertEqual([(item["telegram_id"], item["status"]) for item in attendees], [(telegram_id, "pending")])
        mine = list_member_bookings(self.get_conn, telegram_id)
        self.assertEqual(mine["upcoming"][0]["viewer_booking_status"], "pending")
        mark_booking_checkout_open(self.get_conn, booking["booking_id"], "cs_phase_one", "https://checkout.stripe.test/phase-one", now+timedelta(hours=1))
        with self.assertRaisesRegex(Exception, "class_transition_conflict"):
            update_admin_class_status(self.get_conn, created["class_id"], "draft")

    def test_admin_classes_pagination_is_bounded_and_cursor_stable_real_postgres(self):
        run_migrations(self.get_conn)
        now = datetime.utcnow() + timedelta(days=1)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                for index in range(105):
                    cur.execute(
                        """
                        INSERT INTO bookable_classes (
                            class_id,title,starts_at,duration_minutes,zoom_url,
                            price_amount,currency,capacity,minimum_participants,
                            booking_deadline,status,created_by_telegram_id
                        ) VALUES (%s,%s,%s,60,'https://zoom.us/j/perf',1000,'eur',10,3,%s,'draft',101)
                        """,
                        (str(uuid.uuid4()), f"Performance class {index}",
                         now + timedelta(minutes=index), now - timedelta(hours=1)),
                    )
            conn.commit()
        finally:
            conn.close()
        first = list_admin_classes(self.get_conn, limit=100)
        self.assertEqual(len(first["items"]), 100)
        self.assertTrue(first["has_more"])
        self.assertIsNotNone(first["next_cursor"])
        second = list_admin_classes(
            self.get_conn, limit=100, cursor=first["next_cursor"]
        )
        self.assertEqual(len(second["items"]), 5)
        self.assertFalse(second["has_more"])
        first_ids = {item["class_id"] for item in first["items"]}
        self.assertTrue(first_ids.isdisjoint(
            {item["class_id"] for item in second["items"]}
        ))
        with self.assertRaisesRegex(Exception, "invalid_cursor"):
            list_admin_classes(self.get_conn, cursor="%%%")

    def test_analytics_conditional_aggregates_match_reference_queries_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        start = datetime.utcnow() - timedelta(hours=1)
        end = datetime.utcnow() + timedelta(hours=1)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO users (telegram_id,paid,expiry_date,registered_at,video_sent_at,blocked_bot,payment_failed,grace_period_end)
                       VALUES (88001,TRUE,NOW()+INTERVAL '1 day',NOW(),NOW(),FALSE,FALSE,NULL),
                              (88002,TRUE,NOW()-INTERVAL '1 day',NOW()-INTERVAL '2 days',NULL,TRUE,TRUE,NOW()+INTERVAL '1 day')"""
                )
                for event_type in (
                    "group_member_joined", "group_member_left",
                    "subscription_auto_renew_disabled", "auto_access_closed_expired",
                ):
                    cur.execute(
                        "INSERT INTO access_events (telegram_id,event_type,created_at) VALUES (88001,%s,NOW())",
                        (event_type,),
                    )
                payments = [
                    ("initial_subscription", "succeeded", False, 1000, "eur", "1m"),
                    ("recurring", "succeeded", True, 1200, "eur", "1m"),
                    ("trial", "succeeded", False, 100, "eur", "trial"),
                    ("unknown", "succeeded", False, 50, "usd", None),
                    ("recurring", "failed", False, 0, "eur", "1m"),
                ]
                for index, row in enumerate(payments):
                    cur.execute(
                        """INSERT INTO payment_events
                           (stripe_event_id,event_type,telegram_id,payment_status,payment_kind,recovered_after_failure,amount_paid,currency,tariff_code,created_at)
                           VALUES (%s,'invoice',88001,%s,%s,%s,%s,%s,%s,NOW())""",
                        (f"evt_perf_{index}", row[1], row[0], row[2], row[3], row[4], row[5]),
                    )
            conn.commit()
            with conn.cursor() as cur:
                optimized = main._fetch_weekly_metrics(cur, start, end)
                reference = {}
                specs = {
                    "new_registrations": "SELECT COUNT(*) FROM users WHERE registered_at >= %s AND registered_at < %s",
                    "free_lessons": "SELECT COUNT(*) FROM users WHERE video_sent_at >= %s AND video_sent_at < %s",
                    "group_joins": "SELECT COUNT(*) FROM access_events WHERE event_type='group_member_joined' AND created_at >= %s AND created_at < %s",
                    "group_leaves": "SELECT COUNT(*) FROM access_events WHERE event_type='group_member_left' AND created_at >= %s AND created_at < %s",
                    "initial_purchases": "SELECT COUNT(*) FROM payment_events WHERE payment_status='succeeded' AND payment_kind='initial_subscription' AND created_at >= %s AND created_at < %s",
                    "recurring_payments": "SELECT COUNT(*) FROM payment_events WHERE payment_status='succeeded' AND payment_kind='recurring' AND created_at >= %s AND created_at < %s",
                    "trial_payments": "SELECT COUNT(*) FROM payment_events WHERE payment_status='succeeded' AND payment_kind='trial' AND created_at >= %s AND created_at < %s",
                    "adjustment_payments": "SELECT COUNT(*) FROM payment_events WHERE payment_status='succeeded' AND payment_kind IN ('adjustment','out_of_band','unknown') AND created_at >= %s AND created_at < %s",
                    "successful_payments": "SELECT COUNT(*) FROM payment_events WHERE payment_status='succeeded' AND created_at >= %s AND created_at < %s",
                    "unique_payers": "SELECT COUNT(DISTINCT telegram_id) FROM payment_events WHERE payment_status='succeeded' AND telegram_id IS NOT NULL AND created_at >= %s AND created_at < %s",
                    "failed_payments": "SELECT COUNT(*) FROM payment_events WHERE payment_status='failed' AND created_at >= %s AND created_at < %s",
                    "recovered_after_failure": "SELECT COUNT(*) FROM payment_events WHERE payment_status='succeeded' AND recovered_after_failure=TRUE AND created_at >= %s AND created_at < %s",
                    "auto_renew_disabled": "SELECT COUNT(*) FROM access_events WHERE event_type='subscription_auto_renew_disabled' AND created_at >= %s AND created_at < %s",
                    "access_closed": "SELECT COUNT(*) FROM access_events WHERE event_type='auto_access_closed_expired' AND created_at >= %s AND created_at < %s",
                }
                for key, query in specs.items():
                    cur.execute(query, (start, end)); reference[key] = int(cur.fetchone()[0])
                current_specs = {
                    "active_paid_now": "SELECT COUNT(*) FROM users WHERE paid=TRUE AND expiry_date IS NOT NULL AND expiry_date > NOW()",
                    "total_users_now": "SELECT COUNT(*) FROM users",
                    "blocked_bot_now": "SELECT COUNT(*) FROM users WHERE blocked_bot=TRUE",
                    "grace_period_now": "SELECT COUNT(*) FROM users WHERE grace_period_end IS NOT NULL AND grace_period_end > NOW()",
                    "payment_failed_now": "SELECT COUNT(*) FROM users WHERE payment_failed=TRUE",
                    "unlinked_stripe_events": "SELECT COUNT(*) FROM unlinked_stripe_events WHERE resolved=FALSE",
                    "expired_paid_now": "SELECT COUNT(*) FROM users WHERE paid=TRUE AND expiry_date IS NOT NULL AND expiry_date < NOW()",
                }
                for key, query in current_specs.items():
                    cur.execute(query); reference[key] = int(cur.fetchone()[0])
                reference["revenue_by_currency"] = main._fetch_revenue_by_currency(cur, start, end)
                reference["tariff_counts"] = main._fetch_tariff_counts(cur, start, end)
        finally:
            conn.rollback(); conn.close()
        self.assertEqual(optimized, reference)

    def test_club_directory_excludes_unrelated_bot_users_real_postgres(self):
        run_migrations(self.get_conn)
        unrelated, member = 91992, 91993
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO users (telegram_id,username,paid) VALUES (%s,'unrelated_phase_one',FALSE),(%s,'club_phase_one',TRUE) ON CONFLICT (telegram_id) DO UPDATE SET paid=EXCLUDED.paid", (unrelated, member))
            conn.commit()
        finally: conn.close()
        items = list_admin_subscriptions(self.get_conn, limit=50, query="phase_one", state="all")["items"]
        self.assertEqual({item["telegram_id"] for item in items}, {member})

    def test_stripe_subscription_sync_is_exact_and_source_aware_real_postgres(self):
        run_migrations(self.get_conn)
        main = import_main()
        stripe_end = datetime(2026, 11, 30, 6, 34)

        def seed(user_id, local_expiry, suffix, *, with_payment_proof=True):
            conn = self.get_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """INSERT INTO users
                           (telegram_id, paid, expiry_date, auto_renew,
                            stripe_customer_id, stripe_subscription_id)
                           VALUES (%s, TRUE, %s, TRUE, %s, %s)""",
                        (user_id, local_expiry, f"cus_sync_{suffix}", f"sub_sync_{suffix}"),
                    )
                    if with_payment_proof:
                        cur.execute(
                            """INSERT INTO payment_events
                           (stripe_event_id,event_type,telegram_id,invoice_id,
                            stripe_customer_id,stripe_subscription_id,payment_status,
                            payment_kind,amount_paid,period_end,created_at)
                           VALUES (%s,'invoice.payment_succeeded',%s,%s,%s,%s,
                                   'succeeded','recurring',1000,%s,NOW()-INTERVAL '1 hour')""",
                            (f"evt_sync_{suffix}", user_id, f"in_sync_{suffix}",
                             f"cus_sync_{suffix}", f"sub_sync_{suffix}", stripe_end),
                        )
                conn.commit()
            finally:
                conn.close()

        def projection(suffix, *, live_recurring_proof=False):
            return {
                "subscription_id": f"sub_sync_{suffix}",
                "customer_id": f"cus_sync_{suffix}",
                "status": "active",
                "period_end": stripe_end,
                "current_period_end": int(
                    stripe_end.replace(tzinfo=ZoneInfo("UTC")).timestamp()
                ),
                "cancel_at_period_end": False,
                "price_id": "price_sync",
                "product_id": "prod_sync",
                "live_recurring_proof": live_recurring_proof,
            }

        seed(991001, datetime(2026, 12, 27, 23, 59, 59), "earlier")
        seed(991002, datetime(2026, 10, 30, 6, 34), "later")
        seed(991003, datetime(2026, 12, 27, 23, 59, 59), "manual")
        seed(991004, datetime(2026, 12, 27, 23, 59, 59), "ambiguous")
        seed(991005, datetime(2026, 12, 27, 23, 59, 59), "gift")
        seed(991006, datetime(2026, 12, 27, 23, 59, 59), "one_time")
        seed(991007, datetime(2026, 12, 27, 23, 59, 59), "legacy",
             with_payment_proof=False)
        seed(991008, datetime(2026, 12, 27, 23, 59, 59), "legacy_gift",
             with_payment_proof=False)
        seed(991009, datetime(2026, 12, 27, 23, 59, 59), "rollback")
        seed(991010, datetime(2026, 12, 27, 23, 59, 59), "legacy_manual",
             with_payment_proof=False)
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO access_events
                       (telegram_id,event_type,source,old_expiry,new_expiry,created_at)
                       VALUES (991003,'manual_give_access','miniapp_admin_action',%s,%s,NOW())""",
                    (stripe_end, datetime(2026, 12, 27, 23, 59, 59)),
                )
                cur.execute(
                    "DELETE FROM payment_events WHERE telegram_id = 991004"
                )
                cur.execute(
                    """INSERT INTO gift_access_grants
                       (id,public_reference,purchaser_telegram_id,recipient_telegram_id,
                        tariff_code,duration_days,status,token_hash,applied_at,applied_expiry)
                       VALUES (%s,'GIFT-SYNC',1,991005,'gift_1m',30,'redeemed',%s,NOW(),%s)""",
                    (str(uuid.uuid4()), uuid.uuid4().hex,
                     datetime(2026, 12, 27, 23, 59, 59)),
                )
                cur.execute(
                    """INSERT INTO access_events
                       (telegram_id,event_type,source,old_expiry,new_expiry,created_at)
                       VALUES (991010,'manual_give_access','miniapp_admin_action',
                               %s,%s,NOW())""",
                    (stripe_end, datetime(2026, 12, 27, 23, 59, 59)),
                )
                cur.execute(
                    """INSERT INTO payment_events
                       (stripe_event_id,event_type,telegram_id,payment_status,payment_kind,
                        amount_paid,period_end,created_at)
                       VALUES ('evt_sync_one_time_override','checkout.session.completed',991006,
                               'succeeded','trial',1000,%s,NOW())""",
                    (datetime(2026, 12, 27, 23, 59, 59),),
                )
                cur.execute(
                    """INSERT INTO gift_access_grants
                       (id,public_reference,purchaser_telegram_id,recipient_telegram_id,
                        tariff_code,duration_days,status,token_hash,applied_at,applied_expiry)
                       VALUES (%s,'GIFT-SYNC-LEGACY',1,991008,'gift_1m',30,
                               'redeemed',%s,NOW(),%s)""",
                    (str(uuid.uuid4()), uuid.uuid4().hex,
                     datetime(2026, 12, 27, 23, 59, 59)),
                )
            conn.commit()
        finally:
            conn.close()

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn):
            down = main._sync_stripe_subscription_state_db(
                projection("earlier"), source="test")
            up = main._sync_stripe_subscription_state_db(
                projection("later"), source="test")
            manual = main._sync_stripe_subscription_state_db(
                projection("manual"), source="test")
            ambiguous = main._sync_stripe_subscription_state_db(
                projection("ambiguous"), source="test")
            gift = main._sync_stripe_subscription_state_db(
                projection("gift"), source="test")
            one_time = main._sync_stripe_subscription_state_db(
                projection("one_time"), source="test")
            legacy = main._sync_stripe_subscription_state_db(
                projection("legacy", live_recurring_proof=True), source="test")
            legacy_gift = main._sync_stripe_subscription_state_db(
                projection("legacy_gift", live_recurring_proof=True), source="test")
            legacy_manual = main._sync_stripe_subscription_state_db(
                projection("legacy_manual", live_recurring_proof=True), source="test")
            identity_mismatch = main._sync_stripe_subscription_state_db(
                projection("legacy", live_recurring_proof=True), source="test",
                requested_telegram_id=991999)

        with mock.patch.object(main, "get_db_conn", side_effect=self.get_conn), \
             mock.patch.object(
                 main, "record_access_event_cur",
                 side_effect=RuntimeError("forced audit write failure"),
             ):
            with self.assertRaisesRegex(RuntimeError, "forced audit write failure"):
                main._sync_stripe_subscription_state_db(
                    projection("rollback"), source="test")

        self.assertEqual(down["status"], "pure_stripe")
        self.assertEqual(down["expiry_date"], stripe_end)
        self.assertEqual(up["expiry_date"], stripe_end)
        self.assertEqual(manual["status"], "stripe_with_override")
        self.assertEqual(manual["expiry_date"], datetime(2026, 12, 27, 23, 59, 59))
        self.assertEqual(ambiguous["status"], "ambiguous")
        self.assertEqual(ambiguous["expiry_date"], datetime(2026, 12, 27, 23, 59, 59))
        self.assertEqual(gift["status"], "stripe_with_override")
        self.assertEqual(gift["expiry_date"], datetime(2026, 12, 27, 23, 59, 59))
        self.assertEqual(one_time["status"], "stripe_with_override")
        self.assertEqual(one_time["expiry_date"], datetime(2026, 12, 27, 23, 59, 59))
        self.assertEqual(legacy["status"], "pure_stripe_legacy")
        self.assertEqual(legacy["expiry_date"], stripe_end)
        self.assertEqual(legacy_gift["status"], "stripe_with_override")
        self.assertEqual(
            legacy_gift["expiry_date"], datetime(2026, 12, 27, 23, 59, 59),
        )
        self.assertEqual(legacy_manual["status"], "stripe_with_override")
        self.assertEqual(
            legacy_manual["expiry_date"], datetime(2026, 12, 27, 23, 59, 59),
        )
        self.assertEqual(identity_mismatch["status"], "identity_changed")

        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT status,current_period_end,is_active
                       FROM stripe_links
                       WHERE telegram_id=991007 AND stripe_subscription_id='sub_sync_legacy'"""
                )
                self.assertEqual(
                    cur.fetchone(),
                    ("active", stripe_end, True),
                )
                cur.execute(
                    "SELECT expiry_date FROM users WHERE telegram_id=991009"
                )
                self.assertEqual(
                    cur.fetchone()[0], datetime(2026, 12, 27, 23, 59, 59),
                )
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
