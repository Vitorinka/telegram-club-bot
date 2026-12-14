import hashlib
import logging
import re
import time
from pathlib import Path


MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
MIGRATION_ID_RE = re.compile(r"^(\d{4}_[a-z0-9_]+)\.sql$")
MIGRATION_LOCK_KEY = "telegram_club_bot:schema_migrations"
DESTRUCTIVE_SQL_RE = re.compile(
    r"\b(DROP\s+TABLE|DROP\s+SCHEMA|TRUNCATE|ALTER\s+TABLE\s+\S+\s+DROP\s+COLUMN|DELETE\s+FROM\s+(?!checkout_retry_events|checkout_sessions))\b",
    re.IGNORECASE,
)

MIGRATION_BASELINE_REQUIREMENTS = {
    "0001_initial_schema": {
        "tables": (
            "users",
            "stripe_events",
            "access_events",
            "stripe_links",
            "unlinked_stripe_events",
            "payment_events",
            "weekly_report_runs",
            "system_settings",
        ),
        "columns": {
            "users": (
                "id",
                "telegram_id",
                "paid",
                "expiry_date",
                "stripe_subscription_id",
                "stripe_customer_id",
                "reminder_sent",
                "payment_failed",
                "payment_failed_at",
                "last_payment_succeeded_at",
                "grace_period_end",
                "auto_renew",
                "trial_used",
                "first_payment_done",
                "registered_at",
                "blocked_bot",
                "video_sent",
                "video_sent_at",
                "feedback_sent",
                "feedback_sent_at",
                "feedback_received",
                "username",
                "first_name",
                "last_name",
                "profile_updated_at",
                "last_successful_invoice_created_at",
                "last_subscription_state_event_created_at",
                "last_payment_failure_event_created_at",
                "manual_sync_at",
            ),
            "stripe_events": ("event_id", "processed", "processed_at", "event_created_at", "event_type", "object_id"),
            "access_events": (
                "id",
                "telegram_id",
                "event_type",
                "source",
                "old_expiry",
                "new_expiry",
                "stripe_event_id",
                "stripe_subscription_id",
                "notes",
                "created_at",
            ),
            "stripe_links": (
                "id",
                "telegram_id",
                "stripe_customer_id",
                "stripe_subscription_id",
                "customer_email",
                "status",
                "current_period_end",
                "is_active",
                "source",
                "created_at",
                "updated_at",
            ),
            "unlinked_stripe_events": (
                "id",
                "event_id",
                "event_type",
                "invoice_id",
                "stripe_customer_id",
                "stripe_subscription_id",
                "customer_email",
                "amount_paid",
                "currency",
                "billing_reason",
                "period_end",
                "raw_summary",
                "resolved",
                "resolved_by",
                "resolved_telegram_id",
                "resolved_at",
                "created_at",
            ),
            "payment_events": (
                "id",
                "stripe_event_id",
                "event_type",
                "telegram_id",
                "invoice_id",
                "checkout_session_id",
                "stripe_customer_id",
                "stripe_subscription_id",
                "payment_status",
                "payment_kind",
                "billing_reason",
                "tariff_code",
                "amount_paid",
                "amount_due",
                "currency",
                "period_start",
                "period_end",
                "recovered_after_failure",
                "created_at",
            ),
            "weekly_report_runs": (
                "report_key",
                "period_start",
                "period_end",
                "status",
                "sent_admin_ids",
                "created_at",
                "updated_at",
                "completed_at",
                "error_text",
            ),
            "system_settings": ("key", "value_text", "created_at", "updated_at"),
        },
        "indexes": (
            "payment_events_created_at_idx",
            "payment_events_telegram_id_idx",
            "payment_events_status_kind_idx",
        ),
    },
    "0002_checkout_and_hardening_tables": {
        "tables": (
            "checkout_sessions",
            "checkout_retry_events",
            "trial_redemptions",
            "admin_action_requests",
            "scheduled_job_runs",
            "message_delivery_events",
            "subscription_removal_events",
            "bot_invite_links",
            "admin_alerts",
        ),
        "columns": {
            "checkout_sessions": (
                "id",
                "telegram_id",
                "tariff_code",
                "mode",
                "stripe_session_id",
                "stripe_customer_id",
                "stripe_subscription_id",
                "idempotency_key",
                "checkout_url",
                "status",
                "expires_at",
                "created_at",
                "updated_at",
                "completed_at",
                "last_error",
            ),
            "checkout_retry_events": (
                "id",
                "telegram_id",
                "tariff_code",
                "username",
                "first_name",
                "last_name",
                "attempt_at",
                "last_admin_alert_at",
                "resolved_at",
                "resolved_source",
            ),
            "trial_redemptions": ("telegram_id", "stripe_event_id", "checkout_session_id", "redeemed_at"),
            "admin_action_requests": ("action_id", "admin_id", "action_type", "payload_json", "status", "created_at", "expires_at", "completed_at"),
            "scheduled_job_runs": (
                "job_key",
                "job_name",
                "schedule_slot",
                "status",
                "owner_id",
                "lease_until",
                "started_at",
                "updated_at",
                "completed_at",
                "error_text",
            ),
            "message_delivery_events": (
                "delivery_key",
                "telegram_id",
                "delivery_type",
                "status",
                "attempt_count",
                "claimed_at",
                "lease_until",
                "sent_at",
                "next_attempt_at",
                "payload_json",
                "invite_link",
                "last_error",
            ),
            "subscription_removal_events": (
                "telegram_id",
                "status",
                "reason",
                "owner_id",
                "claimed_at",
                "lease_until",
                "telegram_removed_at",
                "db_finalized_at",
                "admin_notified_at",
                "attempt_count",
                "last_error",
                "revoke_started_at",
                "created_at",
                "updated_at",
            ),
            "bot_invite_links": ("invite_link", "source", "telegram_id", "status", "created_at", "expires_at", "revoked_at"),
            "admin_alerts": ("id", "alert_key", "severity", "text", "status", "delivered_admin_ids", "created_at", "updated_at"),
        },
        "indexes": ("checkout_sessions_one_open_tariff", "checkout_retry_events_user_attempt_idx"),
    },
    "0003_stripe_identity_guards": {
        "tables": ("stripe_identity_conflicts",),
        "columns": {
            "stripe_identity_conflicts": (
                "id",
                "conflict_type",
                "stripe_id",
                "telegram_ids",
                "details",
                "resolved",
                "created_at",
                "updated_at",
            ),
        },
        "indexes": (
            "stripe_identity_conflicts_active_unique",
            "users_unique_stripe_subscription",
            "users_unique_stripe_customer",
            "stripe_links_unique_subscription_user",
        ),
        "requires_stripe_identity_clean": True,
    },
    "0004_postgres_fsm_storage": {
        "tables": ("aiogram_fsm_states",),
        "columns": {
            "aiogram_fsm_states": (
                "bot_id",
                "chat_id",
                "user_id",
                "thread_id",
                "business_connection_id",
                "destiny",
                "state",
                "data_json",
                "created_at",
                "updated_at",
            ),
        },
        "indexes": ("aiogram_fsm_states_updated_at_idx",),
    },
    "0005_failed_subscription_terminations": {
        "tables": ("failed_subscription_terminations",),
        "columns": {
            "failed_subscription_terminations": (
                "operation_id", "telegram_id", "stripe_subscription_id", "failed_invoice_id",
                "reason", "status", "owner_id", "claim_generation", "lease_until",
                "access_expiry", "stripe_cancelled_at", "collection_stopped_at", "telegram_banned_at",
                "telegram_removed_at", "db_finalized_at", "completed_at", "attempt_count",
                "last_error_category", "created_at", "updated_at",
                "failure_cycle_started_at",
            ),
        },
        "indexes": (
            "failed_subscription_terminations_due_idx",
            "failed_subscription_terminations_subscription_cycle_uidx",
            "failed_subscription_terminations_user_idx",
        ),
    },
    "0005_gift_access": {
        "tables": ("gift_access_grants", "gift_certificate_templates", "gift_access_events"),
        "columns": {
            "gift_access_grants": (
                "id",
                "public_reference",
                "purchaser_telegram_id",
                "recipient_telegram_id",
                "recipient_name",
                "sender_name",
                "gift_message",
                "tariff_code",
                "duration_days",
                "status",
                "token_hash",
                "token_version",
                "stripe_session_id",
                "stripe_payment_intent_id",
                "checkout_url",
                "checkout_expires_at",
                "amount_total",
                "currency",
                "paid_at",
                "reserved_at",
                "redeemed_at",
                "applied_at",
                "applied_expiry",
                "refunded_at",
                "cancelled_at",
                "created_at",
                "updated_at",
                "last_error",
                "last_error_category",
            ),
            "gift_certificate_templates": (
                "tariff_code",
                "file_id",
                "uploaded_by",
                "active",
                "created_at",
                "updated_at",
            ),
            "gift_access_events": (
                "id",
                "gift_id",
                "public_reference",
                "telegram_id",
                "event_type",
                "source",
                "notes",
                "created_at",
            ),
        },
        "indexes": (
            "gift_access_grants_checkout_open_idx",
            "gift_access_grants_purchaser_idx",
            "gift_access_grants_recipient_idx",
            "gift_access_grants_status_idx",
            "gift_access_events_gift_idx",
            "gift_access_events_public_reference_idx",
        ),
    },
    "0006_payment_integrity_guards": {
        "indexes": {
            "payment_events_unique_stripe_event_id": {
                "table": "payment_events",
                "columns": ("stripe_event_id",),
                "unique": True,
                "predicate": "stripe_event_id IS NOT NULL",
            },
            "checkout_sessions_unique_stripe_session_id": {
                "table": "checkout_sessions",
                "columns": ("stripe_session_id",),
                "unique": True,
                "predicate": "stripe_session_id IS NOT NULL",
            },
            "checkout_sessions_unique_idempotency_key": {
                "table": "checkout_sessions",
                "columns": ("idempotency_key",),
                "unique": True,
                "predicate": "idempotency_key IS NOT NULL",
            },
            "users_unique_stripe_subscription": {
                "table": "users",
                "columns": ("stripe_subscription_id",),
                "unique": True,
                "predicate": "stripe_subscription_id IS NOT NULL",
            },
            "users_unique_stripe_customer": {
                "table": "users",
                "columns": ("stripe_customer_id",),
                "unique": True,
                "predicate": "stripe_customer_id IS NOT NULL",
            },
            "stripe_links_unique_subscription_user": {
                "table": "stripe_links",
                "columns": ("stripe_subscription_id",),
                "unique": True,
                "predicate": "stripe_subscription_id IS NOT NULL",
            },
        },
        "requires_payment_integrity_clean": True,
    },
    "0007_subscription_refund_reconciliation": {
        "tables": ("subscription_refund_reconciliations", "subscription_refund_events"),
        "columns": {
            "subscription_refund_reconciliations": (
                "id",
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
                "amount_refunded",
                "original_amount",
                "currency",
                "refund_status",
                "is_full_refund",
                "reconciliation_result",
                "review_reason",
                "access_revoked_at",
                "created_at",
                "updated_at",
            ),
            "subscription_refund_events": (
                "id",
                "reconciliation_id",
                "stripe_event_id",
                "event_type",
                "created_at",
            ),
        },
        "indexes": {
            "subscription_refund_reconciliations_unique_key": {
                "table": "subscription_refund_reconciliations",
                "columns": ("reconciliation_key",),
                "unique": True,
                "predicate": None,
            },
            "subscription_refund_reconciliations_unique_refund_id": {
                "table": "subscription_refund_reconciliations",
                "columns": ("refund_id",),
                "unique": True,
                "predicate": "refund_id IS NOT NULL",
            },
            "srr_unique_refund_payment_revoke": {
                "table": "subscription_refund_reconciliations",
                "columns": ("original_payment_event_id",),
                "unique": True,
                "predicate": "original_payment_event_id IS NOT NULL AND reconciliation_result = 'access_revoked'",
            },
            "subscription_refund_events_unique_stripe_event_id": {
                "table": "subscription_refund_events",
                "columns": ("stripe_event_id",),
                "unique": True,
                "predicate": None,
            },
        },
    },
    "0008_stripe_event_claim_fencing": {
        "tables": ("stripe_events",),
        "columns": {
            "stripe_events": ("claim_generation",),
        },
    },
    "0009_message_delivery_claim_fencing": {
        "tables": ("message_delivery_events",),
        "columns": {
            "message_delivery_events": ("claim_generation",),
        },
    },
    "0010_message_delivery_due_indexes": {
        "tables": ("message_delivery_events",),
        "indexes": (
            "message_delivery_events_pending_failed_due_idx",
            "message_delivery_events_processing_lease_idx",
        ),
    },
    "0011_core_safety_check_constraints": {
        "tables": ("message_delivery_events", "stripe_events", "payment_events"),
        "constraints": {
            "message_delivery_events_status_check": {
                "table": "message_delivery_events",
                "definition_contains": (
                    "status", "pending", "processing", "failed", "sent",
                    "cancelled", "permanently_failed",
                ),
            },
            "message_delivery_events_claim_generation_nonnegative_check": {
                "table": "message_delivery_events",
                "definition_contains": ("claim_generation", ">=", "0"),
            },
            "message_delivery_events_attempt_count_nonnegative_check": {
                "table": "message_delivery_events",
                "definition_contains": ("attempt_count", "is null", ">=", "0"),
            },
            "message_delivery_events_processing_lease_check": {
                "table": "message_delivery_events",
                "definition_contains": ("status", "processing", "lease_until", "is not null"),
            },
            "message_delivery_events_sent_timestamp_check": {
                "table": "message_delivery_events",
                "definition_contains": ("status", "sent", "sent_at", "is not null"),
            },
            "stripe_events_claim_generation_nonnegative_check": {
                "table": "stripe_events",
                "definition_contains": ("claim_generation", ">=", "0"),
            },
            "stripe_events_processed_timestamp_check": {
                "table": "stripe_events",
                "definition_contains": ("processed", "is not true", "processed_at", "is not null"),
            },
            "payment_events_payment_status_check": {
                "table": "payment_events",
                "definition_contains": ("payment_status", "succeeded", "failed"),
            },
        },
    },
    "0012_validate_core_safety_check_constraints": {
        "tables": ("message_delivery_events", "stripe_events", "payment_events"),
        "constraints": {
            constraint_name: {**spec, "validated": True}
            for constraint_name, spec in {
                "message_delivery_events_status_check": {
                    "table": "message_delivery_events",
                    "definition_contains": (
                        "status", "pending", "processing", "failed", "sent",
                        "cancelled", "permanently_failed",
                    ),
                },
                "message_delivery_events_claim_generation_nonnegative_check": {
                    "table": "message_delivery_events",
                    "definition_contains": ("claim_generation", ">=", "0"),
                },
                "message_delivery_events_attempt_count_nonnegative_check": {
                    "table": "message_delivery_events",
                    "definition_contains": ("attempt_count", "is null", ">=", "0"),
                },
                "message_delivery_events_processing_lease_check": {
                    "table": "message_delivery_events",
                    "definition_contains": ("status", "processing", "lease_until", "is not null"),
                },
                "message_delivery_events_sent_timestamp_check": {
                    "table": "message_delivery_events",
                    "definition_contains": ("status", "sent", "sent_at", "is not null"),
                },
                "stripe_events_claim_generation_nonnegative_check": {
                    "table": "stripe_events",
                    "definition_contains": ("claim_generation", ">=", "0"),
                },
                "stripe_events_processed_timestamp_check": {
                    "table": "stripe_events",
                    "definition_contains": ("processed", "is not true", "processed_at", "is not null"),
                },
                "payment_events_payment_status_check": {
                    "table": "payment_events",
                    "definition_contains": ("payment_status", "succeeded", "failed"),
                },
            }.items()
        },
    },
    "0013_club_schedules": {
        "tables": ("club_schedules",),
        "columns": {
            "club_schedules": (
                "schedule_month",
                "telegram_file_id",
                "uploaded_by_telegram_id",
                "created_at",
                "updated_at",
            ),
        },
        "constraints": {
            "club_schedules_month_format_check": {
                "table": "club_schedules",
                "definition_contains": ("schedule_month", "0[1-9]", "1[0-2]"),
                "validated": True,
            },
        },
    },
    "0014_gift_certificate_name": {
        "tables": ("gift_access_grants",),
        "columns": {"gift_access_grants": ("certificate_name",)},
    },
    "0015_subscription_removal_retry_state": {
        "tables": ("subscription_removal_events",),
        "columns": {
            "subscription_removal_events": (
                "stripe_subscription_id",
                "access_expiry",
                "stripe_canceled_at",
                "telegram_banned_at",
            ),
        },
        "indexes": ("subscription_removal_events_retry_idx",),
    },
    "0016_subscription_removal_fencing": {
        "tables": ("subscription_removal_events", "scheduled_job_runs"),
        "columns": {
            "subscription_removal_events": ("claim_generation",),
            "scheduled_job_runs": ("claim_generation",),
        },
        "constraints": {
            "subscription_removal_events_status_check": {
                "table": "subscription_removal_events",
                "definition_contains": ("status", "superseded", "stripe_canceled"),
                "validated": False,
            },
            "subscription_removal_events_claim_generation_nonnegative_check": {
                "table": "subscription_removal_events",
                "definition_contains": ("claim_generation", ">= 0"),
                "validated": False,
            },
            "scheduled_job_runs_claim_generation_nonnegative_check": {
                "table": "scheduled_job_runs",
                "definition_contains": ("claim_generation", ">= 0"),
                "validated": False,
            },
        },
    },
    "0019_content_items": {
        "tables": ("content_items",),
        "columns": {
            "content_items": (
                "content_id", "content_type", "category", "title",
                "description", "duration_seconds", "sort_order", "status",
                "version", "created_by_telegram_id", "created_at",
                "updated_at", "published_at", "archived_at",
            ),
        },
        "indexes": (
            "content_items_status_updated_idx",
            "content_items_category_sort_idx",
        ),
        "constraints": {
            "content_items_type_check": {
                "table": "content_items",
                "definition_contains": ("content_type", "lesson"),
                "validated": True,
            },
            "content_items_status_check": {
                "table": "content_items",
                "definition_contains": ("status", "draft", "published", "archived"),
                "validated": True,
            },
            "content_items_version_check": {
                "table": "content_items",
                "definition_contains": ("version", ">=", "1"),
                "validated": True,
            },
        },
    },
    "0020_content_media": {
        "tables": ("content_media", "content_media_uploads"),
        "columns": {
            "content_media": (
                "media_id", "content_id", "media_type", "storage_kind",
                "server_reference", "mime_type", "size_bytes", "sha256",
                "sort_order", "version", "created_by_telegram_id",
                "replaces_media_id", "created_at", "updated_at", "deleted_at",
            ),
            "content_media_uploads": (
                "upload_id", "admin_telegram_id", "content_id",
                "expected_content_version", "media_type", "media_bytes",
                "mime_type", "byte_size", "sha256", "status", "action_id",
                "expires_at",
            ),
        },
        "indexes": (
            "content_media_one_active_type_idx",
            "content_media_content_history_idx",
            "content_media_uploads_action_idx",
            "content_media_uploads_owner_created_idx",
            "content_media_uploads_expiry_idx",
        ),
        "constraints": {
            "content_media_type_check": {
                "table": "content_media",
                "definition_contains": ("media_type", "cover", "video"),
                "validated": True,
            },
            "content_media_storage_check": {
                "table": "content_media",
                "definition_contains": ("storage_kind", "telegram_file_id"),
                "validated": True,
            },
            "content_media_size_check": {
                "table": "content_media",
                "definition_contains": ("size_bytes", "10485760", "20971520"),
                "validated": True,
            },
            "content_media_uploads_size_check": {
                "table": "content_media_uploads",
                "definition_contains": (
                    "media_type", "cover", "video", "10485760", "20971520",
                ),
                "validated": True,
            },
            "content_media_uploads_status_check": {
                "table": "content_media_uploads",
                "definition_contains": (
                    "status", "pending", "uploaded", "applied", "cancelled",
                ),
                "validated": True,
            },
        },
    },
    "0021_content_types_meditation": {
        "tables": ("content_items",),
        "columns": {},
        "indexes": (),
        "constraints": {
            "content_items_type_check": {
                "table": "content_items",
                "definition_contains": ("content_type", "lesson", "meditation"),
                "validated": True,
            },
        },
    },
    "0022_recipe_cms": {
        "tables": ("content_items", "recipe_ingredients", "recipe_steps"),
        "columns": {
            "recipe_ingredients": (
                "ingredient_id", "content_id", "name", "amount",
                "sort_order", "created_at", "updated_at",
            ),
            "recipe_steps": (
                "step_id", "content_id", "step_number", "instruction",
                "created_at", "updated_at",
            ),
        },
        "indexes": (
            "recipe_ingredients_content_order_idx",
            "recipe_steps_content_number_idx",
        ),
        "constraints": {
            "content_items_type_check": {
                "table": "content_items",
                "definition_contains": ("content_type", "lesson", "meditation", "recipe"),
                "validated": True,
            },
            "recipe_ingredients_order_unique": {
                "table": "recipe_ingredients",
                "definition_contains": ("content_id", "sort_order", "unique"),
                "validated": True,
            },
            "recipe_steps_number_unique": {
                "table": "recipe_steps",
                "definition_contains": ("content_id", "step_number", "unique"),
                "validated": True,
            },
        },
    },
    "0023_nutrition_materials": {
        "tables": ("content_items", "nutrition_material_bodies"),
        "columns": {
            "nutrition_material_bodies": (
                "content_id", "body", "created_at", "updated_at",
            ),
        },
        "indexes": (),
        "constraints": {
            "content_items_type_check": {
                "table": "content_items",
                "definition_contains": ("lesson", "meditation", "recipe", "nutrition_material"),
                "validated": True,
            },
            "content_items_nutrition_duration_check": {
                "table": "content_items",
                "definition_contains": ("nutrition_material", "duration_seconds"),
                "validated": True,
            },
            "nutrition_material_bodies_length_check": {
                "table": "nutrition_material_bodies",
                "definition_contains": ("body", "30000"),
                "validated": True,
            },
        },
    },
    "0024_meditation_audio": {
        "tables": ("content_media", "content_media_uploads"),
        "columns": {},
        "indexes": ("content_media_one_active_type_idx",),
        "constraints": {
            "content_media_type_check": {"table": "content_media", "definition_contains": ("cover", "video", "audio"), "validated": True},
            "content_media_mime_check": {"table": "content_media", "definition_contains": ("audio", "audio/mpeg"), "validated": True},
            "content_media_size_check": {"table": "content_media", "definition_contains": ("audio", "20971520"), "validated": True},
            "content_media_uploads_type_check": {"table": "content_media_uploads", "definition_contains": ("cover", "video", "audio"), "validated": True},
            "content_media_uploads_mime_check": {"table": "content_media_uploads", "definition_contains": ("audio", "audio/mpeg"), "validated": True},
            "content_media_uploads_size_check": {"table": "content_media_uploads", "definition_contains": ("audio", "20971520"), "validated": True},
        },
    },
    "0025_content_version_history": {
        "tables": (
            "content_item_versions", "content_item_version_media",
            "content_item_version_recipe_ingredients",
            "content_item_version_recipe_steps", "content_item_version_nutrition",
        ),
        "columns": {
            "content_item_versions": (
                "version_id", "content_id", "content_version", "event_type",
                "content_type", "status", "title", "action_id",
                "created_by_telegram_id", "created_at",
            ),
        },
        "indexes": ("content_item_versions_content_created_idx",),
        "constraints": {
            "content_item_versions_content_version_unique": {"table":"content_item_versions","definition_contains":("content_id","content_version","unique"),"validated":True},
            "content_item_versions_event_check": {"table":"content_item_versions","definition_contains":("publish","archive"),"validated":True},
            "content_item_versions_status_check": {"table":"content_item_versions","definition_contains":("published","archived"),"validated":True},
            "content_item_version_media_type_check": {"table":"content_item_version_media","definition_contains":("cover","video","audio"),"validated":True},
        },
    },
    "0026_content_taxonomy": {
        "tables": ("content_categories", "content_item_categories", "content_item_version_categories"),
        "columns": {
            "content_categories": ("category_id","content_type","slug","title","group_slug","sort_order","is_active","created_at","updated_at"),
            "content_item_categories": ("content_id","category_id","sort_order","created_at"),
            "content_item_version_categories": ("version_id","position","category_id","content_type","slug","title","group_slug","sort_order"),
        },
        "indexes": ("content_item_categories_category_content_idx",),
        "constraints": {
            "content_categories_type_check": {"table":"content_categories","definition_contains":("lesson","meditation","recipe","nutrition_material"),"validated":True},
            "content_categories_slug_check": {"table":"content_categories","definition_contains":("slug","a-z"),"validated":True},
        },
    },
    "0027_miniapp_member_sessions": {
        "tables": ("miniapp_member_sessions",),
        "columns": {"miniapp_member_sessions": ("session_id","token_hash","telegram_id","first_name","created_at","expires_at","revoked_at")},
        "indexes": ("miniapp_member_sessions_expires_at_idx","miniapp_member_sessions_telegram_id_idx"),
        "constraints": {
            "miniapp_member_sessions_expiry_check":{"table":"miniapp_member_sessions","definition_contains":("expires_at","created_at"),"validated":True},
            "miniapp_member_sessions_first_name_check":{"table":"miniapp_member_sessions","definition_contains":("first_name","128"),"validated":True},
        },
    },
    "0028_content_revisions": {
        "tables": ("content_items",),
        "columns": {"content_items": ("logical_content_id", "revision_of", "revision_number")},
        "indexes": (
            "content_items_logical_history_idx",
            "content_items_one_draft_revision_idx",
            "content_items_one_published_revision_idx",
        ),
        "constraints": {
            "content_items_logical_content_fk": {"table":"content_items","definition_contains":("logical_content_id","content_items"),"validated":True},
            "content_items_revision_of_fk": {"table":"content_items","definition_contains":("revision_of","content_items"),"validated":True},
            "content_items_revision_number_check": {"table":"content_items","definition_contains":("revision_number","1"),"validated":True},
            "content_items_revision_shape_check": {"table":"content_items","definition_contains":("revision_of","logical_content_id"),"validated":True},
        },
    },
    "0029_content_draft_soft_delete": {
        "tables": ("content_items",),
        "columns": {"content_items": ("deleted_at", "deleted_by_telegram_id")},
        "indexes": ("content_items_active_status_updated_idx",),
        "constraints": {
            "content_items_soft_delete_shape_check": {"table":"content_items","definition_contains":("deleted_at","deleted_by_telegram_id","draft"),"validated":False},
        },
    },
    "0030_content_access_level": {
        "tables": ("content_items", "content_item_versions"),
        "columns": {
            "content_items": ("access_level",),
            "content_item_versions": ("access_level",),
        },
        "indexes": (
            "content_items_one_draft_revision_idx",
            "content_items_member_access_order_idx",
        ),
        "constraints": {
            "content_items_access_level_check": {"table":"content_items","definition_contains":("access_level","paid","free"),"validated":False},
            "content_item_versions_access_level_check": {"table":"content_item_versions","definition_contains":("access_level","paid","free"),"validated":False},
        },
    },
    "0031_failed_subscription_termination_cycles": {
        "tables": ("failed_subscription_terminations",),
        "columns": {
            "failed_subscription_terminations": ("failure_cycle_started_at",),
        },
        "indexes": (
            "failed_subscription_terminations_subscription_cycle_uidx",
        ),
    },
    "0032_admin_notification_acknowledgements": {
        "tables": ("admin_notification_acknowledgements",),
        "columns": {
            "admin_notification_acknowledgements": (
                "admin_telegram_id", "notification_key", "read_at",
            ),
        },
        "indexes": ("admin_notification_acknowledgements_read_at_idx",),
        "constraints": {
            "admin_notification_acknowledgements_key_length_check": {
                "table": "admin_notification_acknowledgements",
                "definition_contains": ("notification_key", "200"),
                "validated": True,
            },
        },
    },
    "0033_admin_notification_state": {
        "tables": ("admin_notification_acknowledgements",),
        "columns": {
            "admin_notification_acknowledgements": (
                "admin_telegram_id", "notification_key", "read_at",
                "resolved_at", "archived_at", "updated_at",
            ),
        },
        "indexes": (
            "admin_notification_acknowledgements_resolved_idx",
            "admin_notification_acknowledgements_archived_idx",
        ),
    },
    "0034_bookable_zoom_classes": {
        "tables": ("bookable_classes", "class_bookings", "class_refund_operations"),
        "columns": {
            "bookable_classes": (
                "class_id", "title", "starts_at", "duration_minutes", "zoom_url",
                "price_amount", "capacity", "minimum_participants",
                "booking_deadline", "status",
            ),
            "class_bookings": (
                "booking_id", "class_id", "telegram_id", "status", "amount",
                "stripe_checkout_session_id", "stripe_payment_intent_id",
                "checkout_generation",
            ),
            "class_refund_operations": (
                "operation_id", "booking_id", "status", "claim_generation",
                "stripe_refund_id",
            ),
        },
        "indexes": (
            "bookable_classes_status_start_idx",
            "class_bookings_class_status_idx",
            "class_refund_operations_due_idx",
        ),
    },
    "0035_r2_content_media": {
        "tables": ("content_media", "content_media_uploads"),
        "columns": {
            "content_media": (
                "storage_kind", "server_reference", "original_filename",
                "object_etag",
            ),
            "content_media_uploads": (
                "storage_kind", "object_key", "original_filename",
                "object_etag",
            ),
        },
        "indexes": ("content_media_one_active_type_idx",),
        "constraints": {
            "content_media_storage_check": {
                "table": "content_media",
                "definition_contains": ("telegram_file_id", "r2"),
                "validated": True,
            },
            "content_media_uploads_storage_check": {
                "table": "content_media_uploads",
                "definition_contains": ("telegram_file_id", "r2"),
                "validated": True,
            },
            "content_media_uploads_object_key_check": {
                "table": "content_media_uploads",
                "definition_contains": ("object_key", "r2"),
                "validated": True,
            },
        },
    },
    "0036_zoom_v2_access_gating": {
        "tables": (
            "bookable_classes", "class_bookings", "class_refund_operations",
            "class_payment_operations",
        ),
        "columns": {
            "bookable_classes": (
                "booking_model", "lifecycle_status", "published_at",
                "settlement_due_at", "unlimited_capacity",
            ),
            "class_bookings": (
                "booking_model", "booking_type", "access_status",
                "payment_state", "payment_generation",
                "stripe_authorized_at", "authorization_expires_at",
                "consent_version", "consented_at",
                "cancellation_requested_at", "cancellation_reason",
                "attendance_status", "attendance_recorded_at",
                "attendance_recorded_by", "settlement_status",
                "settlement_due_at", "settled_at", "last_access_check_at",
            ),
            "class_payment_operations": (
                "operation_id", "booking_id", "operation_type",
                "payment_generation", "idempotency_key", "status",
                "stripe_payment_intent_id", "stripe_event_id", "amount",
                "currency", "owner_id", "lease_until", "claim_generation",
                "attempt_count", "next_attempt_at", "last_error",
                "created_at", "updated_at", "completed_at",
            ),
        },
        "indexes": (
            "bookable_classes_v2_lifecycle_idx",
            "class_bookings_v2_access_idx",
            "class_bookings_v2_authorization_expiry_idx",
            "class_bookings_v2_settlement_idx",
            "class_payment_operations_intent_type_uidx",
            "class_payment_operations_due_idx",
            "class_payment_operations_booking_idx",
        ),
        "constraints": {
            "bookable_classes_booking_model_check": {
                "table": "bookable_classes",
                "definition_contains": ("legacy_capture_now", "authorization_v2"),
                "validated": True,
            },
            "class_bookings_v2_shape_check": {
                "table": "class_bookings",
                "definition_contains": ("access_required", "booked_guest", "legacy_capture_now"),
                "validated": True,
            },
            "class_payment_operations_status_check": {
                "table": "class_payment_operations",
                "definition_contains": ("pending", "processing", "retryable_failed", "completed"),
                "validated": True,
            },
        },
    },
    "0037_zoom_v2_pending_booking_type": {
        "tables": ("class_bookings",),
        "columns": {
            "class_bookings": (
                "booking_model", "booking_type", "access_status",
                "payment_state", "settlement_status",
            ),
        },
        "indexes": (),
        "constraints": {
            "class_bookings_v2_shape_check": {
                "table": "class_bookings",
                "definition_contains": (
                    "authorization_v2", "pending", "subscription", "guest",
                    "access_required", "booked_guest",
                ),
                "validated": True,
            },
        },
    },
    "0038_zoom_v2_authorization_durability": {
        "tables": ("class_bookings", "class_payment_operations"),
        "columns": {
            "class_bookings": (
                "consent_terms_hash", "consent_terms_code",
                "consent_class_ends_at", "consent_cancellation_cutoff_at",
                "stripe_capture_before", "capture_before_verified_at",
                "capture_before_source", "authorization_reconciliation_status",
                "authorization_last_reconciled_at", "authorization_review_reason",
            ),
            "class_payment_operations": (
                "stripe_request_id", "request_started_at", "response_recorded_at",
                "reconciliation_status", "stripe_last_checked_at",
                "manual_review_reason",
            ),
        },
        "indexes": (
            "class_payment_operations_stripe_request_uidx",
            "class_payment_operations_reconciliation_idx",
        ),
        "constraints": {
            "class_bookings_v2_guest_capture_fence": {
                "table": "class_bookings",
                "definition_contains": ("booked_guest", "verified", "24 hours"),
                "validated": False,
            },
            "class_bookings_v2_capture_before_check": {
                "table": "class_bookings",
                "definition_contains": ("stripe_capture_before", "capture_before_verified_at"),
                "validated": True,
            },
        },
    },
    "0040_newme27": {
        "tables": ("newme27_orders",),
        "columns": {"newme27_orders": (
            "order_id", "telegram_id", "state", "quote", "tariff", "kind", "created_at",
            "original_minor", "discount_minor", "total_minor", "currency", "previous_expiry",
            "new_expiry", "customer_id", "subscription_id", "session_id", "payment_id",
            "paid_at", "next_check", "review_reason",
        )},
        "indexes": {
            "newme27_one_order_per_user": {
                "table": "newme27_orders", "columns": ("telegram_id",),
                "predicate": "state <> ALL (ARRAY['expired'::text, 'cancelled'::text])",
            },
            "newme27_due": {
                "table": "newme27_orders", "columns": ("next_check",), "unique": False,
                "predicate": "state = ANY (ARRAY['creating'::text, 'open'::text, 'capturing'::text, 'paid'::text])",
            },
            "newme27_orders_pkey": {"table": "newme27_orders", "columns": ("order_id",)},
            "newme27_orders_session_id_key": {"table": "newme27_orders", "columns": ("session_id",)},
            "newme27_orders_payment_id_key": {"table": "newme27_orders", "columns": ("payment_id",)},
        },
    },
    "0039_renewal_notification_history": {
        "tables": ("message_delivery_events",),
        "columns": {
            "message_delivery_events": (
                "stripe_subscription_id", "billing_reference", "notification_kind",
                "scheduled_for", "amount_minor", "currency", "telegram_message_id",
            ),
        },
        "indexes": ("message_delivery_events_renewal_history_idx",),
        "constraints": {
            "message_delivery_events_renewal_kind_check": {
                "table": "message_delivery_events",
                "definition_contains": ("notification_kind", "renewal_warning_3d", "renewal_warning_1d"),
                "validated": False,
            },
            "message_delivery_events_renewal_amount_check": {
                "table": "message_delivery_events",
                "definition_contains": ("amount_minor", ">=", "0"),
                "validated": False,
            },
        },
    },
}

BASELINE_REQUIRED_TABLES = MIGRATION_BASELINE_REQUIREMENTS["0002_checkout_and_hardening_tables"]["tables"] + (
    "stripe_identity_conflicts",
    "aiogram_fsm_states",
    "gift_access_grants",
    "gift_certificate_templates",
    "gift_access_events",
    "failed_subscription_terminations",
)

BASELINE_REQUIRED_COLUMNS = {
    "users": (
        "telegram_id",
        "paid",
        "expiry_date",
        "stripe_subscription_id",
        "stripe_customer_id",
        "blocked_bot",
        "last_successful_invoice_created_at",
        "last_subscription_state_event_created_at",
    ),
    "checkout_sessions": (
        "telegram_id",
        "tariff_code",
        "status",
        "idempotency_key",
    ),
    "message_delivery_events": (
        "delivery_key",
        "telegram_id",
        "delivery_type",
        "status",
    ),
    "aiogram_fsm_states": (
        "bot_id",
        "chat_id",
        "user_id",
        "state",
        "data_json",
        "created_at",
    ),
}


class MigrationError(RuntimeError):
    pass


def load_migrations(migrations_dir=MIGRATIONS_DIR):
    migrations = []
    for path in sorted(Path(migrations_dir).glob("*.sql")):
        match = MIGRATION_ID_RE.match(path.name)
        if not match:
            raise MigrationError(f"Invalid migration filename: {path.name}")
        sql = path.read_text(encoding="utf-8")
        if DESTRUCTIVE_SQL_RE.search(sql):
            raise MigrationError(f"Destructive SQL is not allowed in migration: {path.name}")
        migrations.append({
            "version": match.group(1),
            "path": path,
            "sql": sql,
            "checksum": hashlib.sha256(sql.encode("utf-8")).hexdigest(),
        })
    if not migrations:
        raise MigrationError("No PostgreSQL migrations found")
    return migrations


def ensure_schema_migrations(cur):
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version TEXT PRIMARY KEY,
            checksum TEXT NOT NULL,
            applied_at TIMESTAMP DEFAULT NOW(),
            execution_ms INTEGER,
            baseline BOOLEAN DEFAULT FALSE
        );
        """
    )


def acquire_migration_lock(cur):
    cur.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (MIGRATION_LOCK_KEY,))


def release_migration_lock(cur):
    cur.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (MIGRATION_LOCK_KEY,))


def fetch_applied_migrations(cur):
    cur.execute("SELECT version, checksum FROM schema_migrations ORDER BY version")
    return dict(cur.fetchall())


def schema_has_existing_tables(cur):
    cur.execute("SELECT to_regclass('public.users')")
    row = cur.fetchone()
    return bool(row and row[0])


def table_exists(cur, table):
    cur.execute("SELECT to_regclass(%s)", (f"public.{table}",))
    row = cur.fetchone()
    return bool(row and row[0])


def present_columns(cur, table):
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = %s
        """,
        (table,),
    )
    return {row[0] for row in cur.fetchall()}


def present_indexes(cur):
    cur.execute(
        """
        SELECT indexname
        FROM pg_indexes
        WHERE schemaname = 'public'
        """
    )
    return {row[0] for row in cur.fetchall()}


def check_constraint_matches(cur, constraint_name, table, definition_contains=(), validated=None):
    cur.execute(
        """
        SELECT pg_get_constraintdef(c.oid), c.convalidated
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = 'public'
          AND t.relname = %s
          AND c.conname = %s
          AND c.contype = 'c'
        """,
        (table, constraint_name),
    )
    row = cur.fetchone()
    if not row:
        return False
    definition = re.sub(r"\s+", " ", str(row[0])).strip().lower()
    return (
        all(str(fragment).lower() in definition for fragment in definition_contains)
        and (validated is None or bool(row[1]) is bool(validated))
    )


def normalize_index_predicate(predicate):
    if predicate is None:
        return None
    text = re.sub(r"\s+", " ", str(predicate)).strip().lower()
    while text.startswith("(") and text.endswith(")"):
        inner = text[1:-1].strip()
        if inner.count("(") != inner.count(")"):
            break
        text = inner
    return text


def index_structure_matches(cur, index_name, table, columns, unique=True, predicate=None):
    cur.execute(
        """
        SELECT
            i.indisunique,
            pg_get_expr(i.indpred, i.indrelid) AS predicate,
            array_agg(a.attname ORDER BY ord.ordinality) AS columns
        FROM pg_class idx
        JOIN pg_index i ON i.indexrelid = idx.oid
        JOIN pg_class tbl ON tbl.oid = i.indrelid
        JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
        JOIN unnest(i.indkey) WITH ORDINALITY AS ord(attnum, ordinality) ON TRUE
        JOIN pg_attribute a ON a.attrelid = tbl.oid AND a.attnum = ord.attnum
        WHERE ns.nspname = 'public'
          AND idx.relname = %s
          AND i.indisvalid AND i.indisready AND i.indexprs IS NULL
          AND tbl.relname = %s
        GROUP BY i.indisunique, i.indpred, i.indrelid
        """,
        (index_name, table),
    )
    row = cur.fetchone()
    if not row:
        return False
    is_unique, actual_predicate, actual_columns = row
    return (
        bool(is_unique) is bool(unique)
        and tuple(actual_columns or ()) == tuple(columns)
        and normalize_index_predicate(actual_predicate) == normalize_index_predicate(predicate)
    )


def equivalent_index_structure_exists(cur, table, columns, unique=True, predicate=None):
    cur.execute(
        """
        SELECT
            idx.relname,
            i.indisunique,
            pg_get_expr(i.indpred, i.indrelid) AS predicate,
            array_agg(a.attname ORDER BY ord.ordinality) AS columns
        FROM pg_class idx
        JOIN pg_index i ON i.indexrelid = idx.oid
        JOIN pg_class tbl ON tbl.oid = i.indrelid
        JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
        JOIN unnest(i.indkey) WITH ORDINALITY AS ord(attnum, ordinality) ON TRUE
        JOIN pg_attribute a ON a.attrelid = tbl.oid AND a.attnum = ord.attnum
        WHERE ns.nspname = 'public'
          AND tbl.relname = %s
          AND i.indisvalid AND i.indisready AND i.indexprs IS NULL
        GROUP BY idx.relname, i.indisunique, i.indpred, i.indrelid
        """,
        (table,),
    )
    expected_predicate = normalize_index_predicate(predicate)
    expected_columns = tuple(columns)
    for _name, is_unique, actual_predicate, actual_columns in cur.fetchall():
        if (
            bool(is_unique) is bool(unique)
            and tuple(actual_columns or ()) == expected_columns
            and normalize_index_predicate(actual_predicate) == expected_predicate
        ):
            return True
    return False


def payment_integrity_index_requirement_matches(cur, index_name, spec):
    if index_structure_matches(
        cur,
        index_name,
        spec["table"],
        spec["columns"],
        unique=spec.get("unique", True),
        predicate=spec.get("predicate"),
    ):
        return True
    return equivalent_index_structure_exists(
        cur,
        spec["table"],
        spec["columns"],
        unique=spec.get("unique", True),
        predicate=spec.get("predicate"),
    )


def assert_no_stripe_identity_conflicts(cur):
    for table in ("users", "stripe_links"):
        cur.execute("SELECT to_regclass(%s)", (f"public.{table}",))
        row = cur.fetchone()
        if not row or not row[0]:
            return

    cur.execute(
        """
        SELECT COUNT(*)
        FROM (
            SELECT stripe_subscription_id
            FROM users
            WHERE stripe_subscription_id IS NOT NULL
            GROUP BY stripe_subscription_id
            HAVING COUNT(*) > 1
            UNION ALL
            SELECT stripe_customer_id
            FROM users
            WHERE stripe_customer_id IS NOT NULL
            GROUP BY stripe_customer_id
            HAVING COUNT(*) > 1
        ) conflicts
        """
    )
    row = cur.fetchone()
    if row and row[0]:
        raise MigrationError("Existing database has unresolved Stripe identity conflicts")


PAYMENT_INTEGRITY_DUPLICATE_CHECKS = (
    ("payment_events.stripe_event_id", "payment_events", "stripe_event_id", "COUNT(*)"),
    ("checkout_sessions.stripe_session_id", "checkout_sessions", "stripe_session_id", "COUNT(*)"),
    ("checkout_sessions.idempotency_key", "checkout_sessions", "idempotency_key", "COUNT(*)"),
    ("users.stripe_customer_id", "users", "stripe_customer_id", "COUNT(*)"),
    ("users.stripe_subscription_id", "users", "stripe_subscription_id", "COUNT(*)"),
    ("stripe_links.stripe_subscription_id", "stripe_links", "stripe_subscription_id", "COUNT(DISTINCT telegram_id)"),
    ("stripe_events.event_id", "stripe_events", "event_id", "COUNT(*)"),
)


def assert_no_payment_integrity_duplicates(cur):
    for label, table, column, count_expr in PAYMENT_INTEGRITY_DUPLICATE_CHECKS:
        if not table_exists(cur, table) or column not in present_columns(cur, table):
            continue
        cur.execute(
            f"""
            SELECT {column}
            FROM {table}
            WHERE {column} IS NOT NULL
            GROUP BY {column}
            HAVING {count_expr} > 1
            LIMIT 1
            """
        )
        row = cur.fetchone()
        if row:
            raise MigrationError(f"Payment integrity guard blocked by duplicate {label}")


def migration_schema_matches(cur, version):
    requirements = MIGRATION_BASELINE_REQUIREMENTS.get(version)
    if not requirements:
        return False
    for table in requirements.get("tables", ()):
        if not table_exists(cur, table):
            return False
    for table, columns in requirements.get("columns", {}).items():
        if not set(columns) <= present_columns(cur, table):
            return False
    required_indexes = requirements.get("indexes", ())
    if isinstance(required_indexes, dict):
        for index_name, spec in required_indexes.items():
            if not payment_integrity_index_requirement_matches(cur, index_name, spec):
                return False
    else:
        required_indexes = set(required_indexes)
        if required_indexes and not required_indexes <= present_indexes(cur):
            return False
    for constraint_name, spec in requirements.get("constraints", {}).items():
        if not check_constraint_matches(
            cur,
            constraint_name,
            spec["table"],
            definition_contains=spec.get("definition_contains", ()),
            validated=spec.get("validated"),
        ):
            return False
    if requirements.get("requires_stripe_identity_clean"):
        assert_no_stripe_identity_conflicts(cur)
    if requirements.get("requires_payment_integrity_clean"):
        assert_no_payment_integrity_duplicates(cur)
    return True


def baseline_existing_database(cur, migrations):
    baselined = []
    for migration in migrations:
        if not migration_schema_matches(cur, migration["version"]):
            continue
        cur.execute(
            """
            INSERT INTO schema_migrations (version, checksum, baseline)
            VALUES (%s, %s, TRUE)
            ON CONFLICT (version) DO NOTHING
            """,
            (migration["version"], migration["checksum"]),
        )
        baselined.append(migration["version"])
    return baselined


def apply_migration(cur, migration):
    started = time.monotonic()
    cur.execute(migration["sql"])
    execution_ms = int((time.monotonic() - started) * 1000)
    cur.execute(
        """
        INSERT INTO schema_migrations (version, checksum, execution_ms, baseline)
        VALUES (%s, %s, %s, FALSE)
        """,
        (migration["version"], migration["checksum"], execution_ms),
    )


def verify_order_guards(cur, version):
    # IF NOT EXISTS and a matching migration checksum cannot detect index drift.
    if version == "0040_newme27" and not migration_schema_matches(cur, version):
        raise MigrationError("Invalid NEWME27 order guards")


def run_migrations(get_conn, migrations_dir=MIGRATIONS_DIR):
    migrations = load_migrations(migrations_dir)
    conn = get_conn()
    cur = conn.cursor()
    lock_held = False
    try:
        acquire_migration_lock(cur)
        lock_held = True
        conn.commit()

        ensure_schema_migrations(cur)
        conn.commit()

        applied = fetch_applied_migrations(cur)
        baselined = []
        if not applied and schema_has_existing_tables(cur):
            baselined = baseline_existing_database(cur, migrations)
            conn.commit()
            applied = fetch_applied_migrations(cur)
            logging.info("PostgreSQL migrations baselined existing schema: count=%s", len(baselined))

        for migration in migrations:
            existing_checksum = applied.get(migration["version"])
            if existing_checksum:
                if existing_checksum != migration["checksum"]:
                    raise MigrationError(f"Checksum mismatch for migration {migration['version']}")
                verify_order_guards(cur, migration["version"])
                continue
            if MIGRATION_BASELINE_REQUIREMENTS.get(migration["version"], {}).get("requires_stripe_identity_clean"):
                assert_no_stripe_identity_conflicts(cur)
            if MIGRATION_BASELINE_REQUIREMENTS.get(migration["version"], {}).get("requires_payment_integrity_clean"):
                assert_no_payment_integrity_duplicates(cur)
            try:
                apply_migration(cur, migration)
                verify_order_guards(cur, migration["version"])
                conn.commit()
                applied[migration["version"]] = migration["checksum"]
            except Exception:
                conn.rollback()
                raise

        applied_versions = [migration["version"] for migration in migrations if migration["version"] in applied]
        logging.info("PostgreSQL migrations verified/applied: count=%s", len(applied_versions))
        return {"applied": applied_versions, "baselined": baselined}
    except Exception:
        conn.rollback()
        raise
    finally:
        if lock_held:
            try:
                release_migration_lock(cur)
                conn.commit()
            except Exception:
                conn.rollback()
                logging.exception("Failed to release PostgreSQL migration advisory lock")
        cur.close()
        conn.close()
