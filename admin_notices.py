"""Human-readable Telegram notices. Never interpolate Stripe payloads or exception text."""
from datetime import datetime, timezone
from html import escape
from zoneinfo import ZoneInfo


MSK = ZoneInfo("Europe/Moscow")
MONTHS = "января февраля марта апреля мая июня июля августа сентября октября ноября декабря".split()
TARIFFS = {"sub_trial": "пробный период", "sub_1": "1 месяц", "sub_6": "6 месяцев",
           "sub_12": "12 месяцев", "gift_1m": "1 месяц", "gift_6m": "6 месяцев", "gift_12m": "12 месяцев"}


def html(text):
    title, _, body = text.partition("\n")
    return f"<b>{escape(title)}</b>" + ("\n" + escape(body).replace(
        "📋 Что произошло:", "📋 <b>Что произошло:</b>") if body else "")


def date(value, *, time=False):
    if not value:
        return None
    try:
        if isinstance(value, (int, float)):
            value = datetime.fromtimestamp(value, timezone.utc)
        if isinstance(value, str):
            value = datetime.fromisoformat(value)
        if not isinstance(value, datetime):
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        local = value.astimezone(MSK)
        day = f"{local.day} {MONTHS[local.month - 1]} {local.year} года"
        return day + (f", {local:%H:%M} МСК" if time else "")
    except (ValueError, OverflowError, OSError):
        return None


def money(amount, currency):
    if not isinstance(amount, int) or not currency:
        return None
    symbol = {"eur": "€", "rub": "₽", "usd": "$", "gbp": "£"}.get(str(currency).lower())
    if not symbol:
        return None
    units, cents = divmod(abs(amount), 100)
    number = str(units) + (f",{cents:02d}" if cents else "")
    return ("−" if amount < 0 else "") + number + " " + symbol


def clean(value):
    return " ".join(str(value or "").split())[:100]


def person(cur, uid):
    if not uid:
        return "не удалось определить"
    if getattr(cur, "connection", None) is not None:
        with cur.connection.cursor() as profile:
            profile.execute("SELECT first_name, last_name, username FROM users WHERE telegram_id=%s", (uid,))
            row = profile.fetchone()
            if row and len(row) == 3:
                name = clean(" ".join(filter(None, row[:2])))
                if name or row[2]:
                    return name or "@" + clean(row[2])
    return f"профиль Telegram •••{str(uid)[-4:]}" if str(uid).isdigit() else "не удалось определить"


def notice(title, fields=(), body=None):
    lines = [f"{label}: {value}" for label, value in fields if value]
    return "\n\n".join(filter(None, [title, "\n".join(lines), body]))


def payment(kind, name, tariff, amount, currency, expiry, paid_at=None):
    title = {"renewal_success": "🔄 Абонемент продлён", "payment_recovered": "✅ Оплата после отказа прошла успешно",
             "trial_success": "💳 Пробная неделя оплачена",
             "newme27_paid": "🎁 Оплата по промокоду NEWME27 принята"}.get(kind, "💳 Новая оплата подтверждена")
    return notice(title, [
        ("Участница", name), ("Абонемент", TARIFFS.get(tariff)), ("Сумма", money(amount, currency)),
        ("Дата оплаты", date(paid_at, time=True)), ("Доступ до", date(expiry)),
    ], "Доступ подтверждён." if date(expiry) else "Проверьте срок доступа: дата окончания не подтверждена.")


def refund(name, proof, old, ended):
    lines = ["📋 Что произошло:", "• Бот обнаружил ранее оформленный возврат в Stripe."]
    if date(old):
        lines.append(f"• Прежний срок доступа: {date(old)}.")
    if date(ended):
        lines.append(f"• Доступ прекращён: {date(ended)}.")
    lines.append("• Исключение из клуба поставлено в очередь.")
    return notice("💳 Возврат средств учтён", [
        ("Участница", name), ("Сумма возврата", money(proof.get("amount_refunded"), proof.get("currency"))),
        ("Дата возврата", date(proof.get("refund_created"))),
    ], "\n".join(lines) + "\n\nПовторный возврат денежных средств не производился.")


REFUND_REASONS = {
    "check_stripe_auto_renewal": "Автопродление может быть включено. Проверьте подписку до следующего списания.",
    "overlapping_access_requires_review": "Возможен другой действующий доступ. Проверьте сроки и основания доступа.",
    "amount_mismatch_or_partial_refund": "Сумма возврата не совпадает с полной стоимостью. Проверьте сумму в Stripe.",
    "refund_not_final": "Возврат не подтверждён. Проверьте его итоговый статус в Stripe.",
    "refund_not_final_or_inconsistent": "Не все возвраты подтверждены или их данные различаются. Сверьте операции в Stripe.",
    "subscription_or_latest_invoice_mismatch": "Возврат может относиться к другому периоду. Сверьте последний счёт.",
    "unconfirmed_current_period": "Не подтверждён текущий оплаченный период. Проверьте срок доступа.",
    "other_subscription_requires_review": "Найдена другая подписка или список неполный. Проверьте подписки в Stripe.",
    "user_already_inactive": "Доступ уже неактивен. Проверьте историю изменений.",
}


def refund_review(name, proof, reason):
    action = REFUND_REASONS.get(reason, "Не удалось однозначно связать возврат с текущим доступом. Сверьте платёж и подписку в Stripe.")
    return notice("⚠️ Возврат требует проверки", [
        ("Участница", name), ("Сумма возврата", money(proof.get("amount_refunded"), proof.get("currency"))),
        ("Дата возврата", date(proof.get("refund_created"))),
    ], f"{action}\n\nБот не менял доступ и не отменял подписку.")


GIFT_NOTICES = {
    "paid": ("🎁 Подарочный сертификат оплачен", "Сертификат поставлен в очередь на отправку покупателю."),
    "redeemed": ("🎁 Подарочный сертификат активирован", "Доступ по подарку начислен."),
    "cancelled": ("🎁 Оформление подарка отменено", "Сертификат не выдан."),
    "refunded": ("💳 Возврат за подарок учтён", "Подарок не был активирован. Ссылка больше не действует."),
    "review": ("⚠️ Возврат за подарок требует проверки", "Проверьте активацию и доступ получательницы. Бот не отзывал доступ."),
    "late": ("⚠️ Оплата подарка требует проверки", "Оплата поступила после закрытия заказа. Сверьте платёж в Stripe до выдачи сертификата."),
    "delivery": ("⚠️ Не удалось отправить сертификат", "Платёж сохранён. Проверьте создание изображения и доставку в Telegram."),
    "failed": ("⚠️ Оплата подарка не завершена", "Проверьте статус платежа в Stripe. Сертификат не выдан."),
    "reissued": ("🎁 Сертификат перевыпущен", "Старая ссылка больше не действует."),
    "info": ("🎁 Подарочный сертификат", None),
}
GIFT_STATUS = {"paid_unclaimed": "ожидает активации", "reserved": "зарезервирован", "redeemed": "активирован",
               "cancelled": "оформление отменено", "refunded": "возврат учтён", "review_required": "нужна проверка",
               "checkout_pending": "создаётся ссылка", "checkout_open": "ожидает оплаты", "payment_pending": "платёж обрабатывается"}


def gift(kind, row):
    title, action = GIFT_NOTICES.get(kind, (kind, None))
    return notice(title, [
        ("От кого", clean(row.get("sender_name")) or person(None, row.get("purchaser_telegram_id"))),
        ("Для кого", clean(row.get("recipient_name")) or (person(None, row.get("recipient_telegram_id")) if row.get("recipient_telegram_id") else None)),
        ("Абонемент", TARIFFS.get(row.get("tariff_code"))), ("Стоимость", money(row.get("amount_total"), row.get("currency"))),
        ("Сумма возврата", money(row.get("refund_amount"), row.get("currency"))),
        ("Оплата", date(row.get("paid_at"), time=True)), ("Статус", GIFT_STATUS.get(row.get("status"))),
        ("Активация", date(row.get("redeemed_at"), time=True)),
        ("Доступ до", date(row.get("applied_expiry"))),
    ], action)


REMOVAL_REASONS = {
    "subscription_refund_reconciled": "полный возврат стоимости абонемента",
    "manual_access_revoked": "доступ отозван администратором",
    "subscription_expired": "срок доступа истёк",
    "subscription_terminal": "подписка завершена",
    "subscription_terminal_reconciled": "подписка завершена",
    "unauthorized_join": "вход без действующего доступа",
    "user_cancelled_after_payment_failure": "подписка отменена участницей после неудачной оплаты",
    "grace_expired": "льготный период завершился без оплаты",
}


def removal(name, reason, problem=None):
    fields = [("Участница", name), ("Причина", REMOVAL_REASONS.get(reason))]
    if problem:
        issue = {
            "refund_removal_unconfirmed": "Telegram пока не подтвердил выход из группы.",
            "unban_failed": "Не удалось снять временную блокировку. Проверьте ограничения в группе.",
            "telegram_admin": "Участница является администратором группы. Требуется ручная проверка.",
            "membership": "Не удалось подтвердить отсутствие участницы в группе. Проверьте её статус вручную.",
        }.get(problem, "Не удалось завершить операцию в Telegram.")
        if problem not in ("telegram_admin", "membership"):
            issue += " Бот повторит проверку автоматически. При повторном сбое проверьте права бота."
        return notice("⚠️ Исключение из клуба не подтверждено", fields, issue)
    result = "В закрытой группе участницы больше нет."
    if reason != "unauthorized_join":
        result = "Доступ к клубу прекращён. " + result
    return notice("✅ Участница исключена из клуба", fields, result)


def cancellation(name, expiry, terminal):
    return notice("📅 Подписка отменена" if terminal else "📅 Автопродление отключено",
                  [("Участница", name), ("Доступ до", date(expiry))],
                  "Подписка завершена в Stripe." if terminal else "Оплаченный период сохранён. Нового автоматического списания не запланировано.")


JOBS = {
    "check_subscriptions_and_reminders": "проверка подписок и напоминаний",
    "enqueue_due_renewal_warnings": "напоминания о продлении",
    "process_expired_access": "проверка истёкших доступов",
    "process_expired_failed_subscription_grace": "проверка льготных периодов",
    "cleanup_stale_postgres_fsm_storage": "очистка незавершённых диалогов",
    "enqueue_first_purchase_recovery_reminders": "напоминания о первой оплате",
    "check_auto_free_lessons": "отправка бесплатных уроков",
    "check_free_lesson_followups": "сообщения после бесплатного урока",
    "send_db_backup": "резервное копирование",
    "process_message_deliveries": "отправка сообщений",
    "apply_reserved_gifts": "активация отложенных подарков",
    "process_bookable_class_deadlines": "проверка бронирований занятий",
    "subscription_refund_scan": "сверка возвратов в Stripe",
}


def job_failure(job_name, now):
    return notice("⚠️ Фоновая задача не завершена", [
        ("Задача", JOBS.get(job_name, "автоматическая проверка")), ("Время", date(now, time=True)),
    ], "Часть операций могла выполниться. Проверьте журнал и результат следующего запуска перед ручным повтором.")


def action_result(action, result):
    result = result if isinstance(result, dict) else {}
    if result.get("status") == "failed":
        return "❌ Действие не выполнено. Проверьте текущее состояние перед повторной попыткой."
    titles = {
        "give_access": "Доступ предоставлен", "set_expiry": "Срок доступа изменён",
        "link_stripe_user": "Подписка привязана", "resolve_checkout": "Заказ закрыт",
        "revoke_invite_links": "Проверка ссылок завершена", "broadcast": "Рассылка завершена",
        "gift_cancel": "Оформление подарка отменено", "gift_reissue": "Сертификат перевыпущен",
        "retry_delivery": "Повторная доставка запрошена",
    }
    warning = result.get("status") == "completed_with_warning" or result.get("failed")
    title = ("⚠️ " if warning else "✅ ") + titles.get(action, "Действие выполнено")
    fields = []
    if result.get("telegram_id"):
        fields.append(("Участница", person(None, result["telegram_id"])))
    fields.append(("Доступ до", date(result.get("expiry_date"))))
    for key, label in (("sent", "Отправлено"), ("revoked", "Ссылок отозвано"), ("failed", "Не удалось")):
        if type(result.get(key)) is int:
            fields.append((label, str(result[key])))
    details = []
    if result.get("repair_enqueued"):
        details.append("Проверка участия в группе поставлена в очередь.")
    if warning:
        details.append("Есть ошибки. Проверьте результат перед повторным запуском.")
    return notice(title, fields, " ".join(details))
