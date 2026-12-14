# NEWME27: prepaid access

The campaign sells 180 or 365 days once at 85% of the current configured EUR
Price. The ordinary tariff of an existing subscriber never changes. A second
subscription Checkout or a coupon on the next invoice would not satisfy this:
one duplicates the contract, the other does not collect today.

Use a separate card Checkout, manual capture, short sessions and a user-wide
transaction lock shared with ordinary Checkout. Validate identity, authorisation,
quote, current subscription and time before capture. Store a stable order and
payment identity before network mutations; no SQL transaction spans Stripe I/O.
Never capture an authorisation after the Moscow deadline. Reconcile already
captured payments even after the switch is disabled. A network timeout is not
proof that a payment failed.

Only after successful payment, extend from the later confirmed paid end and
payment time. Move the same subscription using trial_end without proration;
treat that interval as prepaid rather than as the bot's free trial. Preserve
cancellation. A customer without a recurring contract must explicitly opt in.
Keep Stripe IDs, amount, dates, source tariff and result for reconciliation.
Route refunds and ambiguous states to review rather than revoking unrelated
access. Test clock evidence is required before live enablement.
