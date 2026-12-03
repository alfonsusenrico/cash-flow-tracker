-- Clear orphaned purpose questions whose linked transaction was already deleted.
-- Idempotent cleanup; no schema changes.
UPDATE notification_events ne
SET active_question = NULL,
    updated_at = NOW()
WHERE ne.active_question ->> 'type' = 'purpose'
  AND (
    ne.transaction_id IS NULL
    OR NOT EXISTS (
      SELECT 1
      FROM transactions t
      WHERE t.user_id = ne.user_id
        AND t.id = ne.transaction_id
    )
  );
