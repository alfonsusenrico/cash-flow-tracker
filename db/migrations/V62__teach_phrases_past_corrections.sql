-- Corrections of typed entries did not reach the memory of their phrase (follow-owner-pillar D4).
-- Teach each phrase its latest live correction once. Only merchant_memory is written; running it again
-- changes nothing.
WITH latest_correction AS (
    SELECT DISTINCT ON (c.user_id, c.match_key)
           c.user_id, c.match_key, f.created_at AS corrected_at,
           t.merchant, NULLIF(LEFT(t.name, 500), '') AS notes, t.category_id,
           CASE WHEN t.type = 'expense' THEN t.kakeibo_type END AS kakeibo_type, t.offset_category_id
    FROM text_captures c
    JOIN transactions t ON t.user_id = c.user_id AND t.id = c.transaction_id
    JOIN categories category ON category.user_id = t.user_id AND category.id = t.category_id
    JOIN classification_feedback f ON f.user_id = c.user_id AND f.transaction_id = t.id
    WHERE c.status = 'recorded' AND c.movement_id IS NULL AND c.match_key LIKE 'merchant:%'
      AND t.type IN ('expense', 'income') AND t.movement_id IS NULL
      AND category.system_key IS DISTINCT FROM 'internal_movement'
      AND f.kind IN ('correction', 'accepted_suggestion')
      AND NOT EXISTS (
          SELECT 1 FROM classification_feedback reverting
          WHERE reverting.user_id = f.user_id AND reverting.reverts_feedback_id = f.id
      )
      -- A row that also has a notification teaches the notification's key, as before.
      AND NOT EXISTS (
          SELECT 1 FROM notification_events event
          WHERE event.user_id = t.user_id AND event.transaction_id = t.id
      )
    ORDER BY c.user_id, c.match_key, f.created_at DESC, f.id
)
INSERT INTO merchant_memory (
    user_id, match_key, key_kind, display_merchant, notes, category_id, kakeibo_type, offset_category_id, source
)
SELECT user_id, match_key, 'merchant', merchant, notes, category_id, kakeibo_type, offset_category_id, 'owner'
FROM latest_correction latest
WHERE NOT EXISTS (
    -- The owner classified the phrase again after that correction.
    SELECT 1 FROM text_captures later
    WHERE later.user_id = latest.user_id AND later.match_key = latest.match_key AND later.status = 'recorded'
      AND later.recorded_at > latest.corrected_at AND later.answers @> '[{"type": "category"}]'
)
ON CONFLICT (user_id, match_key) DO UPDATE
SET display_merchant = EXCLUDED.display_merchant, notes = EXCLUDED.notes, category_id = EXCLUDED.category_id,
    kakeibo_type = EXCLUDED.kakeibo_type, offset_category_id = EXCLUDED.offset_category_id,
    source = EXCLUDED.source, updated_at = NOW()
WHERE (merchant_memory.display_merchant, merchant_memory.notes, merchant_memory.category_id,
       merchant_memory.kakeibo_type, merchant_memory.offset_category_id, merchant_memory.source)
      IS DISTINCT FROM
      (EXCLUDED.display_merchant, EXCLUDED.notes, EXCLUDED.category_id,
       EXCLUDED.kakeibo_type, EXCLUDED.offset_category_id, EXCLUDED.source);
