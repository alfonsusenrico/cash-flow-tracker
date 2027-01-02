-- The purchase behind money set aside for a credit bill (ask-purchase-behind-set-aside).
-- Additive and safe to run twice. An older release ignores the column and the tables. Rollback: redeploy the
-- previous release and leave them; no transaction depends on them.

-- The pocket the owner sets money aside in for this credit account; only a credit account has one.
ALTER TABLE accounts
    ADD COLUMN IF NOT EXISTS set_aside_account_id UUID NULL REFERENCES accounts(id) ON DELETE SET NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_accounts_set_aside
    ON accounts (set_aside_account_id) WHERE set_aside_account_id IS NOT NULL;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_accounts_set_aside' AND conrelid = 'accounts'::regclass
    ) THEN
        ALTER TABLE accounts ADD CONSTRAINT chk_accounts_set_aside CHECK (
            set_aside_account_id IS NULL OR (type = 'credit' AND set_aside_account_id <> id)
        );
    END IF;
END $$;

-- One row per captured move into that pocket, keyed by its inbound leg. Whether its question is open follows
-- from the links below, so a deleted purchase opens it again without another write.
CREATE TABLE IF NOT EXISTS set_aside_moves (
    transaction_id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    event_id UUID NOT NULL REFERENCES notification_events(id) ON DELETE CASCADE,
    credit_account_id UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    -- Renewed by every answer and undo, so an answer can only meet the question it was given to.
    question_id UUID NOT NULL DEFAULT gen_random_uuid(),
    -- FALSE once the owner separated a wrong match: from then on only the owner links this move.
    matches_automatically BOOLEAN NOT NULL DEFAULT TRUE,
    -- The owner answered that no purchase is behind this move.
    dismissed_at TIMESTAMPTZ NULL,
    -- [{reply_id, question_id, suggestion_id, text, purchase_id, undone}]: a repeated reply returns its outcome.
    replies JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(replies) = 'array'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (user_id, transaction_id),
    FOREIGN KEY (user_id, transaction_id) REFERENCES transactions (user_id, id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_set_aside_moves_account ON set_aside_moves (user_id, credit_account_id);
CREATE INDEX IF NOT EXISTS idx_set_aside_moves_event ON set_aside_moves (event_id);

-- A purchase explains at most one move; a move may be explained by several purchases.
CREATE TABLE IF NOT EXISTS set_aside_purchases (
    purchase_id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    move_id UUID NOT NULL,
    -- What the purchase explained when it was linked.
    amount BIGINT NOT NULL CHECK (amount > 0),
    linked_by VARCHAR(8) NOT NULL CHECK (linked_by IN ('match', 'answer')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (user_id, purchase_id) REFERENCES transactions (user_id, id) ON DELETE CASCADE,
    FOREIGN KEY (user_id, move_id) REFERENCES set_aside_moves (user_id, transaction_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_set_aside_purchases_move ON set_aside_purchases (move_id);

-- An answer to this question can be undone for ten minutes like every other Tinjau answer.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'review_actions'::regclass AND contype = 'c'
          AND pg_get_constraintdef(oid) LIKE '%set_aside_answer%'
    ) THEN
        ALTER TABLE review_actions DROP CONSTRAINT IF EXISTS review_actions_kind_check;
        ALTER TABLE review_actions ADD CONSTRAINT review_actions_kind_check CHECK (kind IN (
            'review_accept', 'review_recategorise', 'review_rename', 'review_keep_separate',
            'movement_complete', 'movement_merge', 'topup_conversion', 'topup_rejection',
            'purpose_answer', 'suggestion_accept', 'suggestion_reject', 'seen_twice_separate', 'set_aside_answer'
        ));
    END IF;
END $$;
