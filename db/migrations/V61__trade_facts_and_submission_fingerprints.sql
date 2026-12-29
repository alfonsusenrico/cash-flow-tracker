-- Trade facts, request fingerprints and removal of invalid reimbursement links (fix-money-integrity D1, D8, D9).
-- Safe to run twice. An older release ignores the table and the column. Rollback: redeploy the previous
-- release and leave both; trades it records have no facts, and a later release then refuses to delete them.

-- What a unit trade changed on its position. A movement has two rows in `transactions` and no row of its own,
-- so movement_id has no foreign key; deleting the movement deletes its facts in the same transaction.
CREATE TABLE IF NOT EXISTS investment_trades (
    movement_id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    account_id UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    action VARCHAR(4) NOT NULL,
    units NUMERIC(18, 6) NOT NULL,
    price NUMERIC NOT NULL,
    units_before NUMERIC(18, 6) NULL,
    average_price_before NUMERIC(18, 4) NULL,
    average_price_after NUMERIC(18, 4) NULL,
    -- Assigned under the position's lock, so it orders trades even when transaction start times overlap.
    recorded_order BIGINT GENERATED ALWAYS AS IDENTITY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT investment_trades_action_check CHECK (action IN ('buy', 'sell')),
    CONSTRAINT investment_trades_units_check CHECK (units > 0),
    CONSTRAINT investment_trades_price_check CHECK (price > 0)
);
CREATE INDEX IF NOT EXISTS idx_investment_trades_position
    ON investment_trades (user_id, account_id, recorded_order);

-- SHA-256 of the request that created a row with an idempotency key; NULL for rows recorded before this.
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS request_fingerprint VARCHAR(64) NULL;

-- A link is valid only between a plain expense and an income whose category offsets spending. Removing an
-- invalid link frees room on its expense, so the owner's remaining links are allocated again. The order and
-- the rule are those of services/reimbursement_links.reallocate; connected groups do not affect each other.
DO $$
DECLARE
    affected UUID[];
    link RECORD;
    allocated BIGINT;
BEGIN
    WITH removed AS (
        DELETE FROM reimbursement_links l
        USING transactions e, transactions r
        LEFT JOIN categories rc ON rc.id = r.category_id
        WHERE e.id = l.expense_id AND r.id = l.reimbursement_id
          AND (e.type <> 'expense' OR e.movement_id IS NOT NULL
               OR r.type <> 'income' OR NOT COALESCE(rc.offsets_spending, FALSE))
        RETURNING l.user_id
    )
    SELECT ARRAY_AGG(DISTINCT user_id) INTO affected FROM removed;

    IF affected IS NULL THEN
        RETURN;
    END IF;

    UPDATE reimbursement_links SET amount = 0 WHERE user_id = ANY(affected);
    FOR link IN
        SELECT l.reimbursement_id, l.expense_id, r.amount AS reimbursement_amount, e.amount AS expense_amount
        FROM reimbursement_links l
        JOIN transactions r ON r.id = l.reimbursement_id
        JOIN transactions e ON e.id = l.expense_id
        WHERE l.user_id = ANY(affected)
        ORDER BY l.user_id, r.date, l.reimbursement_id, e.date, l.expense_id
    LOOP
        SELECT LEAST(
            link.reimbursement_amount - COALESCE(SUM(amount) FILTER (WHERE reimbursement_id = link.reimbursement_id), 0),
            GREATEST(0, link.expense_amount - COALESCE(SUM(amount) FILTER (WHERE expense_id = link.expense_id), 0))
        ) INTO allocated
        FROM reimbursement_links
        WHERE reimbursement_id = link.reimbursement_id OR expense_id = link.expense_id;

        UPDATE reimbursement_links SET amount = allocated
        WHERE reimbursement_id = link.reimbursement_id AND expense_id = link.expense_id;
    END LOOP;
END $$;
