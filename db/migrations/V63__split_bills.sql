-- Shared bills (split-bill D2). Nothing in the ledger reads these tables. Whole rupiah amounts.
-- Foreign keys carry the owner, so a bill can only name its own account's people and transactions.
CREATE UNIQUE INDEX IF NOT EXISTS uq_transactions_owner_id ON transactions (user_id, id);

CREATE TABLE IF NOT EXISTS split_people (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name VARCHAR(60) NOT NULL CHECK (char_length(btrim(name)) BETWEEN 1 AND 60),
    -- International digits without "+", as a WhatsApp chat link takes them.
    phone VARCHAR(15) NULL CHECK (phone ~ '^[1-9][0-9]{7,14}$'),
    -- [{provider, number, holder}]: where this person receives money.
    payments JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(payments) = 'array'),
    is_self BOOLEAN NOT NULL DEFAULT FALSE,
    archived_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (user_id, id)
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_split_people_self ON split_people (user_id) WHERE is_self;

CREATE TABLE IF NOT EXISTS split_bills (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    title VARCHAR(120) NOT NULL DEFAULT '',
    bill_date DATE NOT NULL,
    total BIGINT NULL CHECK (total > 0),
    -- The payer need not be one of the people who share the bill.
    payer_person_id UUID NULL,
    payer_opened_at TIMESTAMPTZ NULL,
    -- Name and accounts are copied from the payer, so an old bill keeps what was sent.
    payer_name VARCHAR(60) NULL,
    payments JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(payments) = 'array'),
    expense_id UUID NULL,
    message_language VARCHAR(2) NOT NULL CHECK (message_language IN ('id', 'en')),
    version INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (user_id, id),
    -- Checked at commit, so deleting an account can remove its people and bills in any order.
    FOREIGN KEY (user_id, payer_person_id) REFERENCES split_people (user_id, id)
        DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (user_id, expense_id) REFERENCES transactions (user_id, id) ON DELETE SET NULL (expense_id)
);
CREATE INDEX IF NOT EXISTS idx_split_bills_user_date ON split_bills (user_id, bill_date DESC, created_at DESC);

CREATE TABLE IF NOT EXISTS split_bill_members (
    user_id UUID NOT NULL,
    bill_id UUID NOT NULL,
    person_id UUID NOT NULL,
    position SMALLINT NOT NULL,
    name VARCHAR(60) NOT NULL,
    message_opened_at TIMESTAMPTZ NULL,
    paid_by_hand_at TIMESTAMPTZ NULL,
    repayment_id UUID NULL,
    -- The bill linked the repayment to its expense, so undoing removes that link and no other.
    repayment_linked BOOLEAN NOT NULL DEFAULT FALSE,
    -- The share when it was marked as paid, so a later change of the bill shows what is still open.
    paid_share BIGINT NULL,
    PRIMARY KEY (bill_id, person_id),
    FOREIGN KEY (user_id, bill_id) REFERENCES split_bills (user_id, id) ON DELETE CASCADE,
    FOREIGN KEY (user_id, person_id) REFERENCES split_people (user_id, id) DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (user_id, repayment_id) REFERENCES transactions (user_id, id) ON DELETE SET NULL (repayment_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_split_bill_members_repayment
    ON split_bill_members (repayment_id) WHERE repayment_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS split_bill_lines (
    bill_id UUID NOT NULL REFERENCES split_bills(id) ON DELETE CASCADE,
    position SMALLINT NOT NULL,
    name VARCHAR(120) NOT NULL,
    quantity NUMERIC(9, 3) NOT NULL CHECK (quantity > 0),
    amount BIGINT NOT NULL CHECK (amount >= 0),
    PRIMARY KEY (bill_id, position)
);

-- A line without shares belongs to everyone in the bill.
CREATE TABLE IF NOT EXISTS split_line_shares (
    bill_id UUID NOT NULL,
    line_position SMALLINT NOT NULL,
    person_id UUID NOT NULL,
    weight SMALLINT NOT NULL CHECK (weight BETWEEN 1 AND 99),
    PRIMARY KEY (bill_id, line_position, person_id),
    FOREIGN KEY (bill_id, line_position) REFERENCES split_bill_lines (bill_id, position) ON DELETE CASCADE,
    FOREIGN KEY (bill_id, person_id) REFERENCES split_bill_members (bill_id, person_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS split_bill_charges (
    bill_id UUID NOT NULL REFERENCES split_bills(id) ON DELETE CASCADE,
    position SMALLINT NOT NULL,
    kind VARCHAR(10) NOT NULL CHECK (kind IN ('tax', 'service', 'delivery', 'discount', 'other')),
    label VARCHAR(60) NOT NULL DEFAULT '',
    amount BIGINT NOT NULL,
    spread VARCHAR(10) NOT NULL CHECK (spread IN ('ordered', 'equal')),
    -- Already inside the prices: shown, never added.
    included BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (bill_id, position),
    CHECK (CASE kind WHEN 'discount' THEN amount <= 0 WHEN 'other' THEN TRUE ELSE amount >= 0 END)
);

CREATE TABLE IF NOT EXISTS split_bill_photos (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    bill_id UUID NOT NULL REFERENCES split_bills(id) ON DELETE CASCADE,
    path VARCHAR(200) NOT NULL,
    uploaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_split_bill_photos_bill ON split_bill_photos (bill_id, uploaded_at);
CREATE INDEX IF NOT EXISTS idx_split_bill_photos_uploaded ON split_bill_photos (uploaded_at);

-- One row per read: the daily limit, the one-at-a-time rule, and the outcome without any content.
-- It outlives its bill, so deleting a bill does not give reads back.
CREATE TABLE IF NOT EXISTS split_bill_reads (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    bill_id UUID NULL REFERENCES split_bills(id) ON DELETE SET NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ NULL,
    outcome VARCHAR(50) NULL,
    model VARCHAR(50) NOT NULL,
    prompt_version VARCHAR(50) NOT NULL,
    input_tokens INTEGER NULL,
    output_tokens INTEGER NULL
);
CREATE INDEX IF NOT EXISTS idx_split_bill_reads_user ON split_bill_reads (user_id, started_at DESC);
