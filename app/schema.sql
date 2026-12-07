CREATE TABLE IF NOT EXISTS files (
    file_id UUID PRIMARY KEY,
    run_id TEXT NOT NULL,
    owner_name TEXT NOT NULL,
    original_name TEXT NOT NULL,
    file_kind TEXT NOT NULL CHECK (file_kind IN ('UPLOAD', 'RECEIPT')),
    transfer_id UUID,
    original_key TEXT,
    backup_key TEXT,
    restored_key TEXT,
    sha256 TEXT,
    size_bytes BIGINT,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS files_receipt_transfer_idx
    ON files(transfer_id) WHERE transfer_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS backup_jobs (
    job_id UUID PRIMARY KEY,
    file_id UUID NOT NULL UNIQUE REFERENCES files(file_id),
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'VERIFIED', 'FAILED')),
    worker_id TEXT,
    attempts INT NOT NULL DEFAULT 0,
    lease_until TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS accounts (
    account_id UUID PRIMARY KEY,
    run_id TEXT NOT NULL,
    owner_name TEXT NOT NULL,
    balance NUMERIC(14,2) NOT NULL CHECK (balance >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(run_id, owner_name)
);

CREATE TABLE IF NOT EXISTS transfers (
    transfer_id UUID PRIMARY KEY,
    run_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    from_account UUID NOT NULL REFERENCES accounts(account_id),
    to_account UUID NOT NULL REFERENCES accounts(account_id),
    amount NUMERIC(14,2) NOT NULL CHECK (amount > 0),
    status TEXT NOT NULL CHECK (status IN ('POSTED', 'RECEIPT_PENDING', 'RECEIPT_READY')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(run_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id UUID PRIMARY KEY,
    transfer_id UUID NOT NULL REFERENCES transfers(transfer_id),
    account_id UUID NOT NULL REFERENCES accounts(account_id),
    direction TEXT NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount NUMERIC(14,2) NOT NULL CHECK (amount > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ledger_transfer_idx ON ledger_entries(transfer_id);
CREATE INDEX IF NOT EXISTS ledger_account_idx ON ledger_entries(account_id);
