-- D3 fix: Idempotent index creation.
CREATE INDEX IF NOT EXISTS idx_ledger_account_id ON ledger_entries (account_id);
