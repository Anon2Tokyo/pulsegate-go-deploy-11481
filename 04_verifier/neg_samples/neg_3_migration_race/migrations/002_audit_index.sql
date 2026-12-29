-- BUG (D3): Non-idempotent index creation without IF NOT EXISTS.
CREATE INDEX idx_ledger_account_id ON ledger_entries (account_id);
