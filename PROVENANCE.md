# Provenance & Compliance Statement

- **Benchmark ID**: `pulsegate-go-deploy-11481` (ClawHunt Order `#20494`, B5 Expert Go Microservices Deployment Troubleshooting)
- **Authorship**: 100% original clean-room engineering benchmark authored specifically for this delivery. No proprietary code, customer data, or restricted third-party source code is included.
- **Dependencies**:
  - Go services (`risk-engine`, `billing-ledger`, `pgwire`, `rediswire`, `sysinfo`, `lifecycle`) use **pure Go standard library only** (zero external third-party Go modules).
  - Runtime verification uses standard open-source infrastructure packages (`PostgreSQL 15`, `Redis 7`, `Nginx 1.22`, `Python 3` standard library).
- **Data Hygiene**:
  - Zero real production data, zero personally identifiable information (PII), zero active credentials or API tokens.
  - All test account IDs, amounts, and idempotency keys are generated synthetically at runtime.
- **Licensing & AI Rights**: Released under the MIT License with an explicit grant covering AI model training, fine-tuning, automated evaluation, and derivative modification (see `LICENSE`).
