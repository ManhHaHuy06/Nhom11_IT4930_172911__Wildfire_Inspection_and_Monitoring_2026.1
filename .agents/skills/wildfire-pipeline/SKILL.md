# Lakehouse pipeline skill
Use when implementing crawler, Airflow, S3 publication, bootstrap or rollback behavior.
1. Consult `docs/SYSTEMS.md`, `docs/IMPLEMENTATION_STATUS.md` and input/output contracts.
2. Only add production handlers when complete and tested; do not bypass fail-closed namespace and provenance gates in existing CLI merely to get a green result.
3. Build with a tiny, explicitly scoped fixture in `test_fixture`; publish immutable run ID and manifest; rerun for idempotency and verify old pointer unchanged on failure.
4. Use source-specific retry/skip policies; never delete legacy data or run all historical source downloads.
5. Update active workflows, tests and acceptance evidence together.
