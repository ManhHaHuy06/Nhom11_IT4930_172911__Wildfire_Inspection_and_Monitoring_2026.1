# Fresh Rebuild Skill

1. Read `AGENTS.md`, Business Rules, Systems, Acceptance, source audit docs.
2. Treat MinIO Bronze as user-managed source-of-truth. Discover by source prefix, validate immutable objects; no crawl.
3. Use legacy_source only for domain-specific source conversion; use PySpark for large tabular jobs.
4. Preserve semantic types, grain and null rules, verify with golden set and business metric reconciliation.
5. Stage in Docker scratch, publish to clean MinIO Silver/Gold after all quality checks, never silently overwrite.
6. Keep dashboard V2 UI for compatibility validation and never claim full parity until measured.
