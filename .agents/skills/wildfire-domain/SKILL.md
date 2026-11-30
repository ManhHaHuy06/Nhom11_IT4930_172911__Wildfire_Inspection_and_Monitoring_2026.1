# Wildfire domain and business rules skill
Use when editing geographic attribution, source normalization, Silver facts, Gold features or KPI definitions.
1. Read `AGENTS.md` and `docs/BUSINESS_RULES.md`.
2. Inspect the corresponding verified implementation in `legacy_source/` plus original EDA; archived code is reference-only and must never be imported into live DAGs.
3. Capture grain, PK/FK, CRS, units, allowed date window, null/quarantine and unmatched behavior in tests before modifying code.
4. Guard against HMS count inflation, forest/GACC many-to-many fanout and false zero-imputation.
5. Document before/after with exact input snapshot and test output.
