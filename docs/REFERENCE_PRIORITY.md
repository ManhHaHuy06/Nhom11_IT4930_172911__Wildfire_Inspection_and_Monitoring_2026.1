# Reference priority and conflicts
1. User's dated 19 Nov 2026 handover (`docs/reference_reports` contains reports; original handover supplied separately) and the latest dated addenda of `FINAL_IMPLEMENTATION_AND_ACCEPTANCE_REPORT(1).md` override older implementation status statements.
2. Operational business constraints: exclude MTBS; no FastAPI for Dashboard; preserve Streamlit; do not full-crawl/ETL/retrain by default; bootstrap one-time separately.
3. Original verified schemas/business semantics in Bronze/Silver/Gold EDA, join and quarantine reports.
4. Target Blueprint defines destination; old numbered proposal files were authored before partial V2 implementation and therefore are not evidence that nothing has been built.
5. Code and test execution in this ZIP are evidence of what this package contains, not proof of what is running on the user's host.
6. Any undocumented contradiction is an unresolved decision; do not silently change user business rules.

Historical documents are retained unmodified for traceability. They may mention the retired MTBS or the former proposed FastAPI; these mentions are NOT part of the accepted active architecture.
