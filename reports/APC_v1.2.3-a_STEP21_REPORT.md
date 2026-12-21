# APC v1.2.3-a — Step 2.1 Completion Report (RULE 20)

Date: 2026-12-20
Branch: `feat/apc-tg-shadow`
Working directory: `/storage/emulated/0/Projects/TRADINGAI/tradingai-app`

## 1. Current version and commit
- Baseline Gate 1 `APC v1.2.2` commit: `c1f9b03` (`feat(apc): v1.2.2 synchronized quotes, ms timestamps and basis diagnostics`).
- Step 2.1 (`APC v1.2.3-a`) is implemented in the working tree. It is intentionally **not committed** and **not deployed** yet (waiting for human confirmation).
- `SCHEMA_VERSION = 14`.

## 2. Confirmed root causes
- Not a bug-fix step: no confirmed production root causes were addressed.
- Pre-existing unrelated test-finalization note: `ResourceWarning: unclosed <ssl.SSLSocket>` after the full suite; it is not from APC tests and was present before Step 2.1.

## 3. Remaining hypotheses
- The pre-existing SSL socket warning is unrelated to this step and left untouched.
- Step 2.1 is a foundation only: `runner.py` does not yet call the new lifecycle, so production shadow behavior is unchanged until Step 2.2.

## 4. Files changed / created (Step 2.1)
Modified:
- `backend/db.py`
- `backend/apc/market_data.py`
- `backend/apc/storage.py`
- `backend/apc/__init__.py`
- `tests/test_apc_lifecycle.py` (new)
- `tests/test_apc_storage.py`
- `tests/test_apc_market_data.py`
- Schema-version assertion updates: `tests/test_phase9_9.py`, `tests/test_crop_and_chat_history.py`, `tests/test_radar_extra_channels.py`
Created:
- `backend/apc/lifecycle.py`

Untouched by Step 2.1: `backend/apc/runner.py`, `backend/apc/engine.py`, `backend/apc/notifier.py`, `bot/main.py`, `webapp/`, `backend/radar/`, `backend/exchanges/`, `.env`, `data/hudozhnik.db`.

## 5. Database changes (v14)
New tables:
- `apc_candidates`
- `apc_market_snapshots`
- `apc_execution_attempts`

New indexes:
- `idx_apc_cand_state_next`
- `idx_apc_cand_symbol_state`
- `idx_apc_snapshots_symbol_ts`
- `idx_apc_exec_attempts_cand`
- `ux_apc_trade_profile_impulse` (partial unique index on `strategy_version, COALESCE(profile_id,'BASELINE'), symbol, impulse_close_ts` where `impulse_close_ts IS NOT NULL`)

New nullable columns:
- `apc_evaluations`: `candidate_id`, `profile_id`, `snapshot_id`, `candidate_policy_version`, `execution_policy_version`, `fill_model_version`, `risk_model_version`, `build_commit`, `structural_signal`, `executable_signal`, `execution_attempt_no`
- `apc_virtual_trades`: `candidate_id`, `profile_id`, `impulse_close_ts`, `confirmation_close_ts`, `candidate_policy_version`, `execution_policy_version`, `fill_model_version`, `risk_model_version`, `config_hash`, `build_commit`

Migration: idempotent additive `_migrate_apc_v14_candidate_lifecycle(conn)`; `init_db()` also defines v14 tables/columns for clean databases; `backup_database()` verifies new tables when they exist in the source.

## 6. Configuration changes
- No `.env` or production configuration changed.
- Added pure `LifecycleConfig` defaults (registration age 180s, candidate TTL 420s, event/impulse grace 185s, confirmation entry TTL 30s, max k=3, min closed candles=30, retry interval 2000ms, retry max attempts 10) and policy constants `CANDIDATE_POLICY_VERSION=1.2.3`, `EXECUTION_POLICY_VERSION=1.2.3`, `FILL_MODEL_VERSION=1.2.1`, `RISK_MODEL_VERSION=1.2.1`.

## 7. Trading behavior changes
- None in the live shadow path yet: `runner.py` is not wired to the new module in Step 2.1 (planned for Step 2.2).
- New pure campaign foundation implements: raw Decimal reference candles (32 by default), multi-venue quote salvo, k=1..3 confirmation progression, profile independence, TTL/EXPIRY/SIGNAL_EXPIRED, deterministic per-venue independent TradePlan ranking, execution retry policy, and atomic SQLite position registration.

## 8. New automated tests (20)
- `tests/test_apc_lifecycle.py` (13): Tests #8, #9, #10, #11, #12, #13+TTL, #31/#32 profile independence, #33–#36 retry policy, #42/#43/#53 venues/determinism, config hash secrets exclusion, irreversible pullback break, structural setup.
- `tests/test_apc_storage.py` (4 new): v13→v14 migration + backup + unique impulse index; candidate/snapshot/attempts/save_evaluation v14 fields; Test #14 restart recovery + Test #15 merge event without TTL extension; Tests #16/#38/#39/#40 multithreaded atomic registration races.
- `tests/test_apc_market_data.py` (3 new): `fetch_reference_raw_1m_candles` >=30 raw Decimal candles + strict continuity; `quantize_raw_candles`/`resolve_venue_price_scale`; Test #41 single-exchange failure in multi-venue salvo.

## 9. Actual test results
Executed from `tradingai-app`:
- `python -m pytest -q -W error`: **458 passed, 5 subtests passed**; failed 0, skipped 0, newly added 20.
- `git diff --check`: OK (exit 0).
- `py_compile` of changed modules: OK.
- Note: after the pytest summary, Python finalization prints the pre-existing unrelated `ResourceWarning: unclosed <ssl.SSLSocket>` (not from APC tests).

## 10. Backward compatibility status
- v13→v14 migration is additive and idempotent; no historical rows deleted or rewritten.
- Existing `save_evaluation` and `open_virtual_trade` remain compatible; new fields are optional with `None` defaults.
- Schema assertions in existing tests updated from 13 to 14; `backup_database` row_count expectations updated for the three new tables.

## 11. Historical data preservation status
- Covered by regression test: a real v13 database with `1.2.1` and `1.2.2` evaluation/trade rows migrates to v14 twice without losing rows; values remain unchanged; pre-migration and post-migration backups pass integrity check; unique partial index is present.
- No production DB migration was executed; production `.env` and DB were not touched.

## 12. Known risks and limitations
- New lifecycle is not connected to `runner.py` yet (by Step 2.1 scope).
- `advance_candidate_on_candles` and storage APIs are tested in isolation; full end-to-end runtime behavior will be validated in Step 2.2.
- `fetch_multi_venue_synchronized_quotes` requires reference symbol resolution (passed explicitly or resolved from cache/variants); default no-reference call returns reference-unavailable states by design.
- Full test run still emits the pre-existing unrelated SSLSocket finalization warning.

## 13. Rollback procedure
- Since Step 2.1 is uncommitted: revert the working tree files listed in section 4 (or keep them and checkout baseline `c1f9b03` for a clean state).
- Migration is additive: no destructive rollback needed for existing v13 tables. If a v14 DB is rolled back in code, the new tables/columns can remain harmlessly; restore from `backup_database()` backup if required.
- Gate 1 checkpoint remains available at commit `c1f9b03`.

## 14. Acceptance gate status
- Step 2.1 (`v1.2.3-a`) implementation and tests: complete locally.
- Gate 2 (`v1.2.3-b`, runner integration) is not claimed yet; awaiting Step 2.2.
- Commit of Step 2.1 and VDS deploy intentionally pending human approval.

## 15. Recommended next action
- Review this working-tree diff; then run Step 2.2 (`v1.2.3-b`): wire `lifecycle.py` into `runner.py`, validate shadow behavior, and close Gate 2.

## 16. Whether explicit human approval is required
- **Yes** for committing Step 2.1 changes, for deploying to VDS, and for any production configuration/database action.
