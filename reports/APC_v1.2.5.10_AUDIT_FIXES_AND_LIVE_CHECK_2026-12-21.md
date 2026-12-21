# APC v1.2.5.10 (`0ec4394`) — Audit Fixes & Live Verification (`2026-12-21`)

> Режим: **`STRICT SHADOW ONLY`**. `.env` и пользовательские таблицы `hudozhnik.db` (блок 1) не затрагивались и не экспортировались. `APC BASELINE` (`config_hash`, `17/17` Golden Master, `weex_request`) не изменён.

## 1. Выявленные проблемы (из живого `/apc_barriers` и `apc_only_audit.sqlite3`)

1. **`TS reliable: 0` при `1224 / 2286` точках с валидным `exchange_ts_ms > 0`:**
   - Причина 1: `apc_trajectories.timestamp_reliability` ставился `'TIMESTAMP_UNKNOWN'` при создании и обновлялся **только** в `finalize_trajectory()`. Пока траектории были `ACTIVE`, отчёт всегда показывал `TS reliable: 0`.
   - Причина 2: при рестарте процесса `OpportunityTracker.__init__()` создавал пустой `_active_trajectories = {}` и **бросал** `status='ACTIVE'` строки в SQLite как вечные «сироты» (5 строк до `6fb74ef` и 4 строки после — ни одна никогда бы не завершилась).
2. **`Capacity loss: 30.77% → 40.00%` при половине пустых слотов (`active=4/8`):**
   - `StrategyQuotaAllocator` (`P0-1`) при `max_active_trajectories=8` резервировал по `2` слота для `VEB` и `LSR`, из-за чего `APC` упирался в `STRATEGY_QUOTA_EXCEEDED_PROTECTING_OTHER_GUARANTEES` на `4` активных траекториях, оставляя 4 слота пустыми.
3. **`Exec valid: 0 · Exec coverage: 0.0%` выглядело как баг логгера:**
   - Все `9` текущих траекторий — `REFERENCE_TRAJECTORY` (`E0/E1/E2` до этапа исполнения); ни одной `EXECUTION_TRAJECTORY` ещё не создано. Единственный сигнал `LSR INITUSDT` случился ещё на `156f4a6` (до фикса `6fb74ef` по пробросу `entry_ticks`/`execution_exchange`).
4. **Разночтение чисел сигналов `APC` в разных отчётах:**
   - `SEQUENTIAL_FUNNEL`: `Structural setup: 2` (уникальные кандидаты за 24ч);
   - `MULTI-STRATEGY`: `APC Signals: 3` (`apc_evaluations WHERE structural_signal = 1`);
   - `Диагностика Grade C`: `8` (гистограмма оценок `grade='C'`).

## 2. Что исправлено в `v1.2.5.10` (`0ec4394`)

- **`code/backend/apc/opportunity_tracker.py`:**
  - Добавлен `finalize_orphaned_trajectories()` — закрывает строки `apc_trajectories` со `status='ACTIVE'`, отсутствующие в памяти после рестарта, как `status='TRUNCATED'`, `trajectory_complete=0`, `replay_quality='REPLAY_INSUFFICIENT_DATA'`, вычисляя **честный** `timestamp_reliability` из `apc_trajectory_points` (`COUNT(*) > 0 AND missing_ex == 0` → `TIMESTAMP_RELIABLE`, иначе `TIMESTAMP_UNKNOWN`), и проставляет `apc_sampling_decisions.tracking_completed_ts_ms`.
  - В `get_barriers_report()` добавлен live-расчёт `timestamp_reliability` для `ACTIVE` траекторий из `apc_trajectory_points`, а также поля: `trajectories_active`, `trajectories_truncated`, `reference_trajectories_count`, `execution_trajectories_count`, `timestamp_reliable_active`, `timestamp_reliable_finalized`.
- **`code/backend/apc/research/runtime.py`:**
  - На старте `ResearchRuntimeCoordinator` (при `opportunity_tracker.enabled`) вызывается `finalize_orphaned_trajectories()`.
- **`code/backend/apc/tg_views.py`:**
  - В `/apc_barriers` явно показываются `(active: ..., truncated: ...)`, `Exec valid: X/Y trj`, `(exec-trj: Y)` и `(act: ..., fin: ...)` для `TS reliable`.
  - В `/apc_strategies` добавлена сноска: `APC Signals = eval-записи structural_signal=1 (≠ уник. кандидаты)`.
- **`code/tests/apc/test_research_runtime_wiring.py`:**
  - Добавлен `test_orphan_recovery_and_live_ts_reliability_in_barriers_report`.
- **VDS systemd drop-in (`apc-build-commit.conf`):**
  - `APC_BUILD_COMMIT=0ec4394`
  - `APC_RESEARCH_MAX_ACTIVE_TRAJECTORIES=16` (`APC:2 / VEB:2 / LSR:2 / dynamic:10` — контракт `P0-1` гарантированных слотов `VEB`/`LSR` сохранён).

## 3. Проверка локально и вживую на VDS

- Локальные тесты: `pytest -W error tests/apc/test_research_runtime_wiring.py tests/apc/test_v125_opportunity_tracker.py tests/apc/test_multi_strategy_research.py tests/apc/test_golden_master.py tests/test_apc_notifier.py` → **`73 passed`**, `git diff --check` чист, AST `#180` — `0` live-ордеров.
- VDS после рестарта (`hudozhnik: active`, `PRAGMA integrity_check = ok`):
  - `apc_trajectories`: `[('TRUNCATED', 'TIMESTAMP_RELIABLE', 4), ('TRUNCATED', 'TIMESTAMP_UNKNOWN', 5)]`
  - `/apc_barriers`: `Completed: 0 / 9 (active: 0, truncated: 9)`, `Exec valid: 0/0 trj`, `Exec coverage: 0.0% (exec-trj: 0)`, `TS reliable: 4`.
- Свежая санитизированная БД (только 19 таблиц `apc_*`, `0` совпадений по IP/секретам): `data/apc_only_audit.sqlite3.gz` (`888K`).

## 4. Что осознанно НЕ меняли

- **`WEEX` (`ok=7 err=4`, `p95=5101ms`, `SYMBOL_NOT_FOUND`):** по логам VDS ошибки идут от **Radar derivatives** (`fundingRate`/`openInterest` на `PEPEUSDT` → HTTP `400` + SSL `ConnectTimeout`/`Errno 104` на `api-contract.weex.com`). Подпись `weex_request` не трогалась; контур `VEB`/`LSR` уже работает через `bybit,binance`.
- **`VEB_NATIVE` отсутствует в `apc_research_books`:** книга создаётся лениво при первом структурном сигнале `VEB` (штатное поведение).
- **`E0/E1` `executable_entry_price = NULL`:** по контракту `#62/#124` не подставляем синтетическую цену исполнения без причинной котировки.
- **Прошлое `Capacity loss: 40.00%` (6 отклонённых до рестарта):** исторические решения в `apc_sampling_decisions` сохранены честно (не перезаписываем историю); новый лимит `16` действует на будущие сигналы.
