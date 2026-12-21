# RULE 20 Engineering Report — APC Shadow `v1.2.5` (Local Implementation Only)

* **Статус:** `LOCAL IMPLEMENTATION COMPLETE — MANDATORY STOP FOR HUMAN APPROVAL`
* **Режим эксплуатации:** `STRICT SHADOW ONLY` (реальные ордера невозможны, `APC_OPPORTUNITY_TRACKER_ENABLED = False` по умолчанию)
* **VDS (`<VDS_IP>`):** **НЕ ТРОГАЛСЯ** — продолжает чистое 24ч+ окно Gate 3A/3B на коммите `a66d16c`.

---

## 1. Current Version and Commit
- **Branch:** `feat/apc-tg-shadow`
- **Base commit on VDS (pushed to `origin`):** `a66d16c` (`APC v1.2.4`, SQLite `v15`)
- **Local micro-commit ahead of VDS:** `1c7af51` (`fix(apc): mark live-readiness metrics as NOT_OBSERVED/INSUFFICIENT_DATA when sample is incomplete`)
- **Uncommitted local working tree:** APC `v1.2.5` Opportunity / Counterfactual Tracker + Gate 3 local checks (`#101–135`), SQLite `SCHEMA_VERSION = 16` (additive).

## 2. Confirmed Root Causes & Findings (Today, `CODE_CONFIRMED` + `DATA_CONFIRMED`)
1. **`LOW_LIQUIDITY_24H` (`153` отказов за окно `67b4a6a`, `DATA_CONFIRMED` + `CODE_CONFIRMED`):**
   - `null/missing = 0`, `zero = 0`, все `153` имели реальный объём `[$500k, $15M)`.
   - Источник: `backend/radar/market.py:107` пропускает монеты `>= $500k` для UI Радара (`source='market'`, `144/153` случаев + `9` `cryptoarsenal`), а APC в `runner.py:1705-1724` режет `< $15M` и при `low_liquidity=True` маркирует отказ дефолтным `preferred_exchanges[0] = 'bingx'`.
2. **`27` попыток исполнения (`OUSDT`, `67b4a6a`) + новый живой сигнал (`JELLYJELLYUSDT`, `a66d16c`, `DATA_CONFIRMED`):**
   - `OUSDT`: `9` раундов × `3` биржи = `27` попыток строго внутри `+3.2s..+28.9s` (`<= 30s` TTL, без продления).
   - `JELLYJELLYUSDT` (`a66d16c`): `9` раундов × `2` биржи (`bitunix`/`weex`, `bingx` отсечён negative-кэшем) = `18` попыток строго внутри `+2.4s..+28.2s`, `age` перестал быть `0ms`.
3. **Смешение `RTT` и `exchange_quote_age_ms` при `LOCAL_RECEIVE_TIME` (`DATA_CONFIRMED` + `CODE_CONFIRMED` → `FIXED` локально):**
   - На живой записи `JELLYJELLYUSDT` (`Bitunix`, `TIMESTAMP_UNKNOWN`) `exec_quote_age_ms=509ms` при `exec_rtt_ms=508ms`. Исправлено в `market_data.py`: `exchange_quote_age_ms = None` при неизвестной метке биржи, отдельно `local_receipt_age_ms` и `network_rtt_ms` (`#101–102`).
4. **Методологические поправки внешнего аудита (`APC_v1.2.5_External_Audit_Astra_2026-12-21.md`, все 20 пунктов реализованы):**
   - Устранены `P0.1` (независимые причинные когорты без ретроспективного добора `E0/E1`), `P0.2` (раздельный учёт `sampling_selected` vs `capacity_admitted` и честный IPW), `unsigned 64-bit` SQLite `OverflowError` (`random_uint64_hex TEXT`), утечка в той же миллисекунде `(available_ts_ms, sequence_id)`, `CLOCK_DISCONTINUITY`, общие `MarketStreamKey`, `BarrierEvidence`/`BarrierOrder`/`BarrierProbabilityBounds`, `Conditional Continuation Analysis`, `Move Retention Ratio`, 6-уровневая шкала `Gate 3.5A`.

## 3. Remaining Hypotheses
- Экономическая состоятельность цепочки `Аномалия → Импульс → Откат → Подтверждение` (`E0` vs `E1` vs `E2`, `Move Retention Ratio`, вклад фильтров) остаётся **недоказанной** до сбора данных `v1.2.5` и прогона `v1.2.6` Deterministic Replay (`TRADING_EDGE: NOT_ESTABLISHED`).
- Живая рыночная валидация SLA сопровождения на VDS (`a66d16c`) остаётся `GATE_3A_MARKET_VALIDATION: IN_PROGRESS` / `EXECUTION_VALIDATION: NOT_OBSERVED` до открытия реальной виртуальной сделки (при этом локальный синтетический стресс-тест на 8 позициях + 8 траекториях пройден).

## 4. Files Changed
### Новые проектные документы (вне `tradingai-app`, корень проекта)
- `APC_v1.2.5_External_Audit_Astra_2026-12-21.md` — полная дословная расшифровка внешнего аудита (6 скриншотов, разделы 1–19).
- `APC_v1.2.5_DATA_CONTRACT.md` — контракт данных и DDL 8 таблиц SQLite `v16`.
- `APC_v1.2.5_SAMPLING_SPEC.md` — спецификация независимых когорт, SHA-256 IPW, стопов `E0/E1` и `Gate 3.5A`.
- `APC_v1.2.5_RESOURCE_BUDGET.md` — оценка ресурсов и матрица оффлайн-нагрузки.

### Новые модули кода (4 изолированных модуля + 1 тест-файл в `tradingai-app`)
- `backend/apc/causal_store.py` — `CausalMarketDataStore` (единый `sequence_id` публикации, same-ms причинность, `CLOCK_DISCONTINUITY`, ограниченная очередь, `iter_causal_events`).
- `backend/apc/sampling.py` — `SamplingCohort`, `make_sampling_decision` (length-prefixed SHA-256, целая рациональная арифметика, `random_uint64_hex`), `build_causal_entry_anchor`, стоп-модели `E0/E1`, `evaluate_capacity_loss`, честный `compute_ipw_metrics`.
- `backend/apc/barrier_tracker.py` — `MarketStreamKey`/`MarketStreamCollector`, 3 типа траекторий, 4 семейства барьеров `-1.00R..+5.00R`, `BarrierEvidence`, `BarrierOrder`, `barrier_probability_bounds`, `calculate_move_retention`, `compute_conditional_continuation`.
- `backend/apc/opportunity_tracker.py` — `OpportunityTrackerConfig` (`enabled=False` по умолчанию), `OpportunityTracker`, `build_liquidity_rejection_audit`, `get_barriers_report`, `evaluate_gate35a_viability`.
- `tests/apc/test_v125_opportunity_tracker.py` — тесты сценариев `#101–135`, `#59–64`, `#68–70`, `#72–73`, миграция `v16`, `/apc_barriers`, `Gate 3.5A`, оффлайн-нагрузка.

### Изменённые существующие файлы (`tradingai-app`)
- `backend/db.py` — `SCHEMA_VERSION = 16`, аддитивная `_migrate_apc_v16_opportunity_tracker` (8 таблиц + `apc_virtual_trades.contract_spec_json`).
- `backend/apc/market_data.py` — `local_receipt_age_ms`, `exchange_quote_age_ms` (`None` при неизвестной биржевой метке), `clock_uncertainty_ms`, выделенный `monitor_http_client` / `_owned_monitor_client` (`priority="monitor"`).
- `backend/apc/storage.py` — сохранение `contract_spec_json` в `open_virtual_trade_atomic`, добавлен `get_execution_attempt_summary`.
- `backend/apc/runner.py` — раздельные `poll_started_intervals_ms` / `successful_quote_intervals_ms` / `position_state_update_intervals_ms`, сохранение `contract_spec_json`, поддержка `funding_interval_ms` (`FUNDING_SETTLEMENT_CONFIRMED` vs `FUNDING_BOUNDARY_ESTIMATED`), тонкий guarded-хук `opportunity_tracker` (`None` по умолчанию).
- `backend/apc/tg_views.py` — `/apc_barriers [24h|7d|all] [E0|E1|E2|quality]` с явными знаменателями, `[lower..upper]` bounds и `DATA QUALITY`.
- `backend/apc/__init__.py` — экспорт новых модулей и `format_barriers_message`.
- Обновлённые ассерты версии схемы (`15 → 16`, строго по `RULE 17`): `tests/test_apc_storage.py`, `tests/test_crop_and_chat_history.py`, `tests/test_phase9_9.py`, `tests/test_radar_extra_channels.py`.

## 5. Database Changes (`SCHEMA_VERSION = 15 → 16`, `RULE 04`)
- **Строго аддитивно:** 8 новых таблиц (`apc_causal_events`, `apc_root_opportunities`, `apc_opportunity_anchors`, `apc_sampling_decisions`, `apc_trajectories`, `apc_trajectory_points`, `apc_trajectory_candles`, `apc_barrier_touches`) + 1 nullable колонка `apc_virtual_trades.contract_spec_json`.
- Ни одна существующая таблица `v15` не удалена, не пересоздана и не переписала исторические строки.

## 6. Configuration Changes
- Все параметры `BASELINE` в `.env` и `RunnerConfig` **не менялись**.
- Новые env-параметры `v1.2.5` (все выключены по умолчанию): `APC_OPPORTUNITY_TRACKER_ENABLED=false`, `APC_RESEARCH_HORIZON_SEC=3600`, `APC_RESEARCH_SAMPLE_INTERVAL_MS=5000`, `APC_RESEARCH_MAX_ACTIVE_TRAJECTORIES=8`, `APC_RESEARCH_SAMPLING_VERSION=1.0.0`, `APC_RESEARCH_ROOT_SAMPLE_PROBABILITY=0.10`, `APC_RESEARCH_E0_SAMPLE_PROBABILITY=0.50`, `APC_RESEARCH_E1_SAMPLE_PROBABILITY=1.00`, `APC_RESEARCH_E2_SAMPLE_PROBABILITY=1.00`, `APC_RESEARCH_CAPACITY_WARNING_PCT=5.0`, `APC_RESEARCH_CAPACITY_CRITICAL_PCT=15.0`, `APC_RESEARCH_WRITE_BATCH_SIZE=100`, `APC_RESEARCH_WRITE_FLUSH_INTERVAL_MS=1000`.

## 7. Trading Behavior Changes
- **Ноль изменений в торговых решениях `BASELINE`:** `engine.py` и `lifecycle.py` не затрагивались, все `17/17` эталонов `Golden Master` идентичны при `tracker=ON` и `tracker=OFF` (тест `#135`).

## 8. New Automated Tests
- Добавлено **14 объединённых тестовых функций** в `tests/apc/test_v125_opportunity_tracker.py`, покрывающих **все 35 сценариев `#101–135`** плюс `#59–64`, `#68–70`, `#72–73`, миграцию `v16`, `/apc_barriers`, `Gate 3.5A` и оффлайн-бенчмарк нагрузки.

## 9. Actual Test Results & Measured Offline Load Benchmark
- `git diff --check`: **0 ошибок**.
- Полный прогон `python -m pytest -q -W error`: **`584 passed, 5 subtests passed, 0 failed, 0 skipped, 0 warnings`** (`87.08s`).
- `tests/apc/test_golden_master.py`: **`17 passed`** (эталонные JSON не менялись).
- **Реальные измеренные показатели локального нагрузочного теста** (`8` активных траекторий × `500` тиков = `4000` точек + `500` causal events в реальной SQLite `v16`):
  - Прирост файла SQLite: `372 736 → 1 019 904` байт (**`+647 168` байт** = **`161.8 байт/точку`** включая индексы и causal-события).
  - Экстраполяция при `8` *непрерывно* активных траекториях (`138 240` точек/сут): **`21.33 MB/сут`** (`1.87 GB` за 90 дней при `30 GB` свободно на VDS).
  - Память (`tracemalloc`): текущее **`1.048 MB`**, пик **`1.051 MB`**.
  - Время тика `poll + SQLite batch flush`: медиана **`5.79 ms`**, `p95 = 10.23 ms`, `max = 29.99 ms`.
  - Стресс-тест мониторинга (`8` открытых позиций + `8` траекторий + медленный scanner + параллельный `/apc_funnel` + batch writer): **`max(successful_quote_interval_ms) <= 2500 ms`**, **`gaps_over_10s == 0`**.

## 10. Backward Compatibility Status
- Полная обратная совместимость со схемой `v15` и всеми API `v1.2.4`; `OpportunityTracker` отключён по умолчанию (`0` сетевых вызовов и `0` записей в БД при `enabled=False`).

## 11. Historical Data Preservation Status
- Все исторические таблицы `v15` проверены миграционными тестами (`test_migration_v14_to_v15_and_backup_preserve_history`, `test_v15_to_v16_additive_migration_preserves_history_and_apc_barriers_view`) с `PRAGMA integrity_check = ok`.

## 12. Known Risks and Limitations
1. В `v1.2.5` сбор траекторий работает на дискретном шаге `5s` (не тиковом WebSocket), поэтому касания внутри 5-секундного интервала честно маркируются как `AMBIGUOUS`/`NOT_OBSERVED` с диапазоном `[lower..upper]`.
2. Полное автоматическое подключение `runner.py` к регистрации `E0/E1/E2` на каждом тике оставлено под явным флагом `APC_OPPORTUNITY_TRACKER_ENABLED=False` — на VDS ничего не активировано.
3. Известный pre-existing `ResourceWarning: unclosed <ssl.SSLSocket ...>` на финализации процесса вне APC-тестов (код выхода pytest `0` с `-W error`).

## 13. Rollback Procedure
- Локально: патч не закоммичен; при необходимости откат выполняется стандартным `git checkout` / сохранением бэкапа.
- На будущем деплое VDS (после одобрения): перед миграцией `v15 → v16` обязателен онлайн-бэкап `sqlite3.backup()` + `PRAGMA integrity_check = ok`; откат кода `a66d16c` полностью совместим с аддитивными таблицами `v16` или откатом БД из бэкапа.

## 14. Acceptance Gate Status
- `GATE_3A_CODE_REMEDIATION`: `COMPLETED_PER_REPORT` (`a66d16c` на VDS + локальные `#101–111`)
- `GATE_3A_MARKET_VALIDATION`: `IN_PROGRESS` (VDS `a66d16c` с `2026-12-21 11:56:02 UTC`)
- `GATE_3B_MARKET_DIAGNOSTICS`: `IN_PROGRESS`
- `V1_2_5_LOCAL_IMPLEMENTATION`: `READY_FOR_REVIEW` (`584 passed -W error`)
- `EXECUTION_VALIDATION`: `NOT_OBSERVED`
- `TRADING_EDGE`: `NOT_ESTABLISHED`

## 15. Recommended Next Action
1. Провести ревью патча `v125_review.patch` и этого отчёта (при необходимости передать внешнему аудитору).
2. После одобрения — закоммитить `v1.2.5` локально в `feat/apc-tg-shadow` (деплой на VDS — **только** после закрытия 24ч+ окна Gate 3 на `a66d16c` и отдельного подтверждения владельца).

## 16. Explicit Human Approval Required?
- **ДА — ОБЯЗАТЕЛЬНЫЙ STOP.** Коммит `v1.2.5`, push и любой деплой на VDS заблокированы до явного подтверждения владельца проекта.
