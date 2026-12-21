# RULE 20 Engineering Report — Multi-Strategy Shadow Research (`v1.2.5.1` → `v1.2.5.4`)

* **Статус:** `LOCAL IMPLEMENTATION COMPLETE — MANDATORY STOP BEFORE ANY VDS CHANGES`
* **Режим эксплуатации:** `STRICT SHADOW ONLY` (все новые флаги `FALSE` по умолчанию, реальные ордера недостижимы на уровне архитектуры — проверено AST-тестом `#180`)
* **VDS (`<VDS_IP>`):** **НЕ ТРОГАЛСЯ** — продолжает чистое 24ч+ окно Gate 3A/3B на `a66d16c`.

---

## 1. Current Version and Commits (`feat/apc-tg-shadow`, строго раздельные коммиты)
- `a66d16c` — боевой VDS Gate 3A (`origin/feat/apc-tg-shadow`, SQLite `v15`, не тронут).
- `1c7af51` — микро-коммит Telegram UX (`NOT_OBSERVED` / `INSUFFICIENT_DATA` в `Готовность к Live`).
- `3b116e7` — **`v1.2.5`** (отдельный локальный коммит: `Causal Store`, `Sampling`, `Opportunity & Barrier Tracker`, SQLite `v16`, `/apc_barriers`, Gate 3 `#101–135`, без смешивания с VEB/LSR).
- `dd9b11b` — **`v1.2.5.1`** (`Research Universe`, `Strategy Interface`, `Shared Candle Cache`, `Feature Store` + `Market Regime Classification`).
- `fc189af` — **`v1.2.5.2`** (`VEB v1.0.0`, `LSR v1.0.0`, `P0-5 Economic Feasibility Audit`).
- `a7f6fe6` — **`v1.2.5.3`** (SQLite `v17` 5 изолированных таблиц `P0-2`, `ShadowBookManager`, `ExecutionAdapter`, `MultiStrategyRouter`, `StrategyQuotaAllocator` `P0-1`, фиксация всех сигналов `P0-3`).
- `31b4553` — **`v1.2.5.4`** (`comparison.py`, `Common Equal-Risk Benchmark`, `Market Regimes`, 6 админ-команд Telegram, тесты `#136–195` + 14-позиционный стресс-тест `P0-4`).

## 2. Confirmed Root Causes / Architectural Requirements Addressed
- Устранена зависимость от единственной сверхизбирательной гипотезы (`APC BASELINE`: `577 → 1` за 24ч) путём добавления двух ортогональных стратегий (`VEB v1.0.0` и `LSR v1.0.0`) при полной неприкосновенности `APC BASELINE` (`RULE 21–30`).
- Закрыты все 5 критических поправок (`P0-1` квоты слотов `APC:2 / VEB:2 / LSR:2 / dynamic:2`, `P0-2` отдельные таблицы `v17` с `UNIQUE(book_id, symbol) WHERE status = 'OPEN'`, `P0-3` сохранение всех структурных сигналов даже при отказе открытия, `P0-4` 14-позиционный стресс-тест, `P0-5` аудит математической достижимости).

## 3. Remaining Hypotheses
- Торговое преимущество ни по одной из трёх стратегий (`APC`, `VEB`, `LSR`) на реальном рынке пока **не доказано** (`TRADING_EDGE: NOT_ESTABLISHED`).
- Живая производительность на VDS при реальном сетевом I/O всех 3 направлений и `80`-символьной вселенной подлежит проверке только после закрытия Gate 3 и одобренного поэтапного включения.

## 4. Files Changed (`3b116e7..31b4553`, патч `multi_strategy_v1251_to_v1254.patch` — 4603 строки)
### Новые документы (корень проекта)
- `APC_MULTI_STRATEGY_RESEARCH_SPEC.md` — полная спецификация из 10 скриншотов внешнего ревью (`VEB`, `LSR`, `RULE 21–30`, `P0-1..P0-5`, `#136–195`).
- `APC_MULTI_STRATEGY_IMPLEMENTATION_REPORT_2026-12-21.md` — настоящий отчёт `RULE 20`.

### Новые изолированные модули (`tradingai-app/backend/apc/research/`)
- `__init__.py` — экспорт пакета `research`.
- `types.py` — `StrategyId`, `Direction`, `SignalStatus`, `ClosedCandle`, `ResearchSnapshot`, `StructuralSignal`, `StrategyEvaluation`, `MultiStrategyFeatureFlags` (все новые флаги `False`).
- `feature_store.py` — `ceil_ticks`, `validate_history`, `true_ranges`, `decimal_mean`, `median_volume`, `efficiency_ratio`, `classify_market_regime`.
- `universe.py` — `ResearchUniverse` (независимо от APC Radar, реестр исключений) + `SharedCandleCache` (`100–120` свечей в памяти, дедупликация запросов).
- `veb.py` — `VEBConfig` (frozen + `config_hash`), `evaluate_veb`, `check_veb_pre_entry_invalidation`, `check_veb_stop_economics`.
- `lsr.py` — `LSRConfig` (frozen + `config_hash`), `evaluate_lsr`, `check_lsr_target_reachability`.
- `feasibility_audit.py` — `run_economic_feasibility_audit` (`P0-5`).
- `shadow_book.py` — `ShadowBookPolicy` (`VEB_NATIVE`/`LSR_NATIVE`, `$1000`, `0.20%`, `3x`, `<=3` pos), `ShadowBookManager`, `ExecutionQuoteInput`, `build_research_signal_id` (идемпотентность).
- `signal_router.py` — `StrategyQuotaAllocator` (`APC:2/VEB:2/LSR:2/dynamic:2`) и `MultiStrategyRouter` с изоляцией сбоев.
- `comparison.py` — изолированная статистика `APC/VEB/LSR`, `Common Equal-Risk Benchmark`, `Market Regimes`, `/apc_missed`, карточки уведомлений 🟢 VEB / 🟠 LSR (`RESEARCH ONLY`).

### Изменённые существующие файлы (`tradingai-app`)
- `backend/db.py` — `SCHEMA_VERSION = 17`, строго аддитивная `_migrate_apc_v17_multi_strategy_research`.
- `backend/apc/tg_views.py` — добавлены `/apc_strategies`, `/apc_strategy`, `/apc_compare`, `/apc_positions`, `/apc_regimes`, `/apc_missed` в `APC_OBSERVABILITY_COMMANDS`.
- `tests/apc/test_multi_strategy_research.py` — полный пакет тестов `#136–195`, Golden Cases VEB/LSR, `P0-4` 14-позиционный стресс-тест, `P0-5` feasibility audit, AST-проверка `#180`.
- Обновлённые ассерты версии схемы (`16 → 17`, `RULE 17`): `tests/test_apc_storage.py`, `tests/test_crop_and_chat_history.py`, `tests/test_phase9_9.py`, `tests/test_radar_extra_channels.py`, `tests/apc/test_v125_opportunity_tracker.py`.

## 5. Database Changes (`SCHEMA_VERSION = 16 → 17`, `RULE 04`, `P0-2`)
- Строго аддитивно добавлены 5 изолированных таблиц: `apc_research_books`, `apc_research_positions` (с частичным уникальным индексом `ux_apc_research_pos_book_symbol_open ON (book_id, symbol) WHERE status = 'OPEN'`), `apc_research_fills`, `apc_research_signals`, `apc_research_evaluations`.
- Таблица `apc_virtual_trades` и все таблицы `v15`/`v16` не менялись.

## 6. Configuration Changes
- Параметры `APC BASELINE` не менялись.
- Новые флаги (`False` по умолчанию): `APC_VEB_ENABLED=false`, `APC_LSR_ENABLED=false`, `APC_VEB_SHADOW_TRADING_ENABLED=false`, `APC_LSR_SHADOW_TRADING_ENABLED=false`, `TRADING_ENABLED=false`.

## 7. Trading Behavior Changes
- **Ноль изменений в `APC BASELINE`:** `engine.py` и `lifecycle.py` не трогались, `17/17` Golden Master APC без изменений.

## 8. New Automated Tests
- `tests/apc/test_multi_strategy_research.py` покрывает все **60 обязательных сценариев `#136–195`** (VEB/LSR Golden Cases LONG & SHORT, boundary/gap/zero-range/idempotency, isolated books, opposite positions + restart recovery, fair quotas, SQL isolation, fault isolation, deduplication, Telegram views, AST zero-real-order check `#180`, `P0-5` feasibility audit, `P0-4` 14-position stress test).

## 9. Actual Test Results
- `git diff --check`: **`0` ошибок**.
- Полный `python -m pytest -q -W error`: **`590 passed, 5 subtests passed, 0 failed, 0 skipped, 0 warnings`** (`84.53s`).
- `tests/apc/test_golden_master.py`: **`17 passed`**.
- `tests/apc/test_multi_strategy_research.py`: **`all passed`** (включая `14` открытых позиций: `APC 8/8 + VEB 3/3 + LSR 3/3` + `8` траекторий + `80`-символьная `ResearchUniverse`, `max(successful_quote_interval_ms) <= 2500ms`, `gaps_over_10s == 0`, `accounting_error_count == 0`).

## 10. Backward Compatibility Status
- 100% обратная совместимость с `v1.2.4` и `v1.2.5`; при дефолтных флагах `False` VEB и LSR добавляют `0` вычислений, `0` сетевых вызовов и `0` записей в БД.

## 11. Historical Data Preservation Status
- Все таблицы `v15` и `v16` сохранены нетронутыми; миграционные тесты `v14→v15→v16→v17` с `PRAGMA integrity_check = ok` пройдены.

## 12. Known Risks and Limitations
1. Реальная сетевая нагрузка при одновременном опросе `80` символов `ResearchUniverse` на VDS ещё не измерялась в проде (должна вводиться поэтапно: сначала `SIGNAL_OBSERVATION_ONLY`, затем `INDEPENDENT_SHADOW_TRADING`).
2. `P0-5` проверен на синтетических свечах; до активации на VDS рекомендуется прогнать `run_economic_feasibility_audit` на историческом дампе реальных 1m свечей с биржи.
3. Известный pre-existing `ResourceWarning: unclosed <ssl.SSLSocket ...>` на финализации процесса вне APC-тестов (код выхода pytest `0` с `-W error`).

## 13. Rollback Procedure
- Локально: каждый этап (`3b116e7`, `dd9b11b`, `fc189af`, `a7f6fe6`, `31b4553`) оформлен чистым атомарным коммитом, откат возможен на любой рубеж.
- Будущий деплой на VDS: обязателен онлайн-бэкап `sqlite3.backup()` + `integrity=ok`; все новые флаги на старте `FALSE` (`APC BASELINE` продолжает работу без изменений), при откате код `a66d16c` совместим с аддитивными таблицами `v16`/`v17`.

## 14. Acceptance Gate Status
- `GATE_3A_CODE_REMEDIATION`: `COMPLETED_PER_REPORT` (`a66d16c` на VDS)
- `GATE_3A_MARKET_VALIDATION` / `GATE_3B_MARKET_DIAGNOSTICS`: `IN_PROGRESS` (VDS `a66d16c`)
- `V1_2_5_LOCAL_COMMIT`: `COMMITTED` (`3b116e7`)
- `MULTI_STRATEGY_V1_2_5_1_TO_4`: `COMMITTED_LOCALLY_READY_FOR_AUDIT` (`dd9b11b → 31b4553`)
- `EXECUTION_VALIDATION`: `NOT_OBSERVED` · `TRADING_EDGE`: `NOT_ESTABLISHED`

## 15. Recommended Next Action
1. Провести независимый аудит диффов (`v125_review.patch` и `multi_strategy_v1251_to_v1254.patch`).
2. Дождаться завершения 24ч+ окна Gate 3 на VDS (`a66d16c`) и прогнать локально `run_economic_feasibility_audit` на реальных закрытых 1m свечах.
3. Только после отдельного одобрения — выкатить на VDS в режиме флагов `FALSE`, затем поэтапно включить `SIGNAL_OBSERVATION_ONLY` → `INDEPENDENT_SHADOW_TRADING`.

## 16. Explicit Human Approval Required?
- **ДА — ОБЯЗАТЕЛЬНЫЙ STOP перед любыми действиями на VDS, push или активацией новых флагов.**
