# APC Shadow Audit Snapshot (`v1.2.5.11`, commit `05a5196`)

Чистый публичный срез торгового модуля **APC Shadow («Художник» / «Рынок Нарисован»)** и актуальной документации для **нового независимого технического и стратегического аудита**.

> Режим: **`STRICT SHADOW ONLY`** — реальные ордера запрещены (`TRADING_ENABLED=false`), `.env` и БД исключены, IP сервера и локальные пути обезличены.

## Текущее состояние (2026-12-21)

- **Версия среза:** `APC v1.2.5.11`, ветка `feat/apc-tg-shadow`, коммит `05a5196`; синхронизировано с `origin` и VDS (`<VDS_IP>`, `/opt/projects/hudozhnik`).
- **Константы кода:** `APC_VERSION = "1.2.4"` (базовая версия движка), `SIGNAL_MODEL_VERSION = "1.2.1"`, `SCHEMA_VERSION = 17`; версии research-стратегий `VEB v1.0.0` и `LSR v1.0.0`.
- **БД на VDS:** SQLite мигрирована `v15 → v17`, `PRAGMA integrity_check = ok`; `.env` не перезаписывался.
- **Что включено на VDS (systemd drop-in `apc-build-commit.conf`):**
  - `APC_BUILD_COMMIT=05a5196`, `APC_RESEARCH_MAX_ACTIVE_TRAJECTORIES=16` (`APC:2 / VEB:2 / LSR:2 / dynamic:10`)
  - `APC_OPPORTUNITY_TRACKER_ENABLED=true` (исходы `ROOT/E0/E1/E2` + контрфактические траектории)
  - `APC_VEB_ENABLED=true`, `APC_LSR_ENABLED=true` (`15m`, `Universe=50` крипто-перпов с 24h-объёмом `>= $15M`)
  - `APC_VEB_SHADOW_TRADING_ENABLED=true`, `APC_LSR_SHADOW_TRADING_ENABLED=true` (изолированные книги `VEB_NATIVE` / `LSR_NATIVE` по `$1000` + пуш-карточки в Telegram)
  - `APC_RESEARCH_EXECUTION_VENUES=bybit,binance,bingx,bitunix` (живой smoke Bybit/Binance: `status=OK`, `spread=0.0002%`, `basis=0%`, `skew=0ms`; `APC BASELINE` остаётся замороженным на `bingx,bitunix,weex`).
- **Итог Gate 3 (`a66d16c`, `846` кандидатов → `0` сделок):** инфраструктура чистая (`db_errors=0`, `accounting_errors=0`, `API err=0`, `Eval latency p95=1.17s`). Два узких места `APC BASELINE (1m)`: структурная вилка `Breakout (90) → Pullback (20) → Confirmation (2)` (`rvol >= 1.20` vs `chase_ok <= max(0.55 ATR, 0.25 body)`) и отсев 2 выживших на исполнении (`spread/basis/entry_deviation` на альтах).
- **Утверждённый вектор развития:**
  1. Сейчас (сбор 24–48ч): `VEB 15m` и `LSR 15m` ведут теневую торговлю на Bybit/Binance; `OpportunityTracker` копит исходы `ROOT/E0/E1/E2` по всем пробоям/откатам `APC`.
  2. Контрольная точка 48ч (`Gate 3.5A`) + `v1.2.6` (`Deterministic Replay & Filter Ablation`): по `/apc_barriers` решить судьбу `APC 1m` (перенос на `5m/15m` и/или вход `E1` без вилки `Confirmation`, либо отключение при `Net R <= 0`), по `/apc_strategies`, `/apc_compare`, `/apc_regimes`, `/apc_missed` зафиксировать сильную связку и отсечь убыточные режимы.
  3. `v1.3.1–v1.4.0`: калибровка исполнения (стакан VWAP + реальные комиссии целевой биржи), заморозка лучшего профиля, `150+` OOS shadow-сделок с `Net Expectancy > 0` и `95% CI > 0`, затем решение владельца о Live.
- **Статус доказательности:** `TRADING_EDGE: NOT_ESTABLISHED` — экономическая состоятельность цепочки `Аномалия → Импульс → Откат → Подтверждение` остаётся недоказанной до сбора данных и прогона `v1.2.6`.

## Что изменилось с предыдущего среза (`v1.2.4`, `67b4a6a`)

- `v1.2.5` (`3b116e7`): `CausalMarketDataStore`, `sampling.py`, `barrier_tracker.py`, `opportunity_tracker.py`, SQLite `v16` (8 причинных таблиц + `contract_spec_json`), `/apc_barriers`, Gate 3 `#101–135`, 20 поправок внешнего аудита Astra.
- `v1.2.5.1` (`dd9b11b`): `ResearchUniverse`, `SharedCandleCache`, `FeatureStore`, `classify_market_regime`.
- `v1.2.5.2` (`fc189af`): `VEB v1.0.0`, `LSR v1.0.0`, `feasibility_audit.py` (`P0-5`).
- `v1.2.5.3` (`a7f6fe6`): SQLite `v17` (5 изолированных таблиц `apc_research_*`), `ShadowBookManager`, `MultiStrategyRouter` + `StrategyQuotaAllocator` (`P0-1`).
- `v1.2.5.4` (`31b4553`): `comparison.py` (`Common Equal-Risk Benchmark`, режимы, карточки VEB/LSR), 6 Telegram-команд, тесты `#136–195` + 14-поз. стресс-тест (`P0-4`).
- `v1.2.5.5` (`4148689`): runtime wiring `ResearchRuntimeCoordinator` в `APCShadowRunner`/`APCBackgroundWorker`, 8 сквозных тестов.
- `v1.2.5.6` (`710b02f`): multi-TF VEB/LSR (дефолт `15m`), 4ч holding cap, TradFi-фильтр, лимит 50 монет, поток `apc-research-worker`.
- `v1.2.5.7` (`a299267`): retry 15m-баров до TTL, `ThreadPoolExecutor(4)` + `sym_eval_ms` + TTL (`20/30/45s`), фикс двойного `contract_multiplier`, `LSR TP2 <= opposite_edge`, `max_entry_deviation_pct` + спред (`0.04/0.06/0.08%`).
- `v1.2.5.8` (`156f4a6`): поддержка `binance` и `bybit` в `APCMarketDataProvider` (`exchangeInfo`/`instruments-info` кэш, `bookTicker`/`tickers`, single-call self-ref sync) и изолированный env `APC_RESEARCH_EXECUTION_VENUES` для `VEB/LSR`.
- `v1.2.5.9` (`6fb74ef`): хотфикс `_quote_exchange_ts_ms` (парсинг `row/payload` для `TIMESTAMP_RELIABLE` в `apc_trajectory_points`) + проброс `entry_ticks`/`execution_exchange` из `_reject` в контрфактический якорь `OpportunityTracker`.

## Структура репозитория

- `docs/` — `APC_MASTER_ROADMAP_v2.md`, `APC_ENGINEERING_RULES.md` (`RULE 01..20`), `APC_MULTI_STRATEGY_RESEARCH_SPEC.md`, `APC_v1.2.5_DATA_CONTRACT.md`, `APC_v1.2.5_SAMPLING_SPEC.md`, `APC_v1.2.5_RESOURCE_BUDGET.md`, `CONTEXT.md`, `task_plan.md`, `AGENTS.md`, `GEMINI.md`.
- `reports/` — отчёты приёмки `v1.2.2` → `v1.2.5.5`, мульти-стратегии, план Gate 3A и полная расшифровка внешнего аудита Astra (`v1.2.5_External_Audit_Astra_2026-12-21.md`).
- `code/backend/apc/` — полный исходный код стратегии: `engine.py`, `lifecycle.py`, `runner.py`, `market_data.py`, `storage.py`, `diagnostics.py`, `economics.py`, `accounting_invariants.py`, `effective_config.py`, `tg_views.py`, `notifier.py`, `__init__.py`, `causal_store.py`, `sampling.py`, `barrier_tracker.py`, `opportunity_tracker.py`.
- `code/backend/apc/research/` — `__init__.py`, `types.py`, `universe.py`, `feature_store.py`, `veb.py`, `lsr.py`, `feasibility_audit.py`, `shadow_book.py`, `signal_router.py`, `comparison.py`, `runtime.py`.
- `code/backend/db.py` — схема SQLite (`SCHEMA_VERSION = 17`) и миграции.
- `code/bot/main.py` — роутинг Telegram-команд (`/apc_*`).
- `code/tests/` — автотесты APC (`tests/test_apc_*.py`, `tests/apc/*.py`) и 16 эталонных JSON-кейсов Golden Master (`tests/apc/golden/`).
- `code/.env.example`, `code/requirements.txt` — шаблон конфигурации и зависимости.

## Безопасность публичного среза

- Исключены `.env`, `data/`, `*.db`, `*.sqlite*`, секреты и ключи; VDS IP заменён на `<VDS_IP>`, локальные `file:///...` пути очищены.
- Рабочий репозиторий `tradingai-app` и боевой VDS не изменялись — срез собран в отдельной папке `~/apc-shadow-audit`.

## Фокус для нового аудита

1. Корректность причинного контура (`CausalMarketDataStore`, `sampling.py`, `barrier_tracker.py`, `opportunity_tracker.py`) и отсутствие смещения выборки/утечек будущего.
2. Валидность VEB/LSR (`15m`), их структурных уровней, TP/SL, cooldown/holding cap, фильтров и квот `StrategyQuotaAllocator`.
3. Честность `ShadowBookManager`/`ResearchRuntimeCoordinator`: котировки, спред/базис, `entry_deviation`, комиссии, одинаковый `$1000` риск и сравнение с `Common Benchmark`.
4. Архитектура runtime wiring (`notifier.py`, `runner.py`, `market_data.py`, `research/runtime.py`) и изоляция research-хуков от `APC BASELINE`.
5. Судьба `APC 1m` по данным `Gate 3.5A` и готовность к `v1.2.6 Deterministic Replay & Filter Ablation`.

## Исправления `v1.2.5.11` (`05a5196`) и `v1.2.5.10` (`0ec4394`)

- [`reports/APC_v1.2.5.11_AUDIT_REMEDIATION_REPORT_2026-12-21.md`](reports/APC_v1.2.5.11_AUDIT_REMEDIATION_REPORT_2026-12-21.md) — **полный отчёт закрытия P0/P1** независимого аудита (`TradFi`-фильтр `ResearchUniverse`, `signal_close_ticks` в контрфактике, `wall_vs_mono` `CLOCK_DISCONTINUITY`, дедуп и `>15s` guard `E0/E1`, `15m`-профили `VEB`/`LSR`, `RULE 25` паритет трения, `ON CONFLICT DO NOTHING`, `price_scale`, `basis`, `apc_root_opportunities`, raw stop trigger, `funding_usd`, `ROUND_CEILING`).
- [`reports/APC_v1.2.5.10_AUDIT_FIXES_AND_LIVE_CHECK_2026-12-21.md`](reports/APC_v1.2.5.10_AUDIT_FIXES_AND_LIVE_CHECK_2026-12-21.md) — предыдущий фикс рестарт-сирот, live `TS reliable` и квоты `16`.
- [`data/apc_only_audit.sqlite3.gz`](data/apc_only_audit.sqlite3.gz) — обновлённая read-only выгрузка **только 19 таблиц `apc_*`** после деплоя `0ec4394` (`888K` в gzip, пользовательские таблицы блока 1 исключены, скан на IP/секреты — `0` совпадений).
- [`reports/APC_v1.2.5.9_LIVE_TELEMETRY_SNAPSHOT_2026-12-21.md`](reports/APC_v1.2.5.9_LIVE_TELEMETRY_SNAPSHOT_2026-12-21.md) — снимок ДО фикса `0ec4394` (для сравнения).
- Важно: это ранний smoke-срез (~1ч), **не** статистическое доказательство доходности.
