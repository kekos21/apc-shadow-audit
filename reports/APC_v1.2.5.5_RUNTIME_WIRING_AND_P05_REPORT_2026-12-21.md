# Отчёт о реализации `APC v1.2.5.5`: Runtime Wiring & Real-Candle P0-5 Economic Feasibility Audit (2026-12-21)

**Статус:** STRICT SHADOW ONLY · Все новые флаги по умолчанию `False` · VDS (`<VDS_IP>`, `a66d16c`) не тронут · `push` и деплой не выполнялись (ожидают завершения 24ч+ окна Gate 3 и подтверждения владельца).

---

## 1. Стек локальных атомарных коммитов (`feat/apc-tg-shadow` поверх `origin` `a66d16c`)

| Коммит | Версия | Содержание |
|---|---|---|
| `1c7af51` | UX fix | Честные статусы `NOT_OBSERVED`/`INSUFFICIENT_DATA` в `Готовность к Live` |
| `3b116e7` | `v1.2.5` | `CausalMarketDataStore`, `sampling.py`, `barrier_tracker.py`, `opportunity_tracker.py`, SQLite `v16` (8 таблиц + `contract_spec_json`), `/apc_barriers`, Gate 3 `#101–135` |
| `dd9b11b` | `v1.2.5.1` | `ResearchUniverse`, `SharedCandleCache`, `FeatureStore` + `classify_market_regime` |
| `fc189af` | `v1.2.5.2` | `VEB v1.0.0`, `LSR v1.0.0`, `feasibility_audit.py` (`P0-5`) |
| `a7f6fe6` | `v1.2.5.3` | SQLite `v17` (5 изолированных таблиц `apc_research_*`), `ShadowBookManager`, `MultiStrategyRouter` + `StrategyQuotaAllocator` (`P0-1`) |
| `31b4553` | `v1.2.5.4` | `comparison.py` (`Common Equal-Risk Benchmark`, режимы, карточки VEB/LSR), 6 Telegram-команд (`/apc_strategies`, `/apc_strategy`, `/apc_compare`, `/apc_positions`, `/apc_regimes`, `/apc_missed`), тесты `#136–195` + 14-поз. стресс-тест (`P0-4`) |
| **`4148689`** | **`v1.2.5.5`** | **Runtime Wiring**: `ResearchRuntimeCoordinator`, интеграция `OpportunityTracker` + `StrategyQuotaAllocator` в `APCShadowRunner` и `APCBackgroundWorker`, 8 сквозных тестов |

Ревью-патч коммита `4148689`: `v1255_runtime.patch` (`115 KB`).

---

## 2. Что соединено в `4148689` (`v1.2.5.5`)

1. **`backend/apc/opportunity_tracker.py`**:
   - В `OpportunityTracker.__init__` добавлен `quota_allocator` (`P0-1`).
   - В `register_anchor_and_sample(..., strategy_id="APC")` после проверки `MAX_ACTIVE_TRAJECTORIES` применяется `quota_allocator.try_admit(traj_id, StrategyId(strategy_id))` с фиксацией `capacity_rejection_reason`; при `finalize_trajectory` квота освобождается (`release`).
2. **`backend/apc/research/runtime.py`** (`1038` строк, экспортирован через `backend/apc/research/__init__.py`):
   - `build_quota_allocator_for_flags`: полная ёмкость APC при выключенных VEB/LSR, иначе справедливые слоты (`APC:2 / VEB:2 / LSR:2 / dynamic:2`).
   - `ResearchRuntimeCoordinator`:
     - Priority-1 (`RULE 29`): `has_open_research_positions()` / `poll_open_research_positions()` с дедупликацией котировок по `(exchange, symbol)` через `fetch_best_quote(..., monitor_priority=True)`, выравниванием тиков (`floor(bid)`, `ceil(ask)`) и карточками закрытия.
     - Priority-4 (`RULE 29`): `refresh_universe_if_due()` (независимый `ResearchUniverse`, `>= $15M` 24h), `SharedCandleCache` (1 фетч закрытых 1m свечей на символ в минуту с квантованием в тики), `MultiStrategyRouter.evaluate_snapshot` → открытие теневых позиций в изолированных `VEB_NATIVE`/`LSR_NATIVE` → 🟢 VEB / 🟠 LSR `RESEARCH ONLY` карточки + контрфактическая регистрация в `OpportunityTracker`.
     - Priority-5 (`RULE 29`): 5-секундный `step_opportunity_streams()` с общими потоками `MarketStreamKey(PERP, BEST_QUOTE)` и парсингом `_timed_reference_quote` / `fetch_best_quote`.
3. **`backend/apc/notifier.py` (`APCBackgroundWorker`)**:
   - Читает `MultiStrategyFeatureFlags.from_env()`. При всех флагах `False` координатор не создаётся (`None` → 0 запросов, 0 записей в БД, 0 накладных расходов).
   - Подключает `coordinator.opportunity_tracker` в `APCShadowRunner`, Priority-1 `poll_open_research_positions()` в `run_once()` и выделенный поток `_monitor_loop` (`apc-position-monitor`), а также `step_research_strategies()` и `step_opportunity_streams()` в конце `run_once()` — всё с изоляцией сбоев (`try/except`).
4. **`backend/apc/runner.py` (`APCShadowRunner`)**:
   - Добавлен `is_btc_shock_active(now_ts)`.
   - Каузальные read-only хуки `OpportunityTracker` (no-op при `enabled=False`, обёрнуты в `try/except`, не влияют на решения BASELINE):
     - `ROOT` регистрируется в `ingest_candidates` **до** фильтров `LOW_LIQUIDITY_24H` / `INVALID_EVENT_TIME` / `SIGNAL_EXPIRED` (Audit Fix #1) с обновлением `baseline_outcome`.
     - `E0` (закрытие импульса, `compute_e0_stop_ticks`), `E1` (первый откат `k=1`, `compute_e1_stop_ticks`), `E2` (`SETUP_READY`) в `_evaluate_active_candidate`.
     - Обновление исхода в `_finalize_candidate`, регистрация `BASELINE_OPENED` (`EXECUTION_TRAJECTORY`) в `_open_winner_trade` и закрытие через `notify_baseline_trade_closed`.

---

## 3. P0-5 Economic Feasibility Audit на реальных закрытых 1m свечах (Read-Only, без подкрутки порогов)

**Условия замера (`2026-12-21 15:06–15:08 UTC`):**
- Публичные 24h тикеры и закрытые 1m свечи BingX Perpetual v3 (локально Binance/Bybit public API недоступны; на VDS работают Binance/Bybit).
- Выборка: **30 стратифицированных ликвидных USDT-перпов** (`>= $15M` 24h из `52` подходящих / `1241` исключённых; 23 чистых крипто-перпа включая BTC/ETH/SOL/XRP/DOGE/LINK/AAVE/SUI/HYPE/1000PEPE + 7 синтетических BingX TradFi `NC*2USDUSDT`), **`35 697` закрытых 1m свечей**, **`33 327` скользящих окон**, `0` ошибок загрузки.
- Модель трения (по умолчанию `RULE 25`): `taker=5 bps`, `maker=2 bps`, `stop_slippage=8 bps`, `min_stop_to_friction_ratio=4.0` → порог минимального стопа **`0.72%`** (`4.0 × 18 bps`).

| Метрика (30 символов, 33 327 окон) | VEB v1.0.0 | LSR v1.0.0 |
|---|---|---|
| Первичные возможности (compression / sweep PASS) | `9 241` | `6 193` |
| Структурные сигналы (`STRUCTURAL_SIGNAL`) | **`67`** (`2.90`/симв/день) | **`299`** (`12.92`/симв/день) |
| Медианный структурный стоп (`SL %`) | **`0.2062%`** | **`0.1380%`** |
| Медианная доступная цель (`Target %`) | `0.7935%` | `0.2355%` |
| Экономически выполнимые (`feasible_stops`) | **`1` (`1.5%`)** | **`9` (`3.0%`)** |
| Экономически невыполнимые (`economically_impossible`) | **`66` (`98.5%`)** | **`290` (`97.0%`)** |
| Топ экономических отказов | `VEB_STOP_BELOW_FRICTION`: `66` | `LSR_INSUFFICIENT_REVERSION_SPACE`: `228`, `LSR_TP2_BEYOND_RANGE_MID`: `48`, `VEB_STOP_BELOW_FRICTION`: `14` |
| Топ структурных отказов | `VEB_NO_COMPRESSION`: `24 020`, `VEB_RANGE_WIDTH`: `4 552`, `VEB_LOW_RVOL`: `2 589` | `LSR_NO_SWEEP`: `27 128`, `LSR_LOW_RVOL`: `2 053`, `LSR_NOT_BULLISH`: `1 702`, `LSR_NOT_BEARISH`: `1 336` |

**Честный вывод P0-5 (пороги НЕ менялись):**
1. На 1-минутных свечах при строгом пороге `stop >= 4.0 × (10 + 8 bps) = 0.72%` **98.5% структурных сигналов VEB и 97.0% LSR отсекаются как экономически невыполнимые** (единственный стабильно проходивший символ — высоковолатильный `BTWUSDT` с `SL ~1.17–1.36%`). На ликвидных мажорах (BTC/ETH/SOL) 1m стопы составляют `0.14–0.21%`.
2. **Практический смысл:** при первом включении VEB/LSR в режиме `SIGNAL_OBSERVATION_ONLY` на VDS нужно сначала снять реальную воронку на Binance/Bybit reference-свечах через `/apc_strategy VEB` и `/apc_strategy LSR` (и убедиться, что `ResearchUniverse` на Binance/Bybit не включает TradFi-синтетику), и **только по факту собранных данных** принимать отдельное инженерное решение (например, переход VEB/LSR на 5m таймфрейм или пересмотр fee-модели — не подгоняя 1m пороги вслепую).

---

## 4. Результаты проверок и тестов

- Новый файл: `tests/apc/test_research_runtime_wiring.py` (8 тестов):
  - `#133/#177` флаги выключены → `coordinator=None`, `0` запросов, `0` записей в 7 таблицах research/tracker.
  - `P0-1` справедливые квоты внутри `OpportunityTracker` (4 макс. слота APC, защищённые слоты VEB, освобождение при `finalize_trajectory`).
  - Audit Fix #1: `ROOT` регистрируется до `LOW_LIQUIDITY_24H` и `SIGNAL_EXPIRED`.
  - E0 / E1 / E2 каузальные якоря + `apc_sampling_decisions`.
  - Сквозной цикл VEB + LSR через `APCBackgroundWorker` (universe → 1 фетч/мин кэш → открытие в `VEB_NATIVE`/`LSR_NATIVE`, `apc_virtual_trades=0` → 🟢/🟠 карточки → 5s stream polling → Priority-1 закрытие `TP2`/`STOP_LOSS` + карточки закрытия).
  - Изоляция сбоев координатора от `runner.step()` / `poll_open_trades()`.
  - Golden Master (`#135`) и неизменность `config_hash` BASELINE.
  - AST-скан (`#180`) по всем файлам `backend/apc/research/*.py` включая `runtime.py`: **0 путей реальных ордеров**.
- Полный прогон `python -m pytest -q -W error`: **`598 passed, 5 subtests passed, 0 failed, 0 skipped`** (`71.49s`), `git diff --check` чист.

---

## 5. Флаги окружения (все по умолчанию `False`) и план поэтапного перехода на VDS

| Переменная `.env` | По умолчанию | Назначение |
|---|---|---|
| `APC_OPPORTUNITY_TRACKER_ENABLED` | `False` | Включает `OpportunityTracker` + `CausalMarketDataStore` + квоты `P0-1` |
| `APC_VEB_ENABLED` | `False` | Включает `SIGNAL_OBSERVATION_ONLY` для `VEB v1.0.0` |
| `APC_LSR_ENABLED` | `False` | Включает `SIGNAL_OBSERVATION_ONLY` для `LSR v1.0.0` |
| `APC_VEB_SHADOW_TRADING_ENABLED` | `False` | Включает теневые сделки `VEB_NATIVE` (`INDEPENDENT_SHADOW_TRADING`, требует `APC_VEB_ENABLED=True`) |
| `APC_LSR_SHADOW_TRADING_ENABLED` | `False` | Включает теневые сделки `LSR_NATIVE` (`INDEPENDENT_SHADOW_TRADING`, требует `APC_LSR_ENABLED=True`) |
| `APC_RESEARCH_UNIVERSE_MAX_SYMBOLS` | `80` | Лимит символов независимой `ResearchUniverse` |

**Безопасный регламент перехода (только после завершения 24ч+ окна Gate 3 на `a66d16c` и явного разрешения владельца):**
1. Снять финальный read-only снимок Gate 3 на VDS (`a66d16c`).
2. `git push origin feat/apc-tg-shadow` (`a66d16c..4148689`).
3. На VDS: бэкап кода + `sqlite3.backup()` БД с проверкой `PRAGMA integrity_check = ok`; `.env` и `data/hudozhnik.db` **не перезаписывать**; деплой через `git archive`; обновить `APC_BUILD_COMMIT=4148689` в systemd drop-in; миграция БД `v15 → v17` (все новые таблицы пусты); рестарт `hudozhnik.service`; smoke `/api/health`, `/apc_config`, `/apc_strategies`.
4. **Этап 1 (наблюдение, 24ч):** все флаги `False` → затем включить `APC_OPPORTUNITY_TRACKER_ENABLED=true`, `APC_VEB_ENABLED=true`, `APC_LSR_ENABLED=true` (`SIGNAL_OBSERVATION_ONLY`, без сделок). Проверить `/apc_barriers`, `/apc_strategy VEB`, `/apc_strategy LSR`, `/apc_health` (отсутствие деградации latency/RAM).
5. **Этап 2 (shadow books):** по результатам Этапа 1 отдельным решением включить `APC_VEB_SHADOW_TRADING_ENABLED=true` и/или `APC_LSR_SHADOW_TRADING_ENABLED=true`.
6. **Откат:** мгновенное отключение флагов (`False`) + рестарт сервиса (или возврат архива `a66d16c` + бэкапа БД `v15`).
