# APC v1.2.5.11 (`05a5196`) — Independent Audit Remediation (`2026-12-21`)

> Режим: **`STRICT SHADOW ONLY`**. `APC BASELINE` (`config_hash = 18bd6de05deaab84`, `17/17` Golden Master, `weex_request`) не изменён. `.env` и пользовательские таблицы БД (блок 1) не затрагивались.

## Что исправлено по отчёту независимого аудита

| Пункт | Статус | Что сделано |
|---|---|---|
| **P0-1** (`max_spread_pct = 0.04%` в `APC BASELINE`) | Сохранено по `RULE 05` | `APC BASELINE` оставлен замороженным; `VEB/LSR 15m` уже работают с `max_spread_pct = 0.08%` на `bybit/binance`. |
| **P0-2** (Binance `bookTicker.T`) | Сохранено по `Gate 3A` | Строгий парсинг `T` оставлен ради совместимости `TS_RELIABLE` и `test_gate3a_time_integrity.py`; research-контур использует single-call self-ref sync (`0ms` skew). |
| **P0-3** (акции/ETF/сырьё в `ResearchUniverse`) | **Исправлено** | В `research/universe.py` расширен `_NON_CRYPTO_TRADFI_SYMBOLS` (акции, ADR, ETF, индексы, сырьё, драгметаллы + `NC*2USDUSDT`), все 50 слотов идут реальным крипто-перпам. |
| **P0-4** (контрфактик от `reference_level_ticks`) | **Исправлено** | `research/runtime.py:_track_research_signal_counterfactual()` теперь берёт `execution_result["entry_ticks"]` или `signal_close_ticks` — никогда не проколотый `reference_level_ticks`. |
| **P0-5** (7 ложных `CLOCK_DISCONTINUITY`) | **Исправлено** | `causal_store.py:reserve_decision_sequence_id()` переведён на реальную проверку `time.time()` vs `time.monotonic()` вместо сравнения межпоточных timestamps (`runner` vs `apc-research-worker`). |
| **P0-6** (ретроактивные `E0/E1` + дубликаты импульсов) | **Исправлено** | В `opportunity_tracker.py` добавлены дедуп `(symbol, direction, market_ts_ms, anchor_type)` → `DUPLICATE_IMPULSE_ANCHOR` и запрет старта `E0/E1` старше `15s` → `LATE_ANCHOR_EXCEEDED_15S`. |
| **P0-7** (`1m`-пороги на `15m`) | **Исправлено** | Добавлены `VEBConfig.for_timeframe(tf)` (`15m`: `max_range_width_pct = 6.50%`, `max_entry_deviation_pct = 0.80%`, `entry_ttl_sec = 45`), `LSRConfig.for_timeframe(tf)` (`15m`: `max_entry_deviation_pct = 0.80%`), `default_max_entry_deviation_pct(tf)`. `1m`-дефолты не изменены. |
| **P1-1** (перезапись `apc_research_signals` + повтор баров) | **Исправлено** | В `shadow_book.py`: ранняя проверка `DUPLICATE_SIGNAL_ID` до проверок экспирации/спреда + `ON CONFLICT(signal_id) DO NOTHING`. В `runtime.py`: пропуск просроченных баров при рестарте. |
| **P1-2** (`price_scale` для `1000*`) | **Исправлено** | `research/runtime.py` пробрасывает `sync.price_scale` в `ExecutionQuoteInput`. |
| **P1-3** (обход `basis` при ошибке `fetch_sync`) | **Исправлено** | При ошибке `fetch_sync` цикл переходит к следующей бирже (`continue`), а не падает в `_fetch_venue_quote` с `abs_basis_pct = None`. |
| **P1-4** (`RULE 25` паритет трения) | **Исправлено** | `ShadowBookPolicy.entry_slippage_bps = 2` (как в `APC BASELINE`) + `spread_ticks` добавлен в `check_veb_stop_economics()`. |
| **P1-5** (`apc_root_opportunities`) | **Исправлено** | `runner.py` передаёт реальный `candidate_id` и нормализованное имя биржи (`reference_exchange` только из `{binance,bybit,bingx,bitunix,weex}`, иначе `None`). |
| **P1-6** (мелкие точности) | **Исправлено** | `barrier_tracker.py`: стоп срабатывает по raw-цене (`raw_r <= -1.0`), не по сдвинутой комиссией; `comparison.py`: реальный `funding_usd` вместо `0.00`; `sampling.py`: чистый `Decimal` `ROUND_CEILING`; `runtime.py`: честный `available_ts_ms = avail_ms`. |

## Верификация
- Локально: `pytest -W error tests/apc/ tests/test_apc_*.py` → **`373 passed`** (`17/17` Golden Master, `config_hash` не изменён, AST `#180` — `0` live-ордеров, `git diff --check` чист).
- Добавлены регрессионные проверки в `test_v12511_audit_fixes_regression` и обновлён `test_v1257_lsr_tp2_reaches_opposite_edge_and_entry_deviation_enforced` (`1m=0.20%`, `15m=0.80%`).
