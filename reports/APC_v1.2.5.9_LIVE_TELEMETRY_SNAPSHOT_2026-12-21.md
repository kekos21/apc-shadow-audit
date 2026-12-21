# APC Shadow — Live Telemetry Snapshot (`v1.2.5.9`, `2026-12-21`)

> **Статус:** ранний live smoke-срез (~30–60 мин после запуска `VEB`/`LSR` `15m`), **не** статистическое доказательство доходности (`TRADING_EDGE: NOT_ESTABLISHED`).
> **Источник:** read-only выгрузка 19 таблиц `apc_*` из боевой SQLite `hudozhnik.db` (таблицы блока 1 — пользователи, ключи бирж, чаты, инвайты, ручные сделки — полностью исключены).
> **Архив БД:** `data/apc_only_audit.sqlite3.gz` (`871K`, распакованный `11M`, `0` совпадений по IP/секретам/ключам).

## 1. Размеры таблиц

| Таблица | Строк |
| --- | ---: |
| `apc_barrier_touches` | 0 |
| `apc_candidates` | 939 |
| `apc_causal_events` | 7 |
| `apc_evaluations` | 2506 |
| `apc_execution_attempts` | 69 |
| `apc_market_events` | 2593 |
| `apc_market_snapshots` | 26 |
| `apc_opportunity_anchors` | 17 |
| `apc_research_books` | 1 |
| `apc_research_evaluations` | 328 |
| `apc_research_fills` | 0 |
| `apc_research_positions` | 0 |
| `apc_research_signals` | 1 |
| `apc_root_opportunities` | 122 |
| `apc_sampling_decisions` | 17 |
| `apc_trajectories` | 9 |
| `apc_trajectory_candles` | 0 |
| `apc_trajectory_points` | 2286 |
| `apc_virtual_trades` | 0 |

## 2. Покрытие по времени и `build_commit`

- `apc_research_signals.decision_ts_ms`: `2026-12-21 16:45:00 UTC` → `2026-12-21 16:45:00 UTC`
- `apc_opportunity_anchors.decision_ts_ms`: `2026-12-21 16:27:00 UTC` → `2026-12-21 17:35:00 UTC`
- `apc_trajectory_points.received_ts_ms`: `2026-12-21 16:28:06 UTC` → `2026-12-21 17:37:00 UTC`
- `apc_execution_attempts.attempt_ts_ms`: `2026-12-21 01:50:03 UTC` → `2026-12-21 14:12:28 UTC`
- `apc_opportunity_anchors.build_commit`: [('156f4a6', 7), ('6fb74ef', 10)]
- `apc_research_signals.build_commit`: [('156f4a6', 1)]

## 3. `APC BASELINE` — попытки исполнения (`apc_execution_attempts`)

**По `venue` и `eligible`:**

- `('bingx', 0, 17)`
- `('bitunix', 0, 26)`
- `('weex', 0, 26)`

**По `reject_reason`:**

- `('SPREAD_TOO_HIGH', 43)`
- `('STALE_REFERENCE_QUOTE', 13)`
- `('VENUE_PRICE_DESYNC', 7)`
- `('QUOTE_TIME_SKEW', 6)`

**По `reliability_tier`:**

- `(2, 55)`
- `(0, 14)`

## 4. `VEB` / `LSR` (`15m`) — оценки, книги и сигналы

**Книги (`apc_research_books`):**
- `('LSR_NATIVE', 'LSR', '1.0.0', 1000.0, 0.0, 0.0)`

**Оценки (`apc_research_evaluations`, сумма `eval_count` по стратегии/статусу/причине):**

| Стратегия | Статус | Причина | Строк | Сумма `eval_count` |
| --- | --- | --- | ---: | ---: |
| `LSR` | `STRUCTURAL_REJECTED` | `LSR_NO_SWEEP` | 133 | 399 |
| `LSR` | `STRUCTURAL_REJECTED` | `LSR_LOW_RVOL` | 15 | 22 |
| `LSR` | `STRUCTURAL_REJECTED` | `LSR_NOT_BULLISH` | 12 | 17 |
| `LSR` | `STRUCTURAL_REJECTED` | `LSR_NOT_BEARISH` | 3 | 3 |
| `LSR` | `STRUCTURAL_REJECTED` | `LSR_SIGNAL_EXPIRED` | 2 | 2 |
| `LSR` | `STRUCTURAL_REJECTED` | `LSR_SWEEP_DISTANCE` | 1 | 1 |
| `LSR` | `STRUCTURAL_SIGNAL` | `` | 1 | 1 |
| `VEB` | `STRUCTURAL_REJECTED` | `VEB_NO_COMPRESSION` | 121 | 371 |
| `VEB` | `STRUCTURAL_REJECTED` | `VEB_RANGE_WIDTH` | 21 | 47 |
| `VEB` | `STRUCTURAL_REJECTED` | `VEB_LOW_RVOL` | 11 | 18 |
| `VEB` | `STRUCTURAL_REJECTED` | `VEB_WEAK_BODY_RATIO` | 4 | 4 |
| `VEB` | `STRUCTURAL_REJECTED` | `VEB_RANGE_TOO_WIDE_ATR` | 2 | 3 |
| `VEB` | `STRUCTURAL_REJECTED` | `VEB_NO_BREAKOUT` | 2 | 2 |

**Распределение по рыночным режимам (`market_regime`):**
- `LSR` / `RANGE`: 247
- `LSR` / `MIXED`: 159
- `LSR` / `TREND_DOWN`: 38
- `LSR` / `TREND_UP`: 1
- `VEB` / `RANGE`: 247
- `VEB` / `MIXED`: 159
- `VEB` / `TREND_DOWN`: 38
- `VEB` / `TREND_UP`: 1

**Зафиксированные сигналы (`apc_research_signals`):**
- `LSR` `INITUSDT` `LONG` (`binance`, `2026-12-21 16:45:00 UTC`, commit `156f4a6`): structural=1, exec_eligible=0, opened=0, reject=`ENTRY_DEVIATION_TOO_HIGH`, regime=`MIXED`

## 5. `OpportunityTracker` — якоря и качество траекторий

**Якоря (`apc_opportunity_anchors`):**
- `E0` / exchange=`NULL`: 8
- `E1` / exchange=`NULL`: 8
- `E2` / exchange=`NULL`: 1

**Качество точек траектории (`apc_trajectory_points.data_quality`):**
- quality=`OK` / source=`binance`: 2286

**Покрытие `exchange_ts_ms` в `apc_trajectory_points` (проверка хотфикса `6fb74ef`):**
- Всего точек: `2286`, с валидным `exchange_ts_ms > 0`: `1224`
