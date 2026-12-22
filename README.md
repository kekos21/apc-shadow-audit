# APC Shadow Audit Snapshot — Morning Update (`2026-12-22`, `v1.2.5.11` / `05a5196`)

Чистый публичный срез модуля **APC Shadow («Художник» / «Рынок Нарисован»)**, ночного калиброванного **бэктеста за 123 дня**, утренней санитизированной телеметрии VDS и **утверждённого плана разворота в ресерч альфы**.

> Режим: **`STRICT SHADOW ONLY`** — реальные ордера запрещены (`TRADING_ENABLED=false`), `.env` и пользовательские таблицы `hudozhnik.db` (блок 1) исключены, IP сервера обезличен как `<VDS_IP>`.

## Главный итог на утро `2026-12-22`

### 1. Ночной калиброванный бэктест (`55` крипто-перпов × `123d`: `90d Train` + `30d Blind OOS`)
Полные отчёты: [`reports/backtest_2026-12-22/`](reports/backtest_2026-12-22/) (`report.md`, `report.json`, `calibration_check.json`, `research_report.md`, `research_summary.json`, `research_final_candidate_lsr_shock.json` и сканы).
- **Калибровка:** совпадение с живым VDS `1-в-1` (`NEARUSDT VEB TP2 +1.37364`, `NEARUSDT LSR STOP_LOSS -0.97121`, `7/8` структурных сигналов).
- **`B1 VEB 15m`:** Train `n=528, E=-0.257R (PF 0.55)` → Blind OOS `n=163, E=-0.237R` → **REJECT**.
- **`B2 LSR 15m`:** Train `n=1268, E=-0.116R (PF 0.75)` → Blind OOS `n=538, E=-0.130R` → **REJECT**.
- **Все гипотезы (`H2`, `H4`, `H5`, `H6A`, `S1`, `N1–N4`), `FADE VEB/LSR`, `LSR_SHOCK` (OOS `-0.288R`), `5m`, `15m` price-action/order-flow, `1m` BTC lead-lag:** ни одна не дала устойчивого OOS edge после комиссий (`~26 bps` roundtrip).

### 2. Утренний живой срез VDS (`05a5196`)
- Свежая санитизированная БД (только **19 таблиц `apc_*`**): [`data/apc_only_audit.sqlite3.gz`](data/apc_only_audit.sqlite3.gz).
- `APC BASELINE (1m)`: `7` сигналов → `1` открыта / `1` закрыта (`WR 0%`, `-1.04R`, `-3.63 USDT`).
- `VEB 15m`: `6` сигналов → `3` открыто / `3` закрыто (`WR 33.3%`, `-0.22R`, `-0.45 USDT`).
- `LSR 15m`: `12` сигналов → `5` открыто / `4` закрыто (`WR 50.0%`, `-0.52R`, `-1.05 USDT`).
- `/apc_barriers`: `809` корней, `61/90` completed (`+1.00R: 47.5%`, `Median MFE/MAE: 1.95R / 2.21R`).
- Известные тех-пункты на микро-гигиену: `EXECUTION_TRAJECTORY` → `EXECUTABLE_TRAJECTORY` (`runner.py`/`opportunity_tracker.py`), развязка `5s poll_active_streams` от `15m`-опроса, `KORUUSDT` через `exchangeInfo`, спам `SKYAI1USDT` на Binance.

### 3. Утверждённый разворот в ресерч альфы (`2026-12-22`)
- **Live-биржи:** любая площадка **кроме Binance** (`Bybit`, `Hyperliquid`, `OKX`, `Bitget`, `BingX`, `Bitunix`). Binance — только бесплатный глобальный reference/lead-сигнал.
- **Депозит и риск:** `$100–$2 000`, допустимая просадка `25–35%`.
- **Данные (`$0` старт):** бесплатные архивы `data.binance.vision` (`5m metrics` OI/L-S, `aggTrades`, `bookTicker`, `fundingRate`, `klines`), `public.bybit.com`, публичные API `Hyperliquid`/`OKX`/`Bitget`/`BingX`/`Bitunix`, бесплатные 1-е числа `Tardis.dev` + отдельный изолированный `ws-recorder.service` на VDS (`<= 10–12 GB` ротация).
- **3 ветки `Train → Blind OOS`:** (A) ликвидации/OI/L2 + Maker Post-Only; (B) межбиржевой funding/basis/lead-lag; (C) `4h/1D` тренд/моментум за `1.5–2` года.

## История срезов
- [`reports/APC_v1.2.5.11_AUDIT_REMEDIATION_REPORT_2026-12-21.md`](reports/APC_v1.2.5.11_AUDIT_REMEDIATION_REPORT_2026-12-21.md) — закрытие P0/P1 независимого аудита.
- [`reports/APC_v1.2.5.10_AUDIT_FIXES_AND_LIVE_CHECK_2026-12-21.md`](reports/APC_v1.2.5.10_AUDIT_FIXES_AND_LIVE_CHECK_2026-12-21.md) — фикс рестарт-сирот, live `TS reliable` и квоты `16`.
- [`reports/APC_v1.2.5.9_LIVE_TELEMETRY_SNAPSHOT_2026-12-21.md`](reports/APC_v1.2.5.9_LIVE_TELEMETRY_SNAPSHOT_2026-12-21.md) — ранний smoke-срез до `0ec4394`.
- Статус доказательности: `TRADING_EDGE: NOT_ESTABLISHED`.
