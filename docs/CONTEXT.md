# CONTEXT.md — «Художник» («Рынок Нарисован»)

Актуальный рабочий срез проекта. Секреты хранятся только в `.env` (никогда не выводить и не коммитить).

## 1. Ветка `feat/apc-tg-shadow` и боевой статус VDS (2026-12-21, STRICT SHADOW ONLY)
- Мастер-план v2: `APC_MASTER_ROADMAP_v2.md`; мульти-стратегии: `APC_MULTI_STRATEGY_RESEARCH_SPEC.md`.
- **`origin/feat/apc-tg-shadow` и VDS (`<VDS_IP>`, `/opt/projects/hudozhnik`) синхронизированы на `05a5196` (`APC v1.2.5.11`)**, миграция SQLite `v15 → v17` (`PRAGMA integrity_check=ok`), `.env` не тронут (бэкапы: `/root/hudozhnik-code-before-a299267.tar.gz`, `/root/hudozhnik-code-before-0ec4394.tar.gz`, `/root/hudozhnik-code-before-05a5196.tar.gz`, `/root/hudozhnik-db-before-a299267.sqlite3`).
- Локально: `373/373` полный APC-набор (`-W error`), `17/17` Golden Master и `config_hash` APC BASELINE без изменений, `git diff --check` чист, AST `#180` — `0` live-ордеров.
- Через systemd drop-in (`apc-build-commit.conf`) на VDS включены:
  - `APC_BUILD_COMMIT=05a5196`, `APC_RESEARCH_MAX_ACTIVE_TRAJECTORIES=16` (`APC:2 / VEB:2 / LSR:2 / dynamic:10`)
  - `APC_OPPORTUNITY_TRACKER_ENABLED=true` (`ROOT/E0/E1/E2` + контрфактические траектории)
  - `APC_VEB_ENABLED=true`, `APC_LSR_ENABLED=true` (`15m`, `Universe=50` крипто-перпов `>= $15M` 24h)
  - `APC_VEB_SHADOW_TRADING_ENABLED=true`, `APC_LSR_SHADOW_TRADING_ENABLED=true` (книги `VEB_NATIVE`/`LSR_NATIVE` по `$1000` + пуш-карточки в Telegram, `TRADING_ENABLED=false`)
  - `APC_RESEARCH_EXECUTION_VENUES=bybit,binance,bingx,bitunix` (живой smoke Bybit/Binance: `status=OK, spread=0.0002%, basis=0%, skew=0ms`; `APC BASELINE` остался замороженным на `bingx,bitunix,weex`).

## 2. Итог диагностики Gate 3 (`a66d16c`, `846 кандидатов → 0 сделок`)
- Инфраструктура чистая (`db_errors=0`, `accounting_errors=0`, `API err=0`, `Eval latency p95=1.17s`).
- Два узких места `APC BASELINE (1m)`: (1) структурная вилка `Breakout (90) → Pullback (20) → Confirmation (2)` (`rvol >= 1.20` vs `chase_ok <= max(0.55 ATR, 0.25 body)`); (2) отсев 2 выживших на исполнении (`spread/basis/entry_deviation` на альтах).

## 3. Последние коммиты (`a66d16c..156f4a6`)
- `1c7af51..710b02f` (`v1.2.5..v1.2.5.6`): `OpportunityTracker` (`v16`), `ResearchUniverse`/`SharedCandleCache`/`FeatureStore`, `VEB`/`LSR` (`15m`), `ShadowBookManager` (`v17`), 7 Telegram-команд, `ResearchRuntimeCoordinator`, `apc-research-worker`.
- `a299267` (`v1.2.5.7`): retry 15m-баров до TTL, `ThreadPoolExecutor(4)` + `sym_eval_ms` + TTL (`20/30/45s`), фикс двойного `contract_multiplier`, `LSR TP2 <= opposite_edge`, `max_entry_deviation_pct` + спред (`0.04/0.06/0.08%`).
- `156f4a6` (`v1.2.5.8`): поддержка `binance` и `bybit` в `APCMarketDataProvider` (`exchangeInfo`/`instruments-info` кэш + `bookTicker`/`tickers` + single-call self-ref sync) и изолированный env `APC_RESEARCH_EXECUTION_VENUES` для `VEB/LSR`.
- `6fb74ef` (`v1.2.5.9`): хотфикс `_quote_exchange_ts_ms` (парсинг `row/payload` для `TIMESTAMP_RELIABLE` в `apc_trajectory_points`) + проброс `entry_ticks`/`execution_exchange` из `_reject` в контрфактический якорь `OpportunityTracker`.
- `0ec4394` (`v1.2.5.10`): `finalize_orphaned_trajectories()` на старте (`TRUNCATED` + честный `timestamp_reliability` из `apc_trajectory_points`), live `timestamp_reliable_active` в `get_barriers_report()`, явный `exec-trj` и сноска по `APC Signals` в `tg_views.py`, `APC_RESEARCH_MAX_ACTIVE_TRAJECTORIES=16` на VDS.
- `05a5196` (`v1.2.5.11`): закрыты все подтверждённые P0/P1 независимого аудита: расширен TradFi-фильтр `ResearchUniverse` (акции/ETF/сырьё), контрфактик `VEB/LSR` от `signal_close_ticks`, `CLOCK_DISCONTINUITY` по `wall_vs_mono`, дедуп и `>15s` guard для `E0/E1`, `15m`-профили `VEB`/`LSR` (`max_range_width_pct=6.5%`, `max_entry_deviation_pct=0.80%`), `entry_slippage_bps=2` + `spread_ticks` (`RULE 25`), `ON CONFLICT DO NOTHING` + ранний `DUPLICATE_SIGNAL_ID`, `price_scale` и запрет обхода `basis`, `candidate_id`/`reference_exchange` в `apc_root_opportunities`, стоп по raw-цене в `barrier_tracker`, `funding_usd` и `ROUND_CEILING`.
- **Стоп-правило:** заморозить новые таблицы/стратегии до накопления первых `50–100` закрытых shadow-сделок `VEB 15m` / `LSR 15m`.

## 4. Окончательный утверждённый вектор развития
1. **Сейчас (24–48ч сбор на `156f4a6`):** `VEB 15m` и `LSR 15m` ведут теневую торговлю на `Bybit/Binance` с пуш-карточками в Telegram; `OpportunityTracker` копит исходы `ROOT/E0/E1/E2` по всем пробоям/откатам `APC`.
2. **Контрольная точка 48ч (`Gate 3.5A`) + `v1.2.6` (`Deterministic Replay & Filter Ablation`):**
   - По `/apc_barriers` решаем судьбу `APC`: перенос на `5m/15m` и/или вход `E1` без вилки `Confirmation`, либо отключение при `Net R <= 0`.
   - По `/apc_strategies`, `/apc_compare`, `/apc_regimes`, `/apc_missed` фиксируем сильную связку (`VEB 15m` / `LSR 15m`) и отсекаем убыточные режимы.
3. **Калибровка исполнения и OOS (`v1.3.1–v1.4.0`):** стакан VWAP + учёт реальных комиссий целевой биржи (важно: shadow на Bybit/Binance валидирует Live на Bybit/Binance, не на WEEX) → заморозка лучшего профиля → `150+` OOS shadow-сделок с `Net Expectancy > 0` и `95% CI > 0` → решение владельца о Live.
