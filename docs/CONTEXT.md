# CONTEXT.md — «Художник» («Рынок Нарисован»)

Актуальный рабочий срез проекта. Секреты хранятся только в `.env` (никогда не выводить и не коммитить).

## 1. Ветка `feat/apc-tg-shadow` и статус VDS (2026-12-21, STRICT SHADOW ONLY)
- Мастер-план v2 (`v1.2.4 → v1.4.0`): `APC_MASTER_ROADMAP_v2.md` (старые roadmap `.md` — исторические ссылки).
- Коммиты: `c1f9b03` (`v1.2.2`), `a67faad` (`v1.2.3`), `a05b146` (`v1.2.4-a`), `8119464` (`v1.2.4-b`), `bc7c71b` (P0 #1 `latest_close`), `71df240` (P0 #2 `next_evaluation_ts % 60 == 0`), **`67b4a6a` (кэш BingX contracts + negative-кэш missing symbols + WEEX `SYMBOL_NOT_FOUND`)**.
- **На VDS (`<VDS_IP>`, `/opt/projects/hudozhnik`) выкачен коммит `67b4a6a` (`APC v1.2.4`)**, рестарт `2026-12-21 06:28:30 UTC` (`09:28:30 MSK`).
- Архив `git archive` (`sha256: 5e3f8250…d12e3639`), `.env` не менялся (`LIVE_CONFIG_HASH = 18bd6de05deaab84`), БД `data/hudozhnik.db` (`v15`, `integrity=ok`), `hudozhnik.service` `active`, `/api/health` → `200`.

## 2. Подтверждённый `DEPLOYED_BASELINE` на VDS
- В `.env` заданы: `APC_MIN_STOP_TO_FRICTION_RATIO=4.0`, `APC_MAX_ENTRY_DEVIATION_PCT=0.20`, `APC_MAX_QUOTE_AGE_SEC=3`, `APC_MAX_SPREAD_PCT=0.04`, `APC_MAX_VENUE_DESYNC_PCT=0.08`, `APC_MIN_STOP_PCT=0.45`, `APC_MAX_STOP_PCT=3.20`, `APC_MAX_ATR_PCT=2.20`, `APC_EVENT_GRACE_SEC=185`, `APC_ENTRY_TTL_SEC=30`, `APC_MIN_VOL_24H_USD=15000000`, `APC_TRADE_TIMEOUT_SEC=1200`, `APC_MIN_EXECUTION_SCORE=70`, `APC_REFERENCE_EXCHANGES=binance,bybit`.
- Расхождения с документацией: `max_impulse_atr` (`4.5` default vs `6.0` docs; за 7ч задело 3/178 оценок) и 2 `CONFIG_PARAMETER_UNUSED` (`max_confirmation_extension_atr=0.45` при `0.55`, `max_target_atr=5.0` при `5.5`).

## 3. Что поймал и закрыл живой Gate 3
- **P0 #1 (`bc7c71b`):** ложный `SIGNAL_EXPIRED` на свежих 0s-событиях (`min` → `max` гипотезы импульса).
- **P0 #2 (`71df240`):** ложные `43` `CANDLE_DELAY_TIMEOUT` (`next_eval_ts = (now // 60) * 60`); подтверждено в бою (`+50` кандидатов, `0` новых таймаутов).
- **Гигиена RTT/телеметрии (`67b4a6a`):** `JELLYJELLYUSDT`/`EDENUSDT` не существуют на BingX и на каждой оценке заново качали `638 KB` `BINGX_CONTRACTS_URL` (`Eval latency p95 = 5.3s`, `BingX p95 = 6.37s`), а `SKYAI1USDT` давал ложные `EXCHANGE_HTTP_ERROR` на WEEX (`Parameter 'symbol' is invalid.`). Добавлены кэш `BINGX_CONTRACTS_URL` (`1h`), negative-кэш `SYMBOL_NOT_FOUND` (`30m`, включая Bitunix `20015`) и классификация WEEX → `SYMBOL_NOT_FOUND` (`91 passed` с `-W error`).

## 4. Следующий шаг
- **Gate 3 (24ч+ чистое наблюдение с `2026-12-21 06:28 UTC`)**: проверить падение `BingX p95`, очистку телеметрии WEEX и `0` новых `CANDLE_DELAY_TIMEOUT`, затем закрыть Gate 3A/3B → `v1.2.5`.
- Косметика на потом: `"funding"` в `_PCT4_CHECK_KEYS` в `tg_views.py`; `/apc_explain SYMBOL setup`.
