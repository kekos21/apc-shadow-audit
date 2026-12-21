# APC Shadow Audit Snapshot (`v1.2.4`, commit `67b4a6a`)

Чистый публичный срез торгового модуля **APC Shadow («Художник» / «Рынок Нарисован»)** и актуальной документации для независимого технического и стратегического аудита.

> Режим: **`STRICT SHADOW ONLY`** — реальные ордера запрещены, `.env` и БД исключены, IP сервера обезличен (`<VDS_IP>`).

## Текущее состояние (2026-12-21)
- **Версия кода:** `APC v1.2.4` (`SIGNAL_MODEL_VERSION = 1.2.1`, `SCHEMA_VERSION = 15`), ветка `feat/apc-tg-shadow`, коммит `67b4a6a`.
- **Выкачен на VDS для Gate 3 (24ч+ наблюдение)** с подтверждённым `LIVE_CONFIG_HASH = 18bd6de05deaab84`.
- **Подтверждённый `DEPLOYED_BASELINE` (`.env` на VDS):**
  - `APC_MIN_STOP_TO_FRICTION_RATIO=4.0`, `APC_MAX_ENTRY_DEVIATION_PCT=0.20`, `APC_MAX_QUOTE_AGE_SEC=3`
  - `APC_MAX_SPREAD_PCT=0.04`, `APC_MAX_VENUE_DESYNC_PCT=0.08`, `APC_MIN_STOP_PCT=0.45`, `APC_MAX_STOP_PCT=3.20`, `APC_MAX_ATR_PCT=2.20`
  - `APC_EVENT_GRACE_SEC=185`, `APC_ENTRY_TTL_SEC=30`, `APC_MIN_VOL_24H_USD=15000000`, `APC_TRADE_TIMEOUT_SEC=1200`, `APC_MIN_EXECUTION_SCORE=70`
  - `APC_REFERENCE_EXCHANGES=binance,bybit`, `APC_POLL_INTERVAL_SEC=2`, `APC_FAST_SCAN_INTERVAL_SEC=10`
- **Фактические расхождения с документацией:** `max_impulse_atr` (`4.5` default vs `6.0` docs) и 2 `CONFIG_PARAMETER_UNUSED` (`max_confirmation_extension_atr=0.45` при формуле `0.55`, `max_target_atr=5.0` при формуле `5.5`).
- **Что уже поймал и исправил живой Gate 3:**
  1. `bc7c71b` — ложный `SIGNAL_EXPIRED` на свежих 0s-событиях (`min` → `max` гипотезы импульса в `runner.py`).
  2. `71df240` — ложные `43` `CANDLE_DELAY_TIMEOUT` для `source="market"` (`next_evaluation_ts` выровнен по `(now // 60) * 60`).
  3. `67b4a6a` — кэш списка контрактов BingX (`638 KB`, `1h`), negative-кэш `SYMBOL_NOT_FOUND` (`30m`, включая Bitunix `20015`) и классификация WEEX `"Parameter 'symbol' is invalid."` как `SYMBOL_NOT_FOUND`.

## Структура репозитория
- `docs/` — утверждённая дорожная карта `APC_MASTER_ROADMAP_v2.md` (`v1.2.4 → v1.4.0`), `APC_ENGINEERING_RULES.md` (`RULE 01..20`), `CONTEXT.md`, `task_plan.md`, `AGENTS.md`, `GEMINI.md`.
- `reports/` — отчёты приёмки `v1.2.2` → `v1.2.4-b`.
- `code/backend/apc/` — полный исходный код стратегии (`engine.py`, `lifecycle.py`, `runner.py`, `market_data.py`, `storage.py`, `diagnostics.py`, `economics.py`, `accounting_invariants.py`, `effective_config.py`, `tg_views.py`, `notifier.py`, `__init__.py`).
- `code/backend/db.py` — схема SQLite (`SCHEMA_VERSION = 15`) и миграции.
- `code/bot/main.py` — роутинг Telegram-команд (`/apc_*`).
- `code/tests/` — все автотесты APC и 16 эталонных JSON-кейсов Golden Master (`tests/apc/golden/`).
- `code/.env.example`, `code/requirements.txt` — шаблон конфигурации и зависимости.
