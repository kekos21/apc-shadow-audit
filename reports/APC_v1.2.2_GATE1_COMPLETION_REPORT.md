# GATE 1 COMPLETION REPORT — APC v1.2.2

**Дата отчёта:** 2026-12-20  
**Шаг:** 1.2 (`v1.2.2-b`) — Gate 1 Completion  
**Проект:** `tradingai-app`  
**Ветка:** `feat/apc-tg-shadow`  
**Последний коммит:** `6482341 feat(apc): upgrade to v1.2.1 with 3-stage exit, reference feed, HTF/BTC filters and diagnostics`  
**Статус коммита/деплоя:** изменения Шага 1.2 находятся в рабочем дереве; **git commit и деплой на VPS не выполнялись**.

---

## 1. Версия и коммит

- `APC_VERSION = "1.2.2"`
- `STRATEGY_VERSION = "1.2.2"`
- `SIGNAL_MODEL_VERSION = "1.2.1"` (математические пороги торгового сигнала не менялись)
- `APC_STRATEGY_VERSION = "1.2.2"`
- Ветка: `feat/apc-tg-shadow`
- Последний коммит остаётся `6482341`
- Коммит и деплой не выполнялись

---

## 2. Подтверждённые причины и закрытые узлы

- **RC-01 / RC-08:** синхронизированные Reference + Execution котировки; миллисекундный контракт времени; `request_sent_ts_ms`, `response_received_ts_ms`, `network_rtt_ms`, `quote_age_ms`, `quote_time_skew_ms`, `timestamp_source`, `timestamp_reliability` интегрированы в runner, engine, storage и notifier.
- **RC-02:** исправлен приоритет причин отказа:
  - свечной отказ `engine.analyze()` больше не затирается `VENUE_PRICE_DESYNC`;
  - временный `abs_basis_pct > 0.08%` не убивает формирующегося кандидата;
  - для готового структурного `SIGNAL` причины синхронизации применяются отдельно с сохранением `primary_engine_reason`.
- **RC-03 / RC-07:** `Decimal`-спред и базис без пред-округления; строгая проверка locked/crossed стаканов; исправлен маппинг `1000x` / `10000x`; добавлена классификация `INVALID_PRICE_SCALE` / `INVALID_SYMBOL_MAPPING`.
- **RC-04:** точность микроструктурного спреда сохранена в БД (`spread_pct_raw`) и выводится в Telegram с 4 знаками после запятой.
- **RULE 04:** добавлен валидируемый backup SQLite (`backup_database`) и аддитивная миграция схемы до версии 13.
- **RULE 09:** непрерывность Reference Exchange фиксируется в кандидате; при разрыве между минутами фиксируется `REFERENCE_CONTINUITY_BROKEN` без тихого переключения `binance -> bybit`.
- **RULE 17 / RULE 20:** сохранены существующие регрессионные тесты; новые тесты покрывают Decimal-границы, синхронизацию, миграцию и форматирование.

---

## 3. Оставшиеся гипотезы и ограничения

- Реальная сетевая проверка на binance/bybit/BingX/Bitunix/WEEX и боевой БД не проводилась — только детерминированные unit/integration-тесты с `MockTransport` и фейковыми провайдерами.
- Боевой `.env` не изменялся; миграция на реальной продовой БД не применялась.
- Режим остаётся **STRICT SHADOW ONLY**.
- В полном pytest-прогоне остаётся пре-существующий `ResourceWarning: unclosed SSLSocket` при финализации процесса (не APC-тесты, воспроизводился до Шага 1.2).

---

## 4. Изменённые файлы

- `backend/db.py`
- `backend/apc/market_data.py`
- `backend/apc/engine.py`
- `backend/apc/storage.py`
- `backend/apc/runner.py`
- `backend/apc/notifier.py`
- `backend/apc/__init__.py`
- `.env.example`
- `tests/test_apc_engine.py`
- `tests/test_apc_market_data.py`
- `tests/test_apc_notifier.py`
- `tests/test_apc_runner.py`
- `tests/test_apc_storage.py`
- `tests/test_crop_and_chat_history.py`
- `tests/test_phase9_9.py`
- `tests/test_radar_extra_channels.py`

**`bot/main.py` не изменялся:** в разборе `/apc_stats` и `/apc_diag` не было захардкоженной строки `"1.2.1"` — используется `APC_STRATEGY_VERSION`.

Не изменялись: `webapp/`, `backend/exchanges/`, `backend/bot_copilot/`, `backend/radar/`, боевой `.env`.

---

## 5. Изменения БД

- `SCHEMA_VERSION = 13`.
- Добавлена идемпотентная аддитивная миграция `_migrate_apc_v13_price_sync_columns(conn)`.
- В `apc_evaluations` добавлены **29 NULL-совместимых колонок**:
  - `signal_model_version TEXT`
  - `primary_engine_reason TEXT`
  - `reference_exchange TEXT`
  - `reference_symbol TEXT`
  - `price_scale REAL`
  - `ref_bid REAL`
  - `ref_ask REAL`
  - `ref_mid REAL`
  - `ref_quote_ts_ms INTEGER`
  - `ref_received_ts_ms INTEGER`
  - `ref_quote_age_ms INTEGER`
  - `ref_rtt_ms INTEGER`
  - `ref_ts_source TEXT`
  - `ref_ts_reliability TEXT`
  - `exec_bid REAL`
  - `exec_ask REAL`
  - `exec_mid REAL`
  - `exec_quote_ts_ms INTEGER`
  - `exec_received_ts_ms INTEGER`
  - `exec_quote_age_ms INTEGER`
  - `exec_rtt_ms INTEGER`
  - `exec_ts_source TEXT`
  - `exec_ts_reliability TEXT`
  - `quote_time_skew_ms INTEGER`
  - `signed_basis_pct REAL`
  - `abs_basis_pct REAL`
  - `basis_threshold_pct REAL`
  - `spread_pct_raw REAL`
  - `spread_ticks INTEGER`
- Создан индекс `idx_apc_eval_strategy_eval_ts ON apc_evaluations(strategy_version, eval_ts DESC)`.
- Колонки добавлены и в базовый `CREATE TABLE IF NOT EXISTS apc_evaluations` для новых БД.
- Существующие исторические строки не перезаписываются; миграция аддитивная и идемпотентная.
- Реализована `backup_database(source_path=None, backup_path=None)`:
  - источник открывается через read-only URI `source_path.resolve().as_uri() + "?mode=ro"`, `uri=True`, с `contextlib.closing`;
  - выполняется `source.backup(destination)`;
  - на копии выполняется `PRAGMA integrity_check`; при результате не `"ok"` файл закрывается/удаляется и поднимается `RuntimeError`;
  - сверяется количество строк в `apc_market_events`, `apc_evaluations`, `apc_virtual_trades`; если в бэкапе меньше источника — `RuntimeError`;
  - при существующем `backup_path` поднимается `FileExistsError`;
  - возвращается `{"backup_path": str, "integrity": "ok", "schema_version": int, "row_counts": dict}`;
  - при отсутствии `backup_path` файл создаётся рядом в `backups/` с UTC-штампом `hudozhnik_backup_<YYYYMMDD_HHMMSS>.db`.
- `save_evaluation(...)` расширен всеми 29 опциональными keyword-аргументами со значениями по умолчанию `None`; `Decimal` для `REAL`-полей аккуратно конвертируется в `float` без округления до 2 знаков.
- `get_apc_summary` и `get_apc_diagnostics` корректно фильтруют по `strategy_version`, включая `'1.2.2'`, `'1.2.1'`, `'1.1.0'`, `None` и `'all'` (`'all'` нормализуется в отсутствие фильтра).

---

## 6. Изменения конфигурации

В `.env.example` добавлены новые переменные:

- `APC_MAX_REFERENCE_QUOTE_AGE_MS=2000`
- `APC_MAX_EXECUTION_QUOTE_AGE_MS=1500`
- `APC_MAX_QUOTE_SKEW_MS=1000`
- `APC_REQUIRE_RELIABLE_QUOTE_TIMESTAMPS=false`

В `RunnerConfig` добавлены соответствующие поля с дефолтами `2000`, `1500`, `1000`, `False`.

**Торговые пороги `BASELINE` не менялись:**

- `max_venue_desync_pct=0.08`
- `max_spread_pct=0.04`
- `min_rvol=2.0`
- `min_impulse_atr=1.8`
- `min_stop_to_friction_ratio` — сохранён baseline
- `min_execution_score=70`

---

## 7. Изменения торгового поведения и интеграции

- **Engine (`backend/apc/engine.py`):**
  - `APC_VERSION = "1.2.2"`, `STRATEGY_VERSION = "1.2.2"`, `SIGNAL_MODEL_VERSION = "1.2.1"`.
  - В `RejectReason` и строковые константы добавлены коды Phase 1:
    `STALE_REFERENCE_QUOTE`, `STALE_EXECUTION_QUOTE`, `QUOTE_TIME_SKEW`, `INVALID_REFERENCE_QUOTE`, `INVALID_EXECUTION_QUOTE`, `INVALID_SYMBOL_MAPPING`, `INVALID_PRICE_SCALE`, `VENUE_PRICE_DESYNC`, `REFERENCE_CONTINUITY_BROKEN`.
  - `Quote` расширен обратно-совместимыми полями: `bid_raw`, `ask_raw`, `spread_pct_raw`, `exchange_ts_ms`, `quote_age_ms`.
  - `EvalMetrics` и `Signal` расширены опциональным `spread_pct_raw=None`.
  - В `analyze()` и `compute_entry_and_friction()` реализована точная `Decimal`-проверка спреда и locked/crossed стакана; порог сравнивается строго в `Decimal` без пред-округления; `EvalMetrics.spread_pct` и `spread_pct_raw` получают неокруглённый `float(spread_dec)`.
- **Market data (`backend/apc/market_data.py`):**
  - В `fetch_reference_1m_candles(...)` добавлен `include_mid: bool = True`; при `include_mid=False` лишний HTTP-вызов `_fetch_reference_mid` не выполняется.
  - Добавлен потокобезопасный `get_reference_resolution(exec_meta, reference_exchange)` для получения закэшированных `(ref_symbol, price_scale)`.
- **Runner (`backend/apc/runner.py`):**
  - Проверка наличия `fetch_synchronized_quotes` через `callable(getattr(...))`.
  - Новые keyword-аргументы `fetch_reference_1m_candles` передаются безопасно через адаптер сигнатур — минимальные `FakeMarketData` работают без `TypeError`/`AttributeError`.
  - При зафиксированном `locked_reference_exchange` используется `fetch_reference_1m_candles(..., preferred_reference=locked_ref_exchange, strict_reference_continuity=True, include_mid=False)`.
  - При первом успешном получении свечей от эталонной биржи сохраняются `entry["locked_reference_exchange"]`, `entry["ref_symbol"]`, `entry["price_scale"]`.
  - Проверка закрытия свечи (`filtered_candles = [c for c in candles if c.ts <= next_eval_ts]`) выполняется до запроса стаканов; при задержке кандидат возвращается в `_pending`.
  - При доступном `fetch_synchronized_quotes` используется синхронный срез Reference + Execution; при `candle_source == exchange` вызывается с `reference_exchange=None, reference_exchanges=()` для валидированного `exec_quote` со статусом `REFERENCE_UNAVAILABLE`.
  - При первом `INVALID_PRICE_SCALE` (если эталон ещё не был заблокирован ранее и есть `exec_mid_raw`) выполняется одноразовый перезапрос свечей с `preferred_reference=candle_source`, `strict_reference_continuity=True`, `exec_price_hint=sync_res.exec_mid_raw`, `include_mid=False` и пересчёт синхронного результата.
  - `decision_now_ms = exec_quote.response_received_ts_ms`, `decision_now_sec = max(now, decision_now_ms // 1000)`; для `engine.Quote.ts` применяется согласование секунд с защитой от ложного `INVALID_QUOTE_TIME` (включая `exchange_event_ts_ms` и NTP-дрейф), при этом в БД передаются исходные миллисекундные поля.
  - В `engine.Quote` передаются `bid_raw`, `ask_raw`, `spread_pct_raw`, `exchange_ts_ms`, `quote_age_ms`.
  - Исправлен приоритет причин отказа:
    - при отсутствии/невалидности `exec_quote` или ошибках `INVALID_PRICE_SCALE` / `INVALID_SYMBOL_MAPPING` — финальный `REJECTED` с `primary_engine_reason=None` и всеми полями `sync_res`;
    - иначе сначала `analyze(...)`; retryable причины сохраняют кандидата и сдвигают `next_eval_ts += 60`;
    - финальные свечные причины не затираются `VENUE_PRICE_DESYNC`;
    - для `SIGNAL` проверяются `STALE_REFERENCE_QUOTE`, `STALE_EXECUTION_QUOTE`, `QUOTE_TIME_SKEW`, `INVALID_REFERENCE_QUOTE`, `VENUE_PRICE_DESYNC` с сохранением `primary_engine_reason="SIGNAL"`;
    - legacy-ветка рассчитывает `signed_basis_pct` / `abs_basis_pct` в `Decimal` и применяет `VENUE_PRICE_DESYNC` только к `SIGNAL`.
  - В `_record_evaluation` добавлено сохранение всех 29 синхронизационных полей, `signal_model_version`, `primary_engine_reason` и legacy basis-полей.
- **Notifier (`backend/apc/notifier.py`):**
  - Хелперы форматирования процентов с 4 знаками: `spread_pct_raw` с фолбэком на `spread_pct`; `signed_basis_pct` как `+.4f%` или `abs_basis_pct` как `.4f%`.
  - `format_signal_message` выводит `Spread%` с 4 знаками.
  - `format_last_evaluations` выводит spread с 4 знаками и добавляет компактную строку `Ref: ... · Basis: ... · Skew: ...` без сырых `None`, с удержанием длины `< 3900`.
  - `format_status_message` отражает актуальную версию `APC v1.2.2`; обновлены динамические строки версии в stats/diagnostics.
- **Market data / reference:**
  - Исправлен маппинг `1000`-префиксов, защита `10000SATSUSDT` от ошибочного обрезания;
  - добавлены `VenueQuoteSnapshot`, `SynchronizedQuoteResult`, `evaluate_synchronized_quotes`, `classify_scale_and_mapping`, миллисекундные timestamps, конкурентный пул `apc-quote`, ленивый executor и безопасный `close()`.

---

## 8. Новые автоматические тесты

Добавлено **15 новых тестов**:

### `tests/test_apc_storage.py` — 2
1. `test_backup_database_consistent_and_rejects_existing_path` — консистентный backup, `integrity == "ok"`, совпадение `row_counts`, `schema_version == 13`, отказ при существующем `backup_path`, дефолтный путь в `backups/`.
2. `test_migration_v12_to_v13_preserves_old_rows_and_saves_all_sync_fields` — миграция v12 → v13, сохранность старой записи `strategy_version='1.2.1'`, наличие всех 29 колонок, сохранение и чтение всех 29 полей для новой записи `1.2.2`, фильтрация `strategy_version='all'`.

### `tests/test_apc_engine.py` — 2
3. `test_decimal_spread_threshold_boundaries_preserve_raw_precision` — `0.0437%` → `SPREAD_TOO_HIGH`, `0.0400%` → проходит, `0.0032%` → проходит и сохраняется точно; проверка `compute_entry_and_friction` с `spread_pct_raw`.
4. `test_locked_and_crossed_quotes_are_invalid_quote` — locked/crossed как по тикам, так и по сырым `Decimal` → `INVALID_QUOTE`; locked в `compute_entry_and_friction` → `ValueError`.

### `tests/test_apc_runner.py` — 7
5. `test_runner_forming_candidate_survives_temporary_desync` — временный `abs_basis_pct = 0.15%` не убивает формирующегося кандидата; на следующей минуте при нормализации открывается `SIGNAL`.
6. `test_runner_signal_rejected_by_sync_reasons_persists_ms_fields` — раздельные отказы `STALE_REFERENCE_QUOTE`, `STALE_EXECUTION_QUOTE`, `QUOTE_TIME_SKEW`, `INVALID_PRICE_SCALE`, `VENUE_PRICE_DESYNC` с записью точных миллисекундных полей в SQLite и `primary_engine_reason`.
7. `test_runner_standing_fresh_quote_at_close_avoids_false_quote_time_reject` — свежая стоячая котировка с `exchange_event_ts_ms = confirmation.ts * 1000 - 250`, `age = 400ms`, полученная после закрытия свечи, не вызывает ложный `INVALID_QUOTE_TIME` и открывает `SIGNAL`.
8. `test_runner_reference_continuity_broken_on_later_minute` — разрыв эталона между минутами фиксируется как `REFERENCE_CONTINUITY_BROKEN`, без тихого переключения `binance -> bybit`.
9. `test_runner_invalid_price_scale_retries_with_reference_hint` — одноразовый retry при `INVALID_PRICE_SCALE` с `exec_price_hint`, после чего открывается `SIGNAL`.
10. `test_runner_config_quote_sync_env` — новые env-параметры и их дефолты; проверка сохранения baseline-порогов.
11. `test_runner_non_signal_legacy_rejection_keeps_true_reason_and_basis` — non-signal legacy-отказ `SPREAD_TOO_HIGH` сохраняет истинную причина и записывает `abs_basis_pct` в БД.

### `tests/test_apc_notifier.py` — 3
12. `test_format_signal_message_four_decimal_spread_raw_priority` — `0.0437%`, `0.0032%`, приоритет `spread_pct_raw`.
13. `test_format_last_evaluations_four_decimals_basis_skew_and_length` — `Spread%` с 4 знаками, `Ref: binance · Basis: +0.1863% · Skew: 68ms`, без `None`, длина `< 3900`.
14. `test_format_status_message_exposes_v122_version` — статус отражает `APC v1.2.2`.

### `tests/test_apc_market_data.py` — 1
15. `test_fetch_reference_include_mid_false_skips_mid_request_and_exposes_resolution` — `include_mid=False` не делает лишний запрос `bookTicker`; `get_reference_resolution` возвращает закэшированные `(ref_symbol, price_scale)`.

### Обновлённые существующие ожидания
- Проверки `SCHEMA_VERSION` / `PRAGMA user_version` обновлены `12 → 13` в APC-тестах и сопутствующих тестах схемы (`test_phase9_9.py`, `test_radar_extra_channels.py`, `test_crop_and_chat_history.py`).
- Ожидания версии `APC v1.2.1 → APC v1.2.2` и формата спреда `.2f → .4f` обновлены в `test_apc_notifier.py`.
- `test_venue_price_desync_rejected_with_metrics` усилен проверками `primary_engine_reason == "SIGNAL"` и `abs_basis_pct > 0.08`.

---

## 9. Фактические результаты тестов

### Полный прогон
```bash
cd tradingai-app
python -m pytest -q -W error
```

Результат:
- **438 passed**
- **5 subtests passed**
- **0 failed**
- **0 skipped**
- Новых тестов: **15**
- До Шага 1.2 было 423 passed; стало 438 passed (+15).

### Проверка diff
```bash
git diff --check
```
- **OK**

### `git status --short`
Изменены только разрешённые файлы Шага 1.2; `docs/APC_ENGINEERING_RULES.md` остаётся неотслеживаемым с предыдущего состояния.

### Предупреждение
В полном прогоне остаётся пре-существующий `ResourceWarning: unclosed SSLSocket` при финализации процесса — не относится к APC-тестам и воспроизводился до Шага 1.2.

---

## 10. Обратная совместимость

- Все существующие тесты проходят без поломок.
- Старые сигнатуры сохранены:
  - `save_evaluation(...)` — новые аргументы опциональные с `None`;
  - `fetch_reference_1m_candles(...)` — новые аргументы keyword с дефолтами;
  - `fetch_best_quote(...)` — не изменялся;
  - `Quote`, `EvalMetrics`, `Signal` — новые поля опциональные с `None`.
- Legacy-ветка без `fetch_synchronized_quotes` работает:
  - минимальные фейковые провайдеры не ломаются;
  - `VENUE_PRICE_DESYNC` в ней применяется только к `SIGNAL`;
  - свечные причины сохраняются.
- `include_mid=True` по умолчанию сохраняет старое поведение получения `ref_mid`.

---

## 11. Сохранность исторических данных

- Миграция только добавляет колонки и индекс; существующие строки не перезаписываются.
- Проверено тестом: старая запись `strategy_version='1.2.1'` сохраняется без изменений, новые 29 полей у неё остаются `NULL`.
- Новая запись `strategy_version='1.2.2'` сохраняет и читает все 29 полей синхронизации.
- `backup_database()` проверяет `integrity_check` и количество строк в трёх APC-таблицах.

---

## 12. Известные риски

- Боевая БД на VPS не мигрировалась и не бэкапилась в рамках локального прогона.
- Реальные сетевые задержки и поведение биржевых эндпоинтов проверены только mock-тестами.
- `ResourceWarning` SSL-сокета при финализации полного pytest остаётся пре-существующим.
- После отката кода на старую версию БД, уже мигрированная до 13-й версии, остаётся с дополнительными колонками (они NULL-совместимы, но для полного отката следует восстановить БД из бэкапа).

---

## 13. Процедура отката

- Код: откатить изменённые файлы рабочего дерева через `git checkout -- <файлы>` (коммит не создавался).
- БД: миграция аддитивная; для полного отката восстановить файл БД из резервной копии, созданной `backup_database()`.
- Продовые данные не перезаписывались.

---

## 14. Статус Gate 1

**GATE 1 COMPLETION — выполнен на уровне кода и автотестов:**

- схема `SCHEMA_VERSION = 13` и `backup_database()` готовы;
- Decimal-спред, locked/crossed и коды отказов внедрены;
- синхронные котировки интегрированы в runner;
- хранилище и нотификатор обновлены;
- все автоматические тесты зелёные (`438 passed, 5 subtests passed`);
- строгие торговые пороги `BASELINE` не изменены;
- коммит и деплой не выполнялись.

---

## 15. Рекомендуемое следующее действие

Проверить отчёт и утвердить фиксацию коммита `APC v1.2.2`; после отдельного разрешения — деплой на VPS и ручная проверка на боевых данных.

---

## 16. Требуется ли явное одобрение человека

**Да:** для `git commit`, деплоя на VPS и перехода к следующему этапу. Сейчас коммит и деплой не выполнялись.
