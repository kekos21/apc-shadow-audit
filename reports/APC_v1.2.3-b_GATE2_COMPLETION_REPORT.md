# GATE 2 COMPLETION REPORT — APC v1.2.3 (Шаг 2.2, v1.2.3-b)

Дата: 2026-12-20. Режим: STRICT SHADOW ONLY. Ветка: `feat/apc-tg-shadow`.
Коммит и деплой НЕ выполнялись (по условию промпта).

## 1. Текущая версия и коммит
- Рабочая версия: `APC_VERSION = STRATEGY_VERSION = "1.2.3"`; `SIGNAL_MODEL_VERSION = "1.2.1"` (пороги BASELINE/RULE 05 не менялись).
- Базовый закоммиченный коммит ветки: `c1f9b03` (Gate 1, v1.2.2). Шаги 2.1 и 2.2 — в рабочем дереве, без нового коммита.

## 2. Подтверждённые корневые причины / закрытые дефекты
- `APCShadowRunner` хранил кандидатов в in-memory `_pending` и терял их при рестарте; не использовал `lifecycle.py` и SQLite-жизненный цикл.
- Fine-grained проверка `has_evaluated_impulse` по ключу события блокировала k=2/k=3 после неудачи k=1; заменена на `has_signal_for_impulse` (только реальный SIGNAL/сделка).
- Кандидат фиксировался за единственной биржей; не было мульти-биржевого `Execution Venue LOCKED` и независимых `VenueExecutionCandidate`.
- Временные ошибки исполнения (`SPREAD_TOO_HIGH`, десинхрон, HTTP) сразу убивали сетап; добавлен контролируемый retry в `EXECUTION_PENDING` в окне подтверждения.
- При рестарте торговля не досылала карточку уже открытой позиции; добавлены `entry_notified` и атомарная пометка после доставки.
- Разрывы данных по открытой позиции не фиксировались; добавлены `data_gap_count`, `max_data_gap_sec`, `trajectory_incomplete` и High/Low Audit по пропущенным свечам.
- Дневной риск-бюджет считал полный `initial_risk_usd` активных сделок и не отделял вчерашние убытки при переходе UTC-суток; исправлено через `current_sl`, `remaining_steps`, `qty_step`, `tick_size`, фрикцию и реализованный PnL, с отсечением вчерашних закрытых убытков.
- Воркер мог обрабатывать очередь кандидатов раньше защиты открытой позиции; приоритет `poll_open_trades` поднят на №1.

## 3. Оставшиеся гипотезы / непроверенное
- Реальная сетевая интеграция мульти-биржевого опроса и `REBUILD_FULL_WINDOW` проверена на детерминированных тестовых провайдерах, не на живых API (деплой не выполнялся).
- В полном прогоне при финализации остаётся пре-существующий `ResourceWarning: unclosed SSLSocket` (не относится к APC, воспроизводился и на Шаге 2.1).
- Ручная проверка Telegram WebView на телефоне не выполнялась.

## 4. Изменённые файлы (Шаг 2.2)
- `backend/db.py` — 4 новые колонки в `apc_virtual_trades` (CREATE + `_migrate_apc_v14_candidate_lifecycle`), `SCHEMA_VERSION = 14` без повышения.
- `backend/apc/engine.py` — версии 1.2.3, 6 новых кодов `RejectReason`.
- `backend/apc/lifecycle.py` — точечно: сохранение метрик импульса при структурном отказе и `preferred_venue_hint` как tie-breaker в `select_best_execution_venue`.
- `backend/apc/storage.py` — `entry_notified`/`data_gap_*`/`trajectory_incomplete`, `get_unnotified_open_trades`, `mark_trade_entry_notified`, `record_trade_data_gap`, `has_signal_for_impulse`, точный UTC-дневной риск-бюджет.
- `backend/apc/runner.py` — персистентный жизненный цикл, мульти-биржевой выбор и LOCKED, retry, SLA-poll, рестарт, референс-политики, снимки/попытки, `db_health`, `clock_ms_fn`, `pause/resume/is_paused`, `step(now_ts=..., now_ms=...)`, `sync_from_radar_db` после рестарта, `poll_open_trades` data gap/audit.
- `backend/apc/notifier.py` — приоритет poll, досылка `entry_notified=0` ровно один раз, `entry_notified=1` после доставки, версия APC v1.2.3, запуск без падения при SQLite-сбое.
- `backend/apc/__init__.py` — реэкспорт новых storage-методов.
- `.env.example` — новые параметры жизненного цикла/исполнения, заголовок v1.2.3.
- `tests/test_apc_runner.py`, `tests/test_apc_notifier.py` — 20 новых Gate 2 тестов + адаптация ожиданий версии и single-step сценариев по RULE 17.
- Примечание: изменения Шага 2.1 (`backend/apc/market_data.py`, `tests/test_apc_market_data.py`, `tests/test_apc_lifecycle.py`, `tests/test_apc_storage.py` и др.) остаются в том же рабочем дереве и не перезаписывались.

## 5. Изменения БД
- `apc_virtual_trades`: `entry_notified INTEGER NOT NULL DEFAULT 1`, `data_gap_count INTEGER NOT NULL DEFAULT 0`, `max_data_gap_sec INTEGER NOT NULL DEFAULT 0`, `trajectory_incomplete INTEGER NOT NULL DEFAULT 0`.
- Аддитивная идемпотентная миграция `v14`; исторические строки получают `entry_notified=1`; новые открытия атомарно пишут `entry_notified=0`.
- Новые таблицы/индексы Шага 2.1 (`apc_candidates`, `apc_market_snapshots`, `apc_execution_attempts`, `ux_apc_trade_profile_impulse`) сохранены без изменений.

## 6. Изменения конфигурации
Добавлены в `RunnerConfig`/`from_env()` и `.env.example`:
`APC_MAX_EVENT_AGE_FOR_REGISTRATION_SEC=180`, `APC_CANDIDATE_TTL_SEC=420`, `APC_CANDIDATE_REEVALUATE_ON_CLOSE=true`, `APC_CANDIDATE_PERSIST_ENABLED=true`, `APC_CANDIDATE_MERGE_EVENTS=true`, `APC_MIN_CLOSED_CANDLES=30`, `APC_EXECUTION_RETRY_ENABLED=true`, `APC_EXECUTION_RETRY_INTERVAL_MS=2000`, `APC_EXECUTION_MAX_ATTEMPTS=10`, `APC_REFERENCE_SWITCH_POLICY=STRICT_INVALIDATE` (также `REBUILD_FULL_WINDOW`), `APC_MAX_CANDIDATES_PER_STEP=16`, `APC_POSITION_POLL_SLA_SEC=1.5`; программно добавлено `venue_allocated_equity_usd` (по умолчанию `None` -> `paper_equity_usd`).
Торговые пороги `BASELINE` и `SIGNAL_MODEL_VERSION=1.2.1` не изменялись.

## 7. Изменения торгового поведения
- Кандидаты живут в SQLite, восстанавливаются после рестарта, сопровождаются по `I -> P(k=1..3) -> C` и не теряют k=2/k=3 после отказа k=1.
- Новые события регистрируются с проверкой возраста/TTL; дубликаты сливаются без продления TTL; истёкшие события/кандидаты оставляют финальную строку в `apc_evaluations`.
- Исполнение выбирает лучшую доступную площадку детерминированно и фиксирует её как `locked_execution_exchange`; позиция опрашивается только на этой бирже.
- Временные ошибки исполнения уходят в `EXECUTION_PENDING` с повторами в окне подтверждения; `ENTRY_TOO_FAR`/исчерпание попыток/TTL финализируются; первая хронологически валидная котировка используется.
- `REBUILD_FULL_WINDOW` пересобирает полное окно с единого нового reference; `STRICT_INVALIDATE` завершает кандидата с `REFERENCE_CONTINUITY_BROKEN`.
- `HTF_WALL_AHEAD` проверяется для TP1 каждой площадки; контекстные блоки (`BTC_VOLATILITY_SHOCK`, `FUNDING_OVERHEATED`, `BTC_ADVERSE_MOVE`) сохраняют структурные метрики; открытие сделки атомарно с лимитами позиций/риска и `entry_notified=0`.
- Воркер сначала защищает открытые позиции, затем досылает неотправленные карточки один раз, затем синхронизирует/сканирует/оценивает.

## 8. Новые автоматические тесты (20)
`test_apc_runner.py` (17): fast_scan k=1/k=2/k=3 внутри формирующейся минуты; ранний всплеск спреда/базиса/HTTP до C; retry spread; retry desync; ENTRY_TOO_FAR final; TTL 30s; первая валидная котировка; Bitunix winner/LOCKED; allocated equity skip; data gap + High/Low Audit; детерминизм нового раннера; reference STRICT_INVALIDATE; reference REBUILD_FULL_WINDOW; restart между I и C; UTC-полночь risk budget.
`test_apc_notifier.py` (3): досылка `entry_notified=0` ровно один раз без дубля; SQLite-сбой открытия без ложного Telegram-сигнала и без падения воркера; приоритет `poll_open_trades` над очередью из 40 кандидатов.
Также обновлены ожидания версии `1.2.3` и single-step sync-тесты под `EXECUTION_PENDING -> финализация` (RULE 17), fast-merge и пер-ассетный лимит адаптированы под новую спецификацию.

## 9. Фактические результаты тестов
Команда: `python -m pytest -q -W error` (в каталоге `tradingai-app`).
- passed: **478**
- subtests passed: **5**
- failed: **0**
- skipped: **0**
- newly added: **20**
- warnings: в хвосте вывода при финализации остаётся пре-существующий `ResourceWarning: unclosed SSLSocket` (не APC); pytest завершился с кодом 0.
- `git diff --check` — OK; `py_compile` изменённых модулей — OK; `git status --short` — только проектные файлы (без временных отчётов).

## 10. Обратная совместимость
- Публичные методы раннера сохранены; добавлены `pause()/resume()/is_paused()` и опциональный `clock_ms_fn`.
- Старый `open_virtual_trade` оставляет `entry_notified=1` по DEFAULT, `open_virtual_trade_atomic` — `0`; исторические записи не переписываются.
- Старые тесты/сценарии адаптированы только там, где изменилась спецификация по RULE 17; регрессии сохранены.
- Кандидаты/оценки фильтруются по `strategy_version`, старые версии не смешиваются с v1.2.3.

## 11. Сохранность исторических данных
- Номер схемы не поднят выше 14; миграция только аддитивная (новые колонки с DEFAULT, старые строки получают дефолты).
- `data/hudozhnik.db` и боевой `.env` не затрагивались; удалений/перезаписей истории нет.

## 12. Известные риски и ограничения
- Живая интеграция с биржами/VDS не выполнялась (STRICT SHADOW, без деплоя).
- Если отправка Telegram частично упала на одном из нескольких админов, повторная доставка возможна для уже получивших админов (для одного админа — ровно один раз).
- Некоторые тестовые single-step сценарии изменены документально под новый retry-цикл (RULE 17).
- `ResourceWarning` в конце полного прогона остаётся (пре-существующий, не APC).

## 13. Процедура отката
- До деплоя: вернуть рабочее дерево к состоянию Шага 2.1 (`git checkout --` изменённые файлы Шага 2.2; удалить/вернуть новые правки), коммит не создан — откат чистый.
- При будущем деплое: перед миграцией сделать `backup_database()`, проверить `PRAGMA integrity_check`; колонки аддитивные, при откате кода старые бинарники игнорируют новые колонки; при необходимости восстановить БД из бэкапа.

## 14. Статус приёмочных ворот (Gate 2)
ЗАКРЫТЫ в рабочем дереве: персистентный жизненный цикл, мульти-биржевой `Execution Venue LOCKED`, retry в `EXECUTION_PENDING`, приоритет защиты позиций/SLA, уведомления об открытии, учёт разрывов данных, UTC-риск-бюджет, референсные политики, полный зелёный прогон `pytest -q -W error`, `git diff --check`.
Осталось человеческое подтверждение на коммит и деплой на VPS.

## 15. Рекомендуемое следующее действие
Проверить отчёт и рабочее дерево, затем подтвердить коммит `APC v1.2.3` в ветку `feat/apc-tg-shadow` и деплой на VDS; после деплоя — smoke-check и ручная проверка Telegram WebView.

## 16. Требуется ли явное одобрение человека
Да — на `git commit`, деплой на VPS и любые действия с боевым `.env`/`data/hudozhnik.db` (по условию Шага 2.2 коммит и деплой не выполнялись).
