# Сводка за 2026-12-21: что нашли, что исправили (Gate 3A `a66d16c`) и план дальнейших работ (`v1.2.5+`)

* **Проект:** «Художник» («Рынок Нарисован») — `tradingai-app`, ветка `feat/apc-tg-shadow`
* **Режим эксплуатации:** `STRICT SHADOW ONLY` (реальные ордера отключены, `trading_enabled: false`, пороги `BASELINE` не менялись)
* **Текущий коммит (локально и на VDS):** `a66d16c` (`APC v1.2.4`, SQLite `v15`, `Config Hash: 18bd6de05deaab84`)
* **Время составления:** `2026-12-21 ~12:26 UTC` (`~15:26 MSK`)

---

## 1. Что нашли сегодня (аудит кода + живая диагностика VDS)

### 1.1. Подтверждённые проблемы по результатам внешнего аудита (`APC_Audit_2026-12-21.md` и `Gemini_Neon_APC_Gate3.md`)
Все 6 критичных симптомов воспроизведены тестами **RED** на коммите `67b4a6a` (`23 failed, 1 passed` в `tests/apc/test_gate3a_time_integrity.py`) до внесения исправлений:

1. **P0-A — Замороженные часы на входе (`CODE_CONFIRMED`, `DATA_CONFIRMED`, `REPRODUCED` → `FIXED`):**
   - Время шага бралось один раз и не перечитывалось после сетевых I/O, после HTF/контекста и перед записью в БД; мульти-биржевой опрос не собирал все futures перед вычислением общей точки оценки.
   - **Живое подтверждение на VDS (`67b4a6a`):** `/apc_health` стабильно показывал `Quote age p95 (24ч): exec 0ms` при реальном REST RTT `288–755ms` на биржах исполнения.
   - Не пересчитывались staleness/TTL после задержек I/O и HTF/контекста, а также риск при переходе через полночь UTC.
2. **P0-B — Время и валидность котировок в мониторинге позиций (`CODE_CONFIRMED`, `REPRODUCED` → `FIXED`):**
   - Отсутствующие или будущие метки времени биржи могли маскироваться под свежие локальные; не различались `stale`, `before_entry`, `before_level_armed`, `out_of_order`, `missing_timestamp`, `unreliable_timestamp`, `transport_error`.
   - Аномальные будущие метки времени (`> +2000ms`) подменялись вместо явной ошибки.
3. **P0-C — Непрозрачный SLA сопровождения позиций (`CODE_CONFIRMED`, `REPRODUCED` → `FIXED`):**
   - Не было полноценного журнала интервалов мониторинга, детекции «тихих» разрывов `>10s`, открытых хвостов, исключения рестартов и точной агрегации перцентилей по сырым наблюдениям (без усреднения перцентилей).
   - При `0` позиций статус сопровождения не маркировался явно как `MARKET_VALIDATION_NOT_OBSERVED`.
4. **P1 — Качество данных и атрибуция (`CODE_CONFIRMED`, `REPRODUCED` → `FIXED`):**
   - Не было доверенного `build_commit` (без shell/git на горячем пути) и `run_id` / `run_started_ts_utc`.
   - `classify_nearmiss_tier()` не сверял полноту обязательных ключей модели: разреженный словарь с одним `FAIL` мог классифицироваться как `TRUE_NEAR_MISS / FULL_MODEL` вместо `PARTIAL_NEAR_MISS / INCOMPLETE_SCHEMA`.
   - Оконная воронка (`get_apc_funnel`) смешивала когорты создания кандидатов и переходящую активность окна; не было отдельной когортной воронки.
5. **Четыре дополнительные дыры/недочёта из аудита (`CODE_CONFIRMED` → `FIXED`):**
   - **Блокировка мониторинга медленным шагом/сканером:** `poll_open_trades()` жил в одном цикле с `step()` / `fast_scan_market()`.
   - **Наблюдаемость в Telegram:** `"funding"` отсутствовал в `_PCT4_CHECK_KEYS`; в `/apc_health` не было `build_commit`/`run_id`/`monitoring_sla`, а в `/apc_funnel` — когортного блока.
   - **Неявные допущения по выходам и фандингу:** при одновременном касании `SL` и `TP` внутри закрытой свечи (консервативный приоритет `SL`) не писался флаг неоднозначности; не фиксировалось пересечение 8-часовых окон фандинга (`00:00 / 08:00 / 16:00 UTC`).
   - **Недопроброс `contract_multiplier`:** для контрактов с `contract_multiplier != 1` (напр. `10` или `1000` базовых единиц на контракт) множитель не проходил сквозным путём через `LotSpec` / `build_trade_plan` / `lifecycle` / `runner`.

### 1.2. Три тонких бага, пойманных на собственном ревью диффа до коммита
1. `diagnostics.py` (`aggregate_monitoring_journal`): считал `open_tail_ms` до `window_end_ms` даже для уже закрытых сделок → через 10s после закрытия сделки дал бы ложный `SLA FAIL (open_tails_over_10s=1)`. Исправлено через учёт `trade_exit_audit` + регрессионный тест.
2. `storage.py` (`get_apc_funnel_cohort`): читал ключ `stage_counts.get("trade_opened", 0)` вместо фактического `"opened_trades"`. Исправлено.
3. `storage.py` (`get_apc_funnel_cohort`): заменён `IN ({placeholders})` (риск лимита SQLite на 999 параметров) на SQL `JOIN apc_candidates`, а `updated_ts` ограничен `[start, end)`.

### 1.3. Живые находки на VDS (`67b4a6a`, снимки `10:35 UTC`, `11:50 UTC` и финальный БД-снимок `11:55:07 UTC`)
- **Фиксы `71df240` и `67b4a6a` подтверждены в бою:**
  - `Eval latency p95 (24ч)` упал с `5300ms` до `1224–1320ms`.
  - `BingX RTT` упал с `6370ms` до `~537–603ms` (после прогрева кэша контрактов).
  - За всё окно `67b4a6a` (`06:28:30 → 11:55:07 UTC`, 5ч 26м): `436` событий, `291` новых кандидатов, `423` оценки, **`missed_confirmation_sum_created = 0`** (0 новых `CANDLE_DELAY_TIMEOUT`; старые `43` в `/apc_health` — хвост до `71df240`).
  - `SQLite: OK (db_errors: 0)`, `Accounting: OK (0 ошибок)`, `API err: 0`, `Mapping err: 0`.
- **Узкое место воронки (на неизменном `BASELINE`, 24ч):**
  - `577` кандидатов → `70` прошли `Breakout` (`12.1%`) → `17` прошли `Pullback` (`2.9%`) → `1` дошёл до `Confirmation` / `Structural setup` (`0.2%`, `01:50:28 UTC`) → `27` попыток исполнения → **`0` открытых сделок**.
  - Топ отказов за окно `67b4a6a`: `LOW_RELATIVE_VOLUME (153)`, `LOW_LIQUIDITY_24H (132)`, `ATR_OUT_OF_RANGE (62)`, `WEAK_IMPULSE_BODY (24)`, `PULLBACK_OUT_OF_RANGE (11)`, `EXCESS_PULLBACK_VOLUME (11)`, `IMPULSE_OUT_OF_RANGE (9)`, `INVALID_PULLBACK (8)`.
  - По `RULE 05` пороги `BASELINE` **не ослаблялись** — объективная оценка вклада фильтров и ранних входов запланирована на `v1.2.5` + `v1.2.6`.
- **Разобранные особенности телеметрии:**
  - **WEEX `last=5224ms` при `med=495ms / p95=694.8ms` (`n=4`):** в `market_data.py:1227-1231` `last_rtt_ms` берёт последний любой запрос (включая ошибки), тогда как `med`/`p95` считаются только по `ok_rtts`.
  - **`SEQUENTIAL_FUNNEL: Pullback 17` vs `INDEPENDENT_CHECK_STATS: pullback 11/69`:** последовательная воронка считает уникальных кандидатов по `stage_flags_json`, а независимая статистика — отдельные строки `apc_evaluations`.
  - **`/apc_diag: C: сигналов 8 · откл.C 8` при `Executable signal: 0`:** `get_apc_diagnostics()` без `since_ts` агрегирует всю историю `v1.2.4`, а `/apc_funnel` — скользящие 24ч.
  - **Мелкий UX-недочёт (отложен):** в `/apc_diag` блок `Готовность к Live (0/150 сделок)` рисует зелёные `✅` на `Timeout: 0.00%`, `Net PnL без топ-2: +0.00 USDT`, `Макс. серия убытков: 0` при 0 сделок (стоит заменить на `—`/`⏳` при `trades == 0`).

---

## 2. Что уже сделано, проверено и выкачено сегодня (`a66d16c`)

### 2.1. Код и тесты (коммит `a66d16c` в `feat/apc-tg-shadow`)
Изменены 10 модулей `backend/apc/` (`__init__.py`, `diagnostics.py`, `effective_config.py`, `engine.py`, `lifecycle.py`, `market_data.py`, `notifier.py`, `runner.py`, `storage.py`, `tg_views.py`) и 4 тестовых файла (включая новый `tests/apc/test_gate3a_time_integrity.py` — 31 тест):
- **Gate 3A (P0-A/B/C + P1):** пост-I/O, пост-HTF и pre-commit пересчёт часов/TTL/staleness/risk, перевыбор площадки без продления TTL, честная валидация котировок (`INVALID_QUOTE_TIMESTAMP`), SLA-агрегатор мониторинга с исключением закрытых позиций (`p95 <= 2500ms`, `p99 <= 4000ms`, `>10s == 0`), `resolve_build_commit()`, `run_id`, строгий `classify_nearmiss_tier()`, когортная воронка `get_apc_funnel_cohort()`.
- **4 аудит-доработки:** независимый поток `apc-position-monitor` (`_poll_lock`), обновления `/apc_health` и `/apc_funnel` + `"funding"` в `tg_views.py`, аудит-флаги `ambiguous_bar_exit` и `funding_settlement_crossed`, сквозной `contract_multiplier` без миграции БД (`v15`).
- **Результаты тестов:**
  - Полный прогон репозитория: `python -m pytest -q -W error` → **`566 passed, 5 subtests passed, 0 failed, 0 skipped, 0 warnings`**.
  - Контрольный прогон перед коммитом (APC): **`213 passed in 11.16s`** (`-W error`).
  - Golden Master (`tests/apc/test_golden_master.py`): **`17 passed`** (эталонные JSON не менялись, математика `BASELINE` при `mult=1` бит-в-бит прежняя).
  - `git diff --check`: **0 ошибок**.
- **Архив/артефакты:**
  - Полный отчёт `RULE 20`: `gate3a_time_integrity_report.md` (в директории артефактов чата).
  - Финальный read-only снимок БД `67b4a6a`: `vds_snapshot_67b4a6a_final.json`.
  - Обновлены `CONTEXT.md` (30 строк) и `task_plan.md`.
  - `git push` в `origin` пока **не выполнялся**.

### 2.2. Деплой на VDS (`<VDS_IP>`, `/opt/projects/hudozhnik`)
- Неразрушающие бэкапы перед выкаткой: `/root/hudozhnik-code-before-a66d16c.tar.gz` и онлайн-бэкап БД `/root/hudozhnik-db-before-a66d16c.db` (`integrity=ok`, `user_version=15`).
- Выкладка через `git archive` (`sha256: 6c9127ba…712677b8a`, без `.env`/`data`/`.venv`).
- `.env` **не тронут** (SHA256 до и после совпал байт-в-байт).
- `APC_BUILD_COMMIT=a66d16c` задан через systemd drop-in `/etc/systemd/system/hudozhnik.service.d/apc-build-commit.conf`.
- Рестарт `hudozhnik.service`: **`active`** с **`2026-12-21 11:56:02 UTC`** (`14:56:02 MSK`), `/api/health` → `200`, в логе чистый старт `APC shadow worker started`.
- **Подтверждено в Telegram (`~12:04 UTC`):**
  - `/apc_health`: `Сборка: a66d16c ✅ · run=23583c6f35b7 · старт 2026-12-21T11:56:03Z`, `SLA Gate 3A: MARKET_VALIDATION_NOT_OBSERVED (позиций: 0)`, `0` ошибок на всех 5 биржах (`BingX: n=1 · 5187ms` — единичный холодный прогрев 1ч-кэша контрактов).
  - `/apc_funnel`: `funding: 210/307 (68.4%) · insuff=566`, когортный блок `Когорта: 577 · открыто из когорты: 0 · Переходящие: 0`.

### 2.3. Измеренные ресурсы VDS (`2026-12-21 12:06 UTC`)
- **CPU:** `3 vCPU`
- **RAM:** `3873 MB` всего / `2824 MB` доступно (`hudozhnik.service`: **`82.1 MB`**, пик `82.7 MB`)
- **Диск:** `44 GB` всего / **`30 GB` свободно** (`33%` занято)
- **SQLite (`data/hudozhnik.db`):** **`9.2 MB`** (`user_version=15`, `integrity=ok`)
- **Трафик событий (24ч):** `~1600` событий (`~67/ч`, `~80` симв.), `~577` кандидатов (`~24/ч`)

---

## 3. Что планируется делать дальше

### 3.1. На VDS (НЕ трогаем — идёт чистое 24ч+ окно Gate 3A/3B)
- Сервис `a66d16c` продолжает собирать чистое окно наблюдения со старта `2026-12-21 11:56:02 UTC`.
- Что проверяем по мере сбора:
  1. На новых попытках исполнения — `Quote age p95: exec` больше не `0ms`, а реальный пост-I/O возраст котировки.
  2. На `BingX` после прогрева 1ч-кэша (`n > 1`) — `med`/`p95` возвращаются к ~`500–700ms`.
  3. После ~12–16 ч старые `43` пропуска окна `C` выходят из 24ч-окна → счётчик падает в `0`.
  4. При открытии первой виртуальной сделки — блок `Сопровождение (SLA Gate 3A)` переходит из `MARKET_VALIDATION_NOT_OBSERVED` в реальные `p50/p95/p99` (цели: `p95 <= 2500ms`, `p99 <= 4000ms`, разрывов `>10s == 0`).
  5. `SQLite: OK (0)`, `Accounting: OK (0)`, дубликатов/исключений `0`.

### 3.2. Следующий этап разработки (СТРОГО ЛОКАЛЬНО, без деплоя до закрытия Gate 3 и подтверждения): `APC v1.2.5`
По утверждённому мастер-плану `APC_MASTER_ROADMAP_v2.md` §3.4 — цель **`v1.2.5`**: понять **реальное движение цены и барьеры по отклонённым `BASELINE` и ранним входам (`E0`/`E1`)**, не ослабляя вслепую фильтры и не трогая торговые решения `BASELINE`.

**Планируемые 4 изолированных модуля в `backend/apc/`** (чтобы не раздувать `runner.py` 7268 строк и `storage.py` 3612 строк):
1. **Этап 1 — Миграция `v15 → v16` (строго аддитивная, `RULE 04`) + `backend/apc/causal_store.py`:**
   - 6 новых таблиц (`apc_causal_events`, `apc_root_opportunities`, `apc_trajectories`, `apc_trajectory_points`, `apc_trajectory_candles`, `apc_barrier_touches`), ноль изменений/удалений существующих таблиц `v15`.
   - Двухвременная модель (`market_ts_ms`, `available_ts_ms`, `received_ts_ms`, монотонный `sequence_id`) с жёстким причинным фильтром `available_ts_ms <= decision_ts_ms AND market_ts_ms <= decision_ts_ms` (тест `#69`, поздний TG/OI контекст не меняет исторический `Score`).
2. **Этап 2 — `backend/apc/sampling.py` (`ROOT_OPPORTUNITY` + детерминированный SHA-256 IPW):**
   - Регистрация `ROOT_OPPORTUNITY` **до** отсева фильтрами `BASELINE` (тест `#61`), раздельно `primary_trigger_source`, `all_trigger_sources`, `context_sources` (тест `#68`).
   - Ранние причинные якоря `E0` (после закрытия импульса `I`, без знания будущих `P`/`C` — тест `#59`) и `E1` (после первого валидного `P`, без знания того, станет ли он последним — тест `#60`).
   - Детерминированная выборка `sha256(f"{sampling_version}|{root_opportunity_id}")` (тест `#70`) со стратами:
     - `STRUCTURAL_OR_SIGNAL`: `p = 1.00`
     - `POST_BREAKOUT`: `p = 0.50`
     - `PRE_BREAKOUT_IMPULSE`: `p = 0.10`
     - Жёсткий лимит `max_active_trajectories = 8` (с явным флагом `capacity_capped`, без скрытого смещения) и IPW-оценка (`1 / p_i`, `weighted_expectancy`, `n_eff`).
   - **Оценка нагрузки на наш VDS:** `+10..15 MB` RAM (итого `~95–105 MB` из `2824 MB`), `~1.6–2.4 REST req/s` при шаге `5s` и горизонте `60m`, `~15–20 MB/сут` в SQLite (`~1.5 GB` за 90 дней при `30 GB` свободно), батч-запись `< 5ms` вне сетевого I/O, строго Приоритет 6 (уступает `apc-position-monitor`).
3. **Этап 3 — `backend/apc/barrier_tracker.py` (3 траектории + `Barrier Tracker`):**
   - Строгое разделение `REFERENCE_TRAJECTORY` (`%`), `EXECUTABLE_TRAJECTORY` (`Ask`/`Bid`, при отсутствии стакана → `NULL`, тест `#62`), `SIMULATED_TRADE_OUTCOME` (при отсутствии стопа → `initial_risk_usd = NULL`, `result_r = NULL`, тест `#63`).
   - Хронологические точки + закрытые `1m` свечи + барьеры `-1.00R .. +5.00R` по 4 семействам (`GROSS_PRICE_R`, `MARKET_EXIT_NET_R`, `TP_FILL_NET_R`, `STOP_TRIGGER_DISTANCE_R`) — порядок касаний влияет на исход (тест `#64`).
   - Независимость от закрытия `BASELINE` (тест `#72`) и честный учёт пробелов `trajectory_complete / data_gap_count / max_data_gap_ms / replay_quality` (тест `#73`).
4. **Этап 4 — `backend/apc/opportunity_tracker.py` + тонкие хуки `runner.py`/`notifier.py` + `/apc_barriers` + `Gate 3.5A`:**
   - Координатор под флагом `APC_OPPORTUNITY_TRACKER_ENABLED` с нулевым влиянием на `BASELINE` (`17/17` Golden Master без изменений).
   - Отчёт `Gate 3.5A Preliminary Economic Viability` (`DIRECTIONAL_EDGE` / `THEORETICAL_ECONOMIC_EDGE` / `EXECUTABLE_EDGE`; вердикты `PROMISING` / `INCONCLUSIVE` / `PIVOT_REQUIRED` / `NO_GO`).
   - Админ-команда `/apc_barriers` в `tg_views.py` / `bot/main.py` (`<= 3890` символов, без секретов).
   - Оффлайн-тест нагрузки (`RAM/SQLite/latency`), независимый аудит диффа, полный `python -m pytest -q -W error`, отчёт `RULE 20`.

### 3.3. Горизонт после `v1.2.5` (по `APC_MASTER_ROADMAP_v2.md`)
- **Gate 3.5A:** оценка предварительной жизнеспособности (`PROMISING / INCONCLUSIVE / PIVOT_REQUIRED / NO_GO`).
- **`v1.2.6`:** событийный `Deterministic Replay`, `Prefix Invariance`, причинное сравнение `E0–E4`, 3-уровневый `Filter Ablation` (`Single-Failure`, `Leave-One-Out`, `Portfolio Impact`), контрольные бенчмарки `B0–B4` → **Gate 3.5B**.
- **Волна 2 (`v1.3.0–v1.3.4`):** изолированные `Research Profiles` + `Paired Cluster Bootstrap`, `Execution Integrity` (`Depth-of-Book VWAP`, `TOUCH` vs `TRADE_THROUGH`, WebSocket + REST fallback), атомарный портфельный риск в `micro-USDT`, оптимизация выходов/таймаутов `20/30/45/60m`, независимый аудит `v1.3.4`.
- **`v1.4.0`:** предрегистрация эксперимента, `Configuration Freeze` и `Forward Out-of-Sample Validation` (`>= 150` сделок, `>= 30` дней, CI > 0) → решение человека `GO / NO-GO`.

---

## 4. Открытые решения, которые ждут твоего слова
1. **Пауза / старт `v1.2.5`:** ничего из кода `v1.2.5` ещё не писалось — ждём твоей команды после просмотра этого файла (и при необходимости внешнего ревью).
2. **Параметры `v1.2.5` по умолчанию:** страты `1.00 / 0.50 / 0.10`, `max_active_trajectories = 8`, шаг `5s`, горизонт `60m` — оставляем или правим?
3. **Мелкие опциональные пункты:**
   - Делать ли `git push` ветки `feat/apc-tg-shadow` (`a66d16c`) в `origin`?
   - Включить ли косметический фикс пустых зелёных `✅` в `Готовность к Live (0/150 сделок)` отдельным микро-коммитом позже?
