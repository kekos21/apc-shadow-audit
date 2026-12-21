# APC v1.2.4-a — Отчёт о завершении и независимой приёмке Шага 3A (`RULE 20`)

* **Дата:** 2026-12-20
* **Ветка:** `feat/apc-tg-shadow` (`tradingai-app`)
* **Режим:** `STRICT SHADOW ONLY` (`ready_for_live` информационный, реальные ордера запрещены)
* **Статус коммита / VDS:** Локальное рабочее дерево БЕЗ `git commit` и БЕЗ деплоя/изменений на VDS (ожидает подтверждения владельца).

---

## 1. Текущая версия и коммит
* `APC_VERSION = STRATEGY_VERSION = "1.2.4"`, `SIGNAL_MODEL_VERSION = "1.2.1"`, `CANDIDATE_POLICY_VERSION = "1.2.3"`, `EXECUTION_POLICY_VERSION = "1.2.3"`, `FILL_MODEL_VERSION = "1.2.1"`, `RISK_MODEL_VERSION = "1.2.1"`, `SCHEMA_VERSION = 15`.
* Базовый локальный коммит ветки: **`a67faad`** (Gate 2, `APC v1.2.3`).
* `config_hash` (дефолтный `RunnerConfig`, без env-оверрайдов и секретов): **`0854579fc1c4eef8`**.

## 2. Подтверждённые корневые причины и закрытые дефекты Шага 3A (`CODE_CONFIRMED → FIXED → VERIFIED`)
1. **5-кратный пересчёт диагностики на быстром пути открытия сделки (`backend/apc/runner.py`):**
   * *Наблюдалось:* `build_diagnostic_report` вызывался до 3 раз **до** `open_virtual_trade_atomic` (в `_evaluate_active_candidate`, до `select_best_execution_venue` и после выбора `winner`) и ещё 2 раза **после** (`_open_winner_trade` + `_record_evaluation`).
   * *Исправлено:* на выигрышном пути `build_diagnostic_report` выполняется **0 раз** до `open_virtual_trade_atomic` и ровно **1 раз** после, с передачей `precomputed_report` в `_record_evaluation` (подтверждено spy-тестом).
2. **Ложный `INVALID_EVENT_TIME` на `k=2 / k=3` (`backend/apc/diagnostics.py`):**
   * *Наблюдалось:* `event_validity` сравнивал `decision_sec - event_ts` (до 300+ сек на `k=3`) с регистрационным порогом `max_event_age_for_registration_sec = 180s`, создавая ложный `FAIL` и инкрементируя `failed_checks_count`.
   * *Исправлено (`RULE 06`):* разделены регистрационный возраст (`candidate.created_ts - event_ts <= 180s`) и срок жизни кандидата (`decision_sec <= candidate.expires_ts`, `420s`).
3. **Смешивание `TRUE_NEAR_MISS` и ранних отказов (`backend/apc/storage.py:get_apc_nearmiss`):**
   * *Наблюдалось:* фильтрация только по `failed_checks_count == 1` включала ранние отказы (например, `RVOL` с `PULLBACK..RISK = NOT_EVALUATED`) наравне с полноценными near-miss.
   * *Исправлено:* внедрена классификация `TRUE_NEAR_MISS` / `PARTIAL_NEAR_MISS` / `DATA_INCOMPLETE` с явным полем `unverified_checks` и `nearmiss_scope` + опциональным фильтром `tier`.
4. **Приблизительный float-расчёт минимального стопа и отсутствие `Economic Feasibility Interval` (`backend/apc/diagnostics.py`):**
   * *Исправлено:* добавлен чистый тиковый модуль `backend/apc/economics.py` (`Decimal` + `ROUND_CEILING` + прямая проверка границ `D_max` и `D_max + 1` для дробного `tp2_r`), добавлены 8 аддитивных колонок в `apc_evaluations` и диагностический код `NO_FEASIBLE_STOP_INTERVAL` (без изменения торговых решений `BASELINE`).
5. **Отсутствие `INDEPENDENT_CHECK_STATS` и защиты от не-префиксных данных воронки (`backend/apc/storage.py`, `diagnostics.py`):**
   * *Исправлено:* `update_candidate_stage_flags` и `get_apc_funnel` принудительно агрегируют по максимальной длине непрерывного валидного префикса (`hypothesis_stage_depth` / `aggregate_candidate_funnel` + `validate_funnel_monotonic`); отдельно возвращаются `sequential_funnel`, `independent_check_stats`, `no_feasible_stop_interval_count`, `config_hashes`, `mixed_config_warning`.
6. **Непрозрачность окна кольцевого буфера телеметрии (`backend/apc/market_data.py`):**
   * *Исправлено:* `get_exchange_health_metrics` возвращает `sample_count`, `coverage_sec`, `buffer_capacity`, `buffer_saturated`.
7. **Независимый аудит диффа (`Independent Diff Auditor`, `PASS_WITH_NOTES` → все 5 замечаний закрыты):**
   * Заменена тавтологичная проверка шагов в `_finalize_close` (`other_exit_steps=steps_to_close`) и `_open_winner_trade` (`initial_steps=tp1+tp2+runner` vs `remaining_steps=total_steps`);
   * В `verify_trade_record_accounting` запрещён `remaining_steps != 0` для `CLOSED`-сделок;
   * Добавлен `threading.Lock()` в `_build_runner_config_from_mapping` (`effective_config.py`) и удалена мёртвая ветка.

## 3. Оставшиеся гипотезы и открытые вопросы
* Фактическая боевая конфигурация на VDS (`DEPLOYED_BASELINE`) пока имеет статус **`HISTORICAL_CONFIG_UNKNOWN`** (read-only сверка числовых `APC_*` параметров на VDS не запускалась — ждёт отдельного подтверждения владельца).
* Торговая эффективность гипотезы `I → P → C` не проверялась (проверка начнётся после `v1.2.4-b`, Gate 3 и `v1.2.5`).

---

## Effective Configuration Report (локальные дефолты, без `.env` и секретов)

`Build: v1.2.4 (signal model 1.2.1)` | `Commit: a67faad` | `Schema: 15` | `Config Hash: 0854579fc1c4eef8` | `Deployed v1.2.1: HISTORICAL_CONFIG_UNKNOWN`

| Parameter | Documented (`DOCUMENTED_BASELINE`) | Code default | Configured | Effective value | Source | Consumed by | Effective? | Discrepancy |
|---|---:|---:|---:|---:|---|---|---|---|
| `max_impulse_atr` | `6.00` | `4.50` | `4.50` | `4.50` | `DEFAULT` | `engine.analyze` / `lifecycle` | YES | **YES** |
| `min_stop_to_friction_ratio` | `4.00` | `2.20` | `2.20` | `2.20` | `DEFAULT` | `engine.analyze` / `lifecycle` | YES | **YES** |
| `max_entry_deviation_pct` | `0.20` | `0.25` | `0.25` | `0.25` | `DEFAULT` | `engine.analyze` / `lifecycle` | YES | **YES** |
| `max_quote_age_sec` | `3` | `5` | `5` | `5` | `DEFAULT` | `engine.analyze` (в раннере ms-лимиты) | YES | **YES** |
| `max_confirmation_extension_atr` | `0.55` | `0.45` | `0.45` | `0.55` | `HARDCODED_FORMULA` | `engine.check_confirmation_candle` (`0.55 * ATR`) | **NO (`CONFIG_PARAMETER_UNUSED`)** | **YES** |
| `max_target_atr` | `5.50` | `5.00` | `5.00` | `5.50` | `HARDCODED_FORMULA` | `engine.analyze` (`5.5 * ATR`) | **NO (`CONFIG_PARAMETER_UNUSED`)** | **YES** |
| Остальные 59 параметров (`RVOL`, `BodyRatio`, `Pullback`, `CLV`, `TP1/BE/TP2`, `Fees/Slip`, `Score`, `Risk`, `BTC/Funding/HTF/Desync`, `Lifecycle`) | совпадают | совпадают | совпадают | совпадают | `DEFAULT` | активные формулы ядра/раннера | YES | NO |

---

## 4. Изменённые и новые файлы
* **Документация (вне `tradingai-app`):**
  * `APC_MASTER_ROADMAP_v2.md` (новый, утверждённая дорожная карта `v1.2.4 → v1.4.0`)
  * `APC_v1.2.4-a_STEP31_REPORT.md` (новый, текущий отчёт)
  * `CONTEXT.md`, `task_plan.md` (обновлены)
* **Изменённые файлы в `tradingai-app`:**
  * `backend/db.py`
  * `backend/apc/__init__.py`
  * `backend/apc/engine.py` (только строка версии `1.2.3 → 1.2.4`, математика не трогалась)
  * `backend/apc/lifecycle.py`
  * `backend/apc/market_data.py`
  * `backend/apc/runner.py`
  * `backend/apc/storage.py`
  * `tests/test_apc_market_data.py`, `tests/test_apc_notifier.py`, `tests/test_apc_runner.py`, `tests/test_apc_storage.py`, `tests/test_crop_and_chat_history.py`, `tests/test_phase9_9.py`, `tests/test_radar_extra_channels.py` (в старых тестах — только обновление версий `1.2.3 → 1.2.4` и `SCHEMA_VERSION 14 → 15`, без ослабления проверок)
* **Новые файлы в `tradingai-app`:**
  * `backend/apc/diagnostics.py`
  * `backend/apc/economics.py`
  * `backend/apc/accounting_invariants.py`
  * `backend/apc/effective_config.py`
  * `tests/test_apc_diagnostics.py`
  * `tests/apc/test_v124_amendments.py`
  * `tests/apc/test_golden_master.py` + `tests/apc/golden/*.json` (16 эталонных JSON-кейсов)
* `bot/main.py`, `webapp/`, `backend/radar/`, `backend/exchanges/`, `backend/bot_copilot/` не изменялись.

## 5. Изменения БД
* `SCHEMA_VERSION 14 → 15`, идемпотентная аддитивная миграция `_migrate_apc_v15_diagnostics_and_funnel`:
  * `apc_evaluations`: 26 новых `NULL`-совместимых колонок (18 базовых `v15` + 8 тиковой экономики/feasibility: `effective_min_stop_ticks`, `min_stop_by_config_ticks`, `min_stop_by_friction_ticks`, `stop_cost_share_pct`, `effective_max_stop_pct`, `max_stop_by_target_pct`, `feasible_stop_width_ticks`, `economic_feasibility`) + индексы `idx_apc_eval_symbol_ts`, `idx_apc_eval_cand_id`.
  * `apc_candidates`: 5 колонок (`stage_flags_json`, `hypotheses_evaluated_count`, `missed_confirmation_count`, `api_error_count`, `mapping_error_count`).
  * `apc_execution_attempts`: 3 колонки (`reference_exchange`, `signed_basis_pct`, `spread_pct_raw`).

## 6. Изменения конфигурации
* Ни один торговый порог `BASELINE` не изменён (`RULE 05`).
* Версия стратегии поднята до `1.2.4`, `SIGNAL_MODEL_VERSION` остаётся `1.2.1`.

## 7. Изменения торгового поведения
* Торговые правила `BASELINE` и формулы `engine.py` (включая `0.55 * ATR` и `5.5 * ATR`) **не изменены**.
* Добавлен защитный контур `ACCOUNTING_INTEGRITY_ERROR`: при нарушении закона сохранения шагов или баланса PnL новые виртуальные входы блокируются, а сопровождение существующих открытых позиций продолжается безопасно.

## 8. Новые автотесты (`+44` теста поверх Gate 2 `478`)
* `tests/test_apc_diagnostics.py` — 7;
* `tests/test_apc_storage.py` — 5;
* `tests/test_apc_market_data.py` — 2;
* `tests/test_apc_runner.py` — 2;
* `tests/apc/test_v124_amendments.py` — 11 (включая `#56` env-override, `#57` `CONFIG_PARAMETER_UNUSED`, `#58` точный тиковый стоп `2.2/3.0/4.0` + low-tick, `NO_FEASIBLE_STOP_INTERVAL` и граница `D_max/D_max+1`, анти-Frankenstein воронка + `independent_check_stats` + `mixed_config_warning`, `event_validity` на `k=3`, 3 уровня `near-miss`, `buffer_saturated` + `coverage_sec`, `accounting_invariants` + runner halt + `CLOSED remaining!=0`, spy быстрого пути `0` вызовов до `open_virtual_trade_atomic` и `1` после);
* `tests/apc/test_golden_master.py` — 17 (полнота + 16 замороженных JSON-кейсов: `long/short k=1..3`, `chase_055_atr_boundary`, `target_55_atr_boundary`, `friction_boundary`, `spread_boundary`, `desync_boundary`, `stage1_long/short`, `runner_long/short`, `degraded_position`).

## 9. Фактические результаты проверок (`RULE 17`)
* `python -m py_compile` всех 11 модулей `db.py` / `backend/apc/*.py`: **OK**.
* `git diff --check`: **OK**.
* `python -m pytest -q -W error` (полный прогон из `tradingai-app`):
  * **passed:** `522`
  * **subtests passed:** `5`
  * **failed:** `0`
  * **skipped:** `0`
  * **warnings:** в хвосте финализации процесса остаётся пре-существующий не-APC `ResourceWarning: unclosed SSLSocket`; код возврата pytest — `0`.
* Независимое ревью диффа (`Independent Diff Auditor`): **PASS_WITH_NOTES** → все 5 замечаний исправлены и перепроверены полным `pytest -q -W error`.

## 10. Обратная совместимость
* Все новые колонки БД `NULL`/default-совместимы; все прежние ключи `get_apc_funnel`, `get_apc_nearmiss`, `get_apc_symbol_explain`, `get_exchange_health_metrics`, `get_runtime_status` сохранены.

## 11. Сохранность исторических данных
* Миграция `v14 → v15` строго аддитивная, исторические строки не перезаписываются и не удаляются (`RULE 04`). Боевые `.env` и `data/hudozhnik.db` не затрагивались.

## 12. Известные риски и ограничения
* Telegram-команды наблюдаемости (`/apc_funnel`, `/apc_desync`, `/apc_health`, `/apc_candidates`, `/apc_nearmiss`, `/apc_explain`, `/apc_config`) ещё не подключены — это Шаг 3B (`v1.2.4-b`).
* `DEPLOYED_BASELINE` на VDS ещё не сверен read-only (`HISTORICAL_CONFIG_UNKNOWN`).
* Посторонний `ResourceWarning: unclosed SSLSocket` на финализации полного прогона pytest остаётся (вне контура APC).

## 13. Порядок отката
* До коммита: `git restore` изменённых файлов и удаление 4 новых модулей (`diagnostics.py`, `economics.py`, `accounting_invariants.py`, `effective_config.py`) и новых тестов (`tests/apc/`, `tests/test_apc_diagnostics.py`).
* После будущего коммита: `git revert` коммита `v1.2.4-a` (схема аддитивная; при необходимости восстановление БД из `backup_database()`).

## 14. Статус приёмки
* **Шаг 3A (`APC v1.2.4-a`)** завершён, прошёл независимый аудит диффа и полный `pytest -q -W error` (`522 passed, 5 subtests passed`). Готов к утверждению человеком и коммиту.

## 15. Готовая спецификация следующего шага — Шаг 3B (`APC v1.2.4-b`)
1. Создать чистый модуль форматтеров `backend/apc/tg_views.py` (не раздувая `notifier.py` и `bot/main.py`) и подключить роутинг в `bot/main.py` (строго для `APC_ADMIN_CHAT_IDS`):
   * `/apc_funnel [24h|all]` — `SEQUENTIAL_FUNNEL`, `INDEPENDENT_CHECK_STATS`, `no_feasible_stop_interval_count`, предупреждение `mixed_config_warning` при разных `config_hash`, раздельные техсчётчики;
   * `/apc_desync [24h|all]` — медиана / p90 / p95 базиса по парам `Ref → Exec`, доли `>0.08% / >0.12% / >0.20%` (4 знака после запятой), счётчики `stale/skew/mapping`;
   * `/apc_health` — SQLite OK, RTT `median/p95` по биржам с реальным `coverage_sec` и флагом `buffer_saturated`, `loop_latency_p95`, `accounting_halt`, `missed_confirmations`, свежесть последних событий;
   * `/apc_candidates` — активные кандидаты, состояние, `k`, прогресс стадий, остаток TTL;
   * `/apc_nearmiss [N|true|all]` — приоритет `TRUE_NEAR_MISS`, явная маркировка `TRUE / PARTIAL / DATA_INCOMPLETE` и `unverified_checks`;
   * `/apc_explain SYMBOL` — 9 групп проверок, блок `ECONOMICS` (`Structural SL`, `Configured/Effective Min SL`, `Effective Max SL`, `SL/Friction`, `Cost share in R`, `NO_FEASIBLE_STOP_INTERVAL`), базис/спред (4 знака), попытки исполнения;
   * `/apc_config [diff]` — вывод `format_effective_configuration_report` (без секретов, с `config_hash` и статусом `CONFIG_PARAMETER_UNUSED`).
2. Добавить автотесты на все команды (админ-доступ, пустая БД, совпадение с SQLite, 4 знака spread/basis, `mixed_config_warning`, `TRUE_NEAR_MISS`).
3. После утверждения и деплоя `v1.2.4` — старт **Gate 3 (24ч+ чистое наблюдение)**.

## 16. Требуется ли явное подтверждение человека
**Да:**
1. Подтверждение на `git commit` Шага 3A (`v1.2.4-a`) и переход к реализации Шага 3B (`v1.2.4-b`);
2. Отдельное разрешение на read-only сверку только числовых `APC_*`-параметров и `PRAGMA user_version` на VDS (`<VDS_IP>`, без вывода секретов), чтобы закрыть `DEPLOYED_BASELINE`.
