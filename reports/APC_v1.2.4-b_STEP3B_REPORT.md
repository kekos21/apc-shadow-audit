# APC Shadow `v1.2.4-b` — Отчёт приёмки Шага 3B (`RULE 20`)

**Дата:** 2026-12-20
**Режим:** `STRICT SHADOW ONLY` (реальные ордера запрещены, `BASELINE` заморожен)
**Ветка:** `feat/apc-tg-shadow` (базовый коммит `a05b146` — `APC v1.2.4-a`)
**Статус коммита / деплоя `v1.2.4-b`:** в рабочем дереве, **БЕЗ коммита и БЕЗ деплоя на VDS** (ждёт подтверждения человека).

---

## 1. Цель этапа
Завершить **Шаг 3B (`APC v1.2.4-b` — Telegram Observability)** без раздувания `notifier.py` и `bot/main.py`:
- создать чистый модуль read-only форматтеров и роутера `backend/apc/tg_views.py`;
- подключить 7 админ-команд (`/apc_funnel`, `/apc_desync`, `/apc_health`, `/apc_candidates`, `/apc_nearmiss`, `/apc_explain`, `/apc_config`) в `bot/main.py` строго за проверкой `apc_notifier.is_apc_admin(uid)`;
- подтвердить совпадение с SQLite, 4 знака после запятой для `spread`/`basis`, нулевую утечку секретов, устойчивость к сбоям SQLite/неполным данным и лимит Telegram `<= 3890` символов;
- пройти независимый read-only аудит диффа и полный `pytest -q -W error`.

## 2. Предыдущие зафиксированные этапы
- `c1f9b03` — Gate 1 (`APC v1.2.2`);
- `a67faad` — Gate 2 (`APC v1.2.3`, `478 passed`);
- `a05b146` — Шаг 3A (`APC v1.2.4-a`, `SCHEMA_VERSION = 15`, `522 passed + 5 subtests`, закоммичен в этой сессии по утверждению варианта 1).

## 3. Затронутые файлы (`v1.2.4-b`, относительно `a05b146`)
- `tradingai-app/backend/apc/tg_views.py` *(новый)* — чистые plain-text форматтеры, парсеры аргументов и единый read-only диспетчер `handle_apc_observability_command`:
  - `/apc_funnel [24h|all] [version|all]` (`format_funnel_message`): раздельные блоки `Сущности`, `SEQUENTIAL_FUNNEL` (монотонные уникальные кандидаты, анти-Frankenstein), `INDEPENDENT_CHECK_STATS` (`pass/eval`, `insuff`), `NO_FEASIBLE_STOP_INTERVAL`, `MIXED CONFIG HASHES` при `>1` `config_hash` и отдельные техсчётчики (`EXPIRED`, `SIGNAL_EXPIRED`, пропуски `C`, `API/Mapping err`).
  - `/apc_desync [24h|all]` (`format_desync_message`): пары `Ref → Exec`, `median signed`, `median/p90/p95/max |basis|` строго с 4 знаками после запятой, доли `>0.08% / >0.12% / >0.20%`, счётчики `stale_ref`, `stale_exec`, `skew`, `mapping/scale`.
  - `/apc_health` (`format_health_message`): `SQLite: OK / ERROR`, статус воркера/паузы, статус `Accounting` (`OK` / `HALT` с числом и последней ошибкой), `loop_latency last/p95`, `eval_latency_p95`, `quote_age/skew p95`, активные/истекшие кандидаты, `missed_confirmations`, свежесть последних событий/оценок/structural setup и REST RTT буфер по биржам (`sample_count/buffer_capacity`, реальное `coverage_sec`, флаг `[SATURATED]`, `ok/err`, `circuit_open`, `last_error_code`). Вызов `runtime_status_fn` защищён `try/except`, чтобы при недоступной SQLite возвращать `SQLite: ⛔ ERROR`, а не падать исключением.
  - `/apc_candidates` (`format_candidates_message`): активные кандидаты (`state`, `k`, дальний пройденный этап через `apply_stage_prefix`, остаток TTL, `Ref→Exec`, `attempts`, `best_score`, `last_reject_reason`, пагинация с лимитом 15).
  - `/apc_nearmiss [N|true|partial|incomplete|all]` (`format_nearmiss_message`): приоритет `TRUE_NEAR_MISS` → `PARTIAL_NEAR_MISS` → `DATA_INCOMPLETE`, сводка по тирам, явный список `unverified_checks`, корректные единицы (`spread`/`basis`/`stop_range` — 4 знака `%`, `friction` — коэффициент `x`), независимость от порядка аргументов (`5 all` == `all 5`).
  - `/apc_explain SYMBOL [version]` (`format_explain_message`): все 9 групп `CHECK_GROUPS` с причинами провалов, блок `ECONOMICS` (`Structural SL`, `Configured Min SL`, `Effective Min SL`, `Effective Max SL`, `SL/Friction`, `Friction`, `Cost share in R`, предупреждение `NO_FEASIBLE_STOP_INTERVAL`), `Spread` и `Basis` с 4 знаками, `Quote age/skew`, последние попытки исполнения (`selected`/`reject_reason`, фолбэк `spread_bps / 100`).
  - `/apc_config [diff|all]` (`format_config_message`): нормализация неполных структур (без `KeyError`/`TypeError` и литерального `None`), 3 режима (`summary`, `diff`, `all`) строго в пределах `<= 3890` символов, без секретов (`ALLOWED_APC_ENV_VARS`), с резервированием бюджета под `summary_block` (`CONFIG_PARAMETER_UNUSED`, счётчики, режимы), чтобы критический блок никогда не обрезался.
- `tradingai-app/backend/apc/__init__.py` *(+22 строки)* — реэкспорт `tg_views`, `APC_OBSERVABILITY_COMMANDS` и всех форматтеров.
- `tradingai-app/bot/main.py` *(+28 строк)* — минимальный роутинг 7 команд в `apc_commands` (строго за `apc_notifier.is_apc_admin(uid)`, `parse_mode=None`) + хелпер `_apc_active_runner_config()` (передаёт явный `runner.config` только при программном отличии от `RunnerConfig.from_env()`, сохраняя точную метку `Source: ENV / DEFAULT / OVERRIDE`).
- `tradingai-app/tests/apc/test_tg_views.py` *(новый, 10 тестов)*.

## 4. Нетронутые модули
`backend/apc/engine.py`, `backend/apc/notifier.py`, `backend/apc/runner.py`, `backend/apc/storage.py`, `backend/apc/diagnostics.py`, `backend/apc/economics.py`, `backend/apc/effective_config.py`, `backend/apc/accounting_invariants.py`, `backend/db.py`, `webapp/`, `backend/radar/`, `backend/exchanges/`, `backend/bot_copilot/` не менялись.

## 5. Изменения схемы БД
Отсутствуют (`SCHEMA_VERSION = 15` без изменений).

## 6. Изменения конфигурации и секретов
Новые переменные окружения не добавлялись. `tg_views.py` не читает `.env`, не импортирует `os`/`dotenv`/сетевые клиенты; `/apc_config` использует исключительно белый список `ALLOWED_APC_ENV_VARS` из `effective_config.py`.

## 7. Изменения торгового поведения
Отсутствуют (`BASELINE` и `SIGNAL_MODEL_VERSION = "1.2.1"` полностью не затронуты).

## 8. Новые автотесты (`+10` тестов поверх `v1.2.4-a` `522`)
`tests/apc/test_tg_views.py`:
- `test_bot_observability_commands_admin_only_and_empty_db` — проверка `APC_ADMIN_CHAT_IDS` (админ vs не-админ), пустая БД, `parse_mode=None`, `<= 3890` символов, ноль `None` и ноль секретов (`ENCRYPTION_KEY`, `TELEGRAM_BOT_TOKEN`, `WEEX_API_SECRET`);
- `test_apc_funnel_sqlite_parity_mixed_config_and_window` — паритет с SQLite, `24h` vs `all`, `SEQUENTIAL_FUNNEL` vs `INDEPENDENT_CHECK_STATS`, анти-Frankenstein, `NO_FEASIBLE_STOP_INTERVAL`, `MIXED CONFIG HASHES`;
- `test_apc_desync_four_decimals_and_counters` — 4 знака базиса, `>0.08/0.12/0.20%`, `stale_ref`/`skew`/`mapping/scale`;
- `test_apc_health_telemetry_saturation_and_accounting_halt` — SQLite OK, `Accounting: ⛔ HALT`, `loop_latency`, `coverage_sec`, `[SATURATED]`, `circuit_open`;
- `test_apc_candidates_active_only_with_stage_k_and_ttl` — активные кандидаты, `k`, этап, TTL, исключение терминальных;
- `test_apc_nearmiss_tiers_priority_filter_and_4dp_spread` — порядок `TRUE → PARTIAL → DATA_INCOMPLETE`, фильтр `true`, лимит `N`, 4 знака `spread`/`basis`, `unverified_checks`;
- `test_apc_explain_groups_economics_4dp_and_attempts` — 9 групп, блок `ECONOMICS`, `NO_FEASIBLE_STOP_INTERVAL`, 4 знака `Spread`/`Basis`, `execution_attempts` (`spread_bps` фолбэк), кейсы без аргумента и несуществующего тикера;
- `test_apc_config_modes_env_override_and_zero_secrets` — `summary`/`diff`/`all`, `ENV`-переопределение, программный `OVERRIDE`, `CONFIG_PARAMETER_UNUSED`, `HISTORICAL_CONFIG_UNKNOWN`, ноль секретов;
- `test_apc_views_edge_cases_sqlite_error_and_candidate_pagination` — `SQLite: ⛔ ERROR`, пагинация `>15` кандидатов, одиночный `config_hash` без ложного warning, `seq[key]=None`;
- `test_auditor_regressions_health_db_down_config_resilience_and_units` — регрессии по всем замечаниям независимого аудита (end-to-end `/apc_health` при сломанном `DB_PATH`, неполные словари `/apc_config` + сохранение `CONFIG_PARAMETER_UNUSED` при 30 расхождениях, единицы `friction=1.85x` и `stop_range=0.4125%`, независимость порядка `5 all`/`all 5`, пустой `nearmiss_scope` и `attempt_no=None`).

## 9. Фактические результаты проверок (`RULE 17`)
- `python3 -m py_compile backend/apc/tg_views.py backend/apc/__init__.py bot/main.py tests/apc/test_tg_views.py`: **OK**.
- `git diff --check`: **OK**.
- Независимый read-only аудит диффа (`Independent Diff Auditor v1.2.4-b`):
  - Прогон 1: выявил 3 краевых дефекта (`/apc_health` при падении SQLite, устойчивость `/apc_config` к неполным данным и обрезке футера, единицы `friction`/`stop_range`) и 3 мелких замечания;
  - Все замечания исправлены и покрыты регрессионными тестами;
  - Повторный прогон: **`PASS`** (`61 passed` в `tests/apc/` + `tests/test_apc_notifier.py`).
- Полный прогон `python3 -m pytest -q -W error` (из `tradingai-app`):
  - **passed:** `532`
  - **subtests passed:** `5`
  - **failed:** `0`
  - **skipped:** `0`
  - **warnings:** в хвосте финализации процесса остаётся пре-существующий не-APC `ResourceWarning: unclosed SSLSocket`; код возврата pytest — `0`.

## 10. Обратная совместимость и сохранность данных
Все прежние команды (`/apc`, `/apc_status`, `/apc_stats`, `/apc_last`, `/apc_diag`, `/apc_pause`, `/apc_resume`) сохранены без изменений. Все 7 новых команд строго read-only. Боевой `.env` и `data/hudozhnik.db` на VDS не затрагивались.

## 11. Известные риски и ограничения
- `DEPLOYED_BASELINE` на VDS (`<VDS_IP>`) всё ещё имеет статус `HISTORICAL_CONFIG_UNKNOWN` (read-only сверка VDS не выполнялась, так как разрешение на неё не выдавалось).
- Посторонний `ResourceWarning: unclosed SSLSocket` на финализации полного прогона pytest остаётся (вне контура APC).

## 12. Порядок отката
- До коммита: `git restore backend/apc/__init__.py bot/main.py` и удалить `backend/apc/tg_views.py`, `tests/apc/test_tg_views.py`.
- После будущего коммита: `git revert` коммита `v1.2.4-b`.

## 13. Статус приёмки
- **Шаг 3B (`APC v1.2.4-b`)** завершён, прошёл повторный независимый аудит диффа (**`PASS`**) и полный `pytest -q -W error` (**`532 passed, 5 subtests passed`**). Готов к коммиту и согласованию деплоя для старта **Gate 3 (24ч+ чистое наблюдение на VDS)**.

## 14. Требуется ли явное подтверждение человека
**Да:**
1. Подтверждение на `git commit` Шага 3B (`APC v1.2.4-b`) в ветку `feat/apc-tg-shadow`;
2. Отдельное явное разрешение на read-only сверку `DEPLOYED_BASELINE` (числовые `APC_*` + `PRAGMA user_version`) и/или контролируемый деплой `APC v1.2.4` на VDS (`<VDS_IP>`, через `git archive` + `backup_database()` без перезаписи `.env` и `data/hudozhnik.db`) для запуска **Gate 3**.
