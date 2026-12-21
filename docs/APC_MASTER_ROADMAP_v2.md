# APC Shadow — Утверждённый мастер-план и инженерный регламент v2 (`v1.2.4` → `v1.4.0`)

* **Статус:** `APPROVED WITH MANDATORY AMENDMENTS` (2026-12-20)
* **Проект:** `tradingai-app`, ветка `feat/apc-tg-shadow`
* **Режим эксплуатации:** `STRICT SHADOW ONLY` (`ready_for_live` — исключительно информационный флаг, `RULE 03`)
* **Высший инженерный регламент:** `tradingai-app/docs/APC_ENGINEERING_RULES.md` (`RULE 01..20` сохраняют полную обязательную силу)
* **Статус предыдущих документов планирования:** файлы `ГЛАВНЫЙ Единый мастер-план и регламент модернизации APC Shadow v1.2.1 – v1.3.3.md`, `Аналитический вывод и план внедрения APC Shadow v1.2.2 – v1.3.3.md`, `APC SHADOW планировка обновления 20.12.md`, `Полная документация стратегии APC Shadow v1.2.1.md`, `APC Shadow Strategy — Полная сводка проекта.md` сохраняются в репозитории как **исторические справочные материалы**, но не являются параллельным источником актуальных требований. Единственный актуальный мастер-план развития с версии `v1.2.4` — настоящий документ (`APC_MASTER_ROADMAP_v2.md`) совместно с `APC_ENGINEERING_RULES.md`.

---

## 1. Ключевые архитектурные и управленческие решения

1. **Финальный релиз независимой проверки:** `v1.4.0` (`Configuration Freeze + Forward Out-of-Sample Validation`). Версия `v1.3.4` резервируется под независимый аудит готовности исследовательского контура перед заморозкой параметров. Реализация `LIVE` (`v1.5.0+`) не утверждена и не может активироваться автоматически.
2. **Непеределка завершённых этапов:** фактически завершённые этапы `v1.2.1–v1.2.3` (Gate 0, Gate 1 `c1f9b03`, Gate 2 `a67faad`) с нуля не переписываются; обнаруженные нарушения контрактов устраняются отдельными документированными микро-фиксами.
3. **Жёсткие запреты (`Уровень C`):**
   - Автоматическое изменение порогов `BASELINE` — **запрещено** (`RULE 05`).
   - Автоматический переход к `LIVE` или отправка реальных ордеров — **запрещено** (`RULE 03`).
   - Реализация всей дорожной карты одной большой задачей — **запрещено**.
   - Изменения на боевом VDS без отдельного явного подтверждения владельца проекта — **запрещены** (`RULE 19`).
4. **Инженерная гигиена и модульность:**
   - Каждый этап проходит цикл: `SPECIFICATION → IMPLEMENTATION → INDEPENDENT DIFF/TEST REVIEW → PYTEST (-W error) → RULE 20 REPORT → HUMAN APPROVAL`.
   - Запрещено бесконтрольно раздувать монолиты (`runner.py`, `storage.py`, `market_data.py`). Новые подсистемы оформляются изолированными модулями в `backend/apc/` (только если функциональность ещё не реализована корректно).
   - Любые правки существующих автотестов документируются отдельно; запрещено перегенерировать `Golden Master` ожидания автоматически после изменения `engine.py`.

---

## 2. Сводная дорожная карта (`v1.2.1` → `v1.4.0`)

| Версия | Назначение этапа | Приоритет / Статус | Контрольные ворота (Gate) |
|---|---|---|---|
| `v1.2.1` | Исходная стратегия + Read-Only аудит | Архив / Выполнено | **Gate 0:** Root Cause Report (`RC-01..12`) |
| `v1.2.2` | Истинная синхронизация `Ref/Exec` котировок (`Decimal`, ms-тайминги, `1000`-маппинг) | Выполнено (`c1f9b03`) | **Gate 1:** Закрыт |
| `v1.2.3` | Персистентный `APCCandidate`, `k=1..3`, `EXECUTION_PENDING` retry, мульти-биржевой `LOCKED` | Выполнено (`a67faad`) | **Gate 2:** Закрыт (`478 passed`) |
| `v1.2.4-a` | Диагностика 9 групп, `Effective Configuration`, `Sequential/Independent Funnel`, точный тиковый `Effective Stop` и `Stop Feasibility`, `Near-Miss` 3 уровня, `Telemetry Coverage`, `Accounting Invariants`, `Golden Master` | 🔴 **Текущий приоритет (P0)** | Независимое ревью diff + `pytest -q -W error` + `RULE 20` |
| `v1.2.4-b` | Telegram-команды (`/apc_funnel`, `/apc_desync`, `/apc_health`, `/apc_candidates`, `/apc_nearmiss`, `/apc_explain`) + защита от смешивания `config_hash` | 🔴 **Следующий шаг (P0)** | Деплой на VDS только после подтверждения владельца |
| **Gate 3** | Минимум 24ч+ чистого наблюдения на VDS без изменения фильтров (`Gate 3A` техника + `Gate 3B` рынок) | 🛑 **ОБЯЗАТЕЛЬНЫЙ STOP** | Выполнение численных SLO (`p95 <= 2.5s`, `p99 <= 4.0s`, `0` дублей/пропусков) |
| `v1.2.5` | `Opportunity / Counterfactual Tracker`: `Causal Market Data Store`, `ROOT_OPPORTUNITY`, `Barrier Tracker` (`/apc_barriers`), `sampling.py`, раздельные траектории `Reference / Executable / Simulated` с ранней записью для `E0/E1` | 🔴 Утверждено (P0) | Оценка нагрузки RAM/CPU/SQLite/API до внедрения |
| **Gate 3.5A** | Проверка качества данных и предварительной жизнеспособности (`Preliminary Economic Viability`) | 🚦 Контрольная точка | Разделение `DIRECTIONAL / THEORETICAL_ECONOMIC / EXECUTABLE_EDGE`; вердикт `PROMISING / INCONCLUSIVE / PIVOT_REQUIRED / NO_GO` |
| `v1.2.6` | Событийный `Deterministic Replay`, `Prefix Invariance`, причинное сравнение точек входа `E0–E4`, 3-уровневый `Filter Ablation`, `Benchmarks B0–B4`, разделение триггеров и контекста | 🔴 Утверждено (P0) | `100%` воспроизводимость на контрольных снимках и `0` утечек будущего |
| **Gate 3.5B** | Инженерно-исследовательское решение о составе профилей Волны 2 | 🚦 Контрольная точка | Полный отчёт по вкладу фильтров, `E0–E4`, `LONG/SHORT`, режимам и концентрации |
| `v1.3.0` | Изолированные `Research Profiles` (`RULE 07`) + `Paired Cluster / Moving Block Bootstrap` (`statistics.py`), `/apc_profiles` | 🟠 Условно утверждено (P1) | **Gate 4:** Доказана изоляция профилей и парная статистика |
| `v1.3.1` | `Execution Integrity`: нормализация `contract_multiplier` (`position_sizing.py`), `Depth-of-Book VWAP`, `TOUCH` vs `TRADE_THROUGH`, частичные филы, WebSocket + REST fallback | 🔴 Обязательно до LIVE (P0) | **Gate 5:** `LIVE_MIRROR_EXECUTION_VALIDATED` |
| `v1.3.2` | Атомарный портфельный риск в `micro-USDT` (`portfolio_risk.py`), резервирование маржи/слотов/корреляций + аварийные Circuit Breakers | 🔴 Обязательно до LIVE (P0) | **Gate 6:** `LIVE_MIRROR_FULL`, защита от многопоточных гонок |
| `v1.3.3` | Оптимизация выходов и стадийных таймаутов от `entry_ts` (`20/30/45/60m`), пост-таймаут трекинг, `Dead Trade Detector` | 🟠 После проверки входов (P1) | **Gate 7:** Сравнение выходов на идентичных траекториях (`DISCOVERY`) |
| `v1.3.4` | Независимый аудит готовности исследовательской сборки перед заморозкой | 🟠 Рекомендовано | Ревизия кода, инвариантов учёта и журнала гипотез |
| `v1.4.0` | Предварительная регистрация эксперимента, `Configuration Freeze` и `Forward Out-of-Sample Validation` | 🔴 **Финальная SHADOW-проверка (P0)** | Одновременное прохождение экономических, стресс- и CI-критериев → решение человека `GO / NO-GO` |

---

## 3. Обязательные методологические и технические требования по этапам

### 3.1. Три базовых понятия конфигурации и `Effective Runtime Configuration` (`v1.2.4-a`)
Запрещено смешивать документацию, дефолты кода и боевой рантайм. Вводятся три отдельные сущности:
- `DOCUMENTED_BASELINE` — параметры из первоначальной техдокументации `v1.2.1` / мастер-плана (`min_stop_to_friction_ratio = 4.0`, `max_impulse_atr = 6.0`, `max_entry_deviation_pct = 0.20`, `max_quote_age_sec = 3`).
- `DEPLOYED_BASELINE` — фактически подтверждённые параметры конкретного запущенного процесса на VDS (до прямой read-only сверки исторических запусков статус прошлых периодов — `HISTORICAL_CONFIG_UNKNOWN`).
- `RESEARCH_BASELINE` — явно зафиксированная конфигурация (`config_hash`), относительно которой проводятся сравнения.

Каждая проверка эффективной конфигурации (`backend/apc/effective_config.py`) обязана формировать поля:
`parameter`, `documented_value`, `code_default_value`, `configured_value`, `effective_value`, `value_source` (`ENV / DEFAULT / OVERRIDE`), `consumed_by`, `is_effective`. Параметры, присутствующие в `Config`, но игнорируемые формулой (`max_confirmation_extension_atr = 0.45` при формуле `0.55`, `max_target_atr = 5.0` при формуле `5.5`), получают статус `CONFIG_PARAMETER_UNUSED` без несанкционированного изменения торговой математики `0.55` / `5.5`.

### 3.2. Требования к диагностике, воронке и учёту в `v1.2.4`
1. **Sequential Funnel vs Independent Check Stats:**
   - `SEQUENTIAL_FUNNEL` считает глубину непрерывного валидного префикса одной конкретной гипотезы (`hypothesis_depth`) и агрегирует по `max(depth)`. Объединение разрозненных `PASS` разных `k` в «Frankenstein signal» категорически запрещено. Обязательна проверка монотонности `validate_funnel`.
   - `INDEPENDENT_CHECK_STATS` выводится отдельно: независимая проходимость каждого фильтра среди оценок, где фильтр реально вычислялся.
2. **Точный тиковый расчёт минимального стопа и `Economic Feasibility Interval` (`backend/apc/economics.py`):**
   - Расчёт строго в `Decimal` и целых `ticks` (`ROUND_CEILING`): `effective_min_stop_ticks`, `min_stop_by_config_ticks`, `min_stop_by_friction_ticks`, `effective_min_stop_pct`, `actual_stop_to_friction_ratio`, `stop_cost_share_pct`.
   - Проверка совместимости `D_min_effective <= D_max_effective` (где `D_max_by_target` вычисляется из `MaxReachableTP`, `tp2_r`, `stop_cost_ticks`, `tp_cost_ticks` с точной проверкой границ `D_max` и `D_max + 1`). Поля: `effective_max_stop_pct`, `max_stop_by_target_pct`, `feasible_stop_width_ticks`, `economic_feasibility` и диагностический код `NO_FEASIBLE_STOP_INTERVAL` (только диагностика, без изменения решений `BASELINE`).
3. **Трёхуровневый `Near-Miss`:**
   - `TRUE_NEAR_MISS` — ровно 1 `FAIL`, все остальные обязательные проверки модели реально вычислены и `PASS` (невычисленные ленивые проверки явно перечисляются в `unverified_checks` / `nearmiss_scope`, недоступные проверки никогда не считаются `PASS`);
   - `PARTIAL_NEAR_MISS` — 1 известный `FAIL`, но часть обязательных проверок `NOT_EVALUATED`;
   - `DATA_INCOMPLETE` — присутствуют блокирующие `INSUFFICIENT_DATA`.
4. **Честное покрытие телеметрии (`get_exchange_health_metrics`):**
   - Возвращать `sample_count`, `coverage_sec`, `buffer_capacity`, `buffer_saturated`.
5. **Отсутствие дублирования на быстром пути (`RULE 18`):**
   - `build_diagnostic_report` не делает сетевых вызовов, не задерживает `open_virtual_trade_atomic` и не пересчитывается многократно на одних и тех же данных.
6. **Инварианты бухгалтерского учёта позиции (`backend/apc/accounting_invariants.py`):**
   - Контроль закона сохранения шагов (`initial_steps == tp1_filled_steps + tp2_filled_steps + other_exit_steps + remaining_steps`) и баланса `NetPnL == GrossPnL - Fees + SignedFunding`. При нарушении (`ACCOUNTING_INTEGRITY_ERROR`) — блокировка новых входов с продолжением безопасного сопровождения уже открытых виртуальных позиций.
7. **Golden Master Regression Tests (`tests/apc/golden/*.json`):**
   - Фиксация эталонных входов/выходов текущей математики `engine.py` (включая границы `0.55 * ATR`, `5.5 * ATR`, `k=1..3` для `LONG/SHORT`, трение, спред, базис, `Stage1`, `Runner`, деградацию лота).

### 3.3. Численные критерии технической приёмки `Gate 3` (24ч+ на VDS)
Для текущего 2-секундного цикла опроса (до внедрения WebSocket):
- Дублирующие виртуальные сделки: **`0`**
- Использование будущей информации: **`0`**
- Необъяснимые пропуски окон подтверждения `C`: **`0`**
- Несогласованность Telegram и SQLite (`?mode=ro`): **`0`**
- Потерянные зарегистрированные кандидаты / необъяснимые изменения архива: **`0`**
- Необработанные исключения / финальные решения без `config_hash`: **`0`**
- Идентичность повторного воспроизведения на контрольных сценариях: **`100%`**
- `p95` фактического интервала сопровождения открытых позиций: **`<= 2500 ms`**
- `p99` фактического интервала сопровождения открытых позиций: **`<= 4000 ms`**
- Необъяснимые разрывы сопровождения `> 10000 ms`: **`0`**
- Если за период наблюдения реальных открытых позиций не было — статус сопровождения маркируется `MARKET_VALIDATION_NOT_OBSERVED` и проверяется отдельным синтетическим нагрузочным прогоном (запрещено объявлять рыночную проверку сопровождения пройденной по факту отсутствия сделок).

### 3.4. `v1.2.5` Opportunity Tracker, причинное хранение и `Gate 3.5A`
1. **Causal Market Data Store (`backend/apc/causal_store.py`):**
   - Двухвременная модель (`market_ts_ms` и `available_ts_ms` + монотонный `sequence_id`) для котировок `BestBid/Ask`, `OI`, `Funding`, `BTC context`, `Telegram context`, `1H levels`, объёмов и стакана. На момент `decision_ts_ms` видимы только данные с `available_ts_ms <= decision_ts_ms` и `market_ts_ms <= decision_ts_ms`.
2. **`ROOT_OPPORTUNITY` и детерминированная выборка (`backend/apc/sampling.py`):**
   - Регистрация возможностей **до** применения исследуемых торговых фильтров (чтобы знать исходы отклонённых импульсов, а не только `SIGNAL` и `TRUE_NEAR_MISS`).
   - Выборка через `sha256(f"{sampling_version}|{root_opportunity_id}")` с сохранением `root_opportunity_id`, `sampling_policy_version`, `sampling_probability`, `sampling_stratum`, `included_by_policy`. Для ранних точек `E0/E1` решение о включении принимается до появления будущих `P/C`. Оценка по совокупности считается с обратными весами `1 / p_i` (`weighted_expectancy`).
3. **Строгое разделение 3 типов траекторий:**
   - `REFERENCE_TRAJECTORY` (рыночное движение цены в `%`);
   - `EXECUTABLE_TRAJECTORY` (`LONG`: вход по `Ask`, выход по `Bid`; `SHORT`: вход по `Bid`, выход по `Ask`);
   - `SIMULATED_TRADE_OUTCOME` (полная сделка с лотом, комиссиями, слиппеджем и частичными выходами).
   - При отсутствии валидного стакана: `executable_entry = NULL`, `executable_net_r = NULL`, `executable_net_pnl_usd = NULL`. При отсутствии валидного структурного стопа: `initial_risk_usd = NULL`, `result_r = NULL`.
4. **Хронологическая последовательность и `Barrier Tracker` (`backend/apc/barrier_tracker.py`):**
   - Хранение последовательности наблюдений `(trajectory_id, sequence_number, exchange_ts_ms, received_ts_ms, bid_ticks, ask_ticks, reference_mid, source, data_quality)` + закрытых минутных свечей + времён первых касаний уровней `-1.00R .. +5.00R` (`/apc_barriers`), с разделением `GROSS_PRICE_R`, `MARKET_EXIT_NET_R`, `TP_FILL_NET_R`, `STOP_TRIGGER_DISTANCE_R`.
   - Признаки качества: `trajectory_complete`, `trajectory_resolution_ms`, `data_gap_count`, `max_data_gap_ms`, `timestamp_reliability`, `replay_quality` (`REPLAY_EXACT_FOR_RECORDED_EVENTS / REPLAY_SAMPLED / REPLAY_BAR_APPROXIMATION / REPLAY_INSUFFICIENT_DATA`).
   - Закрытие позиции `BASELINE` не прекращает запись альтернативной траектории.
5. **`Gate 3.5A — Preliminary Economic Viability`:**
   - Три уровня преимуществ: `DIRECTIONAL_EDGE` → `THEORETICAL_ECONOMIC_EDGE` → `EXECUTABLE_EDGE` (последний доказывается только после `v1.3.1–v1.4.0`).
   - Четыре статуса: `PROMISING`, `INCONCLUSIVE` (обязателен при малом объёме выборки), `PIVOT_REQUIRED`, `NO_GO`.

### 3.5. `v1.2.6` Deterministic Replay, `E0–E4`, `Filter Ablation`, `Benchmarks` и `Gate 3.5B`
1. **Событийный `DeterministicReplay` (`backend/apc/replay.py`) + `Prefix Invariance` (`tests/apc/test_prefix_invariance.py`):**
   - Очередь событий по `(available_ts_ms, sequence_id)`, полный запрет `time.time()` и сети. Изменение любых данных после `cutoff_ts_ms` (`+10%`, `-10%`, `10x OI`, `BTC Shock`, удаление будущего) не имеет права изменить ни одно решение с `decision_ts_ms <= cutoff_ts_ms`.
2. **Причинное сравнение точек входа `E0–E4`:**
   - `E0` (после закрытия `I`, без знания будущих `P/C`, со своим доступным на момент `I` стопом);
   - `E1` (после первого допустимого закрытого `P`, без знания того, станет ли эта свеча последней свечой отката);
   - `E2` (текущая модель — после `C`);
   - `E3` (после формализованного наблюдавшегося ретеста после `C`);
   - `E4` (через фиксированную задержку).
   - Категорически запрещено тестировать `E0/E1` только на подвыборке успешно сложившихся будущих `I → P → C`.
3. **Трёхкомпонентный `Filter Ablation` (`backend/apc/ablation.py`):**
   - (1) `Single-Failure Analysis`, (2) `Leave-One-Out Replay` (1 переменная за эксперимент, издержки неизменны), (3) `Portfolio Impact` (`Common / Displaced Baseline / Research-Only` с точной сверкой декомпозиции `delta == new_r - displaced_r + common_delta`).
   - При оценке `OI`, `Score` и `Grade` сначала фиксируются **одинаковый риск и одинаковые выходы**.
4. **Контрольные модели `B0–B4` и разделение источников:**
   - `B0` (`Matched Control` по инструменту, направлению, времени суток, волатильности, ликвидности, режиму BTC и скорости движения), `B1` (`Impulse Only`), `B2` (`Impulse + Pullback`), `B3` (`Full APC`), `B4` (`Full APC, Simple Exit`).
   - Строго разделять `primary_trigger_source`, `all_trigger_sources` и контекстные усилители `context_sources` (`OI_SPIKE`, `SHORT/LONG_LIQUIDATIONS`); поздний контекст не меняет исторический `Score`.

### 3.6. Волна 2 (`v1.3.0–v1.3.4`) и финальная проверка `v1.4.0`
- **`v1.3.0` (`statistics.py`):** `Paired Cluster Bootstrap` (и `Moving Block Bootstrap` при междневной автокорреляции) по общим кластерам/дням UTC, включая дни с 0 сделок у одного из профилей.
- **`v1.3.1` (`position_sizing.py`):** явный `base_units_per_qty` (отдельно от `price_scale`), запрет округления вверх ради `min_qty` (`MIN_LOT_EXCEEDS_RISK`), инварианты `actual_risk_usd <= risk_budget_usd` и `required_margin <= available_margin`.
- **`v1.3.2` (`portfolio_risk.py`):** атомарное резервирование `BEGIN IMMEDIATE` в целочисленных `micro-USDT` (`apc_portfolio_state` + `apc_risk_reservations`), сверка резервов при старте, запрет I/O внутри транзакции.
- **`v1.4.0` (`Freeze & Forward OOS`):**
  - Предварительная регистрация каждого OOS-эксперимента до старта (`experiment_id`, `config_hash`, все версии политик, `primary_metric`, `minimum_sample`, `observation_period`, `decision_rule`, `stress_scenarios`, `start_ts`, `end_policy`).
  - Запрет досрочной остановки «на пике» и удаления неудачных OOS-попыток (любая правка торговой логики создаёт новый `experiment_id`, не стирая прошлый; UI/инфраструктурные правки с доказанной детерминированной эквивалентностью решений выборку не сбрасывают).
  - Одновременные критерии `v1.4.0`: зафиксированный `config_hash`; минимум `150` закрытых OOS-сделок (организационный минимум; целевой ориентир `300+` с учётом дисперсии `N ≈ ((1.96+0.84)*σ/E)^2` и кластеризации) и минимум `30` уникальных торговых дней в разных рыночных режимах; `Net Expectancy >= +0.18R` (или заранее зарегистрированный порог) **И одновременно** нижняя граница `95% CI > 0`; `Profit Factor >= 1.35`; `net_r_ex_top2 > 0`, `net_r_ex_best_symbol > 0`, `net_r_ex_best_day > 0`; положительный `Stress Expectancy` и положительный результат при консервативном исполнении `TP` (`TRADE_THROUGH`); соблюдение лимитов просадки и маржи; `0` критических ошибок данных. Доля `TIMEOUT` используется как диагностический показатель (либо фиксируется как эксплуатационное ограничение до старта OOS).

---

## 4. Дополнительный реестр обязательных автотестов (`№56–75`, в дополнение к `№1–55`)

56. Значение `.env` отличается от дефолта кода → проверяется фактически используемое ядром значение (`effective_config`).
57. Параметр конфигурации присутствует, но не влияет на формулу → детектируется как `CONFIG_PARAMETER_UNUSED`.
58. Точный тиковый минимальный стоп при `Friction Ratio` `2.2 / 3.0 / 4.0` (`economics.py`).
59. `E0` не использует будущие свечи `P` и `C`.
60. `E1` не использует знание того, какая свеча отката окажется последней.
61. Отклонённый `BASELINE` импульс остаётся доступен исследовательскому `Opportunity Tracker`.
62. Отсутствует валидный стакан → исполнимый PnL (`executable_net_r`, `executable_net_pnl_usd`) остаётся `NULL`.
63. Отсутствует структурный стоп → `initial_risk_usd` и `result_r` остаются `NULL`.
64. Две траектории с одинаковым `MFE/MAE`, но разной последовательностью касаний дают разный финансовый исход.
65. `Replay` не восстанавливает неоднозначную последовательность событий как точную (`REPLAY_BAR_APPROXIMATION` / `AMBIGUOUS`).
66. При одинаковых `snapshots` `Replay` на 100% повторяет исходные решения `BASELINE`.
67. Удаление одного фильтра в `Leave-One-Out` не изменяет остальные условия эксперимента.
68. `OI` как контекст не учитывается как самостоятельный триггер.
69. Поздний Telegram-контекст (`available_ts_ms > decision_ts_ms`) не изменяет исторический `Score`.
70. Исследовательская выборка (`sample_opportunity`) детерминирована и не зависит от будущего движения цены.
71. Включение одной возможности в 5 профилей не увеличивает число независимых кластеров в `Paired Bootstrap`.
72. Закрытая по `TIMEOUT` позиция `BASELINE` не прекращает сбор альтернативной исследовательской траектории.
73. При пропущенных данных отмечается неполнота траектории (`trajectory_complete = False`, `data_gap_count > 0`).
74. Изменение торговой конфигурации создаёт новый `experiment_id`, не удаляя предыдущий OOS-результат.
75. Флаг `ready_for_live = True` остаётся строго информационным и не открывает путь к отправке реальных ордеров.
