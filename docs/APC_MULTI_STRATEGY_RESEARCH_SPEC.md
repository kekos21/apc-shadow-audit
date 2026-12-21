# APC Multi-Strategy Shadow Research Specification (`APC BASELINE` + `VEB v1.0.0` + `LSR v1.0.0`)

* **Источник:** внешний архитектурный и количественный ревью (`gpt-6.3-astra-medium`, `arena.ai`, `2026-12-21 16:30–16:52 MSK`, 10 скриншотов в нативном разрешении)
* **Статус:** `APPROVED FOR LOCAL DEVELOPMENT ONLY` (после отдельного локального коммита `v1.2.5`, без смешивания в одном коммите; действующий VDS `a66d16c` **не трогать**!)
* **Режим:** `STRICT SHADOW ONLY` (`TRADING_ENABLED = false`, все новые флаги `false` по умолчанию)

---

## 0. Утверждение `v1.2.5` и актуальная последовательность разработки

Внешний аудит одобрил отдельный локальный коммит `v1.2.5` (с подтверждением: `(available_ts_ms, sequence_id)`, capacity rejections в `apc_sampling_decisions`, уникальный `run_id` на каждом запуске, неизменность `17/17` Golden Master, отсутствие секретов/артефактов, покрытие `#101–135`) и утвердил расширение архитектуры без переписывания уже готовой `v1.2.5`:

| Версия | Содержание | Статус |
|---|---|---|
| `v1.2.4` (`a66d16c`) | `APC BASELINE`, Gate 3A/3B | Работает на VDS (не трогать!) |
| `v1.2.5` | Causal Store, Sampling, Opportunity Tracker, Barrier Tracker | Локальный коммит (отдельно) |
| `v1.2.5.1` | `Research Universe` + `Strategy Interface` + общий `Candle Cache` + `Feature Store` | Локальная разработка |
| `v1.2.5.2` | `VEB v1.0.0` + `LSR v1.0.0` + `Structural Signal Observation` + `Economic Feasibility Audit` (`P0-5`) | Локальная разработка |
| `v1.2.5.3` | SQLite `v17` (изолированные таблицы `P0-2`) + `Independent Shadow Books` + `Execution Adapter` + квоты слотов (`P0-1`, `P0-3`) | Локальная разработка |
| `v1.2.5.4` | Telegram (`/apc_strategies`, `/apc_strategy`, `/apc_compare`, `/apc_positions`, `/apc_regimes`, `/apc_missed`) + `Common Benchmark` + `Market Regimes` + стресс-тест 14 позиций (`P0-4`) + тесты `#136–195` | Локальная разработка → **STOP** |
| `v1.2.6` | Deterministic Replay, Ablation, `E0–E4`, сравнение трёх направлений | После сбора данных |
| `v1.3.x` / `v1.4.0` | Исполнение/риск/выходы → Freeze & Forward OOS Validation | Позднее |

---

## 1. Три независимых торговых направления

| № | Стратегия | Название | Рыночная гипотеза |
|---:|---|---|---|
| 1 | `APC` | Anomaly Pullback Continuation | Продолжение сильного импульса после отката и подтверждения (`BASELINE`, **неизменяема**) |
| 2 | `VEB` | Volatility Expansion Breakout (`v1.0.0`) | Начало движения после сжатия волатильности и компактного диапазона |
| 3 | `LSR` | Liquidity Sweep Reversal (`v1.0.0`) | Краткосрочный возврат в диапазон после ложного пробоя экстремума |

Каждая стратегия имеет собственные правила сигналов, виртуальный портфель (`$1000` для `VEB`/`LSR`), лимиты риска, cooldown, статистику, причины отказов, версию модели и независимую историю результатов, но использует **единую проверенную инфраструктуру рыночных данных и исполнения**.

---

## 2. Инженерный регламент Multi-Strategy (`RULE 21–30`)

- **RULE 21 — Strategy Independence:** каждая стратегия сама определяет допустимость, структурные условия, направление, вход, стоп, цели, горизонт, отказы и версию. Запрещено пропускать `VEB` или `LSR` через предварительные фильтры `APC`.
- **RULE 22 — Independent Market Discovery:** независимый `Research Universe` (линейные USDT perp, корректная спецификация, поддерживаемый Reference Venue, суточный оборот Reference `>= $15M` с отдельным реестром исключённых). `VEB` и `LSR` оценивают каждую новую закрытую `1m` свечу независимо от наличия `APC Market Event`.
- **RULE 23 — Shared Market Data:** общий источник данных, `Causal Store`, кэш `100–120` закрытых свечей в памяти и дедупликация запросов (запрещено делать 3 отдельных запроса свечей или сохранять JSON всех 120 свечей в SQLite каждую минуту).
- **RULE 24 — Shadow Portfolio Isolation:** изолированные виртуальные книги (`APC_BASELINE`, `VEB_NATIVE`, `LSR_NATIVE`) со своими `equity`, `realized_pnl`, `unrealized_pnl`, `open_positions`, `risk_reservations`, `available_margin`, `daily_loss`, `cooldowns`, `trade_history`, `drawdown`. `VEB LONG` и `LSR SHORT` на одном символе открываются независимо.
- **RULE 25 — Common Execution Integrity:** единая честная модель котировок, свежести, синхронизации, `spread`, `basis`, комиссий, `slippage`, `contract_multiplier`, `lot_step`, `min_notional`, `funding safety`, `BTC circuit breaker`, мониторинга позиций. Запрещено улучшать исследовательскую стратегию за счёт более оптимистичного исполнения.
- **RULE 26 — Native and Common Benchmarks:** различать `NATIVE_STRATEGY_OUTCOME`, `COMMON_EQUAL_RISK_OUTCOME` (`Risk 0.20%`, `TP +1.00 Net R`, `SL -1.00 Net R`, `Timeout 20m`, `Partial/Runner/BE OFF`), `REFERENCE_DIRECTIONAL_OUTCOME`, `EXECUTABLE_SIMULATED_OUTCOME`.
- **RULE 27 — Market Regime Observability:** сохранять причинно доступные признаки режима (`BTC direction/volatility`, `Symbol volatility`, `Efficiency Ratio` по последним 20 закрытым свечам: `< 0.25 RANGE`, `0.25–0.50 MIXED`, `> 0.50 DIRECTIONAL [TREND_UP/TREND_DOWN]` + `LOW/NORMAL/HIGH_VOLATILITY/SHOCK`, `Liquidity`, `Funding`, `Basis`, `Spread`, `UTC hour`). Только для исследования, без авто-запретов.
- **RULE 28 — Research Statistical Integrity:** все стратегии регистрируются как отдельные эксперименты (`experiment_id`, `strategy_id`, `strategy_version`, `config_hash`, версии политик, `hypothesis`, `primary_metrics`, `start_timestamp`, `sampling_policy`, `decision_rules`). Неудачные результаты не удаляются.
- **RULE 29 — Research Resource Isolation:** строгие приоритеты: (1) защита открытых позиций → (2) целостность БД/учёта → (3) рабочий контур `APC` → (4) сигналы `VEB/LSR` → (5) counterfactual траектории → (6) вторичная аналитика.
- **RULE 30 — No Automatic Strategy Promotion:** запрещено автоматически назначать победителя, заменять `APC`, переключать риск/плечо/лимиты, запускать `LIVE` или подгонять пороги по недавнему PnL.

---

## 3. Пять критичных поправок (`P0-1 .. P0-5`)

1. **`P0-1` Квоты слотов траекторий:** разделить `RESEARCH_MAX_ACTIVE_TRAJECTORIES = 8`, `ACTIVE_STREAMS`, `PENDING_SIGNALS`, `OPEN_POSITIONS`. Гарантированные квоты: `APC: 2`, `VEB: 2`, `LSR: 2`, `общий динамический резерв: 2` (нельзя молча обрывать уже начатые траектории ради освобождения слота; приоритет открытой позиции выше контрфактической траектории).
2. **`P0-2` Изоляция БД (SQLite `v17`, строго аддитивно):** не ломать `apc_virtual_trades` и `APC BASELINE`. Создать 5 изолированных таблиц: `apc_research_books`, `apc_research_positions` (уникальность активной позиции по `(book_id, symbol)`), `apc_research_fills`, `apc_research_signals`, `apc_research_evaluations`.
3. **`P0-3` Сохранять все структурные сигналы даже при отказе открытия:** раздельно фиксировать `STRUCTURAL_SIGNAL`, `EXECUTION_DATA_AVAILABLE`, `EXECUTION_ELIGIBLE`, `ECONOMICALLY_FEASIBLE`, `RISK_ELIGIBLE`, `POSITION_OPENED`, `COUNTERFACTUAL_TRACKED` + точную причину отказа.
4. **`P0-4` Стресс-тест на 14 открытых позиций** (`APC 8 + VEB 3 + LSR 3 = 14`) + `8` траекторий + `80` инструментов `Research Universe` + одновременное закрытие 1m свечей + медленный scanner + отказ 1 Execution Venue + параллельные `/apc_funnel` и `/apc_strategies` + batch writer (`p95 <= 2500ms`, `p99 <= 4000ms`, `gaps > 10s == 0`, `accounting/duplicate/lost == 0`).
5. **`P0-5` Аудит математической достижимости (`Economic Feasibility Audit`) до деплоя:** проверить на исторических/синтетических закрытых свечах совместную достижимость стартовых порогов `VEB` и `LSR` (медианный SL, дистанция целей, доля экономически невозможных комбинаций, частота сигналов) без автоподгонки порогов.

---

## 4. Математическая спецификация `VEB v1.0.0` (Volatility Expansion Breakout)

- **Вход:** только закрытые `1m` свечи (`minimum_length = 80`), `B = candles[-1]`, `H = candles[:-1]`, `R = H[-15:]`. Свеча пробоя `B` НЕ входит в `R`, `ATR_fast`, `ATR_base` и `volume_baseline`.
- **Начальные параметры (frozen dataclass `VEBConfig`):**
  - `range_lookback = 15`, `atr_fast_period = 5`, `atr_base_period = 30`, `volume_lookback = 30`
  - `max_compression_ratio = 0.80` (`ATR_fast = mean(TR[-5:])`, `ATR_base = mean(TR[-35:-5])`, `compression = ATR_fast / ATR_base <= 0.80`)
  - `min_range_width_pct = 0.35%`, `max_range_width_pct = 2.50%`, `max_range_width_atr = 5.0` (`width <= 5.0 * ATR_base`)
  - `min_breakout_rvol = 1.50` (`B.volume / median(H[-30:]) >= 1.50`)
  - `min_breakout_body_ratio = 0.55`, `min_breakout_body_atr = 0.70`, `max_breakout_body_atr = 2.80` (относительно `ATR_fast`)
  - `breakout_buffer_atr = 0.10` (`LONG: B.close >= upper + max(1, ceil(0.10 * ATR_fast))`, `SHORT: B.close <= lower - max(1, ceil(0.10 * ATR_fast))`)
  - `min_breakout_clv = 0.75`, `max_breakout_extension_atr = 0.90` (`extension <= 0.90 * ATR_fast`)
  - `max_entry_deviation_pct = 0.20%`, `entry_ttl_sec = 20`, `max_holding_sec = 1200` (20 мин)
- **Стоп (фиксированный до входа):** `LONG: upper - max(1, ceil(1.25 * ATR_fast))`, `SHORT: lower + max(1, ceil(1.25 * ATR_fast))`. Если стоп не проходит экономику издержек → `VEB_STOP_BELOW_FRICTION` (авторасширение запрещено). Если цена вернулась внутрь диапазона до входа → `BREAKOUT_INVALIDATED_BEFORE_ENTRY`.
- **Выходы и книга `VEB_NATIVE`:** баланс `$1000`, риск `0.20%`, плечо `<= 3x`, `<= 3` позиций, `max_open_risk = 0.60%`, `max_directional_risk = 0.60%`, `daily_loss = 1.50%`, `1` позиция на символ, cooldown `15m`; `TP1 = 0.90 Net R` (`50%` → остаток в `Net BE`), `TP2 = 1.80 Net R` (`50%`), `Runner = Нет`, `Timeout = 20m`.

---

## 5. Математическая спецификация `LSR v1.0.0` (Liquidity Sweep Reversal)

- **Вход:** только закрытые `1m` свечи (`minimum_length = 80`), `S = candles[-1]`, `H = candles[:-1]`, `R = H[-20:]`. Свеча `S` НЕ участвует в `previous_high`/`previous_low`.
- **Начальные параметры (frozen dataclass `LSRConfig`):**
  - `level_lookback = 20`, `atr_period = 14`, `volume_lookback = 30`
  - Двойной вынос (`S.high > previous_high and S.low < previous_low`) → `LSR_DOUBLE_SWEEP_AMBIGUOUS` (позиция не открывается, сохраняется для анализа).
  - `min_sweep_atr = 0.15`, `max_sweep_atr = 1.20`
  - `min_reclaim_atr = 0.10` (`SHORT: previous_high - S.close >= 0.10 * ATR`, `LONG: S.close - previous_low >= 0.10 * ATR`)
  - Направленная свеча (`SHORT: close < open`, `LONG: close > open`), `min_rejection_wick_ratio = 0.40`, `min_reversal_clv = 0.65`
  - `min_rvol = 1.30`, `max_sweep_range_atr = 3.00`, `min_range_position_distance_atr = 0.50` (до `range_mid`)
  - `stop_buffer_atr = 0.20` (`LONG: S.low - max(1, ceil(0.20 * ATR))`, `SHORT: S.high + max(1, ceil(0.20 * ATR))`)
  - `max_entry_deviation_pct = 0.20%`, `entry_ttl_sec = 20`, `max_holding_sec = 900` (15 мин)
- **Достижимость цели:** `available_move_ticks` до `range_mid`: если `< tp1_distance_ticks` → `LSR_INSUFFICIENT_REVERSION_SPACE`; если `< tp2_distance_ticks` → `LSR_TP2_BEYOND_RANGE_MID`.
- **Выходы и книга `LSR_NATIVE`:** баланс `$1000`, риск `0.20%`, плечо `<= 3x`, `<= 3` позиций, `max_open_risk = 0.60%`, `max_directional_risk = 0.60%`, `daily_loss = 1.50%`, `1` позиция на символ, cooldown `15m`; `TP1 = 0.75 Net R` (`60%` → `Net BE`), `TP2 = 1.25 Net R` (`40%`), `Runner = Нет`, `Timeout = 15m`.

---

## 6. Новые Telegram-команды (с безопасным `apc_`-префиксом) и уведомления

- `/apc_strategies [7d|24h|all]` — сводка по 3 направлениям (`APC`, `VEB`, `LSR`, статусы `INSUFFICIENT/PRELIMINARY`, `LIVE: DISABLED`)
- `/apc_strategy <APC|VEB|LSR> [24h|7d]` — воронка и топ отказов конкретной стратегии
- `/apc_compare [7d|24h|all]` — `Equal-Risk Common Benchmark` (`APC` vs `VEB` vs `LSR`)
- `/apc_positions` — открытые виртуальные позиции всех 3 книг (`APC X/8`, `VEB Y/3`, `LSR Z/3`)
- `/apc_regimes [7d|24h|all]` — результаты 3 стратегий по `TREND_UP / TREND_DOWN / RANGE` (с `INSUFFICIENT_DATA` на малых выборках)
- `/apc_missed [24h|7d] [APC|VEB|LSR]` — контрфактическое наблюдение за отклонёнными сигналами (`+0.5R/+1.0R/+1.5R`, `Initial SL first`, `Ambiguous`, `Incomplete`, для безрисковых — `%` движения)
- Визуально раздельные уведомления открытия/закрытия для `VEB` (🟢) и `LSR` (🟠) с пометкой `RESEARCH ONLY` и без фильтрации убыточных сделок.

---

## 7. Флаги конфигурации (все новые `FALSE` по умолчанию)

```text
APC_BASELINE_ENABLED = текущая конфигурация
APC_OPPORTUNITY_TRACKER_ENABLED = false
APC_VEB_ENABLED = false
APC_LSR_ENABLED = false
APC_VEB_SHADOW_TRADING_ENABLED = false
APC_LSR_SHADOW_TRADING_ENABLED = false
TRADING_ENABLED = false
```

---

## 8. Обязательные тесты `№136–195`

- **`#136–141`:** Golden Master APC, независимость VEB/LSR от APC-событий/фильтров, общий снимок рынка.
- **`#142–150`:** математика `VEB` (не включает пробой в диапазон/ATR/объём, LONG/SHORT, отсутствие сжатия, overextended, возврат в диапазон до входа, TTL).
- **`#151–164`:** математика `LSR` (не включает sweep в уровни, LONG/SHORT, отсутствие возврата/тени, двойной вынос, excessive range, reversion space, range_mid, нулевой диапазон без деления на ноль, незакрытая свеча, пропуск минутной свечи, идемпотентность повтора свечи).
- **`#165–176`:** одновременные и противоположные позиции разных стратегий, изоляция балансов/cooldowns/слотов, восстановление всех книг после рестарта, раздельный `contract_multiplier`, одинаковые комиссии, независимость Common Benchmark от Native, изоляция падений обработчиков VEB/LSR, дедупликация запросов свечей.
- **`#177–180`:** нулевая нагрузка при выключенных стратегиях, Telegram-разделение, стресс-тест, отсутствие пути реального ордера.
- **`#181–195`:** справедливые квоты слотов, буфер траекторий не рвёт мониторинг, общий поток не смешивает книги, SQL-изоляция APC/VEB/LSR, `UNIQUE(book_id, symbol)`, рестарт противоположных позиций, сохранение структурных сигналов при заполненных слотах, экономически невозможная сделка без фиктивного executable outcome, воспроизводимые LONG/SHORT VEB и LSR, полные циклы VEB (`TP1→TP2`) и LSR (`SL`), стресс-тест 14 позиций + 8 траекторий + Research Universe, отключение VEB/LSR не меняет APC.
