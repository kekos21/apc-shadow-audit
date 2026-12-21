# APC `v1.2.5` Causal Sampling, Stop Models & Viability Specification

* **Версия политики выборки:** `APC_RESEARCH_SAMPLING_VERSION = "1.0.0"`
* **Принцип:** нулевой look-ahead bias, строгая независимость причинных когорт, честный учёт capacity-потерь и неопределённости 5-секундных барьеров.

---

## 1. Четыре независимые причинные когорты (устранение `P0.1`)

Запрещено использовать будущий факт формирования `P` или `C` для ретроспективного отбора ранних `E0`/`E1`.

| Когорта (`SamplingCohort`) | Момент принятия решения | Единица отбора (`sampling_unit_id`) | Начальная вероятность |
|---|---|---|---:|
| `ROOT_RANDOM` | Регистрация `ROOT_OPPORTUNITY` до торговых фильтров | `root_opportunity_id` | `0.10` |
| `E0_IMPULSE` | Закрытие допустимого импульса `I` (без знания `P`/`C`) | `anchor_id` (`E0`) | `0.50` |
| `E1_PULLBACK` | Закрытие первого допустимого `P` (без знания финальности `P` и `C`) | `anchor_id` (`E1`) | `1.00` |
| `E2_STRUCTURAL` | Закрытие подтверждения `C` | `anchor_id` (`E2`) | `1.00` |
| `BASELINE_OPENED` | Фактическое открытие виртуальной сделки `BASELINE` | `trade_id / anchor_id` | `1.00` (обязательный аудит) |

Правила:
- Если `E0` не выбран, а `E1` выбран — траектория начинается строго с момента `E1` (ретроспективное добавление `E0` в первичную `E0`-статистику запрещено).
- Разные импульсные гипотезы `I_1`, `I_2` одного `root_opportunity_id` имеют разные детерминированные `impulse_hypothesis_id` и `anchor_id`, не смешиваются между собой, но сохраняют общий `root_opportunity_id` для кластерного бутстрапа.

---

## 2. Детерминированный SHA-256 отбор без `float` и `OverflowError`

```text
payload = "".join(f"{len(p)}:{p}" for p in (sampling_version, root_opportunity_id, anchor_id, cohort.value)).encode("utf-8")
random_uint64 = int.from_bytes(sha256(payload).digest()[:8], "big", signed=False)
numerator, denominator = Decimal(probability).as_integer_ratio()
selected = (random_uint64 * denominator) < (numerator * (1 << 64))
random_uint64_hex = f"{random_uint64:016x}"  # хранение в SQLite TEXT
```

Свойства:
- `100%` воспроизводимость между запусками и платформами;
- полная инвариантность к будущим ценам и к порядку потоков;
- `probability` проверяется строго в интервале `(0, 1]`.

---

## 3. Разделение `sampling` и `capacity` (устранение `P0.2`)

Фиксируются раздельно 5 этапов:
`SAMPLING_SELECTED → CAPACITY_ADMITTED → TRACKING_STARTED → TRACKING_COMPLETED → OUTCOME_OBSERVED`.

- При отказе по лимиту `max_active_trajectories = 8`:
  - `selected = 1`, `capacity_admitted = 0`, `capacity_rejection_reason = 'MAX_ACTIVE_TRAJECTORIES_REACHED'`;
  - дешёвая запись `apc_root_opportunities` + `apc_sampling_decisions` сохраняется обязательно;
  - `capacity_loss_pct = 100 * capacity_rejected / selected` считается в разрезах по времени суток, символу, волатильности, направлению, режиму BTC, источнику события и когорте.
- **Пороги контроля качества выборки:**
  - `capacity_loss_pct < 5.0%` → проверить остаточное смещение по режимам;
  - `5.0% <= capacity_loss_pct <= 15.0%` → `SAMPLING_BIAS_WARNING`;
  - `capacity_loss_pct > 15.0%` → `REPRESENTATIVENESS_NOT_ESTABLISHED`.
- **Инвариант IPW (`1 / p_i`):** применяется только к записям с известным `p_i > 0` и `capacity_admitted == 1`; при `capacity_admitted == 0` или высокой потере по capacity IPW **не объявляется** компенсирующим потерянный режим рынка.

---

## 4. Причинная цена входа и заранее определённые стопы `E0`/`E1`/`E2`

Цепочка времени входа:
`anchor_market_ts_ms → anchor_available_ts_ms → decision_ts_ms (decision_sequence_id) → entry_eligible_ts_ms → entry_quote_available_ts_ms → simulated_fill_ts_ms`.

- `E0` **не может** использовать `impulse.close` как цену исполнимого входа (`EXECUTABLE_ENTRY`): используется первая причинно допустимая котировка `Ask`/`Bid` после `entry_eligible_ts_ms` (при её отсутствии `executable_entry_ticks = NULL`).
- Причинные стоп-модели (вычисляются только из данных `<= decision_ts_ms`):
  - `E0_STRUCTURAL_IMPULSE_V1`: `LONG: impulse.low_ticks - buffer_ticks`; `SHORT: impulse.high_ticks + buffer_ticks`.
  - `E0_ATR_075_V1 / E0_ATR_100_V1 / E0_ATR_150_V1`: `LONG: entry_ticks - ceil_ticks(atr_ticks * mult)`; `SHORT: entry_ticks + ceil_ticks(atr_ticks * mult)`.
  - `E1_FIRST_PULLBACK_V1`: `LONG: first_valid_pullback.low_ticks - buffer_ticks`; `SHORT: first_valid_pullback.high_ticks + buffer_ticks`.
  - `E2_BASELINE_STRUCTURAL_V1`: существующая формула `BASELINE`.

---

## 5. Барьеры 5s, `Conditional Continuation`, `Move Retention Ratio` и `Gate 3.5A`

1. **Барьеры (`BarrierEvidence`, `BarrierOrder`, `BarrierProbabilityBounds`):**
   - `NOT_OBSERVED` и `CONFIRMED_NOT_HIT` строго разделены;
   - внутри 5-секундного шага и неоднозначной минутной OHLC порядок касания TP/SL помечается `AMBIGUOUS` / `AMBIGUOUS_ORDER`;
   - диапазон вероятности: `lower = confirmed_target_first / total`, `upper = (confirmed_target_first + ambiguous + insufficient) / total`.
2. **Conditional Continuation Analysis:**
   - **Исследование №1 (`Independent Entry Policies`):** `E0` на всех доступных `E0`, `E1` на всех `E1`, `E2` на всех `E2`.
   - **Исследование №2 (`Matched Entry Delay Cost`):** `E0 vs E1 vs E2` строго внутри одного `(root_opportunity_id, impulse_hypothesis_id)`.
3. **`Move Retention Ratio`:** `Decimal(late_mfe) / Decimal(early_mfe)` (при `early_mfe > 0`, без искусственного кэпа сверху `1`) в паре с `MAE reduction`, `Stop probability reduction`, `Net expectancy difference`, `Entry friction difference`.
4. **Шестиуровневая шкала `Gate 3.5A`:**
   `DIRECTIONAL_CONTINUATION_OBSERVED` → `DIRECTIONAL_EDGE_CANDIDATE` → `THEORETICAL_ECONOMIC_EDGE_CANDIDATE` → `EXECUTABLE_EDGE_CANDIDATE` → `EXECUTABLE_EDGE_VALIDATED` (`v1.3.1+`) → `FORWARD_EDGE_VALIDATED` (`v1.4.0`).
   - Статусы вердикта: `PROMISING`, `INCONCLUSIVE`, `DATA_COLLECTION_INADEQUATE`, `PIVOT_REQUIRED`, `NO_GO`.
   - `NO_GO` запрещён при малом `n_eff`, отсутствии `EXECUTABLE` котировок, высокой доле `ambiguous`/`capacity_loss` или неполном покрытии режимов (обязательно `INCONCLUSIVE` или `DATA_COLLECTION_INADEQUATE`).
