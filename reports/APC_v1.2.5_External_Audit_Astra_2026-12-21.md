# Внешний архитектурный и статистический аудит APC Shadow (`v1.2.4` Gate 3A → `v1.2.5`)

* **Источник:** внешний аудит (`gpt-6.3-astra-medium`, `arena.ai`, `2026-12-21 15:39–15:42 MSK`)
* **Проверенный материал:** сводка `APC_v1.2.4_GATE3A_AND_NEXT_PLAN_2026-12-21.md` и ранее утверждённая архитектура (исходный код и VDS аудитором напрямую не проверялись)
* **Статус:** перенесено дословно с 6 исходных скриншотов в нативном разрешении

---

## Вердикт: разрешаю начинать `v1.2.5` локально, но с обязательными поправками

Я полностью разобрал предоставленную сводку. На сегодняшний день это наиболее содержательный этап модернизации APC: появились не только инженерные предположения, но и первые реальные количественные данные, позволяющие оценивать жизнеспособность торговой гипотезы.

Однако в архитектуре `v1.2.5` я обнаружил несколько потенциально серьёзных методологических ошибок. Если их не исправить сейчас, можно потратить несколько недель на сбор статистики, которая впоследствии окажется непригодной для объективного исследования.

Особенно критичны смещение выборки, причинность ранних входов, ограничение количества траекторий и моделирование барьеров.

Исходный код и VDS я самостоятельно не проверял — выводы основаны на предоставленном отчёте и ранее утверждённой архитектуре.

---

## 1. Решения по открытым вопросам агента

| Вопрос | Моё решение |
|---|---|
| Начинать `v1.2.5` локально? | ✅ Да |
| Дожидаться окончания 24ч перед локальной разработкой? | Нет |
| Деплоить `v1.2.5` сейчас? | ⛔ Нет |
| Продолжать наблюдение за `a66d16c`? | ✅ Обязательно |
| SQLite `v16`, аддитивная миграция | ✅ Утверждаю с поправками |
| 4 изолированных модуля | ✅ Утверждаю |
| Страты `1.00 / 0.50 / 0.10` | ⚠️ Изменить архитектуру выборки |
| `max_active_trajectories = 8` | ⚠️ Оставить как начальный эксплуатационный лимит |
| Шаг 5 секунд | ⚠️ Допустим для предварительного исследования |
| Горизонт 60 минут | ✅ Утверждаю |
| `/apc_barriers` | ✅ Утверждаю |
| Git push `a66d16c` | ✅ Рекомендую после проверки `origin` и CI/CD |
| Исправить ложные зелёные галочки | ✅ Обязательно отдельным коммитом |
| Ослаблять `BASELINE` | ⛔ Нет |
| Включать реальные ордера | ⛔ Нет |

---

## 2. Что впервые показала реальная статистика стратегии

Теперь мы уже можем делать предварительные количественные выводы.

### 2.1. Реальная воронка

По предоставленным данным за 24 часа:

| Стадия | Количество | От всех кандидатов | От предыдущей стадии |
|---|---:|---:|---:|
| Candidates | 577 | 100% | — |
| Breakout | 70 | 12.13% | 12.13% |
| Pullback | 17 | 2.95% | 24.29% |
| Confirmation | 1 | 0.17% | 5.88% |
| Opened positions | 0 | 0% | 0% |

Это ещё смешанное окно разных сборок, а не чистая когорта текущего коммита. Поэтому использовать цифры как окончательные оценки вероятностей нельзя. Но уже можно определить направления исследования.

**Потери между стадиями:**

```text
Candidates → Breakout
Потеряно: 507 из 577
87.87%

Breakout → Pullback
Потеряно: 53 из 70
75.71%

Pullback → Confirmation
Потеряно: 16 из 17
94.12%

Confirmation → Open
Потеряно: 1 из 1
100% (статистически неинформативно)
```

**Главный предварительный вывод:**
На текущей выборке основное сокращение числа потенциальных сделок происходит ещё до исполнения. Поэтому даже полное устранение проблем BingX, Bitunix, WEEX, задержек и DESYNC само по себе не гарантирует приемлемой частоты сделок.

Если текущая частота структурных сигналов сохранится:

| Структурных сигналов в сутки | Доля допущенных к открытию | Ожидаемых сделок за 30 дней |
|---:|---:|---:|
| 1 | 25% | 7.5 |
| 1 | 50% | 15 |
| 1 | 75% | 22.5 |
| 1 | 100% | 30 |
| 3 | 50% | 45 |
| 5 | 50% | 75 |

Это сценарные расчёты, не прогноз. При одном структурном сигнале в сутки и допуске половины сигналов на получение 150 сделок потребуется ориентировочно **300 дней**. Поэтому исследование ранних входов `E0`/`E1` и вклада фильтров становится не дополнительной оптимизацией, а одним из центральных вопросов проекта.

### 2.2. Реальные причины отказов

За окно `67b4a6a` указано 423 оценки.

| Причина | Количество | От 423 оценок |
|---|---:|---:|
| `LOW_RELATIVE_VOLUME` | 153 | 36.17% |
| `LOW_LIQUIDITY_24H` | 132 | 31.21% |
| `ATR_OUT_OF_RANGE` | 62 | 14.66% |
| `WEAK_IMPULSE_BODY` | 24 | 5.67% |
| `PULLBACK_OUT_OF_RANGE` | 11 | 2.60% |
| `EXCESS_PULLBACK_VOLUME` | 11 | 2.60% |
| `IMPULSE_OUT_OF_RANGE` | 9 | 2.13% |
| `INVALID_PULLBACK` | 8 | 1.89% |
| Остальные | 13 | 3.07% |

При условии, что это взаимоисключающие основные причины отказа, первые три составляют:

```text
153 + 132 + 62 = 347
347 / 423 = 82.03%
```

Но здесь видна **ещё одна потенциальная проблема**, которую необходимо расследовать.

**Почему `LOW_LIQUIDITY_24H` встречается 132 раза?**
В исходной документации сканер уже отбирает инструменты с суточным объёмом от \$15 млн. Необходимо выяснить, почему почти треть оценок впоследствии отклоняется по ликвидности.

Возможные причины:
1. Сканер и APC используют разные пороги.
2. Сканер использует Binance, APC — Execution Venue.
3. В одном месте используется `quoteVolume`, в другом базовый `volume`.
4. Не учтён множитель контракта.
5. Разные источники событий обходят первоначальный фильтр.
6. Недоступный объём ошибочно интерпретируется как нулевой.
7. Используются устаревшие данные кэша.
8. Одна неликвидная монета создаёт множество повторных оценок.
9. Различается ликвидность конкретного контракта и агрегированная ликвидность актива.

**Требую добавить расследование `LIQUIDITY_REJECTION_AUDIT` с полями:**

```python
{
    "candidate_id": ...,
    "symbol": ...,
    "trigger_source": ...,

    "scanner_exchange": ...,
    "scanner_volume_24h_usdt": ...,
    "scanner_threshold_usdt": ...,

    "reference_exchange": ...,
    "reference_volume_24h_usdt": ...,

    "execution_exchange": ...,
    "execution_volume_24h_usdt": ...,

    "volume_raw": ...,
    "volume_unit": ...,
    "contract_multiplier": ...,

    "volume_available_ts_ms": ...,
    "volume_age_ms": ...,

    "effective_threshold_usdt": ...,
    "liquidity_status": ...,
}
```

Разделить причины:

```text
LIQUIDITY_BELOW_THRESHOLD
LIQUIDITY_DATA_MISSING
LIQUIDITY_DATA_STALE
LIQUIDITY_UNIT_INVALID
LIQUIDITY_MAPPING_UNVERIFIED
```

Низкая ликвидность и отсутствие информации о ликвидности — принципиально разные состояния. Пока порог не менять.

---

## 3. Что ещё необходимо проверить по Gate 3A

### 3.1. Quote age не обязан совпадать с RTT

В отчёте есть формулировка: *«Quote age p95 exec больше не 0ms, а реальный пост-I/O возраст котировки.»*
Здесь необходимо быть математически точными: `RTT != QUOTE AGE`.

Пример:

```text
Запрос отправлен:     12:00:00.000
Биржа сформировала:   12:00:00.480
Ответ получен:        12:00:00.500
Решение принято:      12:00:00.510
```

Тогда:

```text
RTT = 500 ms
Exchange quote age = 30 ms
Local receipt age = 10 ms
```

Таким образом, `exec age = 0ms` не всегда является математически невозможным значением. Но систематический ноль требует проверки источника временных меток. Необходимо отображать отдельно:

```python
network_rtt_ms = received_ts_ms - request_sent_ts_ms

local_receipt_age_ms = decision_ts_ms - received_ts_ms

exchange_quote_age_ms = (
    decision_ts_ms - corrected_exchange_ts_ms
)
```

При отсутствии надёжной биржевой метки:

```python
exchange_quote_age_ms = None
```

Запрещено подменять неизвестный возраст нулём. Также фиксировать:

```text
exchange_timestamp_coverage_pct
timestamp_reliability
clock_offset_ms
clock_uncertainty_ms
```

Для измерения RTT и внутренних задержек использовать монотонные часы, для привязки к рыночным событиям — корректированное UTC-время.

### 3.2. Независимый поток мониторинга — правильное решение, но есть скрытая опасность

Само существование `apc-position-monitor` не гарантирует независимость сопровождения. Он всё равно может ждать:
- общий `httpx.Client` и свободные соединения;
- SQLite write lock;
- общий Lock движка;
- глобальный лимитер API;
- очередь общей телеметрии;
- загрузку метаданных контракта;
- сеть, занятую исследованиями.

Поэтому необходим стресс-тест:

```text
8 открытых виртуальных позиций
+ 8 активных исследовательских траекторий
+ медленный scanner
+ зависшая биржа на timeout
+ одновременный /apc_funnel
+ SQLite batch writer
```

Проверить:

```text
monitoring p95 <= 2500 ms
monitoring p99 <= 4000 ms
monitoring gaps > 10000 ms == 0
```

Отдельно измерять:

```text
poll_started_interval_ms
successful_quote_interval_ms
position_state_update_interval_ms
```

Потому что мониторинг может запускаться каждые две секунды, но не получать пригодную котировку двадцать секунд. **Регулярный вызов функции ещё не означает регулярную защиту позиции.**

### 3.3. Фандинг нельзя ограничивать фиксированными 8-часовыми окнами

В отчёте реализовано: `00:00 / 08:00 / 16:00 UTC`. Это допустимый предварительный индикатор, но не универсальное расписание. На разных биржах и инструментах могут применяться другие интервалы, включая 1, 2 и 4 часа, а расписание может изменяться.

Поэтому в дальнейшем нужны:

```python
funding_interval_ms
next_funding_ts_ms
funding_rate
funding_rate_available_ts_ms
funding_schedule_source
funding_schedule_reliability
```

И разделение:

```text
FUNDING_BOUNDARY_ESTIMATED
FUNDING_SETTLEMENT_CONFIRMED
FUNDING_COST_KNOWN
FUNDING_COST_UNKNOWN
```

До появления реального расписания конкретной площадки `funding_settlement_crossed` следует трактовать как диагностическую оценку, а не подтверждённое списание.

### 3.4. `contract_multiplier` после рестарта

Агент пишет: *«Сквозной `contract_multiplier` без миграции БД.»*
Здесь обязательна проверка. Если множитель не сохраняется в существующем снимке сделки, после рестарта может произойти неправильное восстановление (`Открытие: contract_multiplier = 1000` → `Рестарт: contract_multiplier = 1`, потенциальная ошибка расчёта PnL и риска в 1000 раз).

Необходимо гарантировать сохранение неизменяемой спецификации контракта на момент открытия:

```python
{
    "contract_multiplier": "1000",
    "tick_size": "0.000001",
    "qty_step": "1",
    "qty_unit": "CONTRACT",
    "base_units_per_qty": "1000",
    "contract_type": "LINEAR_USDT",
    "price_scale": "0.001",
}
```

Допустимо использовать существующее JSON-поле, если оно надёжно сохраняется и восстанавливается.

Обязательные тесты:

```text
OPEN mult=1000
→ TP1
→ RESTART
→ TP2
→ CLOSE
```

и:

```text
OPEN mult=10
→ RESTART
→ STOP LOSS
```

Финансовый результат должен полностью совпадать с вариантом без рестарта.

### 3.5. Проверить 27 попыток исполнения одного структурного сигнала

Из отчёта: `1 structural setup`, `27 execution attempts`, `0 positions`.
Это может быть корректно (`9 моментов повторной проверки × 3 площадки = 27`), но тогда необходимо разделить:

```text
STRUCTURAL_SETUP_COUNT
EXECUTION_RETRY_ROUND_COUNT
VENUE_ATTEMPT_COUNT
UNIQUE_EXECUTION_VENUES
```

И проверить:
- не продлевается ли TTL C;
- нет ли 27 последовательных повторов вместо параллельных оценок;
- не пересоздаётся ли retry budget для каждой биржи;
- не ведёт ли выбор новой биржи к повторному старту TTL;
- не используется ли лучшая котировка задним числом.

Требую получить полную временную последовательность именно этого единственного структурного сигнала. Сейчас это наиболее информативный отдельный кейс для расследования исполнения.

---

## 4. Главная проблема `v1.2.5` — статистическое смещение выборки

### P0.1. Нельзя использовать будущий Structural Signal для отбора ранних `E0`/`E1`

Предложенные страты (`STRUCTURAL_OR_SIGNAL = 1.00`, `POST_BREAKOUT = 0.50`, `PRE_BREAKOUT_IMPULSE = 0.10`) создают **look-ahead bias**:

```text
12:00 — закрытие импульса I
12:01 — сформирован P
12:02 — сформирован C
```

В 12:00 мы ещё не знаем, будет ли структурный сигнал в 12:02. Если в 12:02 система решает сохранить 100% траекторий структурных сигналов, а затем использует их как выборку `E0`, она фактически исследует: *«Что произошло бы, если бы мы вошли после импульса, заранее зная, что позднее появится качественный Pullback и Confirmation?»* Это недоступная реальному трейдеру информация.

**Правильная архитектура — разделить сбор на независимые причинные когорты:**

| Когорта | Момент включения | Вероятность |
|---|---|---:|
| `ROOT_RANDOM` | Первичная регистрация возможности | 0.10 |
| `E0_IMPULSE` | Закрытие допустимого импульса | 0.50 |
| `E1_PULLBACK` | Первый допустимый `P` | 1.00 при возможности |
| `E2_STRUCTURAL` | Подтверждение `C` | 1.00 при возможности |
| `BASELINE_OPENED` | Фактическое открытие | Обязательный аудит |

Конкретные вероятности предварительные и должны проверяться на нагрузке. Новая когорта может начинаться только с фактического момента вступления:
- **Допустимо:** `ROOT_RANDOM` не выбрана, `E0` не выбран, `E1` выбран → траектория начинается с `E1`.
- **Недопустимо:** `E1` выбран → восстановили `E0` из будущих данных → включили в первичную `E0`-статистику.

Если ранее уже существовал полный причинный поток данных, ретроспективная реконструкция допустима только как отдельное исследование с корректным учётом механизма отбора.

### P0.2. `1 / p_i` не исправляет жёсткий лимит восьми траекторий

Это наиболее опасный статистический момент всего плана.
При `max_active_trajectories = 8` и `weight = 1 / sampling_probability`:

```text
Обычный рынок: 2 активные траектории (свободных слотов: 6)
Рыночный памп: 8 активных траекторий (свободных слотов: 0)
```

Именно во время сильного движения рынка новые события перестанут попадать в исследование → систематическое смещение (спокойный рынок представлен хорошо, высоковолатильный хуже). Если при заполненной очереди вероятность включения равна нулю, IPW не может восстановить отсутствующие наблюдения. Флаг `capacity_capped = True` не устраняет смещение — он только позволяет его обнаружить.

**Правильное разделение статусов и полей:**

```text
SAMPLING_SELECTED
CAPACITY_ADMITTED
TRACKING_STARTED
TRACKING_COMPLETED
OUTCOME_OBSERVED
```

Раздельные поля: `sampling_probability`, `sampling_selected`, `capacity_admitted`, `capacity_rejection_reason`, `tracking_start_ts_ms`, `tracking_end_ts_ms`, `outcome_observed`.

Для каждого отказа по capacity сохранять хотя бы дешёвую запись `ROOT_OPPORTUNITY`. Обязательная статистика: `Selected opportunities`, `Admitted`, `Capacity rejected`, `Capacity loss (%)` в разрезах по времени суток, символу, волатильности, направлению, состоянию BTC, источнику события и стадии `E0/E1/E2`.

**Правило принятия решения (эксплуатационные ориентиры контроля качества данных):**
- `Capacity loss < 5%`: исследовать остаточное смещение;
- `Capacity loss 5–15%`: `SAMPLING_BIAS_WARNING`;
- `Capacity loss > 15%`: `REPRESENTATIVENESS_NOT_ESTABLISHED`.

Даже при потере 2% необходимо исследовать, не сосредоточены ли все эти потери в одном критически важном рыночном режиме.

---

## 5. Готовая реализация причинного `sampling` для агента

Рекомендуемая основа `sampling.py`:

```python
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from hashlib import sha256


class SamplingCohort(str, Enum):
    ROOT_RANDOM = "ROOT_RANDOM"
    E0_IMPULSE = "E0_IMPULSE"
    E1_PULLBACK = "E1_PULLBACK"
    E2_STRUCTURAL = "E2_STRUCTURAL"


@dataclass(frozen=True, slots=True)
class SamplingDecision:
    root_opportunity_id: str
    anchor_id: str
    cohort: SamplingCohort
    sampling_version: str
    decision_ts_ms: int
    probability: Decimal
    random_uint64: int
    selected: bool


def make_sampling_decision(
    *,
    root_opportunity_id: str,
    anchor_id: str,
    cohort: SamplingCohort,
    sampling_version: str,
    decision_ts_ms: int,
    probability: Decimal,
) -> SamplingDecision:
    if not root_opportunity_id:
        raise ValueError("Missing root_opportunity_id")
    if not anchor_id:
        raise ValueError("Missing anchor_id")
    if decision_ts_ms <= 0:
        raise ValueError("Invalid decision timestamp")
    if not probability.is_finite():
        raise ValueError("Non-finite probability")
    if not Decimal("0") < probability <= Decimal("1"):
        raise ValueError("Probability must be in (0, 1]")

    parts = (
        sampling_version,
        root_opportunity_id,
        anchor_id,
        cohort.value,
    )
    payload = "".join(f"{len(part)}:{part}" for part in parts).encode("utf-8")
    digest = sha256(payload).digest()
    random_uint64 = int.from_bytes(digest[:8], byteorder="big", signed=False)

    numerator, denominator = probability.as_integer_ratio()
    selected = random_uint64 * denominator < numerator * (1 << 64)

    return SamplingDecision(
        root_opportunity_id=root_opportunity_id,
        anchor_id=anchor_id,
        cohort=cohort,
        sampling_version=sampling_version,
        decision_ts_ms=decision_ts_ms,
        probability=probability,
        random_uint64=random_uint64,
        selected=selected,
    )
```

**Почему здесь появился `anchor_id`:**
Внутри одного рыночного события могут существовать несколько допустимых `I`, несколько предпосылок `E0`, несколько вариантов `P` и `k`. Иерархия:

```text
ROOT_OPPORTUNITY
├── IMPULSE_HYPOTHESIS_1
│   ├── E0
│   ├── E1
│   └── E2
└── IMPULSE_HYPOTHESIS_2
    ├── E0
    ├── E1
    └── E2
```

Для статистических сравнений сохраняется общий `root_opportunity_id`, чтобы учитывать зависимость наблюдений. `anchor_id` должен быть детерминированным и неизменяемым, а не генерироваться заново при повторе или рестарте.

---

## 6. Оценка нагрузки VDS — расчёт агента пока недостаточно обоснован

При `CPU: 3 vCPU`, `RAM available: 2824 MB`, `Disk free: 30 GB` запас по RAM хороший, но есть 4 области риска: API-нагрузка, SQLite write contention, размер сохранённых траекторий, исчерпание ёмкости в периоды всплесков.

### 6.1. Расчёт количества точек
При 8 постоянно активных траекториях (`5s` шаг, `60m` горизонт = `720` точек на траекторию): `8 × 86400 / 5 = 138 240` точек/сутки (`12 441 600` точек за 90 дней):

| Фактический размер точки с индексами | Прирост в сутки | За 90 дней |
|---:|---:|---:|
| 100 байт | 13.82 MB | 1.24 GB |
| 150 байт | 20.74 MB | 1.87 GB |
| 250 байт | 34.56 MB | 3.11 GB |
| 500 байт | 69.12 MB | 6.22 GB |
| 1000 байт | 138.24 MB | 12.44 GB |

С учётом отдельных строк Reference, Execution, дополнительных площадок, causal events, свечей и диагностики реальный размер может быть существенно выше. **Оценку `15–20 MB/сутки` пока считать гипотезой, а не подтверждённым расчётом.**

### 6.2. Расчёт количества API-запросов
- 8 траекторий × 1 запрос / 5s = `1.6 req/s`
- 8 траекторий × (Reference + 1 Execution) / 5s = `3.2 req/s`
- 8 траекторий × (Reference + 3 Execution) / 5s = `6.4 req/s`
- Плюс сканер, кандидаты, контроль открытых позиций, OI, BTC, HTF, funding, метаданные.
Необходимо считать **бюджеты каждой биржи** с учётом веса endpoint и уже имеющейся нагрузки.

### 6.3. Главное архитектурное улучшение: общие потоки котировок

Не организовывать отдельный сетевой запрос для каждой траектории. Вместо этого:

```text
MARKET DATA COLLECTOR
        ↓
UNIQUE INSTRUMENT STREAMS (напр. BTCUSDT @ Binance, BTCUSDT @ BingX)
   ↓    ↓    ↓
   E0   E1   E2
```

Ключ потока:

```python
@dataclass(frozen=True, slots=True)
class MarketStreamKey:
    exchange: str
    symbol: str
    market_type: str
    data_kind: str
    stream_generation: int
```

Это даст меньше API-запросов, меньше дублирования SQLite, одинаковые рыночные данные для `E0/E1/E2`, более честные парные сравнения и меньший риск расхождения траекторий из-за разных моментов опроса. **Собирать один рыночный поток — рассчитывать множество альтернативных сценариев.**

---

## 7. Архитектура SQLite `v16` — изменить структуру до написания миграции

Вместо 6 таблиц рекомендуется **8 логических сущностей** (добавлены `apc_opportunity_anchors` и `apc_sampling_decisions`):
1. `apc_causal_events`
2. `apc_root_opportunities`
3. `apc_opportunity_anchors`
4. `apc_sampling_decisions`
5. `apc_trajectories`
6. `apc_trajectory_points`
7. `apc_trajectory_candles`
8. `apc_barrier_touches`

### 7.1. Таблица исследовательских якорей (`apc_opportunity_anchors`)

```sql
CREATE TABLE IF NOT EXISTS apc_opportunity_anchors (
    anchor_id TEXT PRIMARY KEY,
    root_opportunity_id TEXT NOT NULL,
    impulse_hypothesis_id TEXT NOT NULL,
    anchor_type TEXT NOT NULL CHECK (anchor_type IN ('E0', 'E1', 'E2', 'E3', 'E4')),
    direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
    market_ts_ms INTEGER NOT NULL,
    available_ts_ms INTEGER NOT NULL,
    decision_ts_ms INTEGER NOT NULL,
    decision_sequence_id INTEGER NOT NULL,
    entry_eligible_ts_ms INTEGER NOT NULL,
    reference_exchange TEXT,
    execution_exchange TEXT,
    reference_price_ticks INTEGER,
    executable_entry_ticks INTEGER,
    initial_stop_ticks INTEGER,
    initial_risk_ticks INTEGER,
    config_hash TEXT NOT NULL,
    entry_model_version TEXT NOT NULL,
    stop_model_version TEXT NOT NULL,
    market_data_version TEXT NOT NULL,
    build_commit TEXT NOT NULL,
    run_id TEXT NOT NULL,
    metadata_json TEXT,
    CHECK (available_ts_ms <= decision_ts_ms),
    CHECK (entry_eligible_ts_ms >= decision_ts_ms),
    CHECK (initial_risk_ticks IS NULL OR initial_risk_ticks > 0),
    FOREIGN KEY (root_opportunity_id) REFERENCES apc_root_opportunities(root_opportunity_id)
);

CREATE INDEX IF NOT EXISTS idx_apc_anchors_root_time
ON apc_opportunity_anchors (root_opportunity_id, decision_ts_ms);
```

### 7.2. Таблица sampling (`apc_sampling_decisions`)

```sql
CREATE TABLE IF NOT EXISTS apc_sampling_decisions (
    decision_id TEXT PRIMARY KEY,
    root_opportunity_id TEXT NOT NULL,
    sampling_unit_id TEXT NOT NULL,
    cohort TEXT NOT NULL,
    sampling_version TEXT NOT NULL,
    decision_ts_ms INTEGER NOT NULL,
    probability_decimal TEXT NOT NULL,
    random_uint64_hex TEXT NOT NULL,
    selected INTEGER NOT NULL CHECK (selected IN (0, 1)),
    capacity_admitted INTEGER CHECK (capacity_admitted IS NULL OR capacity_admitted IN (0, 1)),
    capacity_rejection_reason TEXT,
    active_trajectory_count INTEGER,
    active_stream_count INTEGER,
    tracking_started_ts_ms INTEGER,
    tracking_completed_ts_ms INTEGER,
    outcome_observed INTEGER NOT NULL DEFAULT 0 CHECK (outcome_observed IN (0, 1)),
    UNIQUE (sampling_unit_id, cohort, sampling_version),
    FOREIGN KEY (root_opportunity_id) REFERENCES apc_root_opportunities(root_opportunity_id)
);
```

**Критическая деталь:** SQLite `INTEGER` — **знаковое 64-битное число** (максимум `9 223 372 036 854 775 807`). Передача полного `unsigned 64-bit` вызовет `OverflowError`. Хранить как `random_uint64_hex = f"{random_uint64:016x}"` (`TEXT`), читать через `int(random_uint64_hex, 16)`.

---

## 8. Скрытая ошибка причинного хранилища: одинаковые миллисекунды

Условия `available_ts_ms <= decision_ts_ms AND market_ts_ms <= decision_ts_ms` недостаточно для детерминированного replay: если в `12:00:00.100` при `sequence=100` принято решение, а при `sequence=101` получен новый OI, то `<=` допустит утечку будущего.

**Правильное условие:**

```sql
WHERE market_ts_ms <= :decision_ts_ms
AND (
    available_ts_ms < :decision_ts_ms
    OR (
        available_ts_ms = :decision_ts_ms
        AND sequence_id <= :decision_sequence_id
    )
)
ORDER BY market_ts_ms DESC, sequence_id DESC
LIMIT 1
```

При этом `sequence_id` должен обеспечивать **единый порядок публикации данных и решений** в причинное хранилище (не отдельный счётчик каждой биржи и не ID после асинхронной записи в SQLite).

**Дополнительная проблема — сдвиг часов назад (NTP):** сохранять `market_ts_ms`, `received_ts_ms`, `available_ts_ms`, `sequence_id`, `run_id`, `clock_epoch`, `timestamp_reliability`; при значимом скачке часов фиксировать `CLOCK_DISCONTINUITY` и не соединять данные до и после скачка как гарантированно хронологические.

---

## 9. Причинность цены входа `E0`/`E1`

Если импульс закрывается в `12:00:00.000`, свеча доступна в `12:00:00.850`, решение рассчитано в `12:00:00.920` — **нельзя использовать `entry_price = impulse.close` как цену исполнимого входа.**

Правильная последовательность:
`MARKET EVENT → DATA AVAILABLE → DECISION → ENTRY ELIGIBLE → EXECUTION OBSERVATION → SIMULATED FILL`.

Сохранять: `anchor_market_ts_ms`, `anchor_available_ts_ms`, `decision_ts_ms`, `decision_sequence_id`, `entry_eligible_ts_ms`, `entry_quote_market_ts_ms`, `entry_quote_available_ts_ms`, `simulated_fill_ts_ms`.

Для `E0`/`E1`/`E2`: закрытие свечи → доступность свечи → проверка условий → **первая причинно допустимая цена исполнения** (не выбирать лучшую цену из последующих 5 секунд!). Если пригодная котировка отсутствует: `EXECUTABLE_ENTRY = NULL`, а не цена закрытия свечи.

---

## 10. Необходимо заранее определить стопы `E0` и `E1`

Нельзя рассчитывать `E0` после импульса, а затем использовать будущий экстремум Pullback для построения стопа.

**Исследовательские варианты стопов:**
- **`E0 — Structural Impulse Stop`:**
  - `LONG`: `stop_ticks = impulse.low_ticks - buffer_ticks`
  - `SHORT`: `stop_ticks = impulse.high_ticks + buffer_ticks`
- **`E0 — ATR Stop`** (множители `0.75 ATR`, `1.00 ATR`, `1.50 ATR`):
  - `LONG`: `stop_ticks = entry_ticks - ceil_ticks(atr_ticks * atr_multiplier)`
  - `SHORT`: `stop_ticks = entry_ticks + ceil_ticks(atr_ticks * atr_multiplier)`
- **`E1 — First Pullback Stop`:**
  - `LONG`: `stop_ticks = first_valid_pullback.low_ticks - buffer_ticks`
  - `SHORT`: `stop_ticks = first_valid_pullback.high_ticks + buffer_ticks`
- **`E2 — BASELINE Structural Stop`:** оставить существующую формулу.

**Строго разделять результаты:** `DIRECTIONAL E0`, `THEORETICAL E0 + IMPULSE STOP`, `THEORETICAL E0 + ATR STOP`, `EXECUTABLE E0 + IMPULSE STOP`, `EXECUTABLE E0 + ATR STOP`. При сравнении исключительно качества момента входа дополнительно нужен единый нормализованный риск или одинаковый заранее доступный способ расчёта стопа.

---

## 11. `Barrier Tracker` — шаг 5 секунд требует очень осторожной интерпретации

Шаг `5s` приемлем для предварительной оценки движения, MFE/MAE, приблизительного времени до целей, перспективности `E0/E1/E2`, но **недостаточен для доказательства точного исполнения TP/SL** (внутри 5s могут сработать оба барьера: `01s: TP1`, `02s: SL`, а система видит `00s` и `05s`; даже минутная OHLC не раскрывает порядок).

Добавить отдельные статусы достоверности и порядка:

```python
from enum import Enum


class BarrierEvidence(str, Enum):
    OBSERVED_QUOTE = "OBSERVED_QUOTE"
    CONFIRMED_TRADE = "CONFIRMED_TRADE"
    INFERRED_FROM_OHLC = "INFERRED_FROM_OHLC"
    AMBIGUOUS_ORDER = "AMBIGUOUS_ORDER"
    DATA_GAP = "DATA_GAP"
    NOT_OBSERVED = "NOT_OBSERVED"


class BarrierOrder(str, Enum):
    TARGET_FIRST = "TARGET_FIRST"
    STOP_FIRST = "STOP_FIRST"
    BOTH_SAME_OBSERVATION = "BOTH_SAME_OBSERVATION"
    AMBIGUOUS = "AMBIGUOUS"
    NEITHER_OBSERVED = "NEITHER_OBSERVED"
    INSUFFICIENT_DATA = "INSUFFICIENT_DATA"
```

Обязательно разделять `NOT_OBSERVED` и `CONFIRMED_NOT_HIT`.

### 11.1. Диапазон возможной результативности (`BarrierProbabilityBounds`)

Вместо искусственной точности вычислять `[lower, upper]` диапазон неопределённости из-за наблюдаемости исходов (на взаимоисключающих категориях с одинаковым горизонтом):

```python
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class BarrierProbabilityBounds:
    lower: float
    upper: float
    total: int
    ambiguous: int
    insufficient: int


def barrier_probability_bounds(
    *,
    confirmed_target_first: int,
    confirmed_stop_first: int,
    confirmed_no_target: int,
    ambiguous: int,
    insufficient: int,
) -> BarrierProbabilityBounds | None:
    counts = (
        confirmed_target_first,
        confirmed_stop_first,
        confirmed_no_target,
        ambiguous,
        insufficient,
    )
    if any(type(value) is not int or value < 0 for value in counts):
        raise ValueError("Invalid barrier counts")
    total = sum(counts)
    if total == 0:
        return None
    return BarrierProbabilityBounds(
        lower=confirmed_target_first / total,
        upper=(confirmed_target_first + ambiguous + insufficient) / total,
        total=total,
        ambiguous=ambiguous,
        insufficient=insufficient,
    )
```

Если даже оптимистическая граница не даёт экономически достаточной вероятности — сильный аргумент против варианта; если диапазон слишком широкий — улучшать качество данных, а не фильтры.

---

## 12. Самая важная торговая метрика для `v1.2.5`: Conditional Continuation Analysis

Нужно ответить: *«Повышает ли каждый следующий элемент паттерна (`I → P → C`) вероятность и экономическое качество продолжения движения?»*

Группы: `A — Impulse only`, `B — Impulse + valid Pullback`, `C — Impulse + valid Pullback + Confirmation`.
Метрики для `E0`, `E1`, `E2`: `Opportunities`, `Valid entries`, `Median forward return 1m/3m/5m/10m/20m`, `Median MFE`, `Median MAE`, `+0.5R/+1R/+1.5R before SL`, `Median time to +1R`, `Median entry delay`, `Entry price deterioration`.

Два **раздельных** исследования:
1. **Исследование №1 — Independent Entry Policies:** `E0` на всех доступных `E0`, `E1` на всех доступных `E1`, `E2` на всех доступных `E2` (оценка самостоятельных стратегий).
2. **Исследование №2 — Matched Entry Delay Cost:** `E0 vs E1 vs E2` внутри одного `Root` + одного `Impulse` (показывает стоимость ожидания подтверждения *условно* на уже сложившемся паттерне; нельзя выдавать за результативность самостоятельной `E0`-стратегии).

---

## 13. Метрика `Move Retention Ratio` — сколько движения остаётся после подтверждения

На общей временной оси от причинного `E0` до горизонта `H`:

```python
from decimal import Decimal


def calculate_move_retention(
    *,
    direction: str,
    early_entry_ticks: int,
    late_entry_ticks: int,
    early_extreme_ticks: int,
    late_extreme_ticks: int,
) -> Decimal | None:
    values = (
        early_entry_ticks,
        late_entry_ticks,
        early_extreme_ticks,
        late_extreme_ticks,
    )
    if any(type(value) is not int or value <= 0 for value in values):
        raise ValueError("Invalid price ticks")

    if direction == "LONG":
        early_mfe = max(0, early_extreme_ticks - early_entry_ticks)
        late_mfe = max(0, late_extreme_ticks - late_entry_ticks)
    elif direction == "SHORT":
        early_mfe = max(0, early_entry_ticks - early_extreme_ticks)
        late_mfe = max(0, late_entry_ticks - late_extreme_ticks)
    else:
        raise ValueError("Unknown direction")

    if early_mfe == 0:
        return None

    return Decimal(late_mfe) / Decimal(early_mfe)
```

Условия: одинаковая площадка и единицы цены, одинаковый конечный горизонт, `E2` внутри горизонта, одинаковый тип потока, пропуски отдельно, не ограничивать сверху `1` (значение `> 1` возможно, если откат дал лучшую цену входа).
Обязательно измерять рядом: `MAE reduction`, `Stop probability reduction`, `Net expectancy difference`, `Entry friction difference`.

---

## 14. Требования к `/apc_barriers`

Режимы команды:
- `/apc_barriers 24h`
- `/apc_barriers 7d`
- `/apc_barriers 7d E0`
- `/apc_barriers 7d E1`
- `/apc_barriers 7d E2`
- `/apc_barriers 7d quality`

Обязательно выводить:
- `ROOT OPPORTUNITIES`, `Sample selected`, `Capacity admitted`, `Completed`, `Capacity loss %`, `Incomplete %`;
- По якорю: `Anchors`, `Reference valid`, `Executable valid`, `Risk valid`, `Observed before INITIAL SL` (`+0.25R..+2.00R` с явным знаменателем, не просто `%`, а напр. `3 из 5` или `600 из 1000`), `Median MFE/MAE`, `Ambiguous %`, `Max gap`, `Replay quality`;
- Отдельный блок `DATA QUALITY`: `Unique roots/symbols/trading days`, `Reference/Execution coverage`, `Timestamp reliable`, `Capacity rejected`, `Queue dropped`, `Data gaps`, `Sampling/Entry/Stop version`, `Representative: NOT ESTABLISHED / ...`.

---

## 15. Уточнённые критерии `Gate 3.5A`

Разделение уровней доказательности:

| Уровень | Что действительно устанавливаем |
|---|---|
| `DIRECTIONAL_CONTINUATION_OBSERVED` | Цена продолжает движение после события |
| `DIRECTIONAL_EDGE_CANDIDATE` | Продолжение потенциально лучше сопоставимого контроля |
| `THEORETICAL_ECONOMIC_EDGE_CANDIDATE` | Движение потенциально перекрывает моделируемые издержки |
| `EXECUTABLE_EDGE_CANDIDATE` | Доступные котировки предварительно допускают экономический результат |
| `EXECUTABLE_EDGE_VALIDATED` | Только после реалистичного исполнения и отдельной проверки |
| `FORWARD_EDGE_VALIDATED` | Финальная проверка на новых OOS-данных |

- `Gate 3.5A` не принимает решений о `LIVE`; `PROMISING` означает *«есть экономически интересный сигнал для следующего этапа проверки»*, а не *«стратегия прибыльна»*.
- **15.1. Значение `NO_GO`:** запрещено ставить `NO_GO` из-за малого числа сигналов/наблюдений, отсутствия Execution-котировок, высокой доли ambiguous/capacity loss или неполного покрытия рыночных режимов — в этих случаях использовать `INCONCLUSIVE` или `DATA_COLLECTION_INADEQUATE`.

---

## 16. Утверждённые начальные параметры `v1.2.5` (для локальной разработки и нагрузочных тестов)

```python
APC_OPPORTUNITY_TRACKER_ENABLED = False
APC_RESEARCH_HORIZON_SEC = 3600
APC_RESEARCH_SAMPLE_INTERVAL_MS = 5000
APC_RESEARCH_MAX_ACTIVE_TRAJECTORIES = 8
APC_RESEARCH_SAMPLING_VERSION = "1.0.0"
APC_RESEARCH_ROOT_SAMPLE_PROBABILITY = "0.10"
APC_RESEARCH_E0_SAMPLE_PROBABILITY = "0.50"
APC_RESEARCH_E1_SAMPLE_PROBABILITY = "1.00"
APC_RESEARCH_E2_SAMPLE_PROBABILITY = "1.00"
APC_RESEARCH_CAPACITY_WARNING_PCT = "5.0"
APC_RESEARCH_CAPACITY_CRITICAL_PCT = "15.0"
APC_RESEARCH_WRITE_BATCH_SIZE = 100
APC_RESEARCH_WRITE_FLUSH_INTERVAL_MS = 1000
```

При высокой нагрузке сначала оптимизировать: (1) общие рыночные потоки, (2) дедупликацию запросов, (3) повторное использование пригодных наблюдений, (4) разделение API-бюджетов, (5) хранение точек, (6) batch writer, (7) ограниченную очередь — и только затем пересматривать частоту и вероятности sampling. Не менять параметры действующего эксперимента незаметно.

---

## 17. Дополнительные обязательные тесты №101–135

| № | Обязательная проверка |
|---:|---|
| 101 | Timestamp котировки и RTT не подменяют друг друга |
| 102 | Неизвестный exchange quote age сохраняется как `NULL` |
| 103 | Monitoring poll interval отделён от интервала успешных котировок |
| 104 | Медленный scanner не блокирует защиту позиции |
| 105 | Research tracker не блокирует position monitor |
| 106 | Общий HTTP connection pool не вызывает starvation мониторинга |
| 107 | `contract_multiplier = 1000` сохраняется через restart |
| 108 | Контракт с `mult = 10` даёт одинаковый PnL с рестартом и без |
| 109 | Отсутствующий объём не классифицируется как реальная нулевая ликвидность |
| 110 | Funding с интервалом 4 часа не интерпретируется как стандартный 8h |
| 111 | 27 venue attempts не продлевают TTL C |
| 112 | `E0` sampling не использует будущий `P` |
| 113 | `E0` sampling не использует будущий `C` |
| 114 | `E1` sampling не использует будущий `C` |
| 115 | Позднее включение `E2` не изменяет предыдущую выборку `E0` |
| 116 | Capacity rejection сохраняется независимо от sampling rejection |
| 117 | Нулевое capacity admission не компенсируется фиктивным IPW |
| 118 | Повторная регистрация anchor идемпотентна |
| 119 | Разные `I` одного root не смешиваются |
| 120 | Одинаковые timestamps с разными `sequence_id` соблюдают причинность |
| 121 | Событие, поступившее после решения в той же миллисекунде, исключается |
| 122 | Асинхронная запись SQLite не определяет порядок доступности данных |
| 123 | Clock discontinuity явно фиксируется |
| 124 | `E0` не входит по недоступной цене закрытия `I` |
| 125 | `E1` не использует будущий экстремум Pullback |
| 126 | Стоп `E0` не зависит от будущих свечей |
| 127 | Общий рыночный поток используется несколькими anchors без дублирования запроса |
| 128 | Внутри 5s пробела TP и SL не получают вымышленный порядок |
| 129 | OHLC с одновременным касанием TP/SL помечается `AMBIGUOUS` |
| 130 | Неполная траектория не классифицируется как успешная либо убыточная без доказательства |
| 131 | Полный unsigned 64-bit sampling hash безопасно сохраняется в SQLite |
| 132 | Исследовательское закрытие не изменяет позицию `BASELINE` |
| 133 | Отключённый tracker не добавляет сетевых запросов и исследовательских записей |
| 134 | Переполнение research queue не останавливает торговый движок |
| 135 | Golden Master и решения `BASELINE` совпадают при включённом и выключенном tracker на одинаковых входных данных |

---

## 18. Директива агенту-разработчику (`УТВЕРЖДЕНИЕ APC v1.2.5 — LOCAL DEVELOPMENT ONLY`)

База: `tradingai-app`, `feat/apc-tg-shadow`, `a66d16c`, schema `v15`, `STRICT SHADOW ONLY`.

1. **Действующий VDS:** оставить `a66d16c` без изменений (никакого деплоя/рестарта/миграций/правок конфига). Продолжать чистое окно Gate 3A/3B; при отсутствии реальных позиций отдельно выполнить локальный синтетический стресс-тест сопровождения.
2. **Состояние Gate 3:** зафиксировать `GATE_3A_CODE_REMEDIATION: COMPLETED_PER_REPORT`, `GATE_3A_MARKET_VALIDATION: IN_PROGRESS`, `GATE_3B_MARKET_DIAGNOSTICS: IN_PROGRESS`, `EXECUTION_VALIDATION: NOT_OBSERVED`, `TRADING_EDGE: NOT_ESTABLISHED`. Чистую статистику формировать по `build_commit`, `run_id`, `config_hash` и UTC-окну.
3. **Git:** разрешён обычный `git push` `a66d16c` в `origin/feat/apc-tg-shadow` после проверки `origin`, отсутствия секретов/серверных артефактов, отсутствия авто-деплоя при push и без force push.
4. **Исправление Telegram UX:** отдельным локальным микро-коммитом исправить ложные зелёные статусы при `trades == 0` (`NOT_OBSERVED`) и `insufficient_sample` (`INSUFFICIENT_DATA`).
5. **До начала миграции `v16`:** подготовить и сохранить 3 конкретных дизайн-документа:
   - `APC_v1.2.5_DATA_CONTRACT.md`
   - `APC_v1.2.5_SAMPLING_SPEC.md`
   - `APC_v1.2.5_RESOURCE_BUDGET.md`
6. **Утверждённые модули:** `causal_store.py`, `sampling.py`, `barrier_tracker.py`, `opportunity_tracker.py` (+ небольшие вспомогательные модули при необходимости; минимизировать правки `runner.py` и `storage.py`).
7. **20 обязательных архитектурных поправок:**
   1. `ROOT_OPPORTUNITY` регистрировать до исследуемых фильтров `BASELINE`.
   2. Разделить `ROOT`, `IMPULSE_HYPOTHESIS`, `ENTRY_ANCHOR`, `TRAJECTORY` и `SIMULATED_OUTCOME`.
   3. Реализовать отдельную регистрацию `sampling decisions` и `capacity rejections`.
   4. Не использовать будущие `P`/`C` для отбора `E0`.
   5. Не использовать будущую `C` для отбора `E1`.
   6. Не добавлять позднее сформированный `E2` в первичную выборку `E0` задним числом.
   7. Применять IPW только к известным ненулевым вероятностям включения при подходящих статистических предпосылках.
   8. Не считать IPW компенсацией систематической потери данных при исчерпании capacity.
   9. Использовать причинный порядок `(available_ts_ms, sequence_id)` с отдельной проверкой `market_ts_ms`.
   10. Сохранять реальное время доступности данных, а не время поздней записи SQLite.
   11. Не использовать цену закрытия свечи как исполнимый вход, если она не была причинно доступна.
   12. Заранее определить причинные стоп-модели `E0`/`E1`.
   13. Обеспечить разделение `REFERENCE`, `EXECUTABLE` и `SIMULATED` данных.
   14. Общие `market streams` использовать для нескольких исследовательских anchors.
   15. При `5s` sampling не считать исходы TP/SL точно известными внутри ненаблюдаемых интервалов.
   16. Реализовать `AMBIGUOUS_ORDER`, `DATA_GAP`, `NOT_OBSERVED` и аналогичные статусы качества.
   17. Сохранять траектории независимо от решения и закрытия `BASELINE`.
   18. Добавить контроль нагрузки и низкоприоритетную ограниченную очередь без блокировки position monitor.
   19. Не использовать текущую конфигурацию вместо неизвестной исторической.
   20. Не выдавать предварительную экономическую перспективность за доказанное торговое преимущество.
8. **Начальные параметры исследования:** `Tracker enabled by default: FALSE`, `Horizon: 60 minutes`, `Sampling interval: 5 seconds`, `Max active trajectories: 8`, `ROOT_RANDOM: 0.10`, `E0_IMPULSE: 0.50`, `E1_PULLBACK: 1.00`, `E2_STRUCTURAL: 1.00`.
9. **Дополнительные исследования (данные без оптимизации порогов в `v1.2.5`):** `LIQUIDITY_REJECTION_AUDIT`, `CONDITIONAL_CONTINUATION_ANALYSIS`, `ENTRY_DELAY_COST`, `MOVE_RETENTION_RATIO`, `MAE_REDUCTION`, `ECONOMIC_FEASIBILITY`, `BARRIER_UNCERTAINTY_BOUNDS`.
10. **Дополнительные проверки Gate 3 (локально, без деплоя):** `contract_multiplier` при рестарте, разделение `quote age` и `RTT`, интервалы пригодных котировок vs вызовов poll, блокировка общим HTTP pool/SQLite, атрибуция `LOW_LIQUIDITY_24H`, разделение retry rounds и venue attempts, ограничения фиксированного 8h funding schedule.
11. **Тестирование и приёмка:** добавить сценарии №101–135; провести `UNIT`, `BOUNDARY`, `CAUSALITY`, `PREFIX-INVARIANCE FOUNDATION`, `SQLITE MIGRATION`, `SAMPLING REPRODUCIBILITY`, `FAULT INJECTION`, `RESOURCE LOAD`, `GOLDEN MASTER`, `INDEPENDENT DIFF AUDIT`, `FULL PYTEST -W error`, `RULE 20 REPORT`. Не ослаблять существующие тесты, не менять Golden Master без согласования, не выдавать расчётные цифры нагрузки за измеренные.
12. **Обязательный STOP:** по завершении локальной реализации `v1.2.5` предоставить полную спецификацию, схему `v16`, diff, результаты миграционных/нагрузочных/аудит-тестов, реальный прирост SQLite, подтверждение неизменности `BASELINE`, отчёт `RULE 20`, список ограничений и план развёртывания — затем **STOP до отдельного человеческого подтверждения**.

---

## 19. Итоговая оценка проекта на текущем этапе

| Направление | Оценка по предоставленным материалам |
|---|---|
| Инженерная дисциплина | `9.5/10` |
| Архитектура диагностики | `9/10` |
| Работа с регрессиями | `9.5/10` |
| Прозрачность технических отказов | `9/10` |
| Контроль временной причинности | `8/10` |
| Текущая модель исполнения | `6.5/10` |
| Предложенная архитектура `v1.2.5` до поправок | `7.5/10` |
| Архитектура `v1.2.5` с указанными поправками | `9/10` |
| Статистическая доказательность торгового преимущества | Пока отсутствует |
| Готовность к реальной торговле | Нет |

### Что беспокоит аудитора больше всего
Уже не столько техническая реализация бота, сколько экономическая состоятельность самой последовательности:
`Аномалия → Импульс → Откат → Подтверждение → Запоздалый вход`.

Нужно установить, приносит ли дополнительное подтверждение достаточное снижение вероятности убытка, чтобы компенсировать потерю части движения, ухудшение цены входа и уменьшение числа сделок. Все исходы — включая то, что `E1` сильнее `E2`, `Impulse Only` эффективнее сложной конструкции, стратегия работает только в отдельных режимах, издержки съедают edge или положительного ожидания нет вообще — должны считаться допустимыми результатами исследования. Ни одного дня не тратить на подбор порогов до реализации качественного Counterfactual Tracker (`v1.2.5` + `v1.2.6`).
