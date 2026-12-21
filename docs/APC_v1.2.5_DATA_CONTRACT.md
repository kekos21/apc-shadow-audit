# APC `v1.2.5` Data Contract & SQLite `v16` Schema

* **Версия схемы:** `SCHEMA_VERSION = 16` (строго аддитивная миграция с `v15`, `RULE 04`)
* **Сохранность истории:** все таблицы `v15` (`apc_market_events`, `apc_candidates`, `apc_evaluations`, `apc_virtual_trades`, `apc_market_snapshots`, `apc_execution_attempts`) **не изменяются и не очищаются**.
* **Область:** `STRICT SHADOW ONLY`, `APC_OPPORTUNITY_TRACKER_ENABLED = False` по умолчанию.

---

## 1. Причинная модель времени (`Causal Market Data Store`)

Каждая запись в `apc_causal_events` имеет:
- `market_ts_ms INTEGER NOT NULL` — время рыночного факта (биржевой timestamp или закрытие свечи);
- `received_ts_ms INTEGER NOT NULL` — локальное время приёма ответа;
- `available_ts_ms INTEGER NOT NULL` — реальный момент публикации данных в память движка (НЕ время поздней батч-записи в SQLite!);
- `sequence_id INTEGER PRIMARY KEY` — **единый монотонный счётчик публикации** для всех рыночных событий и решений в рамках `CausalMarketDataStore` (инициализируется из `COALESCE(MAX(sequence_id), 0)` при старте; не зависит от порядка асинхронного flush в SQLite);
- `run_id TEXT NOT NULL`, `clock_epoch INTEGER NOT NULL DEFAULT 0`, `timestamp_reliability TEXT NOT NULL`.

### Защита от утечки внутри одной миллисекунды
Для любого решения в момент `(decision_ts_ms, decision_sequence_id)` видимы **только** записи, удовлетворяющие:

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
```

### Защита от сдвига часов (`CLOCK_DISCONTINUITY`)
При обнаружении отката системных часов (`delta_ms < -1000` относительно предыдущего `available_ts_ms` в том же `run_id`):
- `clock_epoch` увеличивается на `+1`;
- в `apc_causal_events` пишется маркер `entity_type = 'CLOCK_DISCONTINUITY'`;
- сегменты с разными `clock_epoch` не склеиваются как гарантированно непрерывная хронология.

---

## 2. Иерархия сущностей (`ROOT → IMPULSE_HYPOTHESIS → ENTRY_ANCHOR → TRAJECTORY → OUTCOME`)

```text
ROOT_OPPORTUNITY (root_opportunity_id)
 └── IMPULSE_HYPOTHESIS (impulse_hypothesis_id)
      ├── ENTRY_ANCHOR E0 (anchor_id, закрытие I)
      ├── ENTRY_ANCHOR E1 (anchor_id, первый допустимый P)
      └── ENTRY_ANCHOR E2 (anchor_id, подтверждение C)
           └── TRAJECTORY (REFERENCE / EXECUTABLE / SIMULATED)
                ├── TRAJECTORY_POINTS (хронологические наблюдения)
                ├── TRAJECTORY_CANDLES (закрытые 1m свечи)
                └── BARRIER_TOUCHES (4 семейства метрик × уровни -1R..+5R)
```

Все идентификаторы (`root_opportunity_id`, `impulse_hypothesis_id`, `anchor_id`, `decision_id`, `trajectory_id`) — **детерминированные и идемпотентные** (не перегенерируются случайно при повторе/рестарте).

---

## 3. DDL 8 новых таблиц SQLite `v16`

### 3.1. `apc_causal_events`
```sql
CREATE TABLE IF NOT EXISTS apc_causal_events (
    sequence_id INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    entity_type TEXT NOT NULL,
    symbol TEXT NOT NULL,
    venue TEXT,
    market_ts_ms INTEGER NOT NULL,
    received_ts_ms INTEGER NOT NULL,
    available_ts_ms INTEGER NOT NULL,
    clock_epoch INTEGER NOT NULL DEFAULT 0,
    timestamp_source TEXT NOT NULL DEFAULT 'LOCAL_RECEIVE_TIME',
    timestamp_reliability TEXT NOT NULL DEFAULT 'TIMESTAMP_UNKNOWN',
    run_id TEXT NOT NULL,
    config_hash TEXT,
    build_commit TEXT,
    payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_apc_causal_sym_type_avail
    ON apc_causal_events(symbol, entity_type, available_ts_ms, sequence_id);
CREATE INDEX IF NOT EXISTS idx_apc_causal_avail_seq
    ON apc_causal_events(available_ts_ms, sequence_id);
```

### 3.2. `apc_root_opportunities`
Регистрируется **до** отсева исследуемыми торговыми фильтрами `BASELINE`.
```sql
CREATE TABLE IF NOT EXISTS apc_root_opportunities (
    root_opportunity_id TEXT PRIMARY KEY,
    candidate_id TEXT,
    primary_event_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
    reference_exchange TEXT,
    registered_market_ts_ms INTEGER NOT NULL,
    registered_available_ts_ms INTEGER NOT NULL,
    registered_sequence_id INTEGER NOT NULL,
    primary_trigger_source TEXT NOT NULL,
    all_trigger_sources_json TEXT NOT NULL DEFAULT '[]',
    context_sources_json TEXT NOT NULL DEFAULT '[]',
    baseline_outcome TEXT,
    baseline_reject_reason TEXT,
    baseline_stage_reached TEXT,
    config_hash TEXT NOT NULL,
    build_commit TEXT NOT NULL,
    run_id TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_apc_root_opp_avail
    ON apc_root_opportunities(registered_available_ts_ms DESC);
CREATE INDEX IF NOT EXISTS idx_apc_root_opp_sym_avail
    ON apc_root_opportunities(symbol, registered_available_ts_ms DESC);
```

### 3.3. `apc_opportunity_anchors`
Причинные точки входа (`E0`, `E1`, `E2`, `E3`, `E4`) с жёсткими `CHECK`-инвариантами.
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
    entry_quote_market_ts_ms INTEGER,
    entry_quote_available_ts_ms INTEGER,
    simulated_fill_ts_ms INTEGER,
    reference_exchange TEXT,
    execution_exchange TEXT,
    tick_size TEXT,
    reference_price_ticks INTEGER,
    executable_entry_ticks INTEGER,
    initial_stop_ticks INTEGER,
    initial_risk_ticks INTEGER,
    initial_risk_usd REAL,
    config_hash TEXT NOT NULL,
    entry_model_version TEXT NOT NULL,
    stop_model_version TEXT NOT NULL,
    market_data_version TEXT NOT NULL,
    build_commit TEXT NOT NULL,
    run_id TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    CHECK (available_ts_ms <= decision_ts_ms),
    CHECK (entry_eligible_ts_ms >= decision_ts_ms),
    CHECK (initial_risk_ticks IS NULL OR initial_risk_ticks > 0),
    FOREIGN KEY (root_opportunity_id) REFERENCES apc_root_opportunities(root_opportunity_id)
);
CREATE INDEX IF NOT EXISTS idx_apc_anchors_root_time
    ON apc_opportunity_anchors(root_opportunity_id, decision_ts_ms);
CREATE INDEX IF NOT EXISTS idx_apc_anchors_type_time
    ON apc_opportunity_anchors(anchor_type, decision_ts_ms DESC);
```

### 3.4. `apc_sampling_decisions`
Отдельная фиксация `selected` и `capacity_admitted`; `random_uint64_hex` хранится как 16-символьный `TEXT` во избежание `OverflowError` знакового 64-битного `INTEGER` в SQLite.
```sql
CREATE TABLE IF NOT EXISTS apc_sampling_decisions (
    decision_id TEXT PRIMARY KEY,
    root_opportunity_id TEXT NOT NULL,
    sampling_unit_id TEXT NOT NULL,
    cohort TEXT NOT NULL CHECK (cohort IN ('ROOT_RANDOM', 'E0_IMPULSE', 'E1_PULLBACK', 'E2_STRUCTURAL', 'BASELINE_OPENED')),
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
CREATE INDEX IF NOT EXISTS idx_apc_sampling_cohort_time
    ON apc_sampling_decisions(cohort, decision_ts_ms DESC);
```

### 3.5. `apc_trajectories`
Строгое разделение `REFERENCE_TRAJECTORY`, `EXECUTABLE_TRAJECTORY`, `SIMULATED_TRADE_OUTCOME`.
```sql
CREATE TABLE IF NOT EXISTS apc_trajectories (
    trajectory_id TEXT PRIMARY KEY,
    root_opportunity_id TEXT NOT NULL,
    anchor_id TEXT NOT NULL,
    candidate_id TEXT,
    entry_anchor TEXT NOT NULL CHECK (entry_anchor IN ('E0', 'E1', 'E2', 'E3', 'E4', 'BASELINE')),
    trajectory_kind TEXT NOT NULL CHECK (trajectory_kind IN (
        'REFERENCE_TRAJECTORY',
        'EXECUTABLE_TRAJECTORY',
        'SIMULATED_TRADE_OUTCOME'
    )),
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('LONG', 'SHORT')),
    reference_exchange TEXT,
    execution_venue TEXT,
    stream_key TEXT,
    started_ts_ms INTEGER NOT NULL,
    horizon_end_ts_ms INTEGER NOT NULL,
    completed_ts_ms INTEGER,
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'COMPLETED', 'TRUNCATED')),
    tick_size TEXT,
    reference_entry_price REAL,
    executable_entry_price REAL,
    structural_stop_price REAL,
    stop_model_version TEXT,
    initial_risk_usd REAL,
    fee_bps_roundtrip REAL,
    executable_net_r REAL,
    executable_net_pnl_usd REAL,
    result_r REAL,
    trajectory_complete INTEGER NOT NULL DEFAULT 0 CHECK (trajectory_complete IN (0, 1)),
    trajectory_resolution_ms INTEGER,
    data_gap_count INTEGER NOT NULL DEFAULT 0,
    max_data_gap_ms INTEGER NOT NULL DEFAULT 0,
    timestamp_reliability TEXT NOT NULL DEFAULT 'TIMESTAMP_UNKNOWN',
    replay_quality TEXT NOT NULL DEFAULT 'REPLAY_INSUFFICIENT_DATA',
    baseline_trade_closed_ts_ms INTEGER,
    barriers_json TEXT NOT NULL DEFAULT '{}',
    summary_json TEXT NOT NULL DEFAULT '{}',
    config_hash TEXT NOT NULL,
    build_commit TEXT NOT NULL,
    FOREIGN KEY (root_opportunity_id) REFERENCES apc_root_opportunities(root_opportunity_id),
    FOREIGN KEY (anchor_id) REFERENCES apc_opportunity_anchors(anchor_id)
);
CREATE INDEX IF NOT EXISTS idx_apc_traj_status_end
    ON apc_trajectories(status, horizon_end_ts_ms);
CREATE INDEX IF NOT EXISTS idx_apc_traj_anchor_kind
    ON apc_trajectories(anchor_id, trajectory_kind);
```

### 3.6. `apc_trajectory_points`
```sql
CREATE TABLE IF NOT EXISTS apc_trajectory_points (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    trajectory_id TEXT NOT NULL,
    sequence_number INTEGER NOT NULL,
    exchange_ts_ms INTEGER,
    received_ts_ms INTEGER NOT NULL,
    available_ts_ms INTEGER NOT NULL,
    bid_ticks INTEGER,
    ask_ticks INTEGER,
    reference_mid REAL,
    source TEXT NOT NULL,
    data_quality TEXT NOT NULL,
    UNIQUE (trajectory_id, sequence_number),
    FOREIGN KEY (trajectory_id) REFERENCES apc_trajectories(trajectory_id)
);
```

### 3.7. `apc_trajectory_candles`
```sql
CREATE TABLE IF NOT EXISTS apc_trajectory_candles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    trajectory_id TEXT NOT NULL,
    open_ts INTEGER NOT NULL,
    close_ts INTEGER NOT NULL,
    open_price REAL NOT NULL,
    high_price REAL NOT NULL,
    low_price REAL NOT NULL,
    close_price REAL NOT NULL,
    volume REAL NOT NULL,
    source TEXT NOT NULL,
    available_ts_ms INTEGER NOT NULL,
    UNIQUE (trajectory_id, open_ts),
    FOREIGN KEY (trajectory_id) REFERENCES apc_trajectories(trajectory_id)
);
```

### 3.8. `apc_barrier_touches`
```sql
CREATE TABLE IF NOT EXISTS apc_barrier_touches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    trajectory_id TEXT NOT NULL,
    metric_family TEXT NOT NULL CHECK (metric_family IN (
        'GROSS_PRICE_R',
        'MARKET_EXIT_NET_R',
        'TP_FILL_NET_R',
        'STOP_TRIGGER_DISTANCE_R'
    )),
    barrier_r REAL NOT NULL,
    first_touch_ts_ms INTEGER,
    first_touch_seq INTEGER,
    touch_price REAL,
    elapsed_ms INTEGER,
    evidence TEXT NOT NULL CHECK (evidence IN (
        'OBSERVED_QUOTE',
        'CONFIRMED_TRADE',
        'INFERRED_FROM_OHLC',
        'AMBIGUOUS_ORDER',
        'DATA_GAP',
        'NOT_OBSERVED',
        'CONFIRMED_NOT_HIT'
    )),
    barrier_order TEXT NOT NULL CHECK (barrier_order IN (
        'TARGET_FIRST',
        'STOP_FIRST',
        'BOTH_SAME_OBSERVATION',
        'AMBIGUOUS',
        'NEITHER_OBSERVED',
        'INSUFFICIENT_DATA'
    )),
    data_quality TEXT NOT NULL,
    UNIQUE (trajectory_id, metric_family, barrier_r),
    FOREIGN KEY (trajectory_id) REFERENCES apc_trajectories(trajectory_id)
);
```

---

## 4. Контракты качества и нулевых значений

1. Нет валидного стакана (`bid <= 0` или `ask <= 0` или `ask < bid`) → `executable_entry_price = NULL`, `executable_net_r = NULL`, `executable_net_pnl_usd = NULL` (никогда не подменять `mid`/`close`/`mark`).
2. Нет валидного структурного стопа (`initial_risk_ticks IS NULL`) → `initial_risk_usd = NULL`, `result_r = NULL` (`REFERENCE_TRAJECTORY` в `%` при этом сохраняется).
3. Неизвестная биржевая метка времени котировки (`LOCAL_RECEIVE_TIME` / `TIMESTAMP_UNKNOWN`) → `exchange_quote_age_ms = None`, отдельно хранятся `local_receipt_age_ms` и `network_rtt_ms`.
4. Контракт `LIQUIDITY_REJECTION_AUDIT` разделяет статусы: `LIQUIDITY_BELOW_THRESHOLD`, `LIQUIDITY_DATA_MISSING`, `LIQUIDITY_DATA_STALE`, `LIQUIDITY_UNIT_INVALID`, `LIQUIDITY_MAPPING_UNVERIFIED` (отсутствующий объём никогда не трактуется как `0`).
5. Контракт `contract_spec_json` (неизменяемая спецификация на открытии сделки `contract_multiplier`, `tick_size`, `qty_step`, `qty_unit`, `base_units_per_qty`, `contract_type`, `price_scale`) сохраняется и восстанавливается через рестарт.
