# APC v1.2.6 overnight historical backtest — VEB/LSR 15m

**Generated (UTC):** 2026-12-21 / session night. **Package:** `v1.2.5.11` / `05a5196` (source files used read-only; no live VDS touched).

## 0. Step 0 — Smoke-check and calibration
- `smoke_check.py`: **PASS** (`SMOKE_CHECK: OK`; Python 3.14.10, standard library only, no missing strategy dependency).
- Calibration structural signals: **7/8** exact match on direction + stop + reference level from real 15m klines. KORUUSDT is TradFi and excluded from the research universe; our replay rejected it as `LSR_SWEEP_DISTANCE` while the recorded signal was structural, due to live-tick/15m-close differences. HYPE/KORU execution rejections (`BTC_CIRCUIT_BREAKER`, `SPREAD_TOO_HIGH`) are not reproducible from OHLC.
- Calibration exit `NEARUSDT` VEB: recorded `TP2` / `1.37364`, simulated `TP2` / `1.37364`; exit-reason match **True**.
- Calibration exit `DOGEUSDT` VEB: recorded `None` / `None`, simulated `None` / `None`; exit-reason match **None**.
- Calibration exit `NEARUSDT` LSR: recorded `STOP_LOSS` / `-0.9712068965517241`, simulated `STOP_LOSS` / `-0.9712068965517241`; exit-reason match **True**.
- Calibration TP1/TP2/BE geometry is explained by live spread 0–1 tick for the selected trades; the backtest itself uses the spec-mandated synthetic full spread 6 bps (`>6` becomes stricter; e.g. DOGE narrow stop would be rejected at synthetic spread). Live stop exits in the calibration replay used 8 bps stop slip, matching the recorded `result_r` exactly for the closed NEAR trades; the full backtest uses the spec's 11 bps stop-exit shift (`half_spread 3 + stop_slip 8`).

## 1. Data Coverage
- Horizon: **123d = 3d warmup + 90d Train + 30d Blind OOS**; data `2026-08-20 00:00:00` → `2026-12-21 00:00:00`; Train `2026-08-23 00:00:00` → `2026-11-21 00:00:00`; OOS `2026-11-21 00:00:00` → `2026-12-21 00:00:00`. Signals after `2026-12-20 18:00:00` are held out only to guarantee a full 6h forward 1m window.
- Universe: **55 symbols** = top-50 by 24h quote volume (≥$15M) + **5** Stable Core-20 extras not in top-50. Stable Core-20 complete: 20/20.
- Universe exclusions (exchangeInfo count basis; filters overlap): quoteVolume 822, status 151, underlyingType 277, quoteAsset 60, tradFi 51, contractType 278, onboardDate 114. Filtered tradFi list had 51 names; onboardDate list had 114 names (including non-crypto/young contracts).
- 15m klines: 55 symbols, expected 11808 bars/symbol, min coverage **100.00%**, all ≥98%: **True**. Download counters: {'requests': 1396, 'ok': 1320, '404': 55, '429': 0, 'other_errors': 21, 'retries': 21}.
- 5m N4 klines: 20 Core-20 symbols, expected 18144 bars/symbol, min coverage **100.00%**. Download counters: {'requests': 460, 'ok': 440, '404': 20, '429': 0, 'other_errors': 0, 'retries': 0}.
- 1m execution: **8827** signal windows, total 52962.0 window-hours, union **44803.2 h** over **5212 symbol-days**; cached **1320/1320** official Binance archive files (0 failed). `429` received: **0**; direct `fapi.binance.com` returned HTTP **451** from this network, so official `data.binance.vision` archives were used for klines and an Apify residential proxy was used only for small metadata/funding REST calls. No API keys, no live VDS access.
- Funding: 55 symbols / 30799 records (REST); H3 OI: 0 symbols / 0 points (not available: openInterestHist without full backward pagination returned only the latest 500 points (5.2 days); the 7-page 30d fetch timed out. Optional H3 not used for selection; a partial 5.2d cache exists but was intentionally not used as a 30d result.).

## 2. Train (90d) — all fixed variants
| Вариант | Trades | Unique Clusters | Trades/day | WR% | Expectancy (R) | Core-20 E(R) | PF | Total R | Avg R/day | Max DD (R) | Max Loss Streak | Net R ex-top-2 | 1H vs 2H Train (знак) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| B1 VEB 15m | 528 | 461 | 5.87 | 37.5 | -0.257 | -0.216 | 0.55 | -135.96 | -1.511 | 139.96 | 12 | -138.75 | - / - |
| B2 LSR 15m | 1268 | 868 | 14.09 | 50.1 | -0.116 | -0.138 | 0.75 | -147.25 | -1.636 | 157.69 | 17 | -149.24 | - / - |
| H2 1.0x VEB | 441 | 437 | 4.90 | 37.4 | -0.261 | -0.224 | 0.55 | -115.29 | -1.281 | 119.30 | 9 | -118.08 | - / - |
| H2 1.5x VEB | 441 | 437 | 4.90 | 37.4 | -0.392 | -0.335 | 0.55 | -172.93 | -1.921 | 178.94 | 9 | -177.11 | - / - |
| H2 1.0x LSR | 731 | 720 | 8.12 | 51.4 | -0.095 | -0.157 | 0.79 | -69.53 | -0.773 | 88.79 | 9 | -71.52 | - / - |
| H2 1.5x LSR | 731 | 720 | 8.12 | 51.4 | -0.143 | -0.236 | 0.79 | -104.30 | -1.159 | 133.18 | 9 | -107.27 | - / - |
| H4 4h VEB | 528 | 461 | 5.87 | 37.5 | -0.261 | -0.215 | 0.55 | -137.58 | -1.529 | 141.72 | 12 | -140.76 | - / - |
| H4 6h VEB | 524 | 457 | 5.82 | 37.6 | -0.272 | -0.251 | 0.54 | -142.35 | -1.582 | 148.92 | 12 | -145.53 | - / - |
| H5 VEB | 529 | 462 | 5.88 | 29.3 | -0.227 | -0.162 | 0.51 | -120.27 | -1.336 | 124.49 | 13 | -123.02 | - / - |
| H5 LSR | 1269 | 868 | 14.10 | 44.3 | -0.103 | -0.125 | 0.74 | -130.95 | -1.455 | 139.15 | 18 | -132.93 | - / - |
| H6A LSR | 1073 | 786 | 11.92 | 49.7 | -0.123 | -0.137 | 0.74 | -131.46 | -1.461 | 135.97 | 17 | -133.44 | - / - |
| S1 2.5 VEB | 1041 | 787 | 11.57 | 37.3 | -0.262 | -0.210 | 0.54 | -272.89 | -3.032 | 280.47 | 23 | -275.76 | - / - |
| S1 3.0 VEB | 874 | 695 | 9.71 | 38.8 | -0.240 | -0.163 | 0.57 | -209.38 | -2.326 | 216.96 | 19 | -212.23 | - / - |
| S1 2.5 LSR | 2123 | 1357 | 23.59 | 47.8 | -0.156 | -0.154 | 0.68 | -330.97 | -3.677 | 336.75 | 21 | -333.03 | - / - |
| S1 3.0 LSR | 1815 | 1187 | 20.17 | 48.5 | -0.145 | -0.139 | 0.70 | -262.92 | -2.921 | 271.15 | 18 | -264.97 | - / - |

**Notes:** H2 uses `|rel_strength_vs_btc| * RVOL`, where `rel_strength_vs_btc` is the signal-bar coin return minus BTC return (percentage points) and RVOL is the structural feature; `H2 1.5x` scales R metrics by 1.5× base 0.2% risk for account comparison and is not counted as an independent top-3 candidate. S1 variants differ only in `min_stop_to_friction_ratio`; 4.0 is B1/B2. H4 trailing uses the last two closed 15m highs/lows and a rolling 5-period ATR of the last closed 15m bars at each update (`0.25 ATR`), monotonic after TP2; H5 is checked at the close of the 2nd 15m bar (30m) only before TP1. `Net R ex-top-2` removes the two largest winning trades. `Core-20 E(R)` uses the 20 fixed stable-core symbols.

**Train finalist selection rule:** No hypothesis passed Train n>=30, clusters>=15, Net R ex-top2>0 (all had ex-top2<=0); top-3 by least-negative Train E(R) among n>=30: H2 1.0x LSR, H5 LSR, H6A LSR. H2 1.5x/1.0x share identical signal selection; 1.5x is a position-size sensitivity only. No cartesian combinations were used (15 fixed variants, no arbitrary parameter search).

## 3. Blind OOS (30d) — B1/B2 + top-3 Train finalists (run once)
| Вариант | Trades | Unique Clusters | Trades/day | WR% | Expectancy (R) | Core-20 E(R) | PF | Total R | Avg R/day | Max DD (R) | Max Loss Streak | Net R ex-top-2 | 1H vs 2H Train (знак) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| B1 VEB 15m | 163 | 134 | 5.43 | 42.9 | -0.237 | -0.150 | 0.56 | -38.57 | -1.286 | 45.79 | 9 | -41.32 | — |
| B2 LSR 15m | 538 | 363 | 17.93 | 48.7 | -0.130 | 0.038 | 0.73 | -69.75 | -2.325 | 95.64 | 17 | -71.72 | — |
| H2 1.0x LSR | 313 | 307 | 10.43 | 44.7 | -0.209 | -0.072 | 0.61 | -65.50 | -2.183 | 69.32 | 8 | -67.48 | — |
| H5 LSR | 539 | 364 | 17.97 | 42.7 | -0.118 | -0.020 | 0.73 | -63.35 | -2.112 | 87.83 | 17 | -65.32 | — |
| H6A LSR | 439 | 320 | 14.63 | 44.6 | -0.214 | -0.197 | 0.60 | -94.05 | -3.135 | 96.04 | 17 | -96.02 | — |

### OOS Core-20 slice (duplicate survivorship check)
| Вариант | Period | Trades | Unique Clusters | WR% | E(R) | PF | Total R | Max DD (R) | Net R ex-top-2 |
|---|---|---|---|---|---|---|---|---|---|
| B1 VEB 15m | OOS 30d | 41 | 32 | 48.8 | -0.150 | 0.70 | -6.16 | 8.65 | -8.91 |
| B2 LSR 15m | OOS 30d | 132 | 62 | 56.8 | 0.038 | 1.09 | 4.95 | 23.02 | 2.99 |
| H2 1.0x LSR | OOS 30d | 35 | 35 | 51.4 | -0.072 | 0.85 | -2.51 | 5.11 | -4.47 |
| H5 LSR | OOS 30d | 132 | 62 | 47.0 | -0.020 | 0.95 | -2.70 | 26.60 | -4.66 |
| H6A LSR | OOS 30d | 96 | 49 | 45.8 | -0.197 | 0.62 | -18.94 | 24.01 | -20.90 |
| B1 VEB 15m | Train 90d | 138 | 129 | 38.4 | -0.216 | 0.61 | -29.78 | 31.63 | -32.53 |
| B2 LSR 15m | Train 90d | 381 | 263 | 48.6 | -0.138 | 0.69 | -52.59 | 63.48 | -54.56 |
| H2 1.0x VEB | Train 90d | 105 | 105 | 38.1 | -0.224 | 0.61 | -23.48 | 26.88 | -26.22 |
| H2 1.5x VEB | Train 90d | 105 | 105 | 38.1 | -0.335 | 0.61 | -35.22 | 40.32 | -39.34 |
| H2 1.0x LSR | Train 90d | 169 | 168 | 48.5 | -0.157 | 0.66 | -26.57 | 29.94 | -28.53 |
| H2 1.5x LSR | Train 90d | 169 | 168 | 48.5 | -0.236 | 0.66 | -39.86 | 44.90 | -42.80 |
| H4 4h VEB | Train 90d | 138 | 129 | 38.4 | -0.215 | 0.62 | -29.65 | 31.58 | -32.71 |
| H4 6h VEB | Train 90d | 136 | 127 | 39.0 | -0.251 | 0.57 | -34.09 | 37.03 | -37.16 |
| H5 VEB | Train 90d | 138 | 129 | 30.4 | -0.162 | 0.62 | -22.39 | 23.78 | -25.13 |
| H5 LSR | Train 90d | 381 | 263 | 42.5 | -0.125 | 0.69 | -47.65 | 59.58 | -49.63 |
| H6A LSR | Train 90d | 300 | 223 | 49.0 | -0.137 | 0.70 | -41.04 | 51.38 | -43.00 |
| S1 2.5 VEB | Train 90d | 352 | 277 | 40.1 | -0.210 | 0.61 | -73.76 | 76.99 | -76.60 |
| S1 3.0 VEB | Train 90d | 269 | 227 | 43.5 | -0.163 | 0.68 | -43.75 | 46.98 | -46.55 |
| S1 2.5 LSR | Train 90d | 692 | 467 | 47.7 | -0.154 | 0.67 | -106.90 | 115.07 | -108.92 |
| S1 3.0 LSR | Train 90d | 574 | 394 | 49.0 | -0.139 | 0.70 | -79.64 | 95.25 | -81.62 |

## 4. Sanity Check — first 3 trades of B1 and B2 (Train)
| symbol | direction | signal_bar_close_ts | entry_bar_open_ts | entry_price | sl_price | tp1_price | be_stop_price | tp2_price | exit_reason | exit_ts | net_R |
|---|---|---|---|---|---|---|---|---|---|---|---|
| TRUMPUSDT | SHORT | 1787452200000 | 1787452200000 | 2.276800 | 2.364800 | 2.191000 | 2.274500 | 2.106900 | STOP_LOSS | 1787462580000 | -0.9949 |
| MMTUSDT | SHORT | 1787461200000 | 1787461200000 | 0.1690000 | 0.1714000 | 0.1661000 | 0.1688000 | 0.1634000 | STOP_LOSS | 1787465820000 | -0.9234 |
| ATOMUSDT | LONG | 1787474700000 | 1787474700000 | 1.558 | 1.542 | 1.578 | 1.560 | 1.596 | TIMEOUT | 1787489100000 | 1.1333 |
| ALGOUSDT | LONG | 1787458500000 | 1787458500000 | 0.090540 | 0.089280 | 0.091730 | 0.090640 | 0.092480 | STOP_LOSS | 1787460540000 | -0.9731 |
| APTUSDT | LONG | 1787458500000 | 1787458500000 | 0.60930 | 0.60050 | 0.61760 | 0.61000 | 0.62270 | STOP_LOSS | 1787460540000 | -0.9810 |
| DOTUSDT | LONG | 1787458500000 | 1787458500000 | 0.892400 | 0.881800 | 0.902800 | 0.893300 | 0.909300 | STOP_LOSS | 1787460420000 | -0.9680 |

All timestamps above are epoch milliseconds UTC; `entry_price` is the adverse-slipped execution price, not the raw 15m open. Prices are quantized in the symbol's real `tickSize`.

## 5. Diagnostics (Train, no parameter fitting)
### N1 — UTC sessions
| Group | Strategy | Trades | WR% | Expectancy (R) | Total R | PF | Max DD (R) | Net R ex-top-2 |
|---|---|---|---|---|---|---|---|---|
| 00-08 Asia | B1 VEB | 194 | 29.4 | -0.423 | -82.12 | 0.35 | 83.66 | -84.87 |
| 00-08 Asia | B2 LSR | 398 | 46.5 | -0.171 | -67.99 | 0.64 | 76.97 | -69.94 |
| 08-14 Europe | B1 VEB | 167 | 44.3 | -0.145 | -24.19 | 0.72 | 32.44 | -26.98 |
| 08-14 Europe | B2 LSR | 292 | 48.6 | -0.144 | -42.04 | 0.71 | 45.92 | -44.01 |
| 14-21 US | B1 VEB | 81 | 39.5 | -0.199 | -16.12 | 0.63 | 18.19 | -18.87 |
| 14-21 US | B2 LSR | 469 | 53.5 | -0.063 | -29.76 | 0.85 | 55.97 | -31.73 |
| 21-00 Dead | B1 VEB | 86 | 40.7 | -0.157 | -13.53 | 0.70 | 13.53 | -16.27 |
| 21-00 Dead | B2 LSR | 109 | 52.3 | -0.069 | -7.47 | 0.84 | 18.45 | -9.41 |

### N2 — ATR% volatility regime
| Group | Strategy | Trades | WR% | Expectancy (R) | Total R | PF | Max DD (R) | Net R ex-top-2 |
|---|---|---|---|---|---|---|---|---|
| 0.5-1.5% | B1 VEB | 493 | 38.1 | -0.238 | -117.18 | 0.58 | 122.82 | -119.97 |
| 0.5-1.5% | B2 LSR | 1003 | 49.7 | -0.121 | -121.08 | 0.74 | 138.63 | -123.07 |
| <0.5% | B1 VEB | 6 | 50.0 | -0.399 | -2.39 | 0.18 | 2.39 | -2.91 |
| >1.5% | B1 VEB | 29 | 24.1 | -0.565 | -16.38 | 0.22 | 16.38 | -18.73 |
| >1.5% | B2 LSR | 265 | 51.7 | -0.099 | -26.17 | 0.78 | 33.17 | -28.11 |

### N3 — extremal funding (|rate| ≥ 0.03%, last fundingTime ≤ signal close)
| Group | Strategy | Trades | WR% | Expectancy (R) | Total R | PF | Max DD (R) | Net R ex-top-2 |
|---|---|---|---|---|---|---|---|---|
| AGAINST_CROWD | B1 VEB | 9 | 33.3 | -0.411 | -3.70 | 0.37 | 4.91 | -5.48 |
| AGAINST_CROWD | B2 LSR | 44 | 54.5 | -0.077 | -3.38 | 0.83 | 9.18 | -5.33 |
| NOT_EXTREME | B1 VEB | 505 | 37.6 | -0.253 | -127.51 | 0.56 | 131.52 | -130.30 |
| NOT_EXTREME | B2 LSR | 1196 | 49.9 | -0.117 | -140.26 | 0.74 | 146.31 | -142.24 |
| WITH_CROWD | B1 VEB | 14 | 35.7 | -0.339 | -4.74 | 0.43 | 6.09 | -7.07 |
| WITH_CROWD | B2 LSR | 28 | 50.0 | -0.129 | -3.61 | 0.72 | 8.78 | -5.54 |

### H6A — VEB split relative to BTC regime
| Group | Strategy | Trades | WR% | Expectancy (R) | Total R | PF | Max DD (R) | Net R ex-top-2 |
|---|---|---|---|---|---|---|---|---|
| WITH_BTC | B1 VEB | 32 | 53.1 | 0.022 | 0.70 | 1.05 | 4.64 | -2.02 |
| AGAINST_BTC | B1 VEB | 7 | 42.9 | -0.115 | -0.80 | 0.80 | 2.16 | -3.52 |
| FLAT_RANGE | B1 VEB | 489 | 36.4 | -0.278 | -135.85 | 0.52 | 139.86 | -138.64 |

### H5 false-killed winners (Train)
| Variant | H5 early exits | False-killed winners (baseline net_R > 0) | Share % | All H5 trades |
|---|---|---|---|---|
| H5 VEB | 215 | 52 | 24.2 | 529 |
| H5 LSR | 294 | 86 | 29.3 | 1269 |

## 6. N4 — 5m mini test on Stable Core-20 (45d Train + 15d OOS)
| Strategy | TF | Variant | Period | Trades | WR% | Expectancy (R) | R/day | Total R | Max DD (R) | PF |
|---|---|---|---|---|---|---|---|---|---|---|
| VEB | 15m | baseline | Train 45d | 68 | 41.2 | -0.194 | -0.293 | -13.19 | 14.82 | 0.64 |
| VEB | 15m | baseline | OOS 15d | 16 | 50.0 | -0.091 | -0.098 | -1.46 | 5.06 | 0.81 |
| LSR | 15m | baseline | Train 45d | 146 | 44.5 | -0.181 | -0.586 | -26.38 | 39.83 | 0.65 |
| LSR | 15m | baseline | OOS 15d | 56 | 62.5 | 0.093 | 0.347 | 5.21 | 12.65 | 1.26 |
| VEB | 15m | B1 VEB 15m +4bps | Train 45d | 47 | 40.4 | -0.276 | -0.288 | -12.97 | 14.17 | 0.49 |
| VEB | 15m | B1 VEB 15m +4bps | OOS 15d | 9 | 33.3 | -0.510 | -0.306 | -4.59 | 5.42 | 0.21 |
| LSR | 15m | B2 LSR 15m +4bps | Train 45d | 105 | 49.5 | -0.102 | -0.239 | -10.74 | 23.88 | 0.79 |
| LSR | 15m | B2 LSR 15m +4bps | OOS 15d | 37 | 70.3 | 0.213 | 0.526 | 7.89 | 5.87 | 1.74 |
| VEB | 5m | B1 VEB 5m | Train 45d | 30 | 46.7 | -0.017 | -0.011 | -0.52 | 5.05 | 0.97 |
| VEB | 5m | B1 VEB 5m | OOS 15d | 2 | 0.0 | -0.976 | -0.130 | -1.95 | 1.95 | 0.00 |
| LSR | 5m | B2 LSR 5m | Train 45d | 90 | 45.6 | -0.116 | -0.232 | -10.45 | 18.55 | 0.75 |
| LSR | 5m | B2 LSR 5m | OOS 15d | 8 | 50.0 | -0.068 | -0.036 | -0.54 | 1.95 | 0.85 |
| VEB | 5m | B1 VEB 5m +4bps | Train 45d | 13 | 30.8 | -0.463 | -0.134 | -6.02 | 6.02 | 0.30 |
| VEB | 5m | B1 VEB 5m +4bps | OOS 15d | 1 | 0.0 | -0.966 | -0.064 | -0.97 | 0.97 | 0.00 |
| LSR | 5m | B2 LSR 5m +4bps | Train 45d | 42 | 40.5 | -0.155 | -0.145 | -6.53 | 9.80 | 0.68 |
| LSR | 5m | B2 LSR 5m +4bps | OOS 15d | 5 | 40.0 | -0.177 | -0.059 | -0.88 | 0.98 | 0.65 |

5m profile: `VEBConfig.for_timeframe("5m")`, `LSRConfig.for_timeframe("5m")`, holding caps scaled from the shadow-book policy (VEB 100m, LSR 75m). `+4bps` sensitivity adds 4 bps full spread (2 bps to each market side, and 4 bps to the synthetic stop-friction spread).

## 7. H3 — OI diagnostic slice (OOS only, never used for finalists)
H3 was not run: not available: openInterestHist without full backward pagination returned only the latest 500 points (5.2 days); the 7-page 30d fetch timed out. Optional H3 not used for selection; a partial 5.2d cache exists but was intentionally not used as a 30d result..

## 8. Disqualification verdict and honest answer
- **B1 VEB 15m**: REJECT — Net R ex-top-2 <= 0
- **B2 LSR 15m**: REJECT — Net R ex-top-2 <= 0
- **H2 1.0x LSR**: REJECT — Net R ex-top-2 <= 0
- **H5 LSR**: REJECT — Net R ex-top-2 <= 0
- **H6A LSR**: REJECT — Net R ex-top-2 <= 0

### Which hypotheses passed OOS improvement checks
- **H2 1.0x LSR** vs B2 LSR 15m: E(R) improved=False, Max DD reduced ≥20%=True, Total R not lower=True, Core-20 Total R not lower=False, OOS verdict passes=False → **REJECT**.
- **H5 LSR** vs B2 LSR 15m: E(R) improved=True, Max DD reduced ≥20%=False, Total R not lower=True, Core-20 Total R not lower=False, OOS verdict passes=False → **REJECT**.
- **H6A LSR** vs B2 LSR 15m: E(R) improved=False, Max DD reduced ≥20%=False, Total R not lower=False, Core-20 Total R not lower=False, OOS verdict passes=False → **REJECT**.

### Rejection status of every hypothesis variant on Train
| Hypothesis | Train Trades | Train E(R) | Train Total R | Train ex-top-2 | Rejection / selection reason |
|---|---|---|---|---|---|
| H2 1.0x VEB | 441 | -0.261 | -115.29 | -118.08 | Train Net R ex-top-2 <= 0 |
| H2 1.0x LSR | 731 | -0.095 | -69.53 | -71.52 | entered OOS; see OOS verdict |
| H4 4h VEB | 528 | -0.261 | -137.58 | -140.76 | Train Net R ex-top-2 <= 0 |
| H4 6h VEB | 524 | -0.272 | -142.35 | -145.53 | Train Net R ex-top-2 <= 0 |
| H5 VEB | 529 | -0.227 | -120.27 | -123.02 | Train Net R ex-top-2 <= 0 |
| H5 LSR | 1269 | -0.103 | -130.95 | -132.93 | entered OOS; see OOS verdict |
| H6A LSR | 1073 | -0.123 | -131.46 | -133.44 | entered OOS; see OOS verdict |
| S1 2.5 VEB | 1041 | -0.262 | -272.89 | -275.76 | Train Net R ex-top-2 <= 0 |
| S1 3.0 VEB | 874 | -0.240 | -209.38 | -212.23 | Train Net R ex-top-2 <= 0 |
| S1 2.5 LSR | 2123 | -0.156 | -330.97 | -333.03 | Train Net R ex-top-2 <= 0 |
| S1 3.0 LSR | 1815 | -0.145 | -262.92 | -264.97 | Train Net R ex-top-2 <= 0 |

### Final honest verdict
- **B1 VEB 15m**: OOS n=163, clusters=134, E(R)=-0.237, Total R=-38.57, Core-20 E(R)=-0.150, status **REJECT**. Статистический edge на слепом OOS не подтверждён.
- **B2 LSR 15m**: OOS n=538, clusters=363, E(R)=-0.130, Total R=-69.75, Core-20 E(R)=0.038, status **REJECT**. Статистический edge на слепом OOS не подтверждён.
- **Accepted hypotheses:** none. No tested hypothesis improved OOS E(R)/DD and preserved Total R on both overall and Core-20 under the hard rules.
- **Rejected finalists:** H2 1.0x LSR, H5 LSR, H6A LSR. Non-finalist hypotheses were rejected on Train ranking or lack of robust Train sample and were not used to peek at OOS.
- **OOS discipline:** only B1, B2 and the three Train-selected finalists were evaluated on OOS. N1/N2/N3/H6A diagnostics are Train-only; H3 is OOS-only and was not used for selection. No live VDS, API keys, or real orders were touched.

## 9. Reproducibility and caveats
- Data and code artifacts: `BACK TEST/artifacts/data/` (15m/5m caches, signals, simulation outcomes, universe), `cache/` (official archive ZIPs, metadata, funding), `reports/` (this report, JSON, calibration, download logs). Original package files were not modified.
- Direct public REST `fapi.binance.com` is geo-blocked here (HTTP 451). Official Binance `data.binance.vision` archives supplied klines; a residential Apify proxy supplied exchangeInfo/ticker24hr/funding only. This is documented as a source fallback, not a change to the strategy math.
- H2 ranking, H4 trailing ATR, H5 MFE construction and the exact definition of rel_strength_vs_btc are the only hypothesis details not fully specified by pseudo-code; their formulas are stated above and were fixed before OOS. No parameter grid search was performed.
- B2 LSR timeout is set to the explicit spec value 4h. The reference `default_lsr_book_policy(15m)` would scale 15 bars to 13500s (3h45m); we did not use that shorter cap. Live portfolio gates (symbol cooldown, max 3 open positions, daily loss, directional risk, BTC circuit breaker, L2 spread/basis) were not applied because the backtest spec defines only per-symbol no-overlap and OHLCV execution. This can only make the backtest trade count larger than live, not hide a signal edge.
