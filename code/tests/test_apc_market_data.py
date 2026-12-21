from __future__ import annotations

from decimal import Decimal

import httpx
import pytest

from backend.apc import APCMarketDataProvider, ContractMeta, MarketDataError, Quote

BASE_OPEN_MS = 1_700_000_000_000
BASE_OPEN_SEC = 1_700_000_000
NOW_SEC = 1_700_000_180


def _weex_kline_rows() -> list[list[object]]:
    b = BASE_OPEN_MS
    return [
        [b + 0 * 60_000, "100.00", "101.00", "99.50", "100.20", "10"],
        [b + 1 * 60_000, "100.00", "101.00", "99.50", "100.20", "10"],
        [b + 1 * 60_000, "100.00", "101.00", "99.50", "100.30", "10"],
        [b + 2 * 60_000, "100.00", "101.00", "99.50", "100.40", "10"],
        [b + 3 * 60_000, "100.00", "101.00", "99.50", "100.50", "10"],
    ]


def _bingx_kline_rows() -> list[list[object]]:
    return _weex_kline_rows()


def _bitunix_kline_rows_seconds() -> list[dict[str, object]]:
    rows = []
    for i, close in ((0, "100.20"), (1, "100.20"), (1, "100.30"), (2, "100.40"), (3, "100.50")):
        rows.append(
            {
                "time": BASE_OPEN_SEC + i * 60,
                "open": "100.00",
                "high": "101.00",
                "low": "99.50",
                "close": close,
                "volume": "10",
            }
        )
    return rows


def _assert_closed_candles(meta: ContractMeta, candles: list, now_sec: int) -> None:
    assert meta.tick_size == Decimal("0.01")
    assert [c.ts for c in candles] == [
        BASE_OPEN_SEC + 60,
        BASE_OPEN_SEC + 120,
        BASE_OPEN_SEC + 180,
    ]
    assert candles[0].open == 10000
    assert candles[0].high == 10100
    assert candles[0].low == 9950
    assert candles[1].close == 10030  # duplicate ts keeps the last row
    assert candles[2].close == 10040
    assert all(c.ts <= now_sec for c in candles)
    assert all(c.volume == 10.0 for c in candles)


@pytest.mark.parametrize(
    "exchange, spec_path, spec_payload, expected_tick, expected_raw, alt_symbol",
    [
        (
            "weex",
            "/capi/v3/market/exchangeInfo",
            {"symbols": [{"symbol": "BTCUSDT", "tickSize": "0.05"}]},
            Decimal("0.05"),
            "BTCUSDT",
            "cmt_btcusdt",
        ),
        (
            "bingx",
            "/openApi/swap/v2/quote/contracts",
            {"code": 0, "data": [{"symbol": "BTC-USDT", "pricePrecision": 2}]},
            Decimal("0.01"),
            "BTC-USDT",
            "BTC/USDT",
        ),
        (
            "bitunix",
            "/api/v1/futures/market/trading_pairs",
            {"code": 0, "data": [{"symbol": "BTCUSDT", "quotePrecision": 2}]},
            Decimal("0.01"),
            "BTCUSDT",
            "btc-usdt",
        ),
    ],
)
def test_contract_meta_tick_size_and_cache(
    exchange,
    spec_path,
    spec_payload,
    expected_tick,
    expected_raw,
    alt_symbol,
):
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if request.url.path == spec_path:
            return httpx.Response(200, json=spec_payload)
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client, spec_ttl_sec=3600)
        first = provider.get_contract_meta(exchange, "BTCUSDT", now_ts=1_000_000)
        again = provider.get_contract_meta(exchange, alt_symbol, now_ts=1_000_000 + 3599)
        assert len(calls) == 1
        assert first == again
        assert first.exchange == exchange
        assert first.symbol == "BTCUSDT"
        assert first.raw_symbol == expected_raw
        assert first.tick_size == expected_tick
        assert first.fetched_ts == 1_000_000

        refreshed = provider.get_contract_meta(exchange, "BTCUSDT", now_ts=1_000_000 + 3600)
        assert len(calls) == 2
        assert refreshed.fetched_ts == 1_000_000 + 3600
        assert refreshed.tick_size == expected_tick


def test_tick_size_extraction_variants():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/capi/v3/market/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {"symbol": "BTCUSDT", "tickSize": "0.01", "pricePrecision": 1},
                        {"symbol": "ETHUSDT", "priceEndStep": "5", "pricePlace": 2},
                    ]
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        btc = provider.get_contract_meta("weex", "BTCUSDT", now_ts=100)
        eth = provider.get_contract_meta("weex", "ETHUSDT", now_ts=100)
    assert btc.tick_size == Decimal("0.01")  # tickSize wins over pricePrecision=1
    assert eth.tick_size == Decimal("0.05")  # 5 * 10^-2


def test_contract_meta_error_codes():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/futures/market/trading_pairs":
            return httpx.Response(
                200, json={"code": 0, "data": [{"symbol": "ETHUSDT", "quotePrecision": 2}]}
            )
        if request.url.path == "/capi/v3/market/exchangeInfo":
            return httpx.Response(
                200, json={"symbols": [{"symbol": "BTCUSDT", "quantityPrecision": 3}]}
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        with pytest.raises(MarketDataError) as exc:
            provider.get_contract_meta("kucoin", "BTCUSDT", now_ts=100)
        assert exc.value.code == "UNSUPPORTED_EXCHANGE"

        with pytest.raises(MarketDataError) as exc:
            provider.get_contract_meta("bitunix", "BTCUSDT", now_ts=100)
        assert exc.value.code == "SYMBOL_NOT_FOUND"

        with pytest.raises(MarketDataError) as exc:
            provider.get_contract_meta("weex", "BTCUSDT", now_ts=100)
        assert exc.value.code == "MISSING_CONTRACT_SPEC"


def test_fetch_closed_1m_candles_weex():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/capi/v3/market/exchangeInfo":
            return httpx.Response(
                200, json={"symbols": [{"symbol": "BTCUSDT", "tickSize": "0.01"}]}
            )
        if request.url.path == "/capi/v3/market/klines":
            return httpx.Response(200, json=_weex_kline_rows())
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        meta, candles = provider.fetch_closed_1m_candles(
            "weex", "BTCUSDT", limit=26, now_ts=NOW_SEC
        )
    _assert_closed_candles(meta, candles, NOW_SEC)
    kline_calls = [c for c in calls if c[0] == "/capi/v3/market/klines"]
    assert len(kline_calls) == 1
    params = kline_calls[0][1]
    assert params["symbol"] == "BTCUSDT"
    assert params["interval"] == "1m"
    assert params["limit"] == "28"  # limit + 2


def test_fetch_closed_1m_candles_bingx():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/openApi/swap/v2/quote/contracts":
            return httpx.Response(
                200, json={"code": 0, "data": [{"symbol": "BTC-USDT", "pricePrecision": 2}]}
            )
        if request.url.path == "/openApi/swap/v2/quote/klines":
            return httpx.Response(200, json={"code": 0, "data": _bingx_kline_rows()})
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        meta, candles = provider.fetch_closed_1m_candles(
            "bingx", "BTCUSDT", limit=26, now_ts=NOW_SEC
        )
    _assert_closed_candles(meta, candles, NOW_SEC)
    kline_calls = [c for c in calls if c[0] == "/openApi/swap/v2/quote/klines"]
    assert len(kline_calls) == 1
    params = kline_calls[0][1]
    assert params["symbol"] == "BTC-USDT"
    assert params["interval"] == "1m"
    assert params["limit"] == "28"


def test_fetch_closed_1m_candles_bitunix_seconds_timestamps():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/api/v1/futures/market/trading_pairs":
            return httpx.Response(
                200, json={"code": 0, "data": [{"symbol": "BTCUSDT", "quotePrecision": 2}]}
            )
        if request.url.path == "/api/v1/futures/market/kline":
            return httpx.Response(
                200, json={"code": 0, "data": _bitunix_kline_rows_seconds()}
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        meta, candles = provider.fetch_closed_1m_candles(
            "bitunix", "BTCUSDT", limit=26, now_ts=NOW_SEC
        )
    _assert_closed_candles(meta, candles, NOW_SEC)
    kline_calls = [c for c in calls if c[0] == "/api/v1/futures/market/kline"]
    assert len(kline_calls) == 1
    params = kline_calls[0][1]
    assert params["symbol"] == "BTCUSDT"
    assert params["interval"] == "1m"
    assert params["limit"] == "28"


def test_fetch_best_quote_weex_with_exchange_timestamp():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/capi/v3/market/exchangeInfo":
            return httpx.Response(
                200, json={"symbols": [{"symbol": "BTCUSDT", "tickSize": "0.01"}]}
            )
        if request.url.path == "/capi/v3/market/ticker/bookTicker":
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "bidPrice": "100.00",
                    "askPrice": "100.02",
                    "time": 1_700_000_170_000,
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(
            http_client=client, clock_ms_fn=lambda: NOW_SEC * 1000
        )
        quote = provider.fetch_best_quote("weex", "BTCUSDT", now_ts=NOW_SEC)
    assert (quote.ts, quote.bid, quote.ask) == (1_700_000_170, 10000, 10002)
    assert quote.exchange_ts_ms == 1_700_000_170_000
    assert quote.timestamp_source == "EXCHANGE_EVENT_TIME"
    assert quote.timestamp_reliability == "TIMESTAMP_RELIABLE"
    assert quote.quote_age_ms == 10_000
    book_calls = [c for c in calls if c[0] == "/capi/v3/market/ticker/bookTicker"]
    assert book_calls[0][1]["symbol"] == "BTCUSDT"


def test_fetch_best_quote_bingx_future_timestamp_rejected_not_faked():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/openApi/swap/v2/quote/contracts":
            return httpx.Response(
                200, json={"code": 0, "data": [{"symbol": "BTC-USDT", "pricePrecision": 2}]}
            )
        if request.url.path == "/openApi/swap/v2/quote/ticker":
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "symbol": "BTC-USDT",
                        "bidPrice": "100.00",
                        "askPrice": "100.02",
                        "timestamp": 1_700_000_999_000,
                    },
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        with pytest.raises(MarketDataError) as exc_info:
            provider.fetch_best_quote("bingx", "BTCUSDT", now_ts=NOW_SEC)
    assert exc_info.value.code == "INVALID_QUOTE_TIMESTAMP"
    ticker_calls = [c for c in calls if c[0] == "/openApi/swap/v2/quote/ticker"]
    assert ticker_calls[0][1]["symbol"] == "BTC-USDT"


def test_fetch_best_quote_bitunix_tickers_with_bid_ask():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/api/v1/futures/market/trading_pairs":
            return httpx.Response(
                200, json={"code": 0, "data": [{"symbol": "BTCUSDT", "quotePrecision": 2}]}
            )
        if request.url.path == "/api/v1/futures/market/tickers":
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": [
                        {
                            "symbol": "BTCUSDT",
                            "bid": "100.00",
                            "ask": "100.02",
                            "lastPrice": "100.01",
                        }
                    ],
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        quote = provider.fetch_best_quote("bitunix", "BTCUSDT", now_ts=NOW_SEC)
    assert (quote.ts, quote.bid, quote.ask) == (NOW_SEC, 10000, 10002)
    assert quote.exchange_ts_ms is None
    assert quote.timestamp_source == "LOCAL_RECEIVE_TIME"
    assert quote.timestamp_reliability == "TIMESTAMP_UNKNOWN"
    assert "/api/v1/futures/market/depth" not in calls


def test_fetch_best_quote_bitunix_depth_fallback():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/api/v1/futures/market/trading_pairs":
            return httpx.Response(
                200, json={"code": 0, "data": [{"symbol": "BTCUSDT", "quotePrecision": 2}]}
            )
        if request.url.path == "/api/v1/futures/market/tickers":
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": [
                        {"symbol": "BTCUSDT", "lastPrice": "100.01", "markPrice": "100.00"}
                    ],
                },
            )
        if request.url.path == "/api/v1/futures/market/depth":
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "bids": [["100.00", "5"], ["99.99", "2"]],
                        "asks": [["100.02", "3"], ["100.03", "1"]],
                    },
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        quote = provider.fetch_best_quote("bitunix", "BTCUSDT", now_ts=NOW_SEC)
    assert (quote.ts, quote.bid, quote.ask) == (NOW_SEC, 10000, 10002)
    assert quote.exchange_ts_ms is None
    assert quote.timestamp_source == "LOCAL_RECEIVE_TIME"
    assert quote.timestamp_reliability == "TIMESTAMP_UNKNOWN"
    assert calls.count("/api/v1/futures/market/depth") == 1


@pytest.mark.parametrize("exchange", ["weex", "bingx", "bitunix"])
def test_fetch_best_quote_missing_bid_ask(exchange):
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if exchange == "weex":
            if path == "/capi/v3/market/exchangeInfo":
                return httpx.Response(
                    200, json={"symbols": [{"symbol": "BTCUSDT", "tickSize": "0.01"}]}
                )
            if path == "/capi/v3/market/ticker/bookTicker":
                return httpx.Response(
                    200,
                    json={
                        "symbol": "BTCUSDT",
                        "lastPrice": "100.00",
                        "markPrice": "100.00",
                    },
                )
        elif exchange == "bingx":
            if path == "/openApi/swap/v2/quote/contracts":
                return httpx.Response(
                    200, json={"code": 0, "data": [{"symbol": "BTC-USDT", "pricePrecision": 2}]}
                )
            if path == "/openApi/swap/v2/quote/ticker":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "symbol": "BTC-USDT",
                            "lastPrice": "100.00",
                            "markPrice": "100.00",
                        },
                    },
                )
        else:
            if path == "/api/v1/futures/market/trading_pairs":
                return httpx.Response(
                    200, json={"code": 0, "data": [{"symbol": "BTCUSDT", "quotePrecision": 2}]}
                )
            if path == "/api/v1/futures/market/tickers":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": [
                            {
                                "symbol": "BTCUSDT",
                                "lastPrice": "100.00",
                                "markPrice": "100.00",
                            }
                        ],
                    },
                )
            if path == "/api/v1/futures/market/depth":
                return httpx.Response(
                    200, json={"code": 0, "data": {"bids": [], "asks": []}}
                )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        with pytest.raises(MarketDataError) as exc:
            provider.fetch_best_quote(exchange, "BTCUSDT", now_ts=NOW_SEC)
    assert exc.value.code == "MISSING_BID_ASK"


def test_http_error_invalid_json_and_timeout_are_wrapped():
    mode = {"value": "500"}

    def handler(request: httpx.Request) -> httpx.Response:
        if mode["value"] == "500":
            return httpx.Response(500, text="server error")
        if mode["value"] == "badjson":
            return httpx.Response(200, content=b"{not valid json")
        raise httpx.ReadTimeout("timeout", request=request)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        with pytest.raises(MarketDataError) as exc:
            provider.get_contract_meta("weex", "BTCUSDT", now_ts=100)
        assert exc.value.code == "EXCHANGE_HTTP_ERROR"

        mode["value"] = "badjson"
        with pytest.raises(MarketDataError) as exc:
            provider.get_contract_meta("weex", "BTCUSDT", now_ts=100)
        assert exc.value.code == "INVALID_EXCHANGE_PAYLOAD"

        mode["value"] = "timeout"
        with pytest.raises(MarketDataError) as exc:
            provider.get_contract_meta("weex", "BTCUSDT", now_ts=100)
        assert exc.value.code == "EXCHANGE_HTTP_ERROR"


def test_kline_and_quote_http_errors_are_wrapped():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/capi/v3/market/exchangeInfo":
            return httpx.Response(
                200, json={"symbols": [{"symbol": "BTCUSDT", "tickSize": "0.01"}]}
            )
        if request.url.path == "/capi/v3/market/klines":
            return httpx.Response(200, content=b"not json")
        if request.url.path == "/capi/v3/market/ticker/bookTicker":
            return httpx.Response(500, text="boom")
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        with pytest.raises(MarketDataError) as exc:
            provider.fetch_closed_1m_candles("weex", "BTCUSDT", now_ts=NOW_SEC)
        assert exc.value.code == "INVALID_EXCHANGE_PAYLOAD"

        with pytest.raises(MarketDataError) as exc:
            provider.fetch_best_quote("weex", "BTCUSDT", now_ts=NOW_SEC)
        assert exc.value.code == "EXCHANGE_HTTP_ERROR"


def test_fetch_closed_1m_candles_sanitizes_open_outside_high_low():
    b = BASE_OPEN_MS
    rows = [
        [b + 0 * 60_000, "101.50", "101.00", "99.50", "100.20", "10"],  # open > high
        [b + 1 * 60_000, "99.00", "101.00", "99.50", "100.20", "10"],   # open < low
        [b + 2 * 60_000, "100.00", "99.00", "100.50", "100.20", "10"],  # high < low, keep invalid
        [b + 3 * 60_000, "-1", "101.00", "99.50", "100.20", "10"],      # raw open <= 0 -> skip
        [b + 4 * 60_000, "100.00", "101.00", "99.50", "100.20", "10"],  # normal
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/capi/v3/market/exchangeInfo":
            return httpx.Response(
                200, json={"symbols": [{"symbol": "BTCUSDT", "tickSize": "0.01"}]}
            )
        if request.url.path == "/capi/v3/market/klines":
            return httpx.Response(200, json=rows)
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        _, candles = provider.fetch_closed_1m_candles(
            "weex", "BTCUSDT", limit=10, now_ts=BASE_OPEN_SEC + 400
        )
    by_ts = {c.ts: c for c in candles}
    assert set(by_ts) == {
        BASE_OPEN_SEC + 60,
        BASE_OPEN_SEC + 120,
        BASE_OPEN_SEC + 180,
        BASE_OPEN_SEC + 300,
    }
    first = by_ts[BASE_OPEN_SEC + 60]
    assert first.open == 10150
    assert first.high == 10150
    assert first.low == 9950
    second = by_ts[BASE_OPEN_SEC + 120]
    assert second.open == 9900
    assert second.high == 10100
    assert second.low == 9900
    inverted = by_ts[BASE_OPEN_SEC + 180]
    assert inverted.high == 9900
    assert inverted.low == 10050
    assert inverted.high < inverted.low  # error is not masked


@pytest.mark.parametrize(
    "exchange, spec_path, spec_payload, expected_step, expected_min, expected_notional, expected_mult",
    [
        (
            "weex",
            "/capi/v3/market/exchangeInfo",
            {
                "symbols": [
                    {
                        "symbol": "BTCUSDT",
                        "tickSize": "0.01",
                        "quantityPrecision": 3,
                        "minOrderSize": "0.001",
                        "minNotional": "5",
                        "sizeMultiplier": "10",
                    }
                ]
            },
            Decimal("0.001"),
            Decimal("0.001"),
            Decimal("5"),
            Decimal("10"),
        ),
        (
            "bingx",
            "/openApi/swap/v2/quote/contracts",
            {
                "code": 0,
                "data": [
                    {
                        "symbol": "BTC-USDT",
                        "pricePrecision": 2,
                        "quantityPrecision": 4,
                        "tradeMinQuantity": "0.0005",
                        "minNotional": "10",
                    }
                ],
            },
            Decimal("0.0001"),
            Decimal("0.0005"),
            Decimal("10"),
            Decimal("1"),
        ),
        (
            "bitunix",
            "/api/v1/futures/market/trading_pairs",
            {
                "code": 0,
                "data": [
                    {
                        "symbol": "BTCUSDT",
                        "quotePrecision": 2,
                        "basePrecision": 2,
                        "minTradeVolume": "0.01",
                        "minNotional": "5",
                        "contractMultiplier": "2",
                    }
                ],
            },
            Decimal("0.01"),
            Decimal("0.01"),
            Decimal("5"),
            Decimal("2"),
        ),
    ],
)
def test_contract_meta_extracts_lot_step_and_min_qty(
    exchange,
    spec_path,
    spec_payload,
    expected_step,
    expected_min,
    expected_notional,
    expected_mult,
):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == spec_path:
            return httpx.Response(200, json=spec_payload)
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        meta = provider.get_contract_meta(exchange, "BTCUSDT", now_ts=100)
    assert meta.qty_step == expected_step
    assert meta.min_qty == expected_min
    assert meta.min_notional == expected_notional
    assert meta.contract_multiplier == expected_mult
    spec = meta.to_lot_spec()
    assert spec.tick_size == pytest.approx(0.01)
    assert spec.qty_step == pytest.approx(float(expected_step))
    assert spec.min_qty == pytest.approx(float(expected_min))
    assert spec.contract_multiplier == pytest.approx(float(expected_mult))


def test_contract_meta_lot_defaults_when_qty_fields_missing():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/capi/v3/market/exchangeInfo":
            return httpx.Response(
                200, json={"symbols": [{"symbol": "BTCUSDT", "tickSize": "0.01"}]}
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        meta = provider.get_contract_meta("weex", "BTCUSDT", now_ts=100)
    assert meta.qty_step == Decimal("0.0001")
    assert meta.min_qty == Decimal("0.0001")
    assert meta.min_notional == Decimal("0")
    assert meta.contract_multiplier == Decimal("1")


def test_fetch_recent_1m_candles_include_open_vs_closed():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/capi/v3/market/exchangeInfo":
            return httpx.Response(
                200, json={"symbols": [{"symbol": "BTCUSDT", "tickSize": "0.01"}]}
            )
        if request.url.path == "/capi/v3/market/klines":
            return httpx.Response(200, json=_weex_kline_rows())
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        _, with_open = provider.fetch_recent_1m_candles(
            "weex", "BTCUSDT", limit=5, include_open=True, now_ts=NOW_SEC
        )
        _, closed_only = provider.fetch_recent_1m_candles(
            "weex", "BTCUSDT", limit=5, include_open=False, now_ts=NOW_SEC
        )
        _, strictly_closed = provider.fetch_closed_1m_candles(
            "weex", "BTCUSDT", limit=5, now_ts=NOW_SEC
        )
    assert [c.ts for c in with_open] == [
        BASE_OPEN_SEC + 60,
        BASE_OPEN_SEC + 120,
        BASE_OPEN_SEC + 180,
        BASE_OPEN_SEC + 240,
    ]
    assert all(c.ts <= NOW_SEC + 60 for c in with_open)
    assert [c.ts for c in closed_only] == [
        BASE_OPEN_SEC + 60,
        BASE_OPEN_SEC + 120,
        BASE_OPEN_SEC + 180,
    ]
    assert [c.ts for c in strictly_closed] == [c.ts for c in closed_only]
    kline_calls = [c for c in calls if c[0] == "/capi/v3/market/klines"]
    assert all(call[1]["limit"] == "7" for call in kline_calls)


def _reference_meta(symbol: str = "BTCUSDT", tick_size: str = "0.01") -> ContractMeta:
    return ContractMeta(
        exchange="bingx",
        symbol=symbol,
        raw_symbol=symbol,
        tick_size=Decimal(tick_size),
        fetched_ts=0,
    )


def test_fetch_reference_1m_candles_binance_closed_and_tick_quantized():
    base_ms = 1_700_000_000_000
    base_sec = base_ms // 1000
    now_sec = base_sec + 120
    rows = [
        [base_ms + 0, "100.00", "101.00", "99.50", "100.20", "10"],
        [base_ms + 60_000, "100.20", "101.20", "99.80", "101.00", "11"],
        [base_ms + 120_000, "101.00", "102.00", "100.50", "101.50", "12"],
    ]
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/fapi/v1/klines":
            return httpx.Response(200, json=rows)
        if request.url.path == "/fapi/v1/ticker/bookTicker":
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "bidPrice": "101.00",
                    "askPrice": "101.02",
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        source, candles, ref_mid = provider.fetch_reference_1m_candles(
            _reference_meta("BTCUSDT", "0.05"), limit=5, now_ts=now_sec
        )
    assert source == "binance"
    assert [c.ts for c in candles] == [base_sec + 60, base_sec + 120]
    assert candles[0].open == 2000  # 100.00 / 0.05
    assert candles[0].high == 2020
    assert candles[0].low == 1990
    assert candles[0].close == 2004  # 100.20 / 0.05 rounds half up
    assert candles[1].close == 2020
    assert ref_mid == Decimal("101.01")
    kline_call = [c for c in calls if c[0] == "/fapi/v1/klines"][0]
    assert kline_call[1]["symbol"] == "BTCUSDT"
    assert kline_call[1]["interval"] == "1m"
    assert kline_call[1]["limit"] == "7"


def test_fetch_reference_1m_candles_bybit_reverses_and_scales_1000_prefix():
    base_ms = 1_700_000_000_000
    base_sec = base_ms // 1000
    now_sec = base_sec + 120
    # Bybit returns newest first and the pair is 1000PEPEUSDT on the reference feed.
    rows_newest_first = [
        [base_ms + 120_000, "1.530", "1.550", "1.520", "1.540", "10"],
        [base_ms + 60_000, "1.510", "1.530", "1.500", "1.520", "11"],
        [base_ms + 0, "1.500", "1.520", "1.490", "1.510", "12"],
    ]
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/v5/market/kline":
            if request.url.params.get("symbol") == "PEPEUSDT":
                return httpx.Response(
                    200,
                    json={"retCode": 10001, "retMsg": "symbol not support"},
                )
            return httpx.Response(
                200,
                json={
                    "retCode": 0,
                    "result": {"list": rows_newest_first},
                },
            )
        if request.url.path == "/v5/market/tickers":
            return httpx.Response(
                200,
                json={
                    "retCode": 0,
                    "result": {
                        "list": [
                            {
                                "symbol": "1000PEPEUSDT",
                                "bid1Price": "1.499",
                                "ask1Price": "1.501",
                            }
                        ]
                    },
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        source, candles, ref_mid = provider.fetch_reference_1m_candles(
            _reference_meta("PEPEUSDT", "0.00001"),
            limit=5,
            now_ts=now_sec,
            reference_exchanges=("bybit",),
        )
    assert source == "bybit"
    assert [c.ts for c in candles] == [base_sec + 60, base_sec + 120]
    # 1.500 * 0.001 = 0.001500 -> 150 ticks of 0.00001.
    assert candles[0].open == 150
    assert candles[0].high == 152
    assert candles[0].low == 149
    assert candles[0].close == 151
    assert candles[1].open == 151
    assert candles[1].close == 152
    assert ref_mid == Decimal("0.0015")
    kline_symbols = [
        c[1]["symbol"] for c in calls if c[0] == "/v5/market/kline"
    ]
    assert kline_symbols[:2] == ["PEPEUSDT", "1000PEPEUSDT"]
    bybit_intervals = [
        c[1]["interval"] for c in calls if c[0] == "/v5/market/kline"
    ]
    assert set(bybit_intervals) == {"1"}


def test_reference_circuit_breaker_451_switches_to_bybit_and_skips_binance():
    base_ms = 1_700_000_000_000
    base_sec = base_ms // 1000
    now_sec = base_sec + 120
    rows = [
        [base_ms + 0, "100.00", "101.00", "99.50", "100.20", "10"],
        [base_ms + 60_000, "100.20", "101.20", "99.80", "101.00", "11"],
    ]
    calls = {"binance": 0, "bybit": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "fapi.binance.com":
            calls["binance"] += 1
            return httpx.Response(451, json={"msg": "restricted"})
        if request.url.host == "api.bybit.com":
            calls["bybit"] += 1
            if request.url.path == "/v5/market/kline":
                return httpx.Response(
                    200,
                    json={"retCode": 0, "result": {"list": list(reversed(rows))}},
                )
            if request.url.path == "/v5/market/tickers":
                return httpx.Response(
                    200,
                    json={
                        "retCode": 0,
                        "result": {
                            "list": [
                                {
                                    "symbol": "BTCUSDT",
                                    "bid1Price": "101.00",
                                    "ask1Price": "101.02",
                                }
                            ]
                        },
                    },
                )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        meta = _reference_meta("BTCUSDT", "0.01")
        first = provider.fetch_reference_1m_candles(
            meta, limit=5, now_ts=now_sec
        )
        second = provider.fetch_reference_1m_candles(
            meta, limit=5, now_ts=now_sec + 10
        )
        # After the 900s breaker window Binance is tried again.
        third = provider.fetch_reference_1m_candles(
            meta, limit=5, now_ts=now_sec + 901
        )
    assert first[0] == "bybit" and second[0] == "bybit" and third[0] == "bybit"
    assert len(first[1]) == 2
    assert calls["binance"] == 2  # one 451 on first call, retried only after 900s
    assert calls["bybit"] >= 2


def test_reference_fallback_to_execution_when_all_references_fail_or_disabled():
    base_ms = 1_700_000_000_000
    base_sec = base_ms // 1000
    now_sec = base_sec + 120
    rows = [
        [base_ms + 0, "100.00", "101.00", "99.50", "100.20", "10"],
        [base_ms + 60_000, "100.20", "101.20", "99.80", "101.00", "11"],
    ]
    calls = {"binance": 0, "bybit": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host in ("fapi.binance.com", "api.bybit.com"):
            calls["binance" if request.url.host == "fapi.binance.com" else "bybit"] += 1
            return httpx.Response(403, json={"msg": "forbidden"})
        if request.url.path == "/openApi/swap/v2/quote/contracts":
            return httpx.Response(
                200,
                json={"code": 0, "data": [{"symbol": "BTC-USDT", "pricePrecision": 2}]},
            )
        if request.url.path == "/openApi/swap/v2/quote/klines":
            return httpx.Response(200, json={"code": 0, "data": rows})
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        meta = _reference_meta("BTCUSDT", "0.01")
        source, candles, ref_mid = provider.fetch_reference_1m_candles(
            meta, limit=5, now_ts=now_sec
        )
        assert source == "bingx"
        assert ref_mid is None
        assert [c.ts for c in candles] == [base_sec + 60, base_sec + 120]
        before = dict(calls)
        source_empty, candles_empty, mid_empty = provider.fetch_reference_1m_candles(
            meta, limit=5, now_ts=now_sec + 1, reference_exchanges=()
        )
        assert source_empty == "bingx"
        assert mid_empty is None
        assert len(candles_empty) == 2
        assert calls == before  # disabled references made no reference HTTP call


@pytest.mark.parametrize(
    "ref, path, payload, expected",
    [
        (
            "binance",
            "/futures/data/openInterestHist",
            [
                {"sumOpenInterest": "100", "timestamp": 1_700_000_000_000},
                {"sumOpenInterest": "110", "timestamp": 1_700_000_300_000},
            ],
            10.0,
        ),
        (
            "bybit",
            "/v5/market/open-interest",
            {
                "retCode": 0,
                "result": {
                    "list": [
                        {"openInterest": "120", "timestamp": "1700000300000"},
                        {"openInterest": "100", "timestamp": "1700000000000"},
                    ]
                },
            },
            20.0,
        ),
    ],
)
def test_fetch_coin_oi_delta_5m_and_cache(ref, path, payload, expected):
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == path:
            calls.append(dict(request.url.params))
            return httpx.Response(200, json=payload)
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        value = provider.fetch_coin_oi_delta_5m(
            "SOLUSDT", reference_exchanges=(ref,), now_ts=NOW_SEC
        )
        again = provider.fetch_coin_oi_delta_5m(
            "SOLUSDT", reference_exchanges=(ref,), now_ts=NOW_SEC + 30
        )
        refreshed = provider.fetch_coin_oi_delta_5m(
            "SOLUSDT", reference_exchanges=(ref,), now_ts=NOW_SEC + 61
        )
    assert value == pytest.approx(expected)
    assert again == pytest.approx(expected)
    assert refreshed == pytest.approx(expected)
    assert len(calls) == 2  # second call inside 60s cache hit
    if ref == "binance":
        assert calls[0]["period"] == "5m"
        assert calls[0]["limit"] == "2"
    else:
        assert calls[0]["intervalTime"] == "5min"
        assert calls[0]["limit"] == "2"


def test_fetch_24h_ticker_stats_reference_feed_and_cache():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/openApi/swap/v2/quote/ticker":
            return httpx.Response(404)
        if request.url.path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json={
                    "symbol": "SOLUSDT",
                    "quoteVolume": "25000000",
                    "highPrice": "110.00",
                    "lowPrice": "90.00",
                    "lastPrice": "100.00",
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        stats = provider.fetch_24h_ticker_stats(
            "bingx", "SOLUSDT", now_ts=NOW_SEC
        )
        again = provider.fetch_24h_ticker_stats(
            "bingx", "SOLUSDT", now_ts=NOW_SEC + 30
        )
    assert stats == {
        "vol_24h_usd": 25_000_000.0,
        "high_24h": Decimal("110.00"),
        "low_24h": Decimal("90.00"),
    }
    assert again == stats
    assert calls.count("/fapi/v1/ticker/24hr") == 1


def test_fetch_closed_1h_candles_uses_1h_interval_and_600s_cache():
    base_ms = 1_700_000_000_000
    base_sec = base_ms // 1000
    hour_ms = 3_600_000
    now_sec = base_sec + 2 * 3600 + 10
    rows = [
        [base_ms + 0, "100.00", "101.00", "99.50", "100.20", "10"],
        [base_ms + hour_ms, "100.20", "103.00", "100.00", "102.00", "11"],
        [base_ms + 2 * hour_ms, "102.00", "104.00", "101.00", "103.00", "12"],
    ]
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/fapi/v1/klines":
            return httpx.Response(200, json=rows)
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        meta = _reference_meta("BTCUSDT", "0.01")
        candles = provider.fetch_closed_1h_candles(
            meta, limit=2, now_ts=now_sec
        )
        again = provider.fetch_closed_1h_candles(
            meta, limit=2, now_ts=now_sec + 599
        )
    # base+2h candle closes at base+3h > now, so only two closed candles remain.
    assert [c.ts for c in candles] == [
        base_sec + 3600,
        base_sec + 7200,
    ]
    assert candles[0].high == 10100
    assert candles[1].high == 10300
    assert candles[1].close == 10200
    assert again == candles
    kline_calls = [c for c in calls if c[0] == "/fapi/v1/klines"]
    assert len(kline_calls) == 1
    assert kline_calls[0][1]["interval"] == "1h"


def test_fetch_batch_market_tickers_single_bybit_request():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/v5/market/tickers":
            return httpx.Response(
                200,
                json={
                    "retCode": 0,
                    "result": {
                        "list": [
                            {
                                "symbol": "SOLUSDT",
                                "lastPrice": "101.25",
                                "turnover24h": "26000000",
                                "highPrice24h": "110.00",
                                "lowPrice24h": "90.00",
                            },
                            {
                                "symbol": "BTCUSDT",
                                "lastPrice": "50000",
                                "turnover24h": "999000000",
                                "highPrice24h": "51000",
                                "lowPrice24h": "49000",
                            },
                            {
                                "symbol": "SOLUSDC",
                                "lastPrice": "100",
                                "turnover24h": "1000000",
                                "highPrice24h": "101",
                                "lowPrice24h": "99",
                            },
                        ]
                    },
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        rows = provider.fetch_batch_market_tickers(("bybit",), now_ts=NOW_SEC)
    assert calls == ["/v5/market/tickers"]
    assert [row["symbol"] for row in rows] == ["SOLUSDT", "BTCUSDT"]
    assert rows[0]["last_price"] == Decimal("101.25")
    assert rows[0]["vol_24h_usd"] == pytest.approx(26_000_000.0)
    assert rows[0]["high_24h"] == Decimal("110.00")
    assert rows[0]["low_24h"] == Decimal("90.00")


# ---------------------------------------------------------------------------
# Step 1.1 (APC v1.2.2-a): synchronized quote contract and scale validation
# ---------------------------------------------------------------------------

import threading

from backend.apc import (
    REJECT_INVALID_EXECUTION_QUOTE,
    REJECT_INVALID_PRICE_SCALE,
    REJECT_INVALID_REFERENCE_QUOTE,
    REJECT_INVALID_SYMBOL_MAPPING,
    REJECT_QUOTE_TIME_SKEW,
    REJECT_STALE_EXECUTION_QUOTE,
    REJECT_STALE_REFERENCE_QUOTE,
    REJECT_VENUE_PRICE_DESYNC,
    SYNC_OK,
    TS_ESTIMATED,
    TS_RELIABLE,
    TS_SOURCE_EXCHANGE_SERVER,
    TS_SOURCE_LOCAL_RECEIVE,
    TS_UNKNOWN,
    SynchronizedQuoteResult,
    VenueQuoteSnapshot,
    classify_scale_and_mapping,
    evaluate_synchronized_quotes,
)
from backend.apc.market_data import (
    _extract_quote_timestamp_meta,
    _reference_variants,
    _timestamp_to_ms,
)


def _qsnap(
    *,
    venue: str = "bingx",
    bid: str = "100.00",
    ask: str = "100.02",
    event_ts_ms: int | None = None,
    sent_ms: int = 0,
    received_ms: int = 0,
    age_ms: int = 0,
    rtt_ms: int = 0,
    ts_source: str = "EXCHANGE_EVENT_TIME",
    ts_reliability: str = TS_RELIABLE,
    symbol: str = "BTCUSDT",
    api_symbol: str = "BTCUSDT",
    bid_ticks: int | None = None,
    ask_ticks: int | None = None,
) -> VenueQuoteSnapshot:
    bid_d = Decimal(bid)
    ask_d = Decimal(ask)
    mid = (bid_d + ask_d) / Decimal("2")
    spread = ((ask_d - bid_d) / mid) * Decimal("100") if mid > 0 else Decimal("0")
    return VenueQuoteSnapshot(
        venue=venue,
        symbol=symbol,
        api_symbol=api_symbol,
        bid_raw=bid_d,
        ask_raw=ask_d,
        mid_raw=mid,
        spread_pct_raw=spread,
        bid_ticks=bid_ticks,
        ask_ticks=ask_ticks,
        spread_ticks=(ask_ticks - bid_ticks) if bid_ticks is not None and ask_ticks is not None else None,
        exchange_event_ts_ms=event_ts_ms,
        request_sent_ts_ms=sent_ms,
        response_received_ts_ms=received_ms,
        network_rtt_ms=rtt_ms,
        quote_age_ms=age_ms,
        clock_offset_ms=(0 if event_ts_ms is not None else None),
        timestamp_source=ts_source,
        timestamp_reliability=ts_reliability,
    )


def _sync_eval(ref: VenueQuoteSnapshot, exec_q: VenueQuoteSnapshot, **kwargs) -> SynchronizedQuoteResult:
    return evaluate_synchronized_quotes(
        ref_quote=ref,
        exec_quote=exec_q,
        reference_exchange=kwargs.pop("reference_exchange", "binance"),
        reference_symbol=kwargs.pop("reference_symbol", "BTCUSDT"),
        execution_exchange="bingx",
        execution_symbol="BTCUSDT",
        **kwargs,
    )


def test_fetch_synchronized_quotes_binance_bingx_concurrent_ok():
    now_ms = 1_700_000_000_000
    barrier = threading.Barrier(2)
    paths: list[str] = []
    lock = threading.Lock()

    def handler(request: httpx.Request) -> httpx.Response:
        with lock:
            paths.append(request.url.path)
        barrier.wait(timeout=3)
        if request.url.path == "/fapi/v1/ticker/bookTicker":
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "bidPrice": "100.00",
                    "askPrice": "100.02",
                    "T": now_ms - 50,
                },
            )
        if request.url.path == "/openApi/swap/v2/quote/ticker":
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "symbol": "BTC-USDT",
                        "bidPrice": "100.02",
                        "askPrice": "100.04",
                        "time": now_ms - 10,
                    },
                },
            )
        return httpx.Response(404)

    meta = ContractMeta(
        exchange="bingx",
        symbol="BTCUSDT",
        raw_symbol="BTC-USDT",
        tick_size=Decimal("0.01"),
        fetched_ts=0,
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with APCMarketDataProvider(
            http_client=client, clock_ms_fn=lambda: now_ms - 100
        ) as provider:
            result = provider.fetch_synchronized_quotes(
                "bingx",
                "BTCUSDT",
                meta,
                reference_exchange="binance",
                reference_symbol="BTCUSDT",
                price_scale=Decimal("1"),
                now_ms=now_ms,
            )
    assert set(paths) == {
        "/fapi/v1/ticker/bookTicker",
        "/openApi/swap/v2/quote/ticker",
    }
    assert result.status == SYNC_OK
    assert result.reject_reason is None
    assert result.reference_exchange == "binance"
    assert result.reference_symbol == "BTCUSDT"
    assert result.exec_quote is not None and result.ref_quote is not None
    assert result.ref_quote.timestamp_source == "EXCHANGE_EVENT_TIME"
    assert result.ref_quote.timestamp_reliability == TS_RELIABLE
    assert result.exec_quote.timestamp_reliability == TS_RELIABLE
    assert result.quote_time_skew_ms == 40
    expected_basis = (
        (Decimal("100.03") - Decimal("100.01")) / Decimal("100.01")
    ) * Decimal("100")
    assert result.ref_mid_scaled == Decimal("100.01")
    assert result.exec_mid_raw == Decimal("100.03")
    assert result.signed_basis_pct == expected_basis
    assert result.abs_basis_pct == abs(expected_basis)
    assert result.spread_pct_raw == (
        (Decimal("100.04") - Decimal("100.02")) / Decimal("100.03")
    ) * Decimal("100")
    assert result.spread_ticks == 2


def test_synchronized_current_quotes_not_compared_to_closed_candle_close():
    ref = _qsnap(venue="binance", bid="1.0025", ask="1.0035", event_ts_ms=1000, age_ms=40)
    exec_q = _qsnap(venue="bingx", bid="1.0031", ask="1.0033", event_ts_ms=1020, age_ms=20)
    result = _sync_eval(ref, exec_q)
    assert result.status == SYNC_OK
    assert result.abs_basis_pct is not None
    assert Decimal("0.0199") < result.abs_basis_pct < Decimal("0.0200")


def test_synchronized_true_desync_strict_decimal_boundary():
    ref = _qsnap(venue="binance", bid="0.99", ask="1.01", event_ts_ms=1000, age_ms=10)
    ok_exec = _qsnap(venue="bingx", bid="0.9908", ask="1.0108", event_ts_ms=1040, age_ms=10)
    ok = _sync_eval(ref, ok_exec)
    assert ok.status == SYNC_OK
    assert ok.abs_basis_pct == Decimal("0.0800")
    bad_exec = _qsnap(venue="bingx", bid="0.990801", ask="1.010801", event_ts_ms=1040, age_ms=10)
    bad = _sync_eval(ref, bad_exec)
    assert bad.status == REJECT_VENUE_PRICE_DESYNC
    assert bad.abs_basis_pct is not None and bad.abs_basis_pct > Decimal("0.0800")


def test_synchronized_stale_reference_quote_wins_over_desync():
    ref = _qsnap(venue="binance", bid="1.00", ask="1.02", event_ts_ms=1000, age_ms=2150)
    exec_q = _qsnap(venue="bingx", bid="1.05", ask="1.07", event_ts_ms=1010, age_ms=10)
    result = _sync_eval(ref, exec_q)
    assert result.status == REJECT_STALE_REFERENCE_QUOTE


def test_synchronized_stale_execution_quote():
    ref = _qsnap(venue="binance", bid="1.00", ask="1.02", event_ts_ms=1000, age_ms=10)
    exec_q = _qsnap(venue="bingx", bid="1.00", ask="1.02", event_ts_ms=1010, age_ms=1600)
    result = _sync_eval(ref, exec_q)
    assert result.status == REJECT_STALE_EXECUTION_QUOTE


def test_synchronized_quote_time_skew():
    ref = _qsnap(venue="binance", bid="1.00", ask="1.02", event_ts_ms=8000, age_ms=2000)
    exec_q = _qsnap(venue="bingx", bid="1.00", ask="1.02", event_ts_ms=9150, age_ms=850)
    result = _sync_eval(ref, exec_q)
    assert result.status == REJECT_QUOTE_TIME_SKEW
    assert result.quote_time_skew_ms == 1150


def test_timestamp_meta_bybit_root_payload_time_is_estimated_server_time():
    row = {"symbol": "BTCUSDT", "bid1Price": "100.00", "ask1Price": "100.02"}
    payload = {"retCode": 0, "time": 1700000000123, "result": {"list": [row]}}
    ts_ms, source, reliability = _extract_quote_timestamp_meta(row, payload)
    assert ts_ms == 1700000000123
    assert source == TS_SOURCE_EXCHANGE_SERVER
    assert reliability == TS_ESTIMATED


def test_bitunix_unknown_timestamp_rtt_accounting_and_reliable_requirement():
    base_ms = 1_700_000_000_000
    clock_box = {"now": base_ms}
    clock_lock = threading.Lock()

    def clock() -> int:
        with clock_lock:
            return clock_box["now"]

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/ticker/bookTicker":
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "bidPrice": "100.00",
                    "askPrice": "100.02",
                    "T": base_ms - 10,
                },
            )
        if request.url.path == "/api/v1/futures/market/tickers":
            with clock_lock:
                clock_box["now"] += 40
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": [
                        {
                            "symbol": "BTCUSDT",
                            "bid": "100.00",
                            "ask": "100.02",
                        }
                    ],
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with APCMarketDataProvider(http_client=client, clock_ms_fn=clock) as provider:
            result = provider.fetch_synchronized_quotes(
                "bitunix",
                "BTCUSDT",
                reference_exchange="binance",
                reference_symbol="BTCUSDT",
            )
            strict = provider.fetch_synchronized_quotes(
                "bitunix",
                "BTCUSDT",
                reference_exchange="binance",
                reference_symbol="BTCUSDT",
                require_reliable_timestamps=True,
            )
    assert result.exec_quote is not None
    exec_q = result.exec_quote
    assert exec_q.exchange_event_ts_ms is None
    assert exec_q.timestamp_source == TS_SOURCE_LOCAL_RECEIVE
    assert exec_q.timestamp_reliability == TS_UNKNOWN
    assert exec_q.network_rtt_ms == 40
    assert exec_q.quote_age_ms == 40
    assert exec_q.quote_age_ms >= exec_q.network_rtt_ms
    assert result.quote_time_skew_ms == 50
    assert strict.status == REJECT_STALE_EXECUTION_QUOTE


def test_synchronized_ntp_drift_vs_abnormal_future_timestamp():
    now_ms = 1_700_000_000_000
    response_time = {"offset": 120}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/ticker/bookTicker":
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "bidPrice": "100.00",
                    "askPrice": "100.02",
                    "T": now_ms - 20,
                },
            )
        if request.url.path == "/openApi/swap/v2/quote/ticker":
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "symbol": "BTC-USDT",
                        "bidPrice": "100.00",
                        "askPrice": "100.02",
                        "time": now_ms + response_time["offset"],
                    },
                },
            )
        return httpx.Response(404)

    meta = ContractMeta(
        exchange="bingx",
        symbol="BTCUSDT",
        raw_symbol="BTC-USDT",
        tick_size=Decimal("0.01"),
        fetched_ts=0,
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with APCMarketDataProvider(
            http_client=client, clock_ms_fn=lambda: now_ms - 100
        ) as provider:
            small = provider.fetch_synchronized_quotes(
                "bingx",
                "BTCUSDT",
                meta,
                reference_exchange="binance",
                reference_symbol="BTCUSDT",
                now_ms=now_ms,
            )
            response_time["offset"] = 5000
            bad = provider.fetch_synchronized_quotes(
                "bingx",
                "BTCUSDT",
                meta,
                reference_exchange="binance",
                reference_symbol="BTCUSDT",
                now_ms=now_ms,
            )
    assert small.status == SYNC_OK
    assert small.exec_quote is not None
    assert small.exec_quote.exchange_event_ts_ms == now_ms + 120
    assert small.exec_quote.quote_age_ms == 0
    assert small.exec_quote.clock_offset_ms == -120
    assert bad.status == REJECT_INVALID_EXECUTION_QUOTE


def test_synchronized_locked_and_crossed_raw_books_rejected():
    ref = _qsnap(venue="binance", bid="1.00", ask="1.02", event_ts_ms=1000)
    exec_q = _qsnap(venue="bingx", bid="100.00", ask="100.00", event_ts_ms=1000)
    assert _sync_eval(ref, exec_q).status == REJECT_INVALID_EXECUTION_QUOTE
    crossed_ref = _qsnap(venue="binance", bid="1.02", ask="1.00", event_ts_ms=1000)
    ok_exec = _qsnap(venue="bingx", bid="1.00", ask="1.02", event_ts_ms=1000)
    assert _sync_eval(crossed_ref, ok_exec).status == REJECT_INVALID_REFERENCE_QUOTE
    bad_ref = _qsnap(venue="binance", bid="1.00", ask="1.00", event_ts_ms=1000)
    assert _sync_eval(bad_ref, ok_exec).status == REJECT_INVALID_REFERENCE_QUOTE


def test_synchronized_thin_spread_decimal_precision_preserved():
    ref = _qsnap(venue="binance", bid="1.0000", ask="1.0001", event_ts_ms=1000)
    for bid, ask in (("100.0000", "100.0032"), ("100.0000", "100.0437")):
        exec_q = _qsnap(venue="bingx", bid=bid, ask=ask, event_ts_ms=1000)
        result = _sync_eval(ref, exec_q)
        assert result.spread_pct_raw == (
            (Decimal(ask) - Decimal(bid))
            / ((Decimal(ask) + Decimal(bid)) / Decimal("2"))
        ) * Decimal("100")
        assert result.spread_pct_raw == exec_q.spread_pct_raw


def test_reference_variants_1000_prefixes_and_scale_classification():
    assert _reference_variants("PEPEUSDT") == [
        ("PEPEUSDT", Decimal("1")),
        ("1000PEPEUSDT", Decimal("0.001")),
        ("1000000PEPEUSDT", Decimal("0.000001")),
    ]
    assert _reference_variants("1000PEPEUSDT") == [
        ("1000PEPEUSDT", Decimal("1")),
        ("PEPEUSDT", Decimal("1000")),
    ]
    assert _reference_variants("10000SATSUSDT") == [
        ("10000SATSUSDT", Decimal("1")),
        ("SATSUSDT", Decimal("10000")),
    ]
    assert classify_scale_and_mapping(Decimal("0.00015"), Decimal("0.15")) == REJECT_INVALID_PRICE_SCALE
    assert classify_scale_and_mapping(Decimal("0.15"), Decimal("4.20")) == REJECT_INVALID_SYMBOL_MAPPING
    assert classify_scale_and_mapping(Decimal("1.00"), Decimal("1.80")) is None


def test_fetch_reference_strict_continuity_raises_instead_of_switching_to_bybit():
    base_ms = 1_700_000_000_000
    base_sec = base_ms // 1000
    now_sec = base_sec + 120
    calls = {"binance": 0, "bybit": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "fapi.binance.com":
            calls["binance"] += 1
            return httpx.Response(451, json={"msg": "restricted"})
        if request.url.host == "api.bybit.com":
            calls["bybit"] += 1
            return httpx.Response(
                200,
                json={
                    "retCode": 0,
                    "result": {
                        "list": [
                            [base_ms, "100.00", "101.00", "99.50", "100.20", "10"]
                        ]
                    },
                },
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with APCMarketDataProvider(http_client=client) as provider:
            with pytest.raises(MarketDataError) as exc:
                provider.fetch_reference_1m_candles(
                    _reference_meta("BTCUSDT", "0.01"),
                    limit=5,
                    now_ts=now_sec,
                    reference_exchanges=("binance", "bybit"),
                    preferred_reference="binance",
                    strict_reference_continuity=True,
                )
    assert exc.value.code == "REFERENCE_CONTINUITY_BROKEN"
    assert calls["binance"] == 1
    assert calls["bybit"] == 0


def test_fetch_reference_exec_price_hint_skips_inconsistent_variant():
    base_ms = 1_700_000_000_000
    base_sec = base_ms // 1000
    now_sec = base_sec + 120
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/klines":
            symbol = request.url.params.get("symbol")
            calls.append(symbol)
            if symbol == "PEPEUSDT":
                # Deliberately wrong scale (1000x price) on the first variant.
                return httpx.Response(
                    200,
                    json=[[base_ms, "150.0", "151.0", "149.0", "150.0", "10"]],
                )
            if symbol == "1000PEPEUSDT":
                return httpx.Response(
                    200,
                    json=[[base_ms, "0.150", "0.151", "0.149", "0.150", "10"]],
                )
        if request.url.path == "/fapi/v1/ticker/bookTicker":
            return httpx.Response(
                200,
                json={"symbol": "1000PEPEUSDT", "bidPrice": "0.149", "askPrice": "0.151"},
            )
        return httpx.Response(404)

    meta = ContractMeta(
        exchange="bingx",
        symbol="PEPEUSDT",
        raw_symbol="PEPE-USDT",
        tick_size=Decimal("0.00001"),
        fetched_ts=0,
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with APCMarketDataProvider(http_client=client) as provider:
            source, candles, ref_mid = provider.fetch_reference_1m_candles(
                meta,
                limit=5,
                now_ts=now_sec,
                reference_exchanges=("binance",),
                exec_price_hint=Decimal("0.00015"),
            )
    assert source == "binance"
    assert calls[:2] == ["PEPEUSDT", "1000PEPEUSDT"]
    # 0.150 * 0.001 = 0.000150 -> 15 ticks of 0.00001.
    assert candles[-1].close == 15
    assert ref_mid == Decimal("0.00015")


def test_fetch_reference_include_mid_false_skips_mid_request_and_exposes_resolution():
    base_ms = 1_700_000_000_000
    base_sec = base_ms // 1000
    now_sec = base_sec + 120
    rows = [
        [base_ms + 0, "100.00", "101.00", "99.50", "100.20", "10"],
        [base_ms + 60_000, "100.20", "101.20", "99.80", "101.00", "11"],
    ]
    book_calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/klines":
            return httpx.Response(200, json=rows)
        if request.url.path == "/fapi/v1/ticker/bookTicker":
            book_calls.append(request.url.params.get("symbol"))
            return httpx.Response(
                200,
                json={"symbol": "BTCUSDT", "bidPrice": "101.00", "askPrice": "101.02"},
            )
        return httpx.Response(404)

    meta = _reference_meta("BTCUSDT", "0.01")
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with APCMarketDataProvider(http_client=client) as provider:
            source, candles, ref_mid = provider.fetch_reference_1m_candles(
                meta,
                limit=5,
                now_ts=now_sec,
                reference_exchanges=("binance",),
                include_mid=False,
            )
            assert source == "binance"
            assert candles
            assert ref_mid is None
            assert book_calls == []
            assert provider.get_reference_resolution(meta, "binance") == (
                "BTCUSDT",
                Decimal("1"),
            )
            source_2, _, ref_mid_2 = provider.fetch_reference_1m_candles(
                meta,
                limit=5,
                now_ts=now_sec,
                reference_exchanges=("binance",),
            )
            assert source_2 == "binance"
            assert ref_mid_2 == Decimal("101.01")
            assert book_calls == ["BTCUSDT"]


# ---------------------------------------------------------------------------
# APC v1.2.3-a raw reference candles and multi-venue synchronized quotes
# ---------------------------------------------------------------------------

def test_fetch_reference_raw_1m_candles_returns_30_plus_raw_decimals_and_strict():
    from backend.apc import RawCandle

    base_ms = 1_700_000_000_000
    base_sec = base_ms // 1000
    now_sec = base_sec + 40 * 60
    rows = [
        [
            base_ms + i * 60_000,
            "1.5000",
            "1.5500",
            "1.4900",
            "1.5200" if i != 5 else "1.5300",
            "10",
        ]
        for i in range(40)
    ]
    # Row 8 (inside the returned 32-row tail) has an open outside the
    # raw range: sanitized via max/min.
    rows[8][1] = "1.6000"
    rows[8][2] = "1.5100"
    rows[8][3] = "1.5000"
    rows[8][4] = "1.5050"

    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.host)
        if request.url.host == "fapi.binance.com" and request.url.path == "/fapi/v1/klines":
            return httpx.Response(200, json=rows)
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)
        source, resolved, raw_candles = provider.fetch_reference_raw_1m_candles(
            "BTCUSDT", limit=32, now_ts=now_sec,
            reference_exchanges=("binance",), preferred_reference="binance",
            strict_reference_continuity=True,
        )
    assert source == "binance"
    assert resolved == "BTCUSDT"
    assert len(raw_candles) == 32
    assert len(raw_candles) >= 30
    assert all(isinstance(c, RawCandle) for c in raw_candles)
    assert all(isinstance(c.close, Decimal) for c in raw_candles)
    assert [c.ts for c in raw_candles] == sorted(c.ts for c in raw_candles)
    assert all(c.ts <= now_sec for c in raw_candles)
    sanitized = [c for c in raw_candles if c.ts == base_sec + 9 * 60][0]
    assert sanitized.high == Decimal("1.6000")
    assert sanitized.low == Decimal("1.5000")
    # 40 rows were requested but only the closed tail (32) is returned.
    assert len(raw_candles) == 32

    strict_hosts = []

    def failing_binance(request: httpx.Request) -> httpx.Response:
        strict_hosts.append(request.url.host)
        if request.url.host == "fapi.binance.com":
            return httpx.Response(500, json={"msg": "boom"})
        return httpx.Response(200, json=rows)

    with httpx.Client(transport=httpx.MockTransport(failing_binance)) as client:
        provider = APCMarketDataProvider(http_client=client)
        with pytest.raises(MarketDataError) as exc_info:
            provider.fetch_reference_raw_1m_candles(
                "BTCUSDT", limit=32, now_ts=now_sec,
                reference_exchanges=("binance", "bybit"),
                preferred_reference="binance",
                strict_reference_continuity=True,
            )
    assert exc_info.value.code == "REFERENCE_CONTINUITY_BROKEN"
    assert set(strict_hosts) == {"fapi.binance.com"}


def test_quantize_raw_candles_and_resolve_venue_price_scale():
    from backend.apc import RawCandle, quantize_raw_candles

    raw = [
        RawCandle(
            ts=60,
            open=Decimal("1.5000"),
            high=Decimal("1.5600"),
            low=Decimal("1.4900"),
            close=Decimal("1.5200"),
            volume=10.0,
        )
    ]
    candles = quantize_raw_candles(raw, Decimal("0.00001"), Decimal("0.001"))
    assert len(candles) == 1
    assert candles[0].open == 150
    assert candles[0].high == 156
    assert candles[0].low == 149
    assert candles[0].close == 152

    assert APCMarketDataProvider.resolve_venue_price_scale(
        "1000PEPEUSDT", "PEPEUSDT"
    ) == Decimal("0.001")
    assert APCMarketDataProvider.resolve_venue_price_scale(
        "1000PEPEUSDT", "1000PEPEUSDT"
    ) == Decimal("1")
    assert APCMarketDataProvider.resolve_venue_price_scale(
        "PEPEUSDT", "1000PEPEUSDT"
    ) == Decimal("1000")
    assert APCMarketDataProvider.resolve_venue_price_scale(
        "1000PEPEUSDT", "PEPEUSDT", Decimal("1.5"), Decimal("0.0015")
    ) == Decimal("0.001")
    with pytest.raises(MarketDataError) as exc_info:
        APCMarketDataProvider.resolve_venue_price_scale(
            "1000PEPEUSDT", "PEPEUSDT", Decimal("1.5"), Decimal("0.0000015")
        )
    assert exc_info.value.code in ("INVALID_PRICE_SCALE", "INVALID_SYMBOL_MAPPING")


def test_test_41_multi_venue_quotes_survive_single_exchange_failure():
    from backend.apc import SYNC_OK

    now_ms = 1_700_000_000_000
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.host, request.url.path))
        host, path = request.url.host, request.url.path
        if host == "fapi.binance.com" and path == "/fapi/v1/ticker/bookTicker":
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "bidPrice": "100.00",
                    "askPrice": "100.02",
                    "T": now_ms - 10,
                },
            )
        if host == "open-api.bingx.com":
            return httpx.Response(500, json={"code": 500, "msg": "boom"})
        if host == "fapi.bitunix.com":
            if path == "/api/v1/futures/market/trading_pairs":
                return httpx.Response(
                    200,
                    json={"code": 0, "data": [{"symbol": "BTCUSDT", "quotePrecision": 2}]},
                )
            if path == "/api/v1/futures/market/tickers":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": [
                            {"symbol": "BTCUSDT", "bid": "100.00", "ask": "100.02"}
                        ],
                    },
                )
        if host == "api-contract.weex.com":
            if path == "/capi/v3/market/exchangeInfo":
                return httpx.Response(
                    200,
                    json={"symbols": [{"symbol": "BTCUSDT", "tickSize": "0.01"}]},
                )
            if path == "/capi/v3/market/ticker/bookTicker":
                return httpx.Response(
                    200,
                    json={"symbol": "BTCUSDT", "bidPrice": "100.00", "askPrice": "100.02"},
                )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with APCMarketDataProvider(
            http_client=client, clock_ms_fn=lambda: now_ms - 100
        ) as provider:
            results = provider.fetch_multi_venue_synchronized_quotes(
                "BTCUSDT",
                venues=("bingx", "bitunix", "weex"),
                reference_exchange="binance",
                reference_symbol="BTCUSDT",
                now_ms=now_ms,
            )
    assert list(results.keys()) == ["bingx", "bitunix", "weex"]
    assert results["bingx"].status == "EXCHANGE_HTTP_ERROR"
    assert results["bingx"].reject_reason == "EXCHANGE_HTTP_ERROR"
    assert results["bitunix"].status == SYNC_OK
    assert results["weex"].status == SYNC_OK
    assert results["bitunix"].exec_quote is not None
    assert results["weex"].exec_quote is not None
    binance_calls = [
        c for c in calls
        if c[0] == "fapi.binance.com" and c[1] == "/fapi/v1/ticker/bookTicker"
    ]
    # The reference quote is requested exactly once for the whole salvo.
    assert len(binance_calls) == 1


# ---------------------------------------------------------------------------
# APC v1.2.4-a (Step 3.1) REST telemetry / exchange health
# ---------------------------------------------------------------------------


def test_exchange_health_metrics_real_rtt_and_none_for_unqueried():
    clock = {"ms": 1_700_000_000_000}
    delays = iter([10, 20, 30, 40, 50])

    def handler(request: httpx.Request) -> httpx.Response:
        clock["ms"] += next(delays)
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(
            http_client=client, clock_ms_fn=lambda: clock["ms"]
        )
        for _ in range(5):
            assert provider._get_json(client, "https://open-api.bingx.com/health") == {
                "ok": True
            }
        metrics = provider.get_exchange_health_metrics(
            now_ms=clock["ms"], window_sec=3600
        )
    assert set(metrics) == {"binance", "bybit", "bingx", "bitunix", "weex"}
    bingx = metrics["bingx"]
    assert bingx["samples"] == 5
    assert bingx["ok_count"] == 5
    assert bingx["error_count"] == 0
    assert bingx["last_rtt_ms"] == 50
    assert bingx["median_rtt_ms"] == pytest.approx(30.0)
    assert bingx["p95_rtt_ms"] == pytest.approx(48.0)
    assert bingx["circuit_open"] is False
    assert bingx["circuit_remaining_sec"] == 0
    assert bingx["last_error_code"] is None
    bybit = metrics["bybit"]
    assert bybit["samples"] == 0
    assert bybit["ok_count"] == 0
    assert bybit["error_count"] == 0
    assert bybit["last_rtt_ms"] is None
    assert bybit["median_rtt_ms"] is None
    assert bybit["p95_rtt_ms"] is None
    assert bybit["last_error_code"] is None


def test_exchange_health_metrics_error_and_circuit_breaker():
    clock = {"ms": 1_700_000_000_000}

    def handler(request: httpx.Request) -> httpx.Response:
        clock["ms"] += 15
        if request.url.path.endswith("/fail"):
            return httpx.Response(500, json={"msg": "boom"})
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(
            http_client=client, clock_ms_fn=lambda: clock["ms"]
        )
        provider._get_json(client, "https://fapi.bitunix.com/ok")
        with pytest.raises(MarketDataError) as exc_info:
            provider._get_json(client, "https://fapi.bitunix.com/fail")
        assert exc_info.value.code == "EXCHANGE_HTTP_ERROR"
        provider._mark_reference_down("binance", clock["ms"] // 1000)
        metrics = provider.get_exchange_health_metrics(
            now_ms=clock["ms"], window_sec=3600
        )
    bitunix = metrics["bitunix"]
    assert bitunix["samples"] == 2
    assert bitunix["ok_count"] == 1
    assert bitunix["error_count"] == 1
    assert bitunix["last_rtt_ms"] == 15
    assert bitunix["median_rtt_ms"] == pytest.approx(15.0)
    assert bitunix["last_error_code"] == "EXCHANGE_HTTP_ERROR"
    binance = metrics["binance"]
    assert binance["circuit_open"] is True
    assert 800 <= binance["circuit_remaining_sec"] <= 900


def test_contract_meta_negative_cache_bingx_list_cache_and_weex_invalid_symbol():
    calls = {"bingx": 0, "weex": 0, "bitunix": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if host == "open-api.bingx.com":
            calls["bingx"] += 1
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": [
                        {"symbol": "BTC-USDT", "pricePrecision": 1, "quantityPrecision": 3}
                    ],
                },
            )
        if host == "api-contract.weex.com":
            calls["weex"] += 1
            return httpx.Response(
                400,
                json={"code": "40001", "msg": "Parameter 'symbol' is invalid."},
            )
        if host == "fapi.bitunix.com":
            calls["bitunix"] += 1
            return httpx.Response(
                200,
                json={"code": 20015, "msg": "this Futures is not allowed to trade."},
            )
        return httpx.Response(404)

    now = 1_797_830_000
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        provider = APCMarketDataProvider(http_client=client)

        with pytest.raises(MarketDataError) as exc1:
            provider.get_contract_meta("bingx", "JELLYJELLYUSDT", now_ts=now)
        assert exc1.value.code == "SYMBOL_NOT_FOUND"
        with pytest.raises(MarketDataError) as exc2:
            provider.get_contract_meta("bingx", "JELLYJELLYUSDT", now_ts=now + 60)
        assert exc2.value.code == "SYMBOL_NOT_FOUND"
        with pytest.raises(MarketDataError):
            provider.get_contract_meta("bingx", "EDENUSDT", now_ts=now + 60)
        meta_btc = provider.get_contract_meta("bingx", "BTCUSDT", now_ts=now + 60)
        assert meta_btc.symbol == "BTCUSDT"
        assert calls["bingx"] == 1

        with pytest.raises(MarketDataError) as w1:
            provider.get_contract_meta("weex", "SKYAI1USDT", now_ts=now)
        assert w1.value.code == "SYMBOL_NOT_FOUND"
        with pytest.raises(MarketDataError) as w2:
            provider.get_contract_meta("weex", "SKYAI1USDT", now_ts=now + 60)
        assert w2.value.code == "SYMBOL_NOT_FOUND"
        assert calls["weex"] == 1
        weex_health = provider.get_exchange_health_metrics(now_ms=now * 1000)["weex"]
        assert weex_health["last_error_code"] == "SYMBOL_NOT_FOUND"

        with pytest.raises(MarketDataError):
            provider.get_contract_meta("bitunix", "SKYAI1USDT", now_ts=now)
        with pytest.raises(MarketDataError) as b2:
            provider.get_contract_meta("bitunix", "SKYAI1USDT", now_ts=now + 60)
        assert b2.value.code == "SYMBOL_NOT_FOUND"
        assert calls["bitunix"] == 1
