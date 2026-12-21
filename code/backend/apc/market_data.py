"""Public exchange market-data provider for APC (contract specs, 1m candles, bid/ask)."""
from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import re
import statistics
import threading
import time
from typing import Any, Callable, Iterator, Mapping, Optional, Sequence

import httpx

from .engine import Candle, LotSpec, Quote, open_ms_to_close_sec, price_to_ticks

USER_AGENT = "Hudozhnik/1.0"
_HEADERS = {"User-Agent": USER_AGENT, "Accept": "application/json"}

WEEX_BASE_URL = "https://api-contract.weex.com"
WEEX_EXCHANGE_INFO_URL = f"{WEEX_BASE_URL}/capi/v3/market/exchangeInfo"
WEEX_KLINES_URL = f"{WEEX_BASE_URL}/capi/v3/market/klines"
WEEX_BOOK_TICKER_URL = f"{WEEX_BASE_URL}/capi/v3/market/ticker/bookTicker"

BINGX_BASE_URL = "https://open-api.bingx.com"
BINGX_CONTRACTS_URL = f"{BINGX_BASE_URL}/openApi/swap/v2/quote/contracts"
BINGX_KLINES_URL = f"{BINGX_BASE_URL}/openApi/swap/v2/quote/klines"
BINGX_KLINES_V3_URL = f"{BINGX_BASE_URL}/openApi/swap/v3/quote/klines"
BINGX_TICKER_URL = f"{BINGX_BASE_URL}/openApi/swap/v2/quote/ticker"

BITUNIX_BASE_URL = "https://fapi.bitunix.com"
BITUNIX_TRADING_PAIRS_URL = f"{BITUNIX_BASE_URL}/api/v1/futures/market/trading_pairs"
BITUNIX_KLINES_URL = f"{BITUNIX_BASE_URL}/api/v1/futures/market/kline"
BITUNIX_TICKERS_URL = f"{BITUNIX_BASE_URL}/api/v1/futures/market/tickers"
BITUNIX_DEPTH_URL = f"{BITUNIX_BASE_URL}/api/v1/futures/market/depth"

BINANCE_FAPI_BASE_URL = "https://fapi.binance.com"
BINANCE_EXCHANGE_INFO_URL = f"{BINANCE_FAPI_BASE_URL}/fapi/v1/exchangeInfo"
BINANCE_KLINES_URL = f"{BINANCE_FAPI_BASE_URL}/fapi/v1/klines"
BINANCE_BOOK_TICKER_URL = f"{BINANCE_FAPI_BASE_URL}/fapi/v1/ticker/bookTicker"
BINANCE_24HR_TICKER_URL = f"{BINANCE_FAPI_BASE_URL}/fapi/v1/ticker/24hr"
BINANCE_OI_HIST_URL = f"{BINANCE_FAPI_BASE_URL}/futures/data/openInterestHist"

BYBIT_BASE_URL = "https://api.bybit.com"
BYBIT_INSTRUMENTS_URL = f"{BYBIT_BASE_URL}/v5/market/instruments-info"
BYBIT_KLINES_URL = f"{BYBIT_BASE_URL}/v5/market/kline"
BYBIT_TICKERS_URL = f"{BYBIT_BASE_URL}/v5/market/tickers"
BYBIT_OI_URL = f"{BYBIT_BASE_URL}/v5/market/open-interest"

WEEX_24H_TICKER_URL = f"{WEEX_BASE_URL}/capi/v3/market/ticker/24hr"

SUPPORTED_EXCHANGES = ("weex", "bingx", "bitunix")
REFERENCE_EXCHANGES = ("binance", "bybit")
EXECUTION_CAPABLE_EXCHANGES = SUPPORTED_EXCHANGES + REFERENCE_EXCHANGES
_HEALTH_VENUES = ("binance", "bybit", "bingx", "bitunix", "weex")
_REFERENCE_BREAKER_SEC = 900
_REFERENCE_BREAKER_STATUSES = frozenset({403, 418, 429, 451})
_QUOTES = ("USDT", "USDC", "USD")
_SPEC_KEYS = (
    "symbol", "tickSize", "tick_size", "pricePrecision", "quotePrecision",
    "pricePlace", "priceEndStep",
)
_QUOTE_KEYS = (
    "symbol", "bidPrice", "askPrice", "bid", "ask", "bestBid", "bestAsk",
    "bid1Price", "ask1Price", "lastPrice", "markPrice",
)
_KLINE_TS_KEYS = ("openTime", "open_time", "time", "ts", "timestamp", "t", "T")
_TIMESTAMP_KEYS = ("timestamp", "time", "ts", "T", "quoteTime", "quote_ts", "serverTime")
_QUOTE_EVENT_TS_KEYS = (
    "T", "quoteTime", "quote_ts", "eventTime", "E", "ts", "timestamp",
    "time", "u_time", "mtime",
)
_PAYLOAD_SERVER_TS_KEYS = ("time", "serverTime", "ts", "timestamp")
_SCALE_POWERS = (
    Decimal("10"), Decimal("100"), Decimal("1000"), Decimal("10000"),
    Decimal("100000"), Decimal("1000000"), Decimal("0.1"), Decimal("0.01"),
    Decimal("0.001"), Decimal("0.0001"), Decimal("0.00001"), Decimal("0.000001"),
)

# Synchronized quote status / rejection codes.
SYNC_OK = "OK"
REJECT_STALE_REFERENCE_QUOTE = "STALE_REFERENCE_QUOTE"
REJECT_STALE_EXECUTION_QUOTE = "STALE_EXECUTION_QUOTE"
REJECT_QUOTE_TIME_SKEW = "QUOTE_TIME_SKEW"
REJECT_INVALID_REFERENCE_QUOTE = "INVALID_REFERENCE_QUOTE"
REJECT_INVALID_EXECUTION_QUOTE = "INVALID_EXECUTION_QUOTE"
REJECT_INVALID_SYMBOL_MAPPING = "INVALID_SYMBOL_MAPPING"
REJECT_INVALID_PRICE_SCALE = "INVALID_PRICE_SCALE"
REJECT_VENUE_PRICE_DESYNC = "VENUE_PRICE_DESYNC"
SYNC_REFERENCE_UNAVAILABLE = "REFERENCE_UNAVAILABLE"

# Timestamp provenance / reliability (RULE 09).
TS_SOURCE_EXCHANGE_EVENT = "EXCHANGE_EVENT_TIME"
TS_SOURCE_EXCHANGE_SERVER = "EXCHANGE_SERVER_TIME"
TS_SOURCE_LOCAL_RECEIVE = "LOCAL_RECEIVE_TIME"
TS_SOURCE_UNKNOWN = "UNKNOWN"
TS_RELIABLE = "TIMESTAMP_RELIABLE"
TS_ESTIMATED = "TIMESTAMP_ESTIMATED"
TS_UNKNOWN = "TIMESTAMP_UNKNOWN"


class MarketDataError(Exception):
    """Typed market-data failure with a stable machine-readable code."""

    def __init__(self, code: str, message: str, status_code: Optional[int] = None) -> None:
        super().__init__(str(message))
        self.code = str(code)
        self.message = str(message)
        self.status_code: Optional[int] = status_code


@dataclass(frozen=True)
class VenueQuoteSnapshot:
    venue: str
    symbol: str
    api_symbol: str
    bid_raw: Decimal
    ask_raw: Decimal
    mid_raw: Decimal
    spread_pct_raw: Decimal
    bid_ticks: Optional[int]
    ask_ticks: Optional[int]
    spread_ticks: Optional[int]
    exchange_event_ts_ms: Optional[int]
    request_sent_ts_ms: int
    response_received_ts_ms: int
    network_rtt_ms: int
    quote_age_ms: int
    clock_offset_ms: Optional[int]
    timestamp_source: str
    timestamp_reliability: str
    local_receipt_age_ms: Optional[int] = None
    exchange_quote_age_ms: Optional[int] = None
    clock_uncertainty_ms: Optional[int] = None


@dataclass(frozen=True)
class SynchronizedQuoteResult:
    status: str  # "OK" | "REFERENCE_UNAVAILABLE" | один из REJECT_*
    reject_reason: Optional[str]
    reference_exchange: Optional[str]
    reference_symbol: Optional[str]
    execution_exchange: str
    execution_symbol: str
    price_scale: Decimal
    ref_quote: Optional[VenueQuoteSnapshot]
    exec_quote: Optional[VenueQuoteSnapshot]
    ref_mid_scaled: Optional[Decimal]
    exec_mid_raw: Optional[Decimal]
    signed_basis_pct: Optional[Decimal]
    abs_basis_pct: Optional[Decimal]
    spread_pct_raw: Optional[Decimal]
    spread_ticks: Optional[int]
    quote_time_skew_ms: Optional[int]
    basis_threshold_pct: Decimal


@dataclass(frozen=True)
class _QuoteHttpRaw:
    row: Optional[dict[str, Any]]
    payload: Any
    request_sent_ts_ms: int
    response_received_ts_ms: int
    error: Optional[MarketDataError] = None


@dataclass(frozen=True)
class ContractMeta:
    exchange: str
    symbol: str
    raw_symbol: str
    tick_size: Decimal
    fetched_ts: int
    qty_step: Decimal = Decimal("0.0001")
    min_qty: Decimal = Decimal("0.0001")
    min_notional: Decimal = Decimal("0")
    contract_multiplier: Decimal = Decimal("1")

    def to_lot_spec(self, tick_size: Optional[Decimal] = None) -> LotSpec:
        """Build the engine LotSpec using this contract's order-step metadata."""
        effective_tick = tick_size if tick_size is not None else self.tick_size
        return LotSpec(
            equity_usd=1000.0,
            tick_size=float(effective_tick),
            qty_step=float(self.qty_step),
            min_qty=float(self.min_qty),
            contract_multiplier=float(self.contract_multiplier),
        )


@dataclass(frozen=True)
class RawCandle:
    """Unquantized reference candle with exact Decimal OHLC prices."""

    ts: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: float

    def __post_init__(self) -> None:
        try:
            values = (self.open, self.high, self.low, self.close)
            if all(isinstance(v, Decimal) and v.is_finite() and v > 0 for v in values):
                if self.high >= self.low:
                    high = max(self.high, self.open, self.close)
                    low = min(self.low, self.open, self.close)
                    if high != self.high:
                        object.__setattr__(self, "high", high)
                    if low != self.low:
                        object.__setattr__(self, "low", low)
        except Exception:
            pass


def quantize_raw_candles(
    raw_candles: Sequence[RawCandle],
    tick_size: Decimal,
    price_scale: Decimal = Decimal("1"),
) -> list[Candle]:
    """Quantize raw reference candles into integer ticks for one execution venue."""
    tick = tick_size if isinstance(tick_size, Decimal) else Decimal(str(tick_size))
    scale = price_scale if isinstance(price_scale, Decimal) else Decimal(str(price_scale))
    out: list[Candle] = []
    for raw in raw_candles:
        out.append(
            Candle(
                ts=int(raw.ts),
                open=price_to_ticks(raw.open * scale, tick),
                high=price_to_ticks(raw.high * scale, tick),
                low=price_to_ticks(raw.low * scale, tick),
                close=price_to_ticks(raw.close * scale, tick),
                volume=float(raw.volume),
            )
        )
    return out


def _normalize_symbol(raw: Any) -> str:
    text = str(raw or "").strip().upper()
    text = re.sub(r"^CMT_", "", text)
    cleaned = re.sub(r"[^A-Z0-9]", "", text)
    if not cleaned:
        raise MarketDataError("SYMBOL_NOT_FOUND", "Empty symbol.")
    if cleaned.endswith(_QUOTES):
        return cleaned
    return f"{cleaned}USDT"


def _split_pair(compact: str) -> tuple[str, str]:
    for quote in _QUOTES:
        if compact.endswith(quote) and len(compact) > len(quote):
            return compact[: -len(quote)], quote
    return compact, "USDT"


def _to_decimal(value: Any) -> Optional[Decimal]:
    if value is None or isinstance(value, bool):
        return None
    try:
        d = Decimal(str(value).strip())
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not d.is_finite():
        return None
    return d


def _positive_decimal(value: Any) -> Optional[Decimal]:
    d = _to_decimal(value)
    if d is None or d <= 0:
        return None
    return d


def _int_value(value: Any) -> Optional[int]:
    d = _to_decimal(value)
    if d is None:
        return None
    if d != d.to_integral_value():
        return None
    return int(d)


def _extract_tick_size(row: dict[str, Any]) -> Optional[Decimal]:
    """Read tick size from explicit step fields or explicit price precision fields."""
    for key in ("tickSize", "tick_size"):
        explicit = _positive_decimal(row.get(key))
        if explicit is not None:
            return explicit
    end_step = _positive_decimal(row.get("priceEndStep"))
    if end_step is not None:
        place = _int_value(row.get("pricePlace"))
        if place is not None and place >= 0:
            tick = end_step * (Decimal(10) ** (-place))
            if tick > 0:
                return tick
    for key in ("pricePrecision", "quotePrecision", "pricePlace"):
        precision = _int_value(row.get(key))
        if precision is not None and precision >= 0:
            return Decimal(10) ** (-precision)
    return None


def _extract_qty_step(row: dict[str, Any]) -> Optional[Decimal]:
    """Read the order quantity step from explicit step or quantity precision fields."""
    for key in (
        "stepSize", "qtyStep", "quantityStep", "sizeStep", "lotSize",
        "volumeStep", "tradeStep", "orderStep",
    ):
        explicit = _positive_decimal(row.get(key))
        if explicit is not None:
            return explicit
    for key in (
        "quantityPrecision", "sizePlace", "volumePlace", "basePrecision",
        "qtyPrecision", "quantityPlace",
    ):
        precision = _int_value(row.get(key))
        if precision is None:
            continue
        precision = max(0, min(precision, 12))
        step = Decimal(10) ** (-precision)
        if step > 0:
            return step
    return None


def _extract_min_qty(row: dict[str, Any]) -> Optional[Decimal]:
    for key in (
        "tradeMinQuantity", "minOrderSize", "minTradeQuantity", "minQty",
        "minTradeNum", "minTradeVolume", "minimumQuantity", "minOrderQty",
        "minOrderVolume", "minQuantity", "minSize", "tradeMinVolume",
    ):
        value = _positive_decimal(row.get(key))
        if value is not None:
            return value
    return None


def _extract_min_notional(row: dict[str, Any]) -> Decimal:
    for key in (
        "minNotional", "minNotionalValue", "minOrderNotional", "minOrderValue",
        "minTradeAmount", "minAmount",
    ):
        value = _to_decimal(row.get(key))
        if value is not None and value >= 0:
            return value
    return Decimal("0")


def _extract_contract_multiplier(row: dict[str, Any]) -> Decimal:
    for key in (
        "contractMultiplier", "sizeMultiplier", "multiplier", "contractSize",
        "sizeMultiplierRate",
    ):
        value = _positive_decimal(row.get(key))
        if value is not None:
            return value
    return Decimal("1")


def _pick(row: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in row and row.get(key) is not None:
            return row.get(key)
    return None


def _check_error_code(payload: Any) -> None:
    if not isinstance(payload, dict):
        return
    if payload.get("success") is False:
        raise MarketDataError("INVALID_EXCHANGE_PAYLOAD", "Exchange payload reports success=false.")
    for key in ("code", "error_code"):
        if key in payload and payload.get(key) is not None:
            code = str(payload.get(key)).strip()
            if code not in ("0", "00000", "200", ""):
                msg = str(payload.get("msg") or payload.get("message") or payload.get("description") or "")
                raise MarketDataError(
                    "INVALID_EXCHANGE_PAYLOAD",
                    f"Exchange API error code={code}: {msg}"[:300],
                )
            break


def _check_bybit_payload(payload: Any) -> None:
    if not isinstance(payload, dict):
        return
    if "retCode" not in payload:
        return
    raw_code = str(payload.get("retCode")).strip()
    if raw_code in ("", "0"):
        return
    msg = str(payload.get("retMsg") or payload.get("ret_msg") or "")
    if raw_code in ("10001", "10002", "10004", "10005") or "symbol" in msg.lower():
        raise MarketDataError(
            "SYMBOL_NOT_FOUND",
            f"Bybit symbol error retCode={raw_code}: {msg}"[:300],
        )
    raise MarketDataError(
        "INVALID_EXCHANGE_PAYLOAD",
        f"Bybit API error retCode={raw_code}: {msg}"[:300],
    )


def _rows_from_payload(payload: Any, *, keys: tuple[str, ...]) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if not isinstance(payload, dict):
        raise MarketDataError(
            "INVALID_EXCHANGE_PAYLOAD",
            "Exchange payload is not an object or a list.",
        )
    for container_key in ("symbols", "contracts", "list", "rows", "tickers", "data", "result"):
        if container_key in payload:
            inner = payload.get(container_key)
            if isinstance(inner, list):
                return [item for item in inner if isinstance(item, dict)]
            if isinstance(inner, dict):
                if any(key in inner for key in keys):
                    return [inner]
                nested = _rows_from_payload(inner, keys=keys)
                if nested:
                    return nested
    if any(key in payload for key in keys):
        return [payload]
    return []


def _kline_rows_from_payload(payload: Any) -> list[Any]:
    if isinstance(payload, list):
        return payload
    if not isinstance(payload, dict):
        raise MarketDataError("INVALID_EXCHANGE_PAYLOAD", "Kline payload is not a list or object.")
    for container_key in ("data", "result", "rows", "list"):
        if container_key in payload:
            inner = payload.get(container_key)
            if isinstance(inner, list):
                return inner
            if isinstance(inner, dict):
                nested = _kline_rows_from_payload(inner)
                if nested:
                    return nested
    return []


def _timestamp_to_sec(value: Any) -> Optional[int]:
    num = _to_decimal(value)
    if num is None or num <= 0:
        return None
    if num >= Decimal("100000000000000"):
        num = num / Decimal(1_000_000)
    elif num >= Decimal("100000000000"):
        num = num / Decimal(1000)
    sec = int(num)
    return sec if sec > 0 else None


def _timestamp_to_ms(value: Any) -> Optional[int]:
    """Parse an exchange timestamp into integer milliseconds (RC-01 / RC-08)."""
    if value is None or isinstance(value, bool):
        return None
    try:
        val = Decimal(str(value).strip())
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not val.is_finite() or val <= 0:
        return None
    if val >= Decimal("1e14"):
        return int(val // Decimal("1000"))
    if val >= Decimal("1e11"):
        return int(val)
    if val >= Decimal("1e8"):
        return int(val * Decimal("1000"))
    return None


def _extract_quote_timestamp_meta(
    row: Mapping[str, Any],
    payload: Any = None,
) -> tuple[Optional[int], str, str]:
    """Return (event_ts_ms, source, reliability) without faking exchange time."""
    if isinstance(row, Mapping):
        for key in _QUOTE_EVENT_TS_KEYS:
            if key in row:
                ts_ms = _timestamp_to_ms(row.get(key))
                if ts_ms is not None:
                    return ts_ms, TS_SOURCE_EXCHANGE_EVENT, TS_RELIABLE
        ts_ms = _timestamp_to_ms(row.get("serverTime"))
        if ts_ms is not None:
            return ts_ms, TS_SOURCE_EXCHANGE_SERVER, TS_ESTIMATED
    if isinstance(payload, Mapping):
        for key in _PAYLOAD_SERVER_TS_KEYS:
            if key in payload:
                ts_ms = _timestamp_to_ms(payload.get(key))
                if ts_ms is not None:
                    return ts_ms, TS_SOURCE_EXCHANGE_SERVER, TS_ESTIMATED
    return None, TS_SOURCE_LOCAL_RECEIVE, TS_UNKNOWN


def _parse_kline_row(
    row: Any,
    tick_size: Decimal,
    *,
    interval_sec: int = 60,
    price_scale: Decimal = Decimal("1"),
) -> Optional[tuple[int, int, int, int, int, float]]:
    try:
        if isinstance(row, dict):
            raw_ts = _pick(row, _KLINE_TS_KEYS)
            o = _pick(row, ("open", "o"))
            h = _pick(row, ("high", "h"))
            l = _pick(row, ("low", "l"))
            c = _pick(row, ("close", "c"))
            v = _pick(row, ("volume", "vol", "baseVol", "v"))
        elif isinstance(row, (list, tuple)):
            if len(row) < 5:
                return None
            raw_ts = row[0]
            o, h, l, c = row[1], row[2], row[3], row[4]
            v = row[5] if len(row) > 5 else 0.0
        else:
            return None
        if raw_ts is None or o is None or h is None or l is None or c is None:
            return None
        ts_num = _to_decimal(raw_ts)
        if ts_num is None or ts_num <= 0:
            return None
        if ts_num >= Decimal("100000000000"):
            open_ms = int(ts_num)
        else:
            open_ms = int(ts_num * Decimal(1000))
        close_ts = open_ms_to_close_sec(open_ms, int(interval_sec))
        o_dec = _to_decimal(o)
        h_dec = _to_decimal(h)
        l_dec = _to_decimal(l)
        c_dec = _to_decimal(c)
        if o_dec is None or h_dec is None or l_dec is None or c_dec is None:
            return None
        scale = price_scale if price_scale is not None else Decimal("1")
        if scale != Decimal("1"):
            o_dec = o_dec * scale
            h_dec = h_dec * scale
            l_dec = l_dec * scale
            c_dec = c_dec * scale
        o_ticks = price_to_ticks(o_dec, tick_size)
        h_ticks = price_to_ticks(h_dec, tick_size)
        l_ticks = price_to_ticks(l_dec, tick_size)
        c_ticks = price_to_ticks(c_dec, tick_size)
        if min(o_ticks, h_ticks, l_ticks, c_ticks) <= 0:
            return None
        # Futures open can inherit the previous close and sit 1-2 ticks outside
        # the current minute's traded high/low. Only sanitize sane raw candles.
        if o_dec > 0 and h_dec > 0 and l_dec > 0 and c_dec > 0 and h_dec >= l_dec:
            h_ticks = max(h_ticks, o_ticks, c_ticks)
            l_ticks = min(l_ticks, o_ticks, c_ticks)
        vol_dec = _to_decimal(v)
        volume = float(vol_dec) if vol_dec is not None and vol_dec >= 0 else 0.0
        return close_ts, o_ticks, h_ticks, l_ticks, c_ticks, volume
    except (ValueError, InvalidOperation, TypeError, OverflowError):
        return None


def _parse_raw_kline_row(
    row: Any,
    *,
    interval_sec: int = 60,
) -> Optional[RawCandle]:
    """Parse a kline row into an unquantized RawCandle (Decimal prices)."""
    try:
        if isinstance(row, dict):
            raw_ts = _pick(row, _KLINE_TS_KEYS)
            o = _pick(row, ("open", "o"))
            h = _pick(row, ("high", "h"))
            l = _pick(row, ("low", "l"))
            c = _pick(row, ("close", "c"))
            v = _pick(row, ("volume", "vol", "baseVol", "v"))
        elif isinstance(row, (list, tuple)):
            if len(row) < 5:
                return None
            raw_ts = row[0]
            o, h, l, c = row[1], row[2], row[3], row[4]
            v = row[5] if len(row) > 5 else 0.0
        else:
            return None
        if raw_ts is None or o is None or h is None or l is None or c is None:
            return None
        ts_num = _to_decimal(raw_ts)
        if ts_num is None or ts_num <= 0:
            return None
        if ts_num >= Decimal("100000000000"):
            open_ms = int(ts_num)
        else:
            open_ms = int(ts_num * Decimal(1000))
        close_ts = open_ms_to_close_sec(open_ms, int(interval_sec))
        o_dec = _to_decimal(o)
        h_dec = _to_decimal(h)
        l_dec = _to_decimal(l)
        c_dec = _to_decimal(c)
        if o_dec is None or h_dec is None or l_dec is None or c_dec is None:
            return None
        if min(o_dec, h_dec, l_dec, c_dec) <= 0:
            return None
        vol_dec = _to_decimal(v)
        volume = float(vol_dec) if vol_dec is not None and vol_dec >= 0 else 0.0
        return RawCandle(
            ts=int(close_ts),
            open=o_dec,
            high=h_dec,
            low=l_dec,
            close=c_dec,
            volume=volume,
        )
    except (ValueError, InvalidOperation, TypeError, OverflowError):
        return None


def _extract_bid_ask_from_row(row: dict[str, Any]) -> Optional[tuple[Decimal, Decimal]]:
    for bid_key, ask_key in (
        ("bidPrice", "askPrice"),
        ("bid1Price", "ask1Price"),
        ("bid", "ask"),
        ("bestBid", "bestAsk"),
    ):
        bid = _to_decimal(row.get(bid_key))
        ask = _to_decimal(row.get(ask_key))
        if bid is not None and ask is not None and bid > 0 and ask >= bid:
            return bid, ask
    return None


def _extract_raw_bid_ask_from_row(row: Mapping[str, Any]) -> Optional[tuple[Decimal, Decimal]]:
    """Extract raw positive bid/ask without hiding locked/crossed books."""
    for bid_key, ask_key in (
        ("bidPrice", "askPrice"),
        ("bid1Price", "ask1Price"),
        ("bid", "ask"),
        ("bestBid", "bestAsk"),
    ):
        bid = _to_decimal(row.get(bid_key))
        ask = _to_decimal(row.get(ask_key))
        if bid is not None and ask is not None and bid > 0 and ask > 0:
            return bid, ask
    return None


def _select_symbol_row(
    rows: list[dict[str, Any]],
    compact_symbol: str,
) -> Optional[dict[str, Any]]:
    for row in rows:
        raw = _pick(row, ("symbol", "contractCode", "symbolName", "pair"))
        if raw is None:
            continue
        try:
            if _normalize_symbol(raw) == compact_symbol:
                return row
        except MarketDataError:
            continue
    for row in rows:
        if _pick(row, ("symbol", "contractCode", "symbolName", "pair")) is None:
            if any(key in row for key in ("bid", "ask", "bidPrice", "askPrice")):
                return row
    return None


def _depth_best_prices(payload: Any) -> Optional[tuple[Decimal, Decimal]]:
    if not isinstance(payload, (dict, list)):
        raise MarketDataError("INVALID_EXCHANGE_PAYLOAD", "Depth payload is not an object or a list.")
    data: Any = payload
    if isinstance(data, dict) and "data" in data:
        data = data.get("data")
    if not isinstance(data, dict):
        return None
    bids = data.get("bids") or data.get("b")
    asks = data.get("asks") or data.get("a")

    def _best(levels: Any, want_max: bool) -> Optional[Decimal]:
        if not isinstance(levels, list):
            return None
        prices: list[Decimal] = []
        for level in levels:
            value: Any = None
            if isinstance(level, (list, tuple)) and level:
                value = level[0]
            elif isinstance(level, dict):
                value = level.get("price", level.get("p"))
            price = _positive_decimal(value)
            if price is not None:
                prices.append(price)
        if not prices:
            return None
        return max(prices) if want_max else min(prices)

    best_bid = _best(bids, True)
    best_ask = _best(asks, False)
    if best_bid is None or best_ask is None or best_ask < best_bid:
        return None
    return best_bid, best_ask


def _extract_24h_stats(
    row: Any,
    *,
    price_scale: Decimal = Decimal("1"),
) -> Optional[dict[str, Any]]:
    if not isinstance(row, dict):
        return None
    high = _positive_decimal(
        _pick(row, ("high24h", "highPrice", "highPrice24h", "high_24h", "high", "maxPrice", "priceHigh"))
    )
    low = _positive_decimal(
        _pick(row, ("low24h", "lowPrice", "lowPrice24h", "low_24h", "low", "minPrice", "priceLow"))
    )
    last = _positive_decimal(
        _pick(row, ("lastPrice", "last", "close", "markPrice", "price"))
    )
    vol = _to_decimal(
        _pick(
            row,
            (
                "quoteVolume", "quoteVolume24h", "quoteVol", "quote_volume",
                "turnover24h", "turnover24H", "turnover", "volume24hUsd",
                "volume24h_usd", "vol_24h_usd", "volumeUsd", "usdtVolume",
            ),
        )
    )
    if vol is None or vol < 0:
        base_vol = _to_decimal(
            _pick(row, ("volume", "baseVolume", "volume24h", "baseVol", "vol"))
        )
        if base_vol is not None and base_vol >= 0 and last is not None:
            vol = base_vol * last
    if high is None or low is None or vol is None:
        return None
    scale = price_scale if price_scale is not None else Decimal("1")
    return {
        "vol_24h_usd": float(vol),
        "high_24h": high * scale,
        "low_24h": low * scale,
    }


def _reference_variants(compact: str) -> list[tuple[str, Decimal]]:
    """Return possible reference symbols and the scale to the execution contract."""
    variants: list[tuple[str, Decimal]] = [(compact, Decimal("1"))]
    base, quote = _split_pair(compact)
    prefix: Optional[str] = None
    for candidate in ("1000000", "100000", "10000", "1000", "100"):
        if (
            base.startswith(candidate)
            and len(base) > len(candidate)
            and base[len(candidate)] != "0"
        ):
            prefix = candidate
            break
    if prefix is not None:
        variants.append((f"{base[len(prefix):]}{quote}", Decimal(prefix)))
    else:
        variants.append((f"1000{base}{quote}", Decimal("0.001")))
        variants.append((f"1000000{base}{quote}", Decimal("0.000001")))
    return variants


def classify_scale_and_mapping(
    ref_mid_scaled: Decimal,
    exec_mid_raw: Decimal,
) -> Optional[str]:
    """Classify a scale mismatch versus a symbol-mapping mismatch."""
    try:
        ref_val = ref_mid_scaled if isinstance(ref_mid_scaled, Decimal) else Decimal(str(ref_mid_scaled))
        exec_val = exec_mid_raw if isinstance(exec_mid_raw, Decimal) else Decimal(str(exec_mid_raw))
    except (InvalidOperation, ValueError, TypeError):
        return REJECT_INVALID_PRICE_SCALE
    if (
        not ref_val.is_finite()
        or not exec_val.is_finite()
        or ref_val <= 0
        or exec_val <= 0
    ):
        return REJECT_INVALID_PRICE_SCALE
    ratio = exec_val / ref_val
    if Decimal("0.50") <= ratio <= Decimal("2.00"):
        return None
    tolerance = Decimal("0.15")
    for power in _SCALE_POWERS:
        if power * (Decimal("1") - tolerance) <= ratio <= power * (Decimal("1") + tolerance):
            return REJECT_INVALID_PRICE_SCALE
    return REJECT_INVALID_SYMBOL_MAPPING


def _interval_to_sec(interval: str) -> int:
    normalized = str(interval or "1m").strip().lower()
    if normalized in ("1m", "1"):
        return 60
    if normalized in ("5m", "5"):
        return 300
    if normalized in ("15m", "15"):
        return 900
    if normalized in ("1h", "60m", "60"):
        return 3600
    return 60


def _reference_interval(ref_exchange: str, interval: str) -> str:
    normalized = str(interval or "1m").strip().lower()
    if ref_exchange == "bybit":
        if normalized in ("1m", "1"):
            return "1"
        if normalized in ("5m", "5"):
            return "5"
        if normalized in ("15m", "15"):
            return "15"
        if normalized in ("1h", "60m", "60"):
            return "60"
        return normalized
    return normalized


def _is_symbol_missing_error(exc: MarketDataError) -> bool:
    if exc.code == "SYMBOL_NOT_FOUND":
        return True
    return exc.status_code in (400, 404)


def _raw_quote_valid(quote: Optional[VenueQuoteSnapshot]) -> bool:
    if quote is None:
        return False
    bid = quote.bid_raw
    ask = quote.ask_raw
    try:
        return (
            bid.is_finite()
            and ask.is_finite()
            and bid > 0
            and ask > bid
        )
    except AttributeError:
        return False


def evaluate_synchronized_quotes(
    ref_quote: Optional[VenueQuoteSnapshot],
    exec_quote: Optional[VenueQuoteSnapshot],
    reference_exchange: Optional[str],
    reference_symbol: Optional[str],
    execution_exchange: str,
    execution_symbol: str,
    price_scale: Decimal = Decimal("1"),
    max_ref_age_ms: int = 2000,
    max_exec_age_ms: int = 1500,
    max_skew_ms: int = 1000,
    basis_threshold_pct: Decimal = Decimal("0.08"),
    require_reliable_timestamps: bool = False,
) -> SynchronizedQuoteResult:
    """Pure synchronized quote evaluation with Decimal-exact thresholds."""
    try:
        scale = price_scale if isinstance(price_scale, Decimal) else Decimal(str(price_scale))
    except (InvalidOperation, ValueError, TypeError):
        scale = Decimal("0")
    threshold = (
        basis_threshold_pct
        if isinstance(basis_threshold_pct, Decimal)
        else Decimal(str(basis_threshold_pct))
    )
    exec_mid_raw = exec_quote.mid_raw if exec_quote is not None else None
    spread_pct_raw = exec_quote.spread_pct_raw if exec_quote is not None else None
    spread_ticks = exec_quote.spread_ticks if exec_quote is not None else None
    ref_mid_scaled: Optional[Decimal] = None
    signed_basis_pct: Optional[Decimal] = None
    abs_basis_pct: Optional[Decimal] = None
    quote_time_skew_ms: Optional[int] = None

    def build(
        status: str,
        reject_reason: Optional[str],
        *,
        ref_scaled: Optional[Decimal] = None,
        signed: Optional[Decimal] = None,
        absolute: Optional[Decimal] = None,
        skew: Optional[int] = None,
    ) -> SynchronizedQuoteResult:
        return SynchronizedQuoteResult(
            status=status,
            reject_reason=reject_reason,
            reference_exchange=reference_exchange,
            reference_symbol=reference_symbol,
            execution_exchange=execution_exchange,
            execution_symbol=execution_symbol,
            price_scale=scale,
            ref_quote=ref_quote,
            exec_quote=exec_quote,
            ref_mid_scaled=ref_scaled,
            exec_mid_raw=exec_mid_raw,
            signed_basis_pct=signed,
            abs_basis_pct=absolute,
            spread_pct_raw=spread_pct_raw,
            spread_ticks=spread_ticks,
            quote_time_skew_ms=skew,
            basis_threshold_pct=threshold,
        )

    # a) price scale must be positive and finite.
    if not scale.is_finite() or scale <= 0:
        return build(REJECT_INVALID_PRICE_SCALE, REJECT_INVALID_PRICE_SCALE)

    # b) execution quote validation.
    if not _raw_quote_valid(exec_quote):
        return build(REJECT_INVALID_EXECUTION_QUOTE, REJECT_INVALID_EXECUTION_QUOTE)
    assert exec_quote is not None
    if (
        exec_quote.bid_ticks is not None
        and exec_quote.ask_ticks is not None
        and exec_quote.ask_ticks < exec_quote.bid_ticks
    ):
        return build(REJECT_INVALID_EXECUTION_QUOTE, REJECT_INVALID_EXECUTION_QUOTE)
    if require_reliable_timestamps and exec_quote.timestamp_reliability == TS_UNKNOWN:
        return build(REJECT_STALE_EXECUTION_QUOTE, REJECT_STALE_EXECUTION_QUOTE)
    if exec_quote.quote_age_ms > max_exec_age_ms:
        return build(REJECT_STALE_EXECUTION_QUOTE, REJECT_STALE_EXECUTION_QUOTE)

    # c) reference quote availability.
    if ref_quote is None:
        if reference_exchange is None:
            return build(SYNC_REFERENCE_UNAVAILABLE, None)
        return build(REJECT_INVALID_REFERENCE_QUOTE, REJECT_INVALID_REFERENCE_QUOTE)

    # d) reference quote validation.
    if not _raw_quote_valid(ref_quote):
        return build(REJECT_INVALID_REFERENCE_QUOTE, REJECT_INVALID_REFERENCE_QUOTE)
    if require_reliable_timestamps and ref_quote.timestamp_reliability == TS_UNKNOWN:
        return build(REJECT_STALE_REFERENCE_QUOTE, REJECT_STALE_REFERENCE_QUOTE)
    if ref_quote.quote_age_ms > max_ref_age_ms:
        return build(REJECT_STALE_REFERENCE_QUOTE, REJECT_STALE_REFERENCE_QUOTE)

    # e) timestamp skew with honest uncertainty for unknown exchange timestamps.
    if (
        exec_quote.exchange_event_ts_ms is not None
        and ref_quote.exchange_event_ts_ms is not None
    ):
        quote_time_skew_ms = abs(
            exec_quote.exchange_event_ts_ms - ref_quote.exchange_event_ts_ms
        )
    else:
        ref_est = (
            ref_quote.exchange_event_ts_ms
            if ref_quote.exchange_event_ts_ms is not None
            else (ref_quote.request_sent_ts_ms + ref_quote.response_received_ts_ms) // 2
        )
        exec_est = (
            exec_quote.exchange_event_ts_ms
            if exec_quote.exchange_event_ts_ms is not None
            else (exec_quote.request_sent_ts_ms + exec_quote.response_received_ts_ms) // 2
        )
        uncertainty = (
            0
            if ref_quote.exchange_event_ts_ms is not None
            else ref_quote.network_rtt_ms // 2
        ) + (
            0
            if exec_quote.exchange_event_ts_ms is not None
            else exec_quote.network_rtt_ms // 2
        )
        quote_time_skew_ms = abs(exec_est - ref_est) + uncertainty
    if quote_time_skew_ms > max_skew_ms:
        return build(
            REJECT_QUOTE_TIME_SKEW,
            REJECT_QUOTE_TIME_SKEW,
            skew=quote_time_skew_ms,
        )

    # f) scale, mapping and basis strictly in Decimal.
    ref_mid_scaled = ref_quote.mid_raw * scale
    signed_basis_pct = ((exec_quote.mid_raw - ref_mid_scaled) / ref_mid_scaled) * Decimal("100")
    abs_basis_pct = abs(signed_basis_pct)
    scale_err = classify_scale_and_mapping(ref_mid_scaled, exec_quote.mid_raw)
    if scale_err is not None:
        return build(
            scale_err,
            scale_err,
            ref_scaled=ref_mid_scaled,
            signed=signed_basis_pct,
            absolute=abs_basis_pct,
            skew=quote_time_skew_ms,
        )
    if abs_basis_pct > threshold:
        return build(
            REJECT_VENUE_PRICE_DESYNC,
            REJECT_VENUE_PRICE_DESYNC,
            ref_scaled=ref_mid_scaled,
            signed=signed_basis_pct,
            absolute=abs_basis_pct,
            skew=quote_time_skew_ms,
        )
    return build(
        SYNC_OK,
        None,
        ref_scaled=ref_mid_scaled,
        signed=signed_basis_pct,
        absolute=abs_basis_pct,
        skew=quote_time_skew_ms,
    )


def _venue_from_url(url: str) -> Optional[str]:
    text = str(url or "").lower()
    for venue in _HEALTH_VENUES:
        if venue in text:
            return venue
    return None


def _percentile_value(values: Sequence[float], pct: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * float(pct) / 100.0
    lower = int(rank)
    upper = min(len(ordered) - 1, lower + 1)
    if lower == upper:
        return ordered[lower]
    weight = rank - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * weight


def reevaluate_synchronized_quote_at(
    sync_result: SynchronizedQuoteResult,
    *,
    eval_now_ms: int,
    max_ref_age_ms: int = 2000,
    max_exec_age_ms: int = 1500,
    max_skew_ms: int = 1000,
    basis_threshold_pct: Optional[Decimal] = None,
    require_reliable_timestamps: bool = False,
    max_future_drift_ms: int = 2000,
) -> SynchronizedQuoteResult:
    """Re-evaluate an already fetched SynchronizedQuoteResult at a later decision time.

    Recomputes quote_age_ms for both ref_quote and exec_quote against ``eval_now_ms``
    (preserving exchange_event_ts_ms or conservative request_sent_ts_ms intervals)
    and re-runs ``evaluate_synchronized_quotes`` with identical thresholds.
    """
    now_ms = int(eval_now_ms)
    threshold = (
        basis_threshold_pct
        if basis_threshold_pct is not None
        else sync_result.basis_threshold_pct
    )

    def _reage(snap: Optional[VenueQuoteSnapshot]) -> Optional[VenueQuoteSnapshot]:
        if snap is None:
            return None
        if snap.exchange_event_ts_ms is not None:
            raw_age = now_ms - int(snap.exchange_event_ts_ms)
            if raw_age < -int(max_future_drift_ms):
                return None
            age_ms = 0 if raw_age < 0 else raw_age
            offset_ms: Optional[int] = raw_age
            exchange_age_ms: Optional[int] = (
                age_ms if snap.timestamp_reliability != TS_UNKNOWN else None
            )
        else:
            age_ms = max(0, now_ms - int(snap.request_sent_ts_ms))
            offset_ms = None
            exchange_age_ms = None
        local_receipt_age = max(0, now_ms - int(snap.response_received_ts_ms))
        return VenueQuoteSnapshot(
            venue=snap.venue,
            symbol=snap.symbol,
            api_symbol=snap.api_symbol,
            bid_raw=snap.bid_raw,
            ask_raw=snap.ask_raw,
            mid_raw=snap.mid_raw,
            spread_pct_raw=snap.spread_pct_raw,
            bid_ticks=snap.bid_ticks,
            ask_ticks=snap.ask_ticks,
            spread_ticks=snap.spread_ticks,
            exchange_event_ts_ms=snap.exchange_event_ts_ms,
            request_sent_ts_ms=snap.request_sent_ts_ms,
            response_received_ts_ms=snap.response_received_ts_ms,
            network_rtt_ms=snap.network_rtt_ms,
            quote_age_ms=age_ms,
            clock_offset_ms=offset_ms,
            timestamp_source=snap.timestamp_source,
            timestamp_reliability=snap.timestamp_reliability,
            local_receipt_age_ms=local_receipt_age,
            exchange_quote_age_ms=exchange_age_ms,
            clock_uncertainty_ms=(
                snap.network_rtt_ms if exchange_age_ms is None else max(0, snap.network_rtt_ms // 2)
            ),
        )

    if sync_result.status != SYNC_OK and sync_result.exec_quote is None:
        return sync_result
    reaged_ref = _reage(sync_result.ref_quote)
    reaged_exec = _reage(sync_result.exec_quote)
    res = evaluate_synchronized_quotes(
        ref_quote=reaged_ref,
        exec_quote=reaged_exec,
        reference_exchange=sync_result.reference_exchange,
        reference_symbol=sync_result.reference_symbol,
        execution_exchange=sync_result.execution_exchange,
        execution_symbol=sync_result.execution_symbol,
        price_scale=sync_result.price_scale,
        max_ref_age_ms=max_ref_age_ms,
        max_exec_age_ms=max_exec_age_ms,
        max_skew_ms=max_skew_ms,
        basis_threshold_pct=threshold,
        require_reliable_timestamps=require_reliable_timestamps,
    )
    # Preserve SYNC_OK for execution-only synthetic quotes (no reference exchange
    # configured) when the execution quote itself passed all re-aged checks.
    if (
        sync_result.status == SYNC_OK
        and sync_result.ref_quote is None
        and sync_result.reference_exchange is None
        and res.status == SYNC_REFERENCE_UNAVAILABLE
        and res.reject_reason is None
    ):
        return SynchronizedQuoteResult(
            status=SYNC_OK,
            reject_reason=None,
            reference_exchange=res.reference_exchange,
            reference_symbol=res.reference_symbol,
            execution_exchange=res.execution_exchange,
            execution_symbol=res.execution_symbol,
            price_scale=res.price_scale,
            ref_quote=res.ref_quote,
            exec_quote=res.exec_quote,
            ref_mid_scaled=sync_result.ref_mid_scaled,
            exec_mid_raw=res.exec_mid_raw,
            signed_basis_pct=sync_result.signed_basis_pct,
            abs_basis_pct=sync_result.abs_basis_pct,
            spread_pct_raw=res.spread_pct_raw,
            spread_ticks=res.spread_ticks,
            quote_time_skew_ms=res.quote_time_skew_ms,
            basis_threshold_pct=res.basis_threshold_pct,
        )
    return res


class APCMarketDataProvider:
    """Public market-data access for APC: contract specs, closed 1m candles, best quote."""

    def __init__(
        self,
        timeout_sec: float = 4.5,
        spec_ttl_sec: int = 3600,
        http_client: Optional[httpx.Client] = None,
        monitor_http_client: Optional[httpx.Client] = None,
        clock_ms_fn: Optional[Callable[[], int]] = None,
        monotonic_fn: Optional[Callable[[], float]] = None,
    ) -> None:
        self.timeout_sec = float(timeout_sec)
        self.spec_ttl_sec = int(spec_ttl_sec)
        self._http_client = http_client
        self._monitor_http_client = monitor_http_client
        self._owned_client: Optional[httpx.Client] = None
        self._owned_monitor_client: Optional[httpx.Client] = None
        self._cache: dict[tuple[str, str], ContractMeta] = {}
        self._missing_meta_cache: dict[tuple[str, str], tuple[int, str]] = {}
        self._bingx_contracts_cache: Optional[tuple[int, list[dict[str, Any]]]] = None
        self._binance_contracts_cache: Optional[tuple[int, list[dict[str, Any]]]] = None
        self._bybit_contracts_cache: Optional[tuple[int, list[dict[str, Any]]]] = None
        self._lock = threading.Lock()
        self._has_custom_clock = clock_ms_fn is not None
        self._clock_ms = (
            clock_ms_fn
            if clock_ms_fn is not None
            else (lambda: time.time_ns() // 1_000_000)
        )
        self._monotonic = monotonic_fn if monotonic_fn is not None else time.monotonic
        self._executor_lock = threading.Lock()
        self._quote_executor: Optional[ThreadPoolExecutor] = None
        # Negative cache / circuit breaker for public reference feeds.
        self._reference_down_until: dict[str, int] = {}
        self._reference_symbol_cache: dict[tuple[str, str], tuple[int, str, Decimal]] = {}
        self._ref_symbol_cache = self._reference_symbol_cache
        self._oi_cache: dict[str, tuple[int, Optional[float]]] = {}
        self._ticker_stats_cache: dict[tuple[str, str], tuple[int, Optional[dict[str, Any]]]] = {}
        self._candles_1h_cache: dict[tuple[str, str], tuple[int, list[Candle]]] = {}
        # Thread-safe ring buffer of REST request telemetry per venue.
        self._telemetry_lock = threading.Lock()
        self._http_telemetry: dict[str, deque[tuple[int, int, bool, Optional[str]]]] = {
            venue: deque(maxlen=200) for venue in _HEALTH_VENUES
        }

    def _record_http_telemetry(
        self,
        venue: Optional[str],
        *,
        ts_ms: int,
        rtt_ms: int,
        ok: bool,
        error_code: Optional[str],
    ) -> None:
        if venue not in _HEALTH_VENUES:
            return
        with self._telemetry_lock:
            self._http_telemetry[venue].append(
                (int(ts_ms), max(0, int(rtt_ms)), bool(ok), error_code)
            )

    def get_exchange_health_metrics(
        self,
        now_ms: Optional[int] = None,
        window_sec: int = 3600,
    ) -> dict[str, dict[str, Any]]:
        """Return real REST latency/error health per venue (no invented numbers)."""
        now = int(now_ms) if now_ms is not None else int(self._clock_ms())
        cutoff = now - max(0, int(window_sec)) * 1000
        now_sec = now // 1000
        result: dict[str, dict[str, Any]] = {}
        with self._telemetry_lock:
            all_buffers = {
                venue: list(self._http_telemetry.get(venue, ()))
                for venue in _HEALTH_VENUES
            }
            capacities = {
                venue: int(self._http_telemetry[venue].maxlen or 200)
                for venue in _HEALTH_VENUES
            }
        with self._lock:
            down_until = {k: int(v) for k, v in self._reference_down_until.items()}
        for venue in _HEALTH_VENUES:
            all_samples = all_buffers[venue]
            buf_cap = capacities[venue]
            venue_samples = [
                sample for sample in all_samples if int(sample[0]) >= cutoff
            ]
            ok_samples = [sample for sample in venue_samples if sample[2]]
            ok_rtts = [float(sample[1]) for sample in ok_samples]
            last_sample = venue_samples[-1] if venue_samples else None
            oldest_window_sample = venue_samples[0] if venue_samples else None
            oldest_buf_sample = all_samples[0] if all_samples else None
            coverage_sec = (
                max(0, (now - int(oldest_window_sample[0])) // 1000)
                if oldest_window_sample is not None
                else 0
            )
            buffer_saturated = bool(
                len(all_samples) >= buf_cap
                and oldest_buf_sample is not None
                and int(oldest_buf_sample[0]) >= cutoff
            )
            last_error = next(
                (sample[3] for sample in reversed(venue_samples) if not sample[2] and sample[3]),
                None,
            )
            until = down_until.get(venue, 0)
            remaining = max(0, until - now_sec) if until > now_sec else 0
            sample_count = len(venue_samples)
            result[venue] = {
                "samples": sample_count,
                "sample_count": sample_count,
                "ok_count": len(ok_samples),
                "error_count": sample_count - len(ok_samples),
                "last_rtt_ms": int(last_sample[1]) if last_sample is not None else None,
                "median_rtt_ms": (
                    float(statistics.median(ok_rtts)) if ok_rtts else None
                ),
                "p95_rtt_ms": _percentile_value(ok_rtts, 95.0),
                "circuit_open": bool(remaining > 0),
                "circuit_remaining_sec": int(remaining),
                "last_error_code": last_error,
                "coverage_sec": int(coverage_sec),
                "buffer_capacity": int(buf_cap),
                "buffer_saturated": buffer_saturated,
            }
        return result

    def _resolve_post_io_now_ms(
        self,
        explicit_now_ms: Optional[int],
        *,
        clock_before_ms: int,
        clock_after_ms: int,
        received_timestamps_ms: Sequence[Optional[int]] = (),
    ) -> int:
        """Compute common post-I/O evaluation time without mixing wall/test epochs."""
        valid_received = [
            int(ts) for ts in received_timestamps_ms if ts is not None and int(ts) > 0
        ]
        if explicit_now_ms is None:
            return max([int(clock_after_ms), *valid_received])
        base_ms = int(explicit_now_ms)
        elapsed_ms = max(0, int(clock_after_ms) - int(clock_before_ms))
        candidates = [base_ms, base_ms + elapsed_ms]
        epoch_window_ms = 86_400_000
        if (
            self._has_custom_clock
            and abs(int(clock_after_ms) - base_ms) <= epoch_window_ms
        ):
            candidates.append(int(clock_after_ms))
        for r_ts in valid_received:
            if abs(r_ts - base_ms) <= epoch_window_ms:
                candidates.append(r_ts)
        return max(candidates)

    def _get_quote_executor(self) -> ThreadPoolExecutor:
        with self._executor_lock:
            executor = self._quote_executor
            if executor is None:
                executor = ThreadPoolExecutor(
                    max_workers=4,
                    thread_name_prefix="apc-quote",
                )
                self._quote_executor = executor
            return executor

    @staticmethod
    def _exchange(exchange: str) -> str:
        ex = str(exchange or "").strip().lower()
        if ex not in SUPPORTED_EXCHANGES:
            raise MarketDataError("UNSUPPORTED_EXCHANGE", f"Unsupported exchange: {exchange!r}.")
        return ex

    @staticmethod
    def _execution_or_reference_exchange(exchange: str) -> str:
        ex = str(exchange or "").strip().lower()
        if ex not in EXECUTION_CAPABLE_EXCHANGES:
            raise MarketDataError("UNSUPPORTED_EXCHANGE", f"Unsupported exchange: {exchange!r}.")
        return ex

    @staticmethod
    def _now(now_ts: Optional[int]) -> int:
        return int(now_ts) if now_ts is not None else int(time.time())

    @staticmethod
    def _api_symbol(exchange: str, compact: str) -> str:
        base, quote = _split_pair(compact)
        if exchange == "bingx":
            return f"{base}-{quote}"
        return compact

    def _get_owned_client(self) -> httpx.Client:
        with self._lock:
            if self._owned_client is None or self._owned_client.is_closed:
                self._owned_client = httpx.Client(
                    timeout=self.timeout_sec, follow_redirects=True
                )
            return self._owned_client

    def _get_owned_monitor_client(self) -> httpx.Client:
        with self._lock:
            if self._owned_monitor_client is None or self._owned_monitor_client.is_closed:
                self._owned_monitor_client = httpx.Client(
                    timeout=self.timeout_sec,
                    follow_redirects=True,
                    limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
                )
            return self._owned_monitor_client

    @contextmanager
    def _client(self, *, priority: str = "default") -> Iterator[httpx.Client]:
        if priority == "monitor":
            if self._monitor_http_client is not None:
                yield self._monitor_http_client
                return
            if self._http_client is not None:
                yield self._http_client
                return
            yield self._get_owned_monitor_client()
            return
        if self._http_client is not None:
            yield self._http_client
            return
        yield self._get_owned_client()

    def close(self) -> None:
        with self._executor_lock:
            executor = self._quote_executor
            self._quote_executor = None
        if executor is not None:
            executor.shutdown(wait=True)
        with self._lock:
            owned = self._owned_client
            self._owned_client = None
            owned_mon = self._owned_monitor_client
            self._owned_monitor_client = None
        clients = [owned, owned_mon, self._http_client, self._monitor_http_client]
        for client in clients:
            if client is None:
                continue
            try:
                if not client.is_closed:
                    client.close()
            except Exception:
                pass

    def __enter__(self) -> "APCMarketDataProvider":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False

    def _get_json(
        self,
        client: httpx.Client,
        url: str,
        params: Optional[dict[str, Any]] = None,
    ) -> Any:
        venue = _venue_from_url(url)
        started_ms = int(self._clock_ms())
        error_code: Optional[str] = None
        ok = False
        try:
            response = client.get(url, params=params, headers=_HEADERS)
            if response.status_code >= 400:
                detail_code: Any = None
                detail_msg = ""
                try:
                    body = response.json()
                    if isinstance(body, dict):
                        detail_code = body.get("code", body.get("retCode"))
                        detail_msg = str(body.get("msg") or body.get("retMsg") or body.get("message") or "")
                except Exception:
                    detail_code = None
                code = "EXCHANGE_HTTP_ERROR"
                if detail_code in (-1121, "-1121", 10001, "10001", "10002", 10002) or (
                    "invalid symbol" in detail_msg.lower()
                    or "symbol not" in detail_msg.lower()
                    or "parameter 'symbol' is invalid" in detail_msg.lower()
                    or "symbol is invalid" in detail_msg.lower()
                ):
                    code = "SYMBOL_NOT_FOUND"
                error_code = code
                raise MarketDataError(
                    code,
                    f"HTTP {response.status_code} for {url}" + (f": {detail_msg}" if detail_msg else ""),
                    status_code=response.status_code,
                )
            try:
                payload = response.json()
                ok = True
                return payload
            except Exception as exc:
                error_code = "INVALID_EXCHANGE_PAYLOAD"
                raise MarketDataError(
                    "INVALID_EXCHANGE_PAYLOAD",
                    f"Invalid JSON response from {url}",
                ) from exc
        except MarketDataError as exc:
            error_code = str(exc.code or error_code or "MARKET_DATA_ERROR")
            raise
        except httpx.TimeoutException as exc:
            error_code = "EXCHANGE_HTTP_ERROR"
            raise MarketDataError("EXCHANGE_HTTP_ERROR", f"Timeout requesting {url}") from exc
        except httpx.HTTPError as exc:
            error_code = "EXCHANGE_HTTP_ERROR"
            raise MarketDataError(
                "EXCHANGE_HTTP_ERROR",
                f"HTTP error requesting {url}: {type(exc).__name__}",
            ) from exc
        except Exception as exc:
            error_code = "EXCHANGE_HTTP_ERROR"
            raise MarketDataError(
                "EXCHANGE_HTTP_ERROR",
                f"Request failed for {url}: {type(exc).__name__}",
            ) from exc
        finally:
            finished_ms = int(self._clock_ms())
            self._record_http_telemetry(
                venue,
                ts_ms=finished_ms,
                rtt_ms=finished_ms - started_ms,
                ok=ok,
                error_code=None if ok else (error_code or "UNKNOWN_ERROR"),
            )

    def get_contract_meta(
        self,
        exchange: str,
        symbol: str,
        now_ts: Optional[int] = None,
    ) -> ContractMeta:
        ex = self._execution_or_reference_exchange(exchange)
        compact = _normalize_symbol(symbol)
        now = self._now(now_ts)
        cache_key = (ex, compact)
        missing_ttl = min(self.spec_ttl_sec, 1800)
        with self._lock:
            cached = self._cache.get(cache_key)
            if cached is not None and now - cached.fetched_ts < self.spec_ttl_sec:
                return cached
            missing = self._missing_meta_cache.get(cache_key)
            if missing is not None and now - missing[0] < missing_ttl:
                raise MarketDataError("SYMBOL_NOT_FOUND", missing[1])
        try:
            with self._client() as client:
                meta = self._fetch_contract_meta(client, ex, compact, now)
        except MarketDataError as exc:
            err_lower = str(exc).lower()
            if exc.code == "SYMBOL_NOT_FOUND" or (
                "not allowed to trade" in err_lower or "code=20015" in err_lower
            ):
                with self._lock:
                    self._missing_meta_cache[cache_key] = (now, str(exc))
            raise
        with self._lock:
            self._missing_meta_cache.pop(cache_key, None)
            self._cache[cache_key] = meta
        return meta

    def _fetch_contract_meta(
        self,
        client: httpx.Client,
        exchange: str,
        compact: str,
        now: int,
    ) -> ContractMeta:
        if exchange == "bingx":
            rows: Optional[list[dict[str, Any]]] = None
            with self._lock:
                cached_bingx = self._bingx_contracts_cache
                if cached_bingx is not None and now - cached_bingx[0] < self.spec_ttl_sec:
                    rows = cached_bingx[1]
            if rows is None:
                payload = self._get_json(client, BINGX_CONTRACTS_URL)
                _check_error_code(payload)
                rows = _rows_from_payload(payload, keys=_SPEC_KEYS)
                with self._lock:
                    self._bingx_contracts_cache = (now, rows)
        elif exchange == "binance":
            rows = None
            with self._lock:
                cached_binance = self._binance_contracts_cache
                if cached_binance is not None and now - cached_binance[0] < self.spec_ttl_sec:
                    rows = cached_binance[1]
            if rows is None:
                payload = self._get_json(client, BINANCE_EXCHANGE_INFO_URL)
                _check_error_code(payload)
                raw_syms = payload.get("symbols") if isinstance(payload, dict) else []
                parsed_rows: list[dict[str, Any]] = []
                if isinstance(raw_syms, list):
                    for item in raw_syms:
                        if not isinstance(item, dict) or not item.get("symbol"):
                            continue
                        status = str(item.get("status") or "").upper()
                        if status and status != "TRADING":
                            continue
                        ctype = str(item.get("contractType") or "").upper()
                        if ctype and ctype != "PERPETUAL":
                            continue
                        flat: dict[str, Any] = {
                            "symbol": item["symbol"],
                            "pricePrecision": item.get("pricePrecision"),
                            "quantityPrecision": item.get("quantityPrecision"),
                        }
                        for flt in item.get("filters") or ():
                            if not isinstance(flt, dict):
                                continue
                            ftype = str(flt.get("filterType") or "").upper()
                            if ftype == "PRICE_FILTER" and flt.get("tickSize") is not None:
                                flat["tickSize"] = flt["tickSize"]
                            elif ftype == "LOT_SIZE":
                                if flt.get("stepSize") is not None:
                                    flat["stepSize"] = flt["stepSize"]
                                if flt.get("minQty") is not None:
                                    flat["minQty"] = flt["minQty"]
                            elif ftype == "MIN_NOTIONAL" and flt.get("notional") is not None:
                                flat["minNotional"] = flt["notional"]
                        parsed_rows.append(flat)
                rows = parsed_rows
                with self._lock:
                    self._binance_contracts_cache = (now, rows)
        elif exchange == "bybit":
            rows = None
            with self._lock:
                cached_bybit = self._bybit_contracts_cache
                if cached_bybit is not None and now - cached_bybit[0] < self.spec_ttl_sec:
                    rows = cached_bybit[1]
            if rows is None:
                parsed_rows = []
                cursor = ""
                for _ in range(5):
                    params: dict[str, Any] = {"category": "linear", "limit": 1000}
                    if cursor:
                        params["cursor"] = cursor
                    payload = self._get_json(client, BYBIT_INSTRUMENTS_URL, params)
                    _check_error_code(payload)
                    result = payload.get("result") if isinstance(payload, dict) else None
                    items = result.get("list") if isinstance(result, dict) else []
                    if isinstance(items, list):
                        for item in items:
                            if not isinstance(item, dict) or not item.get("symbol"):
                                continue
                            status = str(item.get("status") or "").lower()
                            if status and status != "trading":
                                continue
                            pf = item.get("priceFilter") if isinstance(item.get("priceFilter"), dict) else {}
                            lf = item.get("lotSizeFilter") if isinstance(item.get("lotSizeFilter"), dict) else {}
                            parsed_rows.append(
                                {
                                    "symbol": item["symbol"],
                                    "tickSize": pf.get("tickSize"),
                                    "qtyStep": lf.get("qtyStep"),
                                    "minOrderQty": lf.get("minOrderQty"),
                                    "minNotionalValue": lf.get("minNotionalValue"),
                                }
                            )
                    cursor = str(result.get("nextPageCursor") or "").strip() if isinstance(result, dict) else ""
                    if not cursor:
                        break
                rows = parsed_rows
                with self._lock:
                    self._bybit_contracts_cache = (now, rows)
        elif exchange == "weex":
            payload = self._get_json(
                client, WEEX_EXCHANGE_INFO_URL, {"symbol": compact}
            )
            _check_error_code(payload)
            rows = _rows_from_payload(payload, keys=_SPEC_KEYS)
        else:
            payload = self._get_json(
                client, BITUNIX_TRADING_PAIRS_URL, {"symbols": compact}
            )
            _check_error_code(payload)
            rows = _rows_from_payload(payload, keys=_SPEC_KEYS)
        row: Optional[dict[str, Any]] = None
        for candidate in rows:
            raw = _pick(candidate, ("symbol", "contractCode", "symbolName", "pair"))
            if raw is None:
                continue
            try:
                matches = _normalize_symbol(raw) == compact
            except MarketDataError:
                matches = False
            if matches:
                row = candidate
                break
        if row is None:
            raise MarketDataError(
                "SYMBOL_NOT_FOUND",
                f"{compact} not found in {exchange} contract specification.",
            )
        tick_size = _extract_tick_size(row)
        if tick_size is None:
            raise MarketDataError(
                "MISSING_CONTRACT_SPEC",
                f"{compact} on {exchange} has no tick size or price precision.",
            )
        raw_symbol_value = _pick(row, ("symbol", "contractCode", "symbolName", "pair"))
        raw_symbol = (
            str(raw_symbol_value).strip()
            if raw_symbol_value is not None and str(raw_symbol_value).strip()
            else self._api_symbol(exchange, compact)
        )
        qty_step = _extract_qty_step(row)
        min_qty = _extract_min_qty(row)
        return ContractMeta(
            exchange=exchange,
            symbol=compact,
            raw_symbol=raw_symbol,
            tick_size=tick_size,
            fetched_ts=now,
            qty_step=qty_step if qty_step is not None else Decimal("0.0001"),
            min_qty=min_qty if min_qty is not None else Decimal("0.0001"),
            min_notional=_extract_min_notional(row),
            contract_multiplier=_extract_contract_multiplier(row),
        )

    def _fetch_1m_candles(
        self,
        exchange: str,
        symbol: str,
        limit: int,
        cutoff_sec: int,
        now_sec: int,
    ) -> tuple[ContractMeta, list[Candle]]:
        ex = self._exchange(exchange)
        meta = self.get_contract_meta(ex, symbol, now_ts=now_sec)
        lim = int(limit)
        request_limit = max(0, lim) + 2
        with self._client() as client:
            raw_rows = self._fetch_kline_rows(client, ex, meta, request_limit)
        candles_by_ts: dict[int, Candle] = {}
        for row in raw_rows:
            parsed = _parse_kline_row(row, meta.tick_size)
            if parsed is None:
                continue
            close_ts, o, h, l, c, volume = parsed
            if close_ts > cutoff_sec:
                continue
            candles_by_ts[close_ts] = Candle(
                ts=close_ts, open=o, high=h, low=l, close=c, volume=volume
            )
        ordered = [candles_by_ts[ts] for ts in sorted(candles_by_ts)]
        if lim <= 0:
            return meta, []
        return meta, ordered[-lim:]

    def fetch_closed_1m_candles(
        self,
        exchange: str,
        symbol: str,
        limit: int = 26,
        now_ts: Optional[int] = None,
    ) -> tuple[ContractMeta, list[Candle]]:
        now_sec = self._now(now_ts)
        return self._fetch_1m_candles(
            exchange, symbol, limit, cutoff_sec=now_sec, now_sec=now_sec
        )

    def fetch_recent_1m_candles(
        self,
        exchange: str,
        symbol: str,
        limit: int = 5,
        include_open: bool = True,
        now_ts: Optional[int] = None,
    ) -> tuple[ContractMeta, list[Candle]]:
        """Fetch recent 1m candles, optionally including the forming candle.

        The forming candle has ``close_ts == now_sec + 60``. Closed candles keep
        ``close_ts <= now_sec`` for trailing/audit logic.
        """
        now_sec = self._now(now_ts)
        cutoff = now_sec + 60 if include_open else now_sec
        return self._fetch_1m_candles(
            exchange, symbol, limit, cutoff_sec=cutoff, now_sec=now_sec
        )

    def _fetch_kline_rows(
        self,
        client: httpx.Client,
        exchange: str,
        meta: ContractMeta,
        request_limit: int,
        interval: str = "1m",
    ) -> list[Any]:
        if exchange == "binance":
            payload = self._get_json(
                client, BINANCE_BOOK_TICKER_URL, {"symbol": meta.raw_symbol}
            )
            _check_error_code(payload)
            if isinstance(payload, dict) and _extract_bid_ask_from_row(payload) is not None:
                return payload, _pick(payload, _TIMESTAMP_KEYS)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
            row = _select_symbol_row(rows, meta.symbol)
            if row is None:
                return {}, None
            return row, _pick(row, _TIMESTAMP_KEYS)

        if exchange == "bybit":
            payload = self._get_json(
                client,
                BYBIT_TICKERS_URL,
                {"category": "linear", "symbol": meta.raw_symbol},
            )
            _check_error_code(payload)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
            row = _select_symbol_row(rows, meta.symbol)
            if row is None:
                return {}, None
            ts = _pick(row, _TIMESTAMP_KEYS)
            if ts is None and isinstance(payload, dict):
                ts = _pick(payload, _PAYLOAD_SERVER_TS_KEYS)
            return row, ts

        if exchange == "weex":
            base, quote = _split_pair(meta.symbol)
            candidates: list[str] = []
            for cand in (meta.raw_symbol, meta.symbol, f"cmt_{base.lower()}{quote.lower()}"):
                if cand and cand not in candidates:
                    candidates.append(cand)
            last_error: Optional[MarketDataError] = None
            for cand in candidates:
                try:
                    payload = self._get_json(
                        client,
                        WEEX_KLINES_URL,
                        {"symbol": cand, "interval": interval, "limit": request_limit},
                    )
                    _check_error_code(payload)
                    return _kline_rows_from_payload(payload)
                except MarketDataError as exc:
                    last_error = exc
            if last_error is not None:
                raise last_error
            return []
        if exchange == "bingx":
            base, quote = _split_pair(meta.symbol)
            params = {
                "symbol": f"{base}-{quote}",
                "interval": interval,
                "limit": request_limit,
            }
            last_error = None
            for url in (BINGX_KLINES_URL, BINGX_KLINES_V3_URL):
                try:
                    payload = self._get_json(client, url, params)
                    _check_error_code(payload)
                    rows = _kline_rows_from_payload(payload)
                    if rows:
                        return rows
                except MarketDataError as exc:
                    last_error = exc
            if last_error is not None:
                raise last_error
            return []
        payload = self._get_json(
            client,
            BITUNIX_KLINES_URL,
            {"symbol": meta.symbol, "interval": interval, "limit": request_limit},
        )
        _check_error_code(payload)
        return _kline_rows_from_payload(payload)

    # ------------------------------------------------------------------
    # Reference feed, coin OI, 24h stats, 1H candles and batch tickers
    # ------------------------------------------------------------------

    def _reference_available(self, name: str, now: int) -> bool:
        with self._lock:
            return int(self._reference_down_until.get(name, 0)) <= int(now)

    def _mark_reference_down(self, name: str, now: int) -> None:
        until = int(now) + _REFERENCE_BREAKER_SEC
        with self._lock:
            self._reference_down_until[name] = max(
                int(self._reference_down_until.get(name, 0)), until
            )

    def _trip_reference_breaker_if_needed(
        self, name: str, exc: MarketDataError, now: int
    ) -> bool:
        if not isinstance(exc, MarketDataError):
            return False
        if exc.status_code in _REFERENCE_BREAKER_STATUSES:
            self._mark_reference_down(name, now)
            return True
        if exc.status_code is None:
            msg = str(exc.message or "").lower()
            if "timeout" in msg or "http error requesting" in msg or "request failed" in msg:
                self._mark_reference_down(name, now)
                return True
        return False

    def _candles_from_rows(
        self,
        rows: list[Any],
        tick_size: Decimal,
        cutoff_sec: int,
        interval_sec: int,
        price_scale: Decimal,
        limit: int,
    ) -> list[Candle]:
        candles_by_ts: dict[int, Candle] = {}
        for row in rows or []:
            parsed = _parse_kline_row(
                row,
                tick_size,
                interval_sec=interval_sec,
                price_scale=price_scale,
            )
            if parsed is None:
                continue
            close_ts, o, h, l, c, volume = parsed
            if close_ts > int(cutoff_sec):
                continue
            candles_by_ts[close_ts] = Candle(
                ts=close_ts, open=o, high=h, low=l, close=c, volume=volume
            )
        ordered = [candles_by_ts[ts] for ts in sorted(candles_by_ts)]
        lim = int(limit)
        if lim <= 0:
            return []
        return ordered[-lim:]

    def _fetch_reference_klines_rows(
        self,
        client: httpx.Client,
        ref: str,
        ref_symbol: str,
        interval: str,
        request_limit: int,
    ) -> list[Any]:
        api_interval = _reference_interval(ref, interval)
        if ref == "binance":
            payload = self._get_json(
                client,
                BINANCE_KLINES_URL,
                {"symbol": ref_symbol, "interval": api_interval, "limit": request_limit},
            )
            if isinstance(payload, dict):
                _check_error_code(payload)
                return _kline_rows_from_payload(payload)
            return payload if isinstance(payload, list) else []
        payload = self._get_json(
            client,
            BYBIT_KLINES_URL,
            {
                "category": "linear",
                "symbol": ref_symbol,
                "interval": api_interval,
                "limit": request_limit,
            },
        )
        _check_bybit_payload(payload)
        return _kline_rows_from_payload(payload)

    def _fetch_reference_mid(
        self,
        client: httpx.Client,
        ref: str,
        ref_symbol: str,
        price_scale: Decimal,
    ) -> Optional[Decimal]:
        if ref == "binance":
            payload = self._get_json(
                client, BINANCE_BOOK_TICKER_URL, {"symbol": ref_symbol}
            )
            if isinstance(payload, dict):
                _check_error_code(payload)
            rows = [payload] if isinstance(payload, dict) else _rows_from_payload(
                payload, keys=_QUOTE_KEYS
            )
        else:
            payload = self._get_json(
                client,
                BYBIT_TICKERS_URL,
                {"category": "linear", "symbol": ref_symbol},
            )
            _check_bybit_payload(payload)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
        row: Optional[dict[str, Any]] = None
        for item in rows:
            if not isinstance(item, dict):
                continue
            raw = _pick(item, ("symbol", "contractCode", "symbolName", "pair"))
            if raw is None or str(raw).strip().upper() == str(ref_symbol).upper():
                row = item
                break
        if row is None and rows:
            row = rows[0]
        if row is None:
            return None
        pair = _extract_bid_ask_from_row(row)
        if pair is None:
            return None
        bid, ask = pair
        return ((bid + ask) / Decimal(2)) * price_scale

    def _fetch_reference_candles(
        self,
        client: httpx.Client,
        ref: str,
        compact: str,
        meta: ContractMeta,
        interval: str,
        limit: int,
        cutoff_sec: int,
        now: int,
        *,
        exec_price_hint: Optional[Decimal] = None,
    ) -> Optional[tuple[str, Decimal, list[Candle]]]:
        cached: Optional[tuple[int, str, Decimal]] = None
        with self._lock:
            cached = self._reference_symbol_cache.get((ref, compact))
        candidates: list[tuple[str, Decimal]] = []
        if cached is not None and now - int(cached[0]) < self.spec_ttl_sec:
            candidates.append((cached[1], cached[2]))
        for variant in _reference_variants(compact):
            if all(v[0] != variant[0] for v in candidates):
                candidates.append(variant)
        request_limit = max(0, int(limit)) + 2
        interval_sec = 3600 if str(interval).lower() in ("1h", "60m", "60") else 60
        inconsistent: Optional[tuple[str, Decimal, list[Candle]]] = None
        for ref_symbol, scale in candidates:
            try:
                rows = self._fetch_reference_klines_rows(
                    client, ref, ref_symbol, interval, request_limit
                )
            except MarketDataError as exc:
                if self._trip_reference_breaker_if_needed(ref, exc, now):
                    raise
                if _is_symbol_missing_error(exc):
                    continue
                raise
            candles = self._candles_from_rows(
                rows,
                meta.tick_size,
                cutoff_sec,
                interval_sec,
                scale,
                limit,
            )
            if not candles:
                continue
            if exec_price_hint is not None and exec_price_hint > 0:
                last_close_price = Decimal(candles[-1].close) * meta.tick_size
                if (
                    classify_scale_and_mapping(last_close_price, exec_price_hint)
                    is not None
                ):
                    if inconsistent is None:
                        inconsistent = (ref_symbol, scale, candles)
                    continue
            with self._lock:
                self._reference_symbol_cache[(ref, compact)] = (now, ref_symbol, scale)
            return ref_symbol, scale, candles
        return inconsistent

    def fetch_reference_1m_candles(
        self,
        exec_meta: ContractMeta,
        limit: int = 28,
        now_ts: Optional[int] = None,
        reference_exchanges: Sequence[str] = REFERENCE_EXCHANGES,
        preferred_reference: Optional[str] = None,
        strict_reference_continuity: bool = False,
        exec_price_hint: Optional[Decimal] = None,
        include_mid: bool = True,
    ) -> tuple[str, list[Candle], Optional[Decimal]]:
        now = self._now(now_ts)
        lim = int(limit)
        preferred = (
            str(preferred_reference).strip().lower()
            if preferred_reference is not None
            else None
        )
        if preferred == "":
            preferred = None
        refs = [
            str(item).strip().lower()
            for item in (reference_exchanges or ())
            if str(item).strip()
        ]
        strict_fixed = bool(strict_reference_continuity and preferred)
        if strict_fixed:
            refs = [preferred]
        elif preferred is not None:
            refs = [preferred] + [ref for ref in refs if ref != preferred]
        if refs:
            compact = _normalize_symbol(exec_meta.symbol)
            for ref in refs:
                if ref not in REFERENCE_EXCHANGES:
                    if strict_fixed:
                        raise MarketDataError(
                            "REFERENCE_CONTINUITY_BROKEN",
                            f"Preferred reference {preferred!r} is not a supported reference exchange.",
                        )
                    continue
                if not self._reference_available(ref, now):
                    if strict_fixed:
                        raise MarketDataError(
                            "REFERENCE_CONTINUITY_BROKEN",
                            f"Fixed reference {ref} is unavailable in circuit breaker.",
                        )
                    continue
                try:
                    with self._client() as client:
                        resolved = self._fetch_reference_candles(
                            client,
                            ref,
                            compact,
                            exec_meta,
                            "1m",
                            lim,
                            now,
                            now,
                            exec_price_hint=exec_price_hint,
                        )
                        if resolved is None:
                            if strict_fixed:
                                raise MarketDataError(
                                    "REFERENCE_CONTINUITY_BROKEN",
                                    f"Fixed reference {ref} returned no {compact} candles.",
                                )
                            continue
                        ref_symbol, scale, candles = resolved
                        mid: Optional[Decimal] = None
                        if include_mid:
                            try:
                                mid = self._fetch_reference_mid(
                                    client, ref, ref_symbol, scale
                                )
                            except MarketDataError as exc:
                                if self._trip_reference_breaker_if_needed(ref, exc, now):
                                    if strict_fixed:
                                        return ref, candles, None
                                    continue
                                mid = None
                        return ref, candles, mid
                except MarketDataError as exc:
                    self._trip_reference_breaker_if_needed(ref, exc, now)
                    if strict_fixed:
                        if exc.code == "REFERENCE_CONTINUITY_BROKEN":
                            raise
                        raise MarketDataError(
                            "REFERENCE_CONTINUITY_BROKEN",
                            f"Fixed reference {ref} failed: {exc.message}",
                        ) from exc
                    continue
                except Exception as exc:
                    if strict_fixed:
                        raise MarketDataError(
                            "REFERENCE_CONTINUITY_BROKEN",
                            f"Fixed reference {ref} failed: {type(exc).__name__}",
                        ) from exc
                    continue
        if strict_fixed:
            raise MarketDataError(
                "REFERENCE_CONTINUITY_BROKEN",
                f"Fixed reference {preferred} is unavailable.",
            )
        meta, candles = self.fetch_closed_1m_candles(
            exec_meta.exchange, exec_meta.symbol, limit=lim, now_ts=now
        )
        return meta.exchange, candles, None

    def _raw_candles_from_rows(
        self,
        rows: list[Any],
        cutoff_sec: int,
        limit: int,
        interval_sec: int = 60,
    ) -> list[RawCandle]:
        candles_by_ts: dict[int, RawCandle] = {}
        iv = max(60, int(interval_sec))
        for row in rows or []:
            parsed = _parse_raw_kline_row(row, interval_sec=iv)
            if parsed is None:
                continue
            if parsed.ts > int(cutoff_sec):
                continue
            candles_by_ts[parsed.ts] = parsed
        ordered = [candles_by_ts[ts] for ts in sorted(candles_by_ts)]
        lim = int(limit)
        if lim <= 0:
            return []
        return ordered[-lim:]

    def fetch_reference_raw_candles(
        self,
        symbol: str,
        *,
        interval: str = "1m",
        limit: int = 32,
        now_ts: Optional[int] = None,
        reference_exchanges: Sequence[str] = REFERENCE_EXCHANGES,
        preferred_reference: Optional[str] = None,
        strict_reference_continuity: bool = False,
        fallback_exchanges: Sequence[str] = ("bingx", "bitunix", "weex"),
    ) -> tuple[str, str, list[RawCandle]]:
        """Fetch closed raw Decimal candles for `1m`/`5m`/`15m`/`1h` on a reference feed."""
        now = self._now(now_ts)
        lim = int(limit)
        iv_str = str(interval or "1m").strip().lower()
        iv_sec = _interval_to_sec(iv_str)
        compact = _normalize_symbol(symbol)
        preferred = (
            str(preferred_reference).strip().lower()
            if preferred_reference is not None
            else None
        )
        if preferred == "":
            preferred = None
        refs = [
            str(item).strip().lower()
            for item in (reference_exchanges or ())
            if str(item).strip()
        ]
        strict_mode = bool(strict_reference_continuity)
        strict_fixed = bool(strict_mode and preferred)
        if strict_fixed:
            refs = [preferred]  # type: ignore[list-item]
        elif preferred is not None:
            refs = [preferred] + [ref for ref in refs if ref != preferred]
        request_limit = max(0, lim) + 2
        for ref in refs:
            if ref not in REFERENCE_EXCHANGES:
                if strict_fixed:
                    raise MarketDataError(
                        "REFERENCE_CONTINUITY_BROKEN",
                        f"Preferred reference {preferred!r} is not supported.",
                    )
                continue
            if not self._reference_available(ref, now):
                if strict_fixed:
                    raise MarketDataError(
                        "REFERENCE_CONTINUITY_BROKEN",
                        f"Fixed reference {ref} is unavailable in circuit breaker.",
                    )
                continue
            candidates: list[tuple[str, Decimal]] = []
            with self._lock:
                cached = self._reference_symbol_cache.get((ref, compact))
            if cached is not None and now - int(cached[0]) < self.spec_ttl_sec:
                candidates.append((cached[1], cached[2]))
            for variant in _reference_variants(compact):
                if all(item[0] != variant[0] for item in candidates):
                    candidates.append(variant)
            ref_failed_hard = False
            for ref_symbol, scale in candidates:
                try:
                    with self._client() as client:
                        rows = self._fetch_reference_klines_rows(
                            client, ref, ref_symbol, iv_str, request_limit
                        )
                except MarketDataError as exc:
                    self._trip_reference_breaker_if_needed(ref, exc, now)
                    if _is_symbol_missing_error(exc):
                        continue
                    if strict_mode:
                        raise MarketDataError(
                            "REFERENCE_CONTINUITY_BROKEN",
                            f"Fixed reference {ref} failed: {exc.message}",
                        ) from exc
                    ref_failed_hard = True
                    break
                raw_candles = self._raw_candles_from_rows(rows, now, lim, interval_sec=iv_sec)
                if not raw_candles:
                    continue
                with self._lock:
                    self._reference_symbol_cache[(ref, compact)] = (
                        now,
                        ref_symbol,
                        scale,
                    )
                return ref, ref_symbol, raw_candles
            if strict_mode:
                raise MarketDataError(
                    "REFERENCE_CONTINUITY_BROKEN",
                    f"Fixed reference {ref} returned no {compact} raw candles.",
                )
            if ref_failed_hard:
                continue
        if strict_mode:
            raise MarketDataError(
                "REFERENCE_CONTINUITY_BROKEN",
                f"Reference continuity is broken for {compact}.",
            )
        # Fallback to the first available execution venue (only when continuity
        # is not strict): raw candles are in that venue's native contract units.
        for exchange in fallback_exchanges or ():
            ex = str(exchange).strip().lower()
            if ex not in SUPPORTED_EXCHANGES:
                continue
            try:
                meta = self.get_contract_meta(ex, compact, now_ts=now)
                with self._client() as client:
                    rows = self._fetch_kline_rows(
                        client, ex, meta, request_limit, iv_str
                    )
                raw_candles = self._raw_candles_from_rows(rows, now, lim, interval_sec=iv_sec)
                if raw_candles:
                    return ex, meta.symbol, raw_candles
            except MarketDataError:
                continue
            except Exception:
                continue
        raise MarketDataError(
            "REFERENCE_UNAVAILABLE",
            f"No raw {iv_str} candles available for {compact} on reference or fallback venues.",
        )

    def fetch_reference_raw_1m_candles(
        self,
        symbol: str,
        *,
        limit: int = 32,
        now_ts: Optional[int] = None,
        reference_exchanges: Sequence[str] = REFERENCE_EXCHANGES,
        preferred_reference: Optional[str] = None,
        strict_reference_continuity: bool = False,
        fallback_exchanges: Sequence[str] = ("bingx", "bitunix", "weex"),
    ) -> tuple[str, str, list[RawCandle]]:
        """Fetch closed raw Decimal 1m candles on a reference feed (>=30 by default)."""
        return self.fetch_reference_raw_candles(
            symbol,
            interval="1m",
            limit=limit,
            now_ts=now_ts,
            reference_exchanges=reference_exchanges,
            preferred_reference=preferred_reference,
            strict_reference_continuity=strict_reference_continuity,
            fallback_exchanges=fallback_exchanges,
        )

    @staticmethod
    def resolve_venue_price_scale(
        reference_symbol: str,
        execution_symbol: str,
        ref_mid_raw: Optional[Decimal] = None,
        exec_mid_raw: Optional[Decimal] = None,
    ) -> Decimal:
        """Return price multiplier from a resolved reference symbol to an execution symbol."""
        def _prefix_multiplier(compact: str) -> Decimal:
            base, _quote = _split_pair(compact)
            for candidate in ("1000000", "100000", "10000", "1000", "100"):
                if (
                    base.startswith(candidate)
                    and len(base) > len(candidate)
                    and base[len(candidate)] != "0"
                ):
                    return Decimal(candidate)
            return Decimal("1")

        ref_compact = _normalize_symbol(reference_symbol)
        exec_compact = _normalize_symbol(execution_symbol)
        scale = _prefix_multiplier(exec_compact) / _prefix_multiplier(ref_compact)
        if ref_mid_raw is not None and exec_mid_raw is not None:
            try:
                ref_val = Decimal(str(ref_mid_raw))
                exec_val = Decimal(str(exec_mid_raw))
            except (InvalidOperation, ValueError, TypeError):
                raise MarketDataError(
                    "INVALID_PRICE_SCALE",
                    "Invalid raw mid prices for price-scale validation.",
                )
            if not ref_val.is_finite() or not exec_val.is_finite():
                raise MarketDataError(
                    "INVALID_PRICE_SCALE",
                    "Non-finite raw mid prices for price-scale validation.",
                )
            err = classify_scale_and_mapping(ref_val * scale, exec_val)
            if err is not None:
                raise MarketDataError(
                    err,
                    f"Price scale mismatch {reference_symbol}->{execution_symbol}: {err}",
                )
        return scale

    def _multi_venue_venue_task(
        self,
        exchange: str,
        compact: str,
        now_ms: int,
    ) -> tuple[Optional[ContractMeta], Optional[_QuoteHttpRaw], Optional[str]]:
        try:
            meta = self.get_contract_meta(exchange, compact, now_ts=now_ms // 1000)
        except MarketDataError as exc:
            if exc.code == "SYMBOL_NOT_FOUND" or _is_symbol_missing_error(exc):
                return None, None, "SYMBOL_NOT_FOUND"
            if exc.code in ("EXCHANGE_HTTP_ERROR", "INVALID_EXCHANGE_PAYLOAD"):
                return None, None, "EXCHANGE_HTTP_ERROR"
            return None, None, exc.code or "MISSING_CONTRACT_SPEC"
        except Exception:
            return None, None, "EXCHANGE_HTTP_ERROR"
        raw = self._timed_execution_quote(exchange, compact, meta)
        return meta, raw, None

    def _multi_venue_reference_task(
        self,
        ref: str,
        compact: str,
        now_sec: int,
    ) -> tuple[Optional[_QuoteHttpRaw], Optional[str]]:
        candidates: list[str] = []
        with self._lock:
            cached = self._reference_symbol_cache.get((ref, compact))
        if cached is not None and now_sec - int(cached[0]) < self.spec_ttl_sec:
            candidates.append(str(cached[1]))
        for variant in _reference_variants(compact):
            if variant[0] not in candidates:
                candidates.append(variant[0])
        non_missing: Optional[_QuoteHttpRaw] = None
        for ref_symbol in candidates:
            attempt = self._timed_reference_quote(ref, ref_symbol)
            if attempt.error is not None:
                self._trip_reference_breaker_if_needed(ref, attempt.error, now_sec)
                if _is_symbol_missing_error(attempt.error):
                    continue
                if non_missing is None:
                    non_missing = attempt
                break
            if attempt.row is None:
                continue
            if _extract_raw_bid_ask_from_row(attempt.row) is None:
                continue
            return attempt, ref_symbol
        return non_missing, None

    @staticmethod
    def _sync_result_failure(
        *,
        execution_exchange: str,
        execution_symbol: str,
        reason: str,
        reference_exchange: Optional[str],
        reference_symbol: Optional[str],
        price_scale: Decimal,
        basis_threshold_pct: Decimal,
    ) -> SynchronizedQuoteResult:
        return SynchronizedQuoteResult(
            status=reason,
            reject_reason=reason,
            reference_exchange=reference_exchange,
            reference_symbol=reference_symbol,
            execution_exchange=execution_exchange,
            execution_symbol=execution_symbol,
            price_scale=price_scale,
            ref_quote=None,
            exec_quote=None,
            ref_mid_scaled=None,
            exec_mid_raw=None,
            signed_basis_pct=None,
            abs_basis_pct=None,
            spread_pct_raw=None,
            spread_ticks=None,
            quote_time_skew_ms=None,
            basis_threshold_pct=basis_threshold_pct,
        )

    def fetch_multi_venue_synchronized_quotes(
        self,
        symbol: str,
        venues: Sequence[str] = ("bingx", "bitunix", "weex"),
        *,
        reference_exchange: Optional[str] = None,
        reference_symbol: Optional[str] = None,
        now_ms: Optional[int] = None,
        max_ref_age_ms: int = 2000,
        max_exec_age_ms: int = 1500,
        max_skew_ms: int = 1000,
        basis_threshold_pct: Decimal = Decimal("0.08"),
        require_reliable_timestamps: bool = False,
    ) -> dict[str, SynchronizedQuoteResult]:
        """Poll one reference quote and all execution venues concurrently once."""
        compact = _normalize_symbol(symbol)
        venue_list: list[str] = []
        for venue in venues:
            ex = self._exchange(venue)
            if ex not in venue_list:
                venue_list.append(ex)
        clock_before_ms = int(self._clock_ms())
        initial_now_ms = int(now_ms) if now_ms is not None else clock_before_ms
        now_sec = initial_now_ms // 1000
        fixed_ref = (
            str(reference_exchange).strip().lower()
            if reference_exchange is not None and str(reference_exchange).strip()
            else None
        )
        if fixed_ref is not None and fixed_ref not in REFERENCE_EXCHANGES:
            fixed_ref = None
        threshold = (
            basis_threshold_pct
            if isinstance(basis_threshold_pct, Decimal)
            else Decimal(str(basis_threshold_pct))
        )
        executor = self._get_quote_executor()
        ref_future = None
        ref_symbol_given = (
            str(reference_symbol).strip()
            if reference_symbol is not None and str(reference_symbol).strip()
            else None
        )
        if fixed_ref is not None:
            if ref_symbol_given is not None:
                ref_future = executor.submit(
                    self._timed_reference_quote, fixed_ref, ref_symbol_given
                )
            else:
                ref_future = executor.submit(
                    self._multi_venue_reference_task, fixed_ref, compact, now_sec
                )
        venue_futures = {
            ex: executor.submit(
                self._multi_venue_venue_task, ex, compact, initial_now_ms
            )
            for ex in venue_list
        }
        # Collect ALL completed responses FIRST before freezing the common
        # post-I/O evaluation clock (prevents fast venue A from ignoring wait
        # for slow venue B and guarantees permutation invariance).
        raw_ref: Optional[_QuoteHttpRaw] = None
        chosen_ref_symbol = ref_symbol_given
        if ref_future is not None:
            ref_out = ref_future.result()
            if isinstance(ref_out, tuple):
                raw_ref, chosen_ref_symbol = ref_out
            else:
                raw_ref = ref_out
        gathered_venues: dict[
            str, tuple[Optional[ContractMeta], Optional[_QuoteHttpRaw], Optional[str]]
        ] = {}
        received_ts_list: list[Optional[int]] = []
        if raw_ref is not None:
            received_ts_list.append(raw_ref.response_received_ts_ms)
        for ex in venue_list:
            meta, raw_exec, meta_error = venue_futures[ex].result()
            gathered_venues[ex] = (meta, raw_exec, meta_error)
            if raw_exec is not None:
                received_ts_list.append(raw_exec.response_received_ts_ms)
        clock_after_ms = int(self._clock_ms())
        final_now_ms = self._resolve_post_io_now_ms(
            now_ms,
            clock_before_ms=clock_before_ms,
            clock_after_ms=clock_after_ms,
            received_timestamps_ms=received_ts_list,
        )
        ref_snapshot = self._snapshot_from_raw(
            raw_ref,
            venue=fixed_ref or "",
            symbol=compact,
            api_symbol=chosen_ref_symbol or "",
            now_ms=final_now_ms,
        )
        results: dict[str, SynchronizedQuoteResult] = {}
        for ex in venue_list:
            meta, raw_exec, meta_error = gathered_venues[ex]
            if meta_error is not None:
                prefix_scale = Decimal("1")
                if fixed_ref is not None and chosen_ref_symbol:
                    try:
                        prefix_scale = self.resolve_venue_price_scale(
                            chosen_ref_symbol, compact
                        )
                    except MarketDataError:
                        prefix_scale = Decimal("1")
                results[ex] = self._sync_result_failure(
                    execution_exchange=ex,
                    execution_symbol=compact,
                    reason=meta_error,
                    reference_exchange=fixed_ref,
                    reference_symbol=chosen_ref_symbol,
                    price_scale=prefix_scale,
                    basis_threshold_pct=threshold,
                )
                continue
            assert meta is not None
            exec_snapshot = self._snapshot_from_raw(
                raw_exec,
                venue=ex,
                symbol=compact,
                api_symbol=meta.raw_symbol,
                now_ms=final_now_ms,
                meta=meta,
            )
            if exec_snapshot is None:
                reason = "INVALID_EXECUTION_QUOTE"
                if raw_exec is not None and raw_exec.error is not None:
                    code = raw_exec.error.code
                    if code == "SYMBOL_NOT_FOUND":
                        reason = "SYMBOL_NOT_FOUND"
                    elif code in ("EXCHANGE_HTTP_ERROR", "INVALID_EXCHANGE_PAYLOAD"):
                        reason = "EXCHANGE_HTTP_ERROR"
                    elif code in (
                        "INVALID_EXECUTION_QUOTE",
                        "INVALID_PRICE_SCALE",
                        "INVALID_SYMBOL_MAPPING",
                    ):
                        reason = code
                scale = Decimal("1")
                if fixed_ref is not None and chosen_ref_symbol:
                    try:
                        scale = self.resolve_venue_price_scale(
                            chosen_ref_symbol,
                            compact,
                            ref_snapshot.mid_raw if ref_snapshot is not None else None,
                            None,
                        )
                    except MarketDataError:
                        scale = Decimal("1")
                results[ex] = self._sync_result_failure(
                    execution_exchange=ex,
                    execution_symbol=compact,
                    reason=reason,
                    reference_exchange=fixed_ref,
                    reference_symbol=chosen_ref_symbol,
                    price_scale=scale,
                    basis_threshold_pct=threshold,
                )
                continue
            try:
                scale = Decimal("1")
                if fixed_ref is not None and chosen_ref_symbol:
                    scale = self.resolve_venue_price_scale(
                        chosen_ref_symbol,
                        compact,
                        ref_snapshot.mid_raw if ref_snapshot is not None else None,
                        exec_snapshot.mid_raw,
                    )
            except MarketDataError as exc:
                results[ex] = self._sync_result_failure(
                    execution_exchange=ex,
                    execution_symbol=compact,
                    reason=exc.code,
                    reference_exchange=fixed_ref,
                    reference_symbol=chosen_ref_symbol,
                    price_scale=Decimal("1"),
                    basis_threshold_pct=threshold,
                )
                continue
            results[ex] = evaluate_synchronized_quotes(
                ref_quote=ref_snapshot,
                exec_quote=exec_snapshot,
                reference_exchange=fixed_ref,
                reference_symbol=chosen_ref_symbol,
                execution_exchange=ex,
                execution_symbol=compact,
                price_scale=scale,
                max_ref_age_ms=max_ref_age_ms,
                max_exec_age_ms=max_exec_age_ms,
                max_skew_ms=max_skew_ms,
                basis_threshold_pct=threshold,
                require_reliable_timestamps=require_reliable_timestamps,
            )
        return results

    def get_reference_resolution(
        self,
        exec_meta: ContractMeta,
        reference_exchange: str,
    ) -> Optional[tuple[str, Decimal]]:
        """Return cached (reference_symbol, price_scale) for continuity (thread-safe)."""
        ref = str(reference_exchange or "").strip().lower()
        if not ref:
            return None
        try:
            compact = _normalize_symbol(exec_meta.symbol)
        except MarketDataError:
            return None
        with self._lock:
            cached = self._reference_symbol_cache.get((ref, compact))
        if cached is None:
            return None
        return str(cached[1]), cached[2]

    def _fetch_coin_oi(
        self,
        client: httpx.Client,
        ref: str,
        compact: str,
        now: int,
    ) -> Optional[Decimal]:
        cached: Optional[tuple[int, str, Decimal]] = None
        with self._lock:
            cached = self._reference_symbol_cache.get((ref, compact))
        candidates: list[tuple[str, Decimal]] = []
        if cached is not None and now - int(cached[0]) < self.spec_ttl_sec:
            candidates.append((cached[1], cached[2]))
        for variant in _reference_variants(compact):
            if all(v[0] != variant[0] for v in candidates):
                candidates.append(variant)
        for ref_symbol, scale in candidates:
            try:
                if ref == "binance":
                    payload = self._get_json(
                        client,
                        BINANCE_OI_HIST_URL,
                        {"symbol": ref_symbol, "period": "5m", "limit": 2},
                    )
                    if isinstance(payload, dict):
                        _check_error_code(payload)
                    rows = [
                        item
                        for item in (payload if isinstance(payload, list) else [])
                        if isinstance(item, dict)
                    ]
                    points: list[tuple[int, Decimal]] = []
                    for idx, row in enumerate(rows):
                        oi = _positive_decimal(row.get("sumOpenInterest"))
                        if oi is None:
                            continue
                        ts = _timestamp_to_sec(
                            row.get("timestamp") or row.get("time") or row.get("ts")
                        )
                        points.append((ts if ts is not None else idx, oi))
                else:
                    payload = self._get_json(
                        client,
                        BYBIT_OI_URL,
                        {
                            "category": "linear",
                            "symbol": ref_symbol,
                            "intervalTime": "5min",
                            "limit": 2,
                        },
                    )
                    _check_bybit_payload(payload)
                    rows = _rows_from_payload(
                        payload, keys=("openInterest", "timestamp")
                    )
                    points = []
                    for idx, row in enumerate(rows):
                        oi = _positive_decimal(row.get("openInterest"))
                        if oi is None:
                            continue
                        ts = _timestamp_to_sec(
                            row.get("timestamp") or row.get("time") or row.get("ts")
                        )
                        points.append((ts if ts is not None else idx, oi))
            except MarketDataError as exc:
                if self._trip_reference_breaker_if_needed(ref, exc, now):
                    raise
                if _is_symbol_missing_error(exc):
                    continue
                raise
            if len(points) < 2:
                continue
            points.sort(key=lambda item: item[0])
            prev_oi = points[-2][1]
            latest_oi = points[-1][1]
            if prev_oi <= 0:
                continue
            with self._lock:
                self._reference_symbol_cache[(ref, compact)] = (
                    now,
                    ref_symbol,
                    scale,
                )
            return ((latest_oi - prev_oi) / prev_oi) * Decimal("100")
        return None

    def fetch_coin_oi_delta_5m(
        self,
        symbol: str,
        reference_exchanges: Sequence[str] = REFERENCE_EXCHANGES,
        now_ts: Optional[int] = None,
    ) -> Optional[float]:
        now = self._now(now_ts)
        compact = _normalize_symbol(symbol)
        with self._lock:
            cached = self._oi_cache.get(compact)
            if cached is not None and 0 <= now - int(cached[0]) < 60:
                return cached[1]
        value: Optional[float] = None
        refs = [
            str(item).strip().lower()
            for item in (reference_exchanges or ())
            if str(item).strip()
        ]
        for ref in refs:
            if ref not in REFERENCE_EXCHANGES:
                continue
            if not self._reference_available(ref, now):
                continue
            try:
                with self._client() as client:
                    computed = self._fetch_coin_oi(client, ref, compact, now)
                if computed is not None:
                    value = float(computed)
                    break
            except MarketDataError as exc:
                self._trip_reference_breaker_if_needed(ref, exc, now)
                continue
            except Exception:
                continue
        with self._lock:
            self._oi_cache[compact] = (now, value)
        return value

    def _fetch_exec_24h_stats(
        self,
        client: httpx.Client,
        exchange: str,
        compact: str,
    ) -> Optional[dict[str, Any]]:
        if exchange == "binance":
            payload = self._get_json(
                client, BINANCE_BOOK_TICKER_URL, {"symbol": meta.raw_symbol}
            )
            _check_error_code(payload)
            if isinstance(payload, dict) and _extract_bid_ask_from_row(payload) is not None:
                return payload, _pick(payload, _TIMESTAMP_KEYS)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
            row = _select_symbol_row(rows, meta.symbol)
            if row is None:
                return {}, None
            return row, _pick(row, _TIMESTAMP_KEYS)

        if exchange == "bybit":
            payload = self._get_json(
                client,
                BYBIT_TICKERS_URL,
                {"category": "linear", "symbol": meta.raw_symbol},
            )
            _check_error_code(payload)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
            row = _select_symbol_row(rows, meta.symbol)
            if row is None:
                return {}, None
            ts = _pick(row, _TIMESTAMP_KEYS)
            if ts is None and isinstance(payload, dict):
                ts = _pick(payload, _PAYLOAD_SERVER_TS_KEYS)
            return row, ts

        if exchange == "weex":
            payload = self._get_json(
                client, WEEX_24H_TICKER_URL, {"symbol": compact}
            )
            _check_error_code(payload)
            rows = _rows_from_payload(
                payload, keys=("symbol", "quoteVolume", "lastPrice")
            )
            row = _select_symbol_row(rows, compact) or (rows[0] if rows else None)
        elif exchange == "bingx":
            payload = self._get_json(
                client, BINGX_TICKER_URL, {"symbol": self._api_symbol("bingx", compact)}
            )
            _check_error_code(payload)
            rows = _rows_from_payload(
                payload, keys=("symbol", "quoteVolume", "lastPrice")
            )
            row = _select_symbol_row(rows, compact) or (rows[0] if rows else None)
        else:
            payload = self._get_json(
                client, BITUNIX_TICKERS_URL, {"symbols": compact}
            )
            _check_error_code(payload)
            rows = _rows_from_payload(
                payload, keys=("symbol", "quoteVolume", "lastPrice")
            )
            row = _select_symbol_row(rows, compact) or (rows[0] if rows else None)
        if row is None:
            return None
        return _extract_24h_stats(row, price_scale=Decimal("1"))

    def _fetch_reference_24h_stats(
        self,
        client: httpx.Client,
        ref: str,
        compact: str,
        now: int,
    ) -> Optional[dict[str, Any]]:
        cached: Optional[tuple[int, str, Decimal]] = None
        with self._lock:
            cached = self._reference_symbol_cache.get((ref, compact))
        candidates: list[tuple[str, Decimal]] = []
        if cached is not None and now - int(cached[0]) < self.spec_ttl_sec:
            candidates.append((cached[1], cached[2]))
        for variant in _reference_variants(compact):
            if all(v[0] != variant[0] for v in candidates):
                candidates.append(variant)
        for ref_symbol, scale in candidates:
            try:
                if ref == "binance":
                    payload = self._get_json(
                        client, BINANCE_24HR_TICKER_URL, {"symbol": ref_symbol}
                    )
                    if isinstance(payload, dict):
                        _check_error_code(payload)
                    rows = [payload] if isinstance(payload, dict) else _rows_from_payload(
                        payload, keys=("symbol", "quoteVolume", "lastPrice")
                    )
                    row = rows[0] if rows else None
                else:
                    payload = self._get_json(
                        client,
                        BYBIT_TICKERS_URL,
                        {"category": "linear", "symbol": ref_symbol},
                    )
                    _check_bybit_payload(payload)
                    rows = _rows_from_payload(
                        payload, keys=("symbol", "lastPrice", "turnover24h")
                    )
                    row = None
                    for item in rows:
                        raw = _pick(item, ("symbol", "contractCode", "symbolName", "pair"))
                        if raw is None or str(raw).upper() == ref_symbol.upper():
                            row = item
                            break
                    if row is None and rows:
                        row = rows[0]
            except MarketDataError as exc:
                if self._trip_reference_breaker_if_needed(ref, exc, now):
                    raise
                if _is_symbol_missing_error(exc):
                    continue
                raise
            if row is None:
                continue
            stats = _extract_24h_stats(row, price_scale=scale)
            if stats is None:
                continue
            with self._lock:
                self._reference_symbol_cache[(ref, compact)] = (now, ref_symbol, scale)
            return stats
        return None

    def fetch_24h_ticker_stats(
        self,
        exchange: str,
        symbol: str,
        reference_exchanges: Sequence[str] = REFERENCE_EXCHANGES,
        now_ts: Optional[int] = None,
    ) -> Optional[dict[str, Any]]:
        now = self._now(now_ts)
        ex = str(exchange or "").strip().lower()
        compact = _normalize_symbol(symbol)
        cache_key = (ex, compact)
        with self._lock:
            cached = self._ticker_stats_cache.get(cache_key)
            if cached is not None and 0 <= now - int(cached[0]) < 60:
                return cached[1]
        result: Optional[dict[str, Any]] = None
        if ex in SUPPORTED_EXCHANGES and self._reference_available(ex, now):
            try:
                with self._client() as client:
                    result = self._fetch_exec_24h_stats(client, ex, compact)
            except MarketDataError as exc:
                self._trip_reference_breaker_if_needed(ex, exc, now)
            except Exception:
                result = None
        if result is None:
            refs = [
                str(item).strip().lower()
                for item in (reference_exchanges or ())
                if str(item).strip()
            ]
            for ref in refs:
                if ref not in REFERENCE_EXCHANGES:
                    continue
                if not self._reference_available(ref, now):
                    continue
                try:
                    with self._client() as client:
                        result = self._fetch_reference_24h_stats(
                            client, ref, compact, now
                        )
                    if result is not None:
                        break
                except MarketDataError as exc:
                    self._trip_reference_breaker_if_needed(ref, exc, now)
                    continue
                except Exception:
                    continue
        with self._lock:
            self._ticker_stats_cache[cache_key] = (now, result)
        return result

    def fetch_closed_1h_candles(
        self,
        exec_meta: ContractMeta,
        limit: int = 24,
        reference_exchanges: Sequence[str] = REFERENCE_EXCHANGES,
        now_ts: Optional[int] = None,
    ) -> list[Candle]:
        now = self._now(now_ts)
        compact = _normalize_symbol(exec_meta.symbol)
        cache_key = (str(exec_meta.exchange).lower(), compact)
        with self._lock:
            cached = self._candles_1h_cache.get(cache_key)
            if cached is not None and 0 <= now - int(cached[0]) < 600:
                return list(cached[1])
        lim = int(limit)
        if lim <= 0:
            return []
        candles: list[Candle] = []
        refs = [
            str(item).strip().lower()
            for item in (reference_exchanges or ())
            if str(item).strip()
        ]
        for ref in refs:
            if ref not in REFERENCE_EXCHANGES:
                continue
            if not self._reference_available(ref, now):
                continue
            try:
                with self._client() as client:
                    resolved = self._fetch_reference_candles(
                        client, ref, compact, exec_meta, "1h", lim, now, now
                    )
                if resolved is not None:
                    candles = resolved[2]
                    break
            except MarketDataError as exc:
                self._trip_reference_breaker_if_needed(ref, exc, now)
                continue
            except Exception:
                continue
        if not candles:
            try:
                with self._client() as client:
                    rows = self._fetch_kline_rows(
                        client,
                        exec_meta.exchange,
                        exec_meta,
                        request_limit=lim + 2,
                        interval="1h",
                    )
                candles = self._candles_from_rows(
                    rows,
                    exec_meta.tick_size,
                    now,
                    3600,
                    Decimal("1"),
                    lim,
                )
            except Exception:
                candles = []
        if candles:
            with self._lock:
                self._candles_1h_cache[cache_key] = (now, list(candles))
        return candles

    def fetch_batch_market_tickers(
        self,
        venues: Sequence[str] = ("bybit", "binance", "bingx"),
        now_ts: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        now = self._now(now_ts)
        for venue in venues or ():
            name = str(venue or "").strip().lower()
            if name not in ("bybit", "binance", "bingx"):
                continue
            if not self._reference_available(name, now):
                continue
            try:
                with self._client() as client:
                    if name == "bybit":
                        payload = self._get_json(
                            client, BYBIT_TICKERS_URL, {"category": "linear"}
                        )
                        _check_bybit_payload(payload)
                        rows = _rows_from_payload(
                            payload, keys=("symbol", "lastPrice", "turnover24h")
                        )
                    elif name == "binance":
                        payload = self._get_json(client, BINANCE_24HR_TICKER_URL)
                        if isinstance(payload, dict):
                            _check_error_code(payload)
                        rows = (
                            payload
                            if isinstance(payload, list)
                            else _rows_from_payload(
                                payload, keys=("symbol", "lastPrice", "quoteVolume")
                            )
                        )
                    else:
                        payload = self._get_json(client, BINGX_TICKER_URL)
                        _check_error_code(payload)
                        rows = _rows_from_payload(
                            payload, keys=("symbol", "lastPrice", "quoteVolume")
                        )
            except MarketDataError as exc:
                self._trip_reference_breaker_if_needed(name, exc, now)
                continue
            except Exception:
                continue
            result: list[dict[str, Any]] = []
            for row in rows or []:
                if not isinstance(row, dict):
                    continue
                raw_symbol = _pick(row, ("symbol", "contractCode", "symbolName", "pair"))
                if raw_symbol is None:
                    continue
                try:
                    compact = _normalize_symbol(raw_symbol)
                except MarketDataError:
                    continue
                if not compact.endswith("USDT"):
                    continue
                last = _positive_decimal(
                    _pick(row, ("lastPrice", "last", "close", "markPrice", "price"))
                )
                stats = _extract_24h_stats(row, price_scale=Decimal("1"))
                if last is None or stats is None:
                    continue
                result.append(
                    {
                        "symbol": compact,
                        "last_price": last,
                        "vol_24h_usd": stats["vol_24h_usd"],
                        "high_24h": stats["high_24h"],
                        "low_24h": stats["low_24h"],
                    }
                )
            if result:
                return result
        return []

    # ------------------------------------------------------------------
    # Synchronized Reference + Execution quotes (v1.2.2)
    # ------------------------------------------------------------------

    def _fetch_reference_quote_raw(
        self,
        client: httpx.Client,
        ref: str,
        ref_symbol: str,
    ) -> tuple[Optional[dict[str, Any]], Any]:
        if ref == "binance":
            payload = self._get_json(
                client, BINANCE_BOOK_TICKER_URL, {"symbol": ref_symbol}
            )
            if isinstance(payload, dict):
                _check_error_code(payload)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
        else:
            payload = self._get_json(
                client,
                BYBIT_TICKERS_URL,
                {"category": "linear", "symbol": ref_symbol},
            )
            _check_bybit_payload(payload)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
        row: Optional[dict[str, Any]] = None
        for item in rows:
            if not isinstance(item, dict):
                continue
            raw_symbol = _pick(item, ("symbol", "contractCode", "symbolName", "pair"))
            if raw_symbol is None or str(raw_symbol).strip().upper() == str(ref_symbol).strip().upper():
                row = item
                break
        if row is None and rows:
            row = rows[0]
        return row, payload

    def _fetch_execution_quote_raw(
        self,
        client: httpx.Client,
        exchange: str,
        compact: str,
        meta: Optional[ContractMeta],
    ) -> tuple[Optional[dict[str, Any]], Any]:
        quote_meta = meta
        if quote_meta is None:
            quote_meta = ContractMeta(
                exchange=exchange,
                symbol=compact,
                raw_symbol=self._api_symbol(exchange, compact),
                tick_size=Decimal("1"),
                fetched_ts=0,
            )
        row, raw_ts = self._fetch_quote_row(client, exchange, quote_meta)
        if not row:
            return row or None, None
        if raw_ts is not None:
            has_ts_key = any(
                key in row
                for key in (_TIMESTAMP_KEYS + _QUOTE_EVENT_TS_KEYS)
            )
            if not has_ts_key:
                row = dict(row)
                row["timestamp"] = raw_ts
        return row, None

    def _timed_reference_quote(
        self,
        ref: str,
        ref_symbol: str,
    ) -> _QuoteHttpRaw:
        sent = int(self._clock_ms())
        try:
            with self._client() as client:
                row, payload = self._fetch_reference_quote_raw(client, ref, ref_symbol)
            received = int(self._clock_ms())
            return _QuoteHttpRaw(row, payload, sent, received)
        except MarketDataError as exc:
            received = int(self._clock_ms())
            return _QuoteHttpRaw(None, None, sent, received, exc)
        except Exception as exc:
            received = int(self._clock_ms())
            return _QuoteHttpRaw(
                None,
                None,
                sent,
                received,
                MarketDataError(
                    "EXCHANGE_HTTP_ERROR",
                    f"Reference quote failed for {ref}: {type(exc).__name__}",
                ),
            )

    def _timed_execution_quote(
        self,
        exchange: str,
        compact: str,
        meta: Optional[ContractMeta],
    ) -> _QuoteHttpRaw:
        sent = int(self._clock_ms())
        try:
            with self._client() as client:
                row, payload = self._fetch_execution_quote_raw(
                    client, exchange, compact, meta
                )
            received = int(self._clock_ms())
            return _QuoteHttpRaw(row, payload, sent, received)
        except MarketDataError as exc:
            received = int(self._clock_ms())
            return _QuoteHttpRaw(None, None, sent, received, exc)
        except Exception as exc:
            received = int(self._clock_ms())
            return _QuoteHttpRaw(
                None,
                None,
                sent,
                received,
                MarketDataError(
                    "EXCHANGE_HTTP_ERROR",
                    f"Execution quote failed for {exchange}: {type(exc).__name__}",
                ),
            )

    def _snapshot_from_raw(
        self,
        raw: Optional[_QuoteHttpRaw],
        *,
        venue: str,
        symbol: str,
        api_symbol: str,
        now_ms: int,
        meta: Optional[ContractMeta] = None,
        max_future_drift_ms: int = 2000,
    ) -> Optional[VenueQuoteSnapshot]:
        if raw is None or raw.row is None:
            return None
        pair = _extract_raw_bid_ask_from_row(raw.row)
        if pair is None:
            return None
        bid_raw, ask_raw = pair
        mid_raw = (bid_raw + ask_raw) / Decimal("2")
        if mid_raw <= 0:
            return None
        spread_pct_raw = ((ask_raw - bid_raw) / mid_raw) * Decimal("100")
        event_ts, ts_source, ts_reliability = _extract_quote_timestamp_meta(
            raw.row, raw.payload
        )
        rtt_ms = max(0, raw.response_received_ts_ms - raw.request_sent_ts_ms)
        if event_ts is not None:
            raw_age_ms = int(now_ms) - event_ts
            clock_offset_ms: Optional[int] = raw_age_ms
            if raw_age_ms < -int(max_future_drift_ms):
                return None
            quote_age_ms = 0 if raw_age_ms < 0 else raw_age_ms
            exchange_quote_age_ms: Optional[int] = (
                quote_age_ms if ts_reliability != TS_UNKNOWN else None
            )
        else:
            clock_offset_ms = None
            quote_age_ms = max(0, int(now_ms) - raw.request_sent_ts_ms)
            exchange_quote_age_ms = None
        local_receipt_age_ms = max(0, int(now_ms) - raw.response_received_ts_ms)
        bid_ticks: Optional[int] = None
        ask_ticks: Optional[int] = None
        spread_ticks: Optional[int] = None
        if meta is not None:
            try:
                bid_ticks = price_to_ticks(bid_raw, meta.tick_size)
                ask_ticks = price_to_ticks(ask_raw, meta.tick_size)
            except (ValueError, InvalidOperation, TypeError):
                return None
            spread_ticks = ask_ticks - bid_ticks
        return VenueQuoteSnapshot(
            venue=venue,
            symbol=symbol,
            api_symbol=api_symbol,
            bid_raw=bid_raw,
            ask_raw=ask_raw,
            mid_raw=mid_raw,
            spread_pct_raw=spread_pct_raw,
            bid_ticks=bid_ticks,
            ask_ticks=ask_ticks,
            spread_ticks=spread_ticks,
            exchange_event_ts_ms=event_ts,
            request_sent_ts_ms=raw.request_sent_ts_ms,
            response_received_ts_ms=raw.response_received_ts_ms,
            network_rtt_ms=rtt_ms,
            quote_age_ms=quote_age_ms,
            clock_offset_ms=clock_offset_ms,
            timestamp_source=ts_source,
            timestamp_reliability=ts_reliability,
            local_receipt_age_ms=local_receipt_age_ms,
            exchange_quote_age_ms=exchange_quote_age_ms,
            clock_uncertainty_ms=(
                rtt_ms if exchange_quote_age_ms is None else max(0, rtt_ms // 2)
            ),
        )

    @staticmethod
    def _infer_reference_scale(compact: str, ref_symbol: str) -> Decimal:
        target = str(ref_symbol).strip().upper()
        for symbol, scale in _reference_variants(compact):
            if symbol.upper() == target:
                return scale
        return Decimal("1")

    def fetch_synchronized_quotes(
        self,
        execution_exchange: str,
        symbol: str,
        meta: Optional[ContractMeta] = None,
        *,
        reference_exchange: Optional[str] = None,
        reference_symbol: Optional[str] = None,
        price_scale: Optional[Decimal] = None,
        reference_exchanges: Sequence[str] = ("binance", "bybit"),
        now_ms: Optional[int] = None,
        max_ref_age_ms: int = 2000,
        max_exec_age_ms: int = 1500,
        max_skew_ms: int = 1000,
        basis_threshold_pct: Decimal = Decimal("0.08"),
        require_reliable_timestamps: bool = False,
    ) -> SynchronizedQuoteResult:
        ex = self._execution_or_reference_exchange(execution_exchange)
        compact = _normalize_symbol(symbol)
        fixed_ref = (
            str(reference_exchange).strip().lower()
            if reference_exchange is not None and str(reference_exchange).strip()
            else None
        )
        clock_before_ms = int(self._clock_ms())
        initial_now_ms = int(now_ms) if now_ms is not None else clock_before_ms
        now_sec_cache = initial_now_ms // 1000
        raw_ref: Optional[_QuoteHttpRaw] = None
        raw_exec: Optional[_QuoteHttpRaw] = None
        chosen_ref: Optional[str] = None
        chosen_ref_symbol: Optional[str] = None
        chosen_scale: Optional[Decimal] = None

        known_target: Optional[tuple[str, str, Decimal]] = None
        if fixed_ref is not None and fixed_ref in REFERENCE_EXCHANGES:
            if reference_symbol is not None and str(reference_symbol).strip():
                known_target = (
                    fixed_ref,
                    str(reference_symbol).strip(),
                    price_scale
                    if price_scale is not None
                    else self._infer_reference_scale(compact, str(reference_symbol)),
                )
            else:
                with self._lock:
                    cached = self._reference_symbol_cache.get((fixed_ref, compact))
                if (
                    cached is not None
                    and now_sec_cache - int(cached[0]) < self.spec_ttl_sec
                ):
                    known_target = (
                        fixed_ref,
                        cached[1],
                        price_scale if price_scale is not None else cached[2],
                    )

        if ex in REFERENCE_EXCHANGES and (fixed_ref is None or fixed_ref == ex):
            chosen_ref = ex
            chosen_ref_symbol = (
                meta.raw_symbol
                if meta is not None and meta.raw_symbol
                else (
                    str(reference_symbol).strip()
                    if reference_symbol is not None and str(reference_symbol).strip()
                    else compact
                )
            )
            chosen_scale = Decimal("1")
            raw_exec = self._timed_execution_quote(ex, compact, meta)
            raw_ref = raw_exec
        elif known_target is not None:
            ref_name, ref_sym, ref_scale = known_target
            chosen_ref = ref_name
            chosen_ref_symbol = ref_sym
            chosen_scale = ref_scale
            if self._reference_available(ref_name, now_sec_cache):
                executor = self._get_quote_executor()
                fut_ref = executor.submit(
                    self._timed_reference_quote, ref_name, ref_sym
                )
                fut_exec = executor.submit(
                    self._timed_execution_quote, ex, compact, meta
                )
                raw_ref = fut_ref.result()
                raw_exec = fut_exec.result()
            else:
                raw_exec = self._timed_execution_quote(ex, compact, meta)
        else:
            executor = self._get_quote_executor()
            fut_exec = executor.submit(
                self._timed_execution_quote, ex, compact, meta
            )
            refs_to_try: list[str] = (
                [fixed_ref] if fixed_ref is not None else [
                    str(item).strip().lower()
                    for item in (reference_exchanges or ())
                    if str(item).strip()
                ]
            )
            for ref in refs_to_try:
                if ref not in REFERENCE_EXCHANGES:
                    continue
                if not self._reference_available(ref, now_sec_cache):
                    continue
                candidates: list[tuple[str, Decimal]] = []
                if fixed_ref is not None and reference_symbol is not None and str(reference_symbol).strip():
                    candidates.append(
                        (
                            str(reference_symbol).strip(),
                            price_scale
                            if price_scale is not None
                            else self._infer_reference_scale(
                                compact, str(reference_symbol)
                            ),
                        )
                    )
                else:
                    with self._lock:
                        cached = self._reference_symbol_cache.get((ref, compact))
                    if (
                        cached is not None
                        and now_sec_cache - int(cached[0]) < self.spec_ttl_sec
                    ):
                        candidates.append((cached[1], cached[2]))
                    for variant in _reference_variants(compact):
                        if all(item[0] != variant[0] for item in candidates):
                            candidates.append(variant)
                for ref_sym, ref_scale in candidates:
                    attempt = self._timed_reference_quote(ref, ref_sym)
                    if attempt.error is not None:
                        self._trip_reference_breaker_if_needed(
                            ref, attempt.error, now_sec_cache
                        )
                        if _is_symbol_missing_error(attempt.error):
                            continue
                        break
                    if (
                        attempt.row is None
                        or _extract_raw_bid_ask_from_row(attempt.row) is None
                    ):
                        continue
                    raw_ref = attempt
                    chosen_ref = ref
                    chosen_ref_symbol = ref_sym
                    chosen_scale = (
                        price_scale if price_scale is not None else ref_scale
                    )
                    break
                if raw_ref is not None:
                    break
            raw_exec = fut_exec.result()

        clock_after_ms = int(self._clock_ms())
        received_single: list[Optional[int]] = []
        if raw_ref is not None:
            received_single.append(raw_ref.response_received_ts_ms)
        if raw_exec is not None:
            received_single.append(raw_exec.response_received_ts_ms)
        final_now_ms = self._resolve_post_io_now_ms(
            now_ms,
            clock_before_ms=clock_before_ms,
            clock_after_ms=clock_after_ms,
            received_timestamps_ms=received_single,
        )
        if chosen_ref is None and fixed_ref is not None:
            eval_reference_exchange: Optional[str] = fixed_ref
        else:
            eval_reference_exchange = chosen_ref
        eval_reference_symbol: Optional[str] = (
            chosen_ref_symbol
            if chosen_ref_symbol is not None
            else reference_symbol
        )
        effective_scale = (
            price_scale
            if price_scale is not None
            else (chosen_scale if chosen_scale is not None else Decimal("1"))
        )
        ref_snapshot = self._snapshot_from_raw(
            raw_ref,
            venue=chosen_ref or fixed_ref or "",
            symbol=compact,
            api_symbol=chosen_ref_symbol or str(reference_symbol or ""),
            now_ms=final_now_ms,
        )
        exec_api_symbol = (
            meta.raw_symbol
            if meta is not None
            else self._api_symbol(ex, compact)
        )
        exec_snapshot = self._snapshot_from_raw(
            raw_exec,
            venue=ex,
            symbol=compact,
            api_symbol=exec_api_symbol,
            now_ms=final_now_ms,
            meta=meta,
        )
        return evaluate_synchronized_quotes(
            ref_quote=ref_snapshot,
            exec_quote=exec_snapshot,
            reference_exchange=eval_reference_exchange,
            reference_symbol=eval_reference_symbol,
            execution_exchange=ex,
            execution_symbol=compact,
            price_scale=effective_scale,
            max_ref_age_ms=max_ref_age_ms,
            max_exec_age_ms=max_exec_age_ms,
            max_skew_ms=max_skew_ms,
            basis_threshold_pct=basis_threshold_pct,
            require_reliable_timestamps=require_reliable_timestamps,
        )

    def fetch_best_quote(
        self,
        exchange: str,
        symbol: str,
        now_ts: Optional[int] = None,
        *,
        max_future_drift_ms: int = 2000,
        monitor_priority: bool = False,
    ) -> Quote:
        ex = self._execution_or_reference_exchange(exchange)
        clock_before_ms = int(self._clock_ms())
        explicit_now_ms = int(now_ts) * 1000 if now_ts is not None else None
        now_sec = int(now_ts) if now_ts is not None else (clock_before_ms // 1000)
        meta = self.get_contract_meta(ex, symbol, now_ts=now_sec)
        req_clock_before_ms = int(self._clock_ms())
        with self._client(priority="monitor" if monitor_priority else "default") as client:
            row, raw_ts = self._fetch_quote_row(client, ex, meta)
        clock_after_ms = int(self._clock_ms())
        pair = _extract_bid_ask_from_row(row)
        if pair is None:
            raise MarketDataError(
                "MISSING_BID_ASK",
                f"{meta.symbol} on {ex} has no valid bid/ask.",
            )
        bid_dec, ask_dec = pair
        try:
            bid_ticks = price_to_ticks(bid_dec, meta.tick_size)
            ask_ticks = price_to_ticks(ask_dec, meta.tick_size)
        except (ValueError, InvalidOperation) as exc:
            raise MarketDataError(
                "MISSING_BID_ASK",
                f"{meta.symbol} on {ex} has invalid bid/ask.",
            ) from exc
        if bid_ticks <= 0 or ask_ticks < bid_ticks:
            raise MarketDataError(
                "MISSING_BID_ASK",
                f"{meta.symbol} on {ex} has invalid bid/ask ticks.",
            )
        received_ms = self._resolve_post_io_now_ms(
            explicit_now_ms,
            clock_before_ms=clock_before_ms,
            clock_after_ms=clock_after_ms,
        )
        if explicit_now_ms is not None and not self._has_custom_clock:
            req_rtt_ms = max(0, clock_after_ms - req_clock_before_ms)
            sent_ms = max(0, received_ms - req_rtt_ms)
        else:
            sent_ms = req_clock_before_ms

        event_ts_ms, ts_source, ts_reliability = _extract_quote_timestamp_meta(row)
        if event_ts_ms is None and raw_ts is not None:
            parsed_raw_ms = _timestamp_to_ms(raw_ts)
            if parsed_raw_ms is not None:
                event_ts_ms = parsed_raw_ms
                ts_source = TS_SOURCE_EXCHANGE_EVENT
                ts_reliability = TS_RELIABLE

        if event_ts_ms is not None:
            raw_age_ms = received_ms - event_ts_ms
            if raw_age_ms < -int(max_future_drift_ms):
                raise MarketDataError(
                    "INVALID_QUOTE_TIMESTAMP",
                    f"{meta.symbol} on {ex} has future quote timestamp ({-raw_age_ms}ms ahead).",
                )
            quote_age_ms = 0 if raw_age_ms < 0 else raw_age_ms
            quote_ts = min(event_ts_ms // 1000, received_ms // 1000)
        else:
            ts_source = TS_SOURCE_LOCAL_RECEIVE
            ts_reliability = TS_UNKNOWN
            quote_age_ms = max(0, received_ms - sent_ms)
            quote_ts = sent_ms // 1000

        mid_dec = (bid_dec + ask_dec) / Decimal("2")
        spread_raw = (
            ((ask_dec - bid_dec) / mid_dec) * Decimal("100")
            if mid_dec > 0
            else Decimal("0")
        )
        return Quote(
            ts=quote_ts,
            bid=bid_ticks,
            ask=ask_ticks,
            bid_raw=bid_dec,
            ask_raw=ask_dec,
            spread_pct_raw=spread_raw,
            exchange_ts_ms=event_ts_ms,
            quote_age_ms=quote_age_ms,
            timestamp_source=ts_source,
            timestamp_reliability=ts_reliability,
            request_sent_ts_ms=sent_ms,
            response_received_ts_ms=received_ms,
        )

    def _fetch_quote_row(
        self,
        client: httpx.Client,
        exchange: str,
        meta: ContractMeta,
    ) -> tuple[dict[str, Any], Any]:
        if exchange == "binance":
            payload = self._get_json(
                client, BINANCE_BOOK_TICKER_URL, {"symbol": meta.raw_symbol}
            )
            _check_error_code(payload)
            if isinstance(payload, dict) and _extract_bid_ask_from_row(payload) is not None:
                return payload, _pick(payload, _TIMESTAMP_KEYS)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
            row = _select_symbol_row(rows, meta.symbol)
            if row is None:
                return {}, None
            return row, _pick(row, _TIMESTAMP_KEYS)

        if exchange == "bybit":
            payload = self._get_json(
                client,
                BYBIT_TICKERS_URL,
                {"category": "linear", "symbol": meta.raw_symbol},
            )
            _check_error_code(payload)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
            row = _select_symbol_row(rows, meta.symbol)
            if row is None:
                return {}, None
            ts = _pick(row, _TIMESTAMP_KEYS)
            if ts is None and isinstance(payload, dict):
                ts = _pick(payload, _PAYLOAD_SERVER_TS_KEYS)
            return row, ts

        if exchange == "weex":
            payload = self._get_json(
                client, WEEX_BOOK_TICKER_URL, {"symbol": meta.raw_symbol}
            )
            _check_error_code(payload)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
            row = _select_symbol_row(rows, meta.symbol)
            if row is None:
                return {}, None
            return row, _pick(row, _TIMESTAMP_KEYS)

        if exchange == "bingx":
            payload = self._get_json(
                client, BINGX_TICKER_URL, {"symbol": meta.raw_symbol}
            )
            _check_error_code(payload)
            rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
            row = _select_symbol_row(rows, meta.symbol)
            if row is None:
                return {}, None
            return row, _pick(row, _TIMESTAMP_KEYS)

        # Bitunix: tickers first, then public depth top-of-book if bid/ask are absent.
        payload = self._get_json(
            client, BITUNIX_TICKERS_URL, {"symbols": meta.symbol}
        )
        _check_error_code(payload)
        rows = _rows_from_payload(payload, keys=_QUOTE_KEYS)
        row = _select_symbol_row(rows, meta.symbol)
        if row is not None and _extract_bid_ask_from_row(row) is not None:
            return row, _pick(row, _TIMESTAMP_KEYS)

        depth_payload = self._get_json(
            client,
            BITUNIX_DEPTH_URL,
            {"symbol": meta.symbol, "limit": 5},
        )
        _check_error_code(depth_payload)
        best = _depth_best_prices(depth_payload)
        if best is None:
            return row or {}, None
        best_bid, best_ask = best
        depth_ts = None
        if isinstance(depth_payload, dict):
            inner = depth_payload.get("data")
            if isinstance(inner, dict):
                depth_ts = _pick(inner, _TIMESTAMP_KEYS)
        synthetic = {"bid": str(best_bid), "ask": str(best_ask)}
        return synthetic, depth_ts


__all__ = [
    "APCMarketDataProvider",
    "ContractMeta",
    "MarketDataError",
    "RawCandle",
    "REFERENCE_EXCHANGES",
    "EXECUTION_CAPABLE_EXCHANGES",
    "SUPPORTED_EXCHANGES",
    "quantize_raw_candles",
    "reevaluate_synchronized_quote_at",
]
