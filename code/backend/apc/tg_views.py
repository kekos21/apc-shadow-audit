"""Plain-text Telegram observability views for APC Shadow (v1.2.4-b).

Pure formatting and command-routing helpers that read only from existing APC
storage, runtime status and ``effective_config`` without touching secrets or
changing any trading rules.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import math
from typing import Any, Callable, Mapping, Optional, Sequence

from .diagnostics import (
    CHECK_FAIL,
    CHECK_GROUPS,
    CHECK_INSUFFICIENT_DATA,
    CHECK_NOT_EVALUATED,
    CHECK_PASS,
    FUNNEL_STAGE_KEYS,
    NEARMISS_DATA_INCOMPLETE,
    NEARMISS_PARTIAL,
    NEARMISS_TRUE,
    apply_stage_prefix,
)
from .economics import NO_FEASIBLE_STOP_INTERVAL
from .effective_config import (
    CONFIG_PARAMETER_UNUSED,
    collect_effective_configuration,
    format_effective_configuration_report,
)
from .engine import APC_VERSION
from . import storage as apc_storage

SEP = "━━━━━━━━━━━━━━━━━━━━━━"
TELEGRAM_SAFE_LIMIT = 3890

_EXCHANGE_NAMES = {
    "weex": "WEEX",
    "bingx": "BingX",
    "bitunix": "Bitunix",
}

_FUNNEL_STAGE_LABELS: tuple[tuple[str, str], ...] = (
    ("registered_candidates", "Registered"),
    ("impulse_close_seen", "Impulse close"),
    ("atr_pass", "ATR"),
    ("rvol_pass", "RVOL"),
    ("impulse_atr_pass", "Impulse ATR"),
    ("body_ratio_pass", "Body ratio"),
    ("breakout_pass", "Breakout"),
    ("pullback_pass", "Pullback"),
    ("confirmation_pass", "Confirmation"),
    ("structural_setups", "Structural setup"),
    ("spread_pass", "Spread"),
    ("basis_pass", "Basis"),
    ("friction_pass", "Friction"),
    ("target_pass", "Target"),
    ("score_pass", "Score"),
    ("context_pass", "Context"),
    ("risk_pass", "Risk"),
    ("executable_signals", "Executable signal"),
    ("opened_trades", "Opened trades"),
)

_CHECK_STATUS_ICON = {
    CHECK_PASS: "✅",
    CHECK_FAIL: "⛔",
    CHECK_INSUFFICIENT_DATA: "⚠️",
    CHECK_NOT_EVALUATED: "▫️",
}

_PCT4_CHECK_KEYS = frozenset(
    {
        "spread",
        "basis",
        "stop_range",
        "stop_min",
        "stop_max",
        "funding",
    }
)

_RATIO_CHECK_KEYS = frozenset(
    {
        "friction",
    }
)


def _clip_message(text: str, limit: int = TELEGRAM_SAFE_LIMIT) -> str:
    """Keep every Telegram plain-text message comfortably below 4096 chars."""
    if len(text) <= int(limit):
        return text
    safe = max(1, int(limit))
    return text[: safe - 1] + "…"


def _finite(value: Any) -> bool:
    if value is None or isinstance(value, bool):
        return False
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def _fmt_pct4(value: Any, *, signed: bool = False) -> str:
    if not _finite(value):
        return "—"
    num = float(value)
    return f"{num:+.4f}%" if signed else f"{num:.4f}%"


def _fmt_pct2(value: Any, *, signed: bool = False) -> str:
    if not _finite(value):
        return "—"
    num = float(value)
    return f"{num:+.2f}%" if signed else f"{num:.2f}%"


def _fmt_num(value: Any, digits: int = 2, *, signed: bool = False) -> str:
    if not _finite(value):
        return "—"
    num = float(value)
    return f"{num:+.{digits}f}" if signed else f"{num:.{digits}f}"


def _fmt_ms(value: Any) -> str:
    if not _finite(value):
        return "—"
    num = float(value)
    if abs(num - round(num)) < 1e-6:
        return f"{int(round(num))}ms"
    return f"{num:.1f}ms"


def _fmt_age(seconds: Any) -> str:
    if not _finite(seconds):
        return "нет данных"
    total = max(0, int(seconds))
    if total < 60:
        return f"{total}s"
    mins, secs = divmod(total, 60)
    if mins < 60:
        return f"{mins}m {secs:02d}s"
    hours, rem_mins = divmod(mins, 60)
    if hours < 24:
        return f"{hours}h {rem_mins:02d}m"
    days, rem_hours = divmod(hours, 24)
    return f"{days}d {rem_hours}h"


def _utc_hms(timestamp: Any) -> str:
    if not _finite(timestamp):
        return "—"
    try:
        return datetime.fromtimestamp(int(timestamp), timezone.utc).strftime("%H:%M:%S")
    except (ValueError, OSError, OverflowError):
        return "—"


def _venue_label(value: Any) -> str:
    if value is None:
        return "—"
    raw = str(value).strip()
    if not raw:
        return "—"
    return _EXCHANGE_NAMES.get(raw.lower(), raw.upper())


def _get_field(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _parse_json_safe(raw: Any, default: Any) -> Any:
    if isinstance(raw, type(default)):
        return raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return default
        if isinstance(parsed, type(default)):
            return parsed
    return default


def _fmt_check_val(check_key: str, value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, bool):
        return "YES" if value else "NO"
    if isinstance(value, (int, float)) and _finite(value):
        if check_key in _PCT4_CHECK_KEYS:
            return _fmt_pct4(value)
        if check_key in _RATIO_CHECK_KEYS:
            return f"{float(value):.2f}x"
        if isinstance(value, int):
            return str(value)
        return _fmt_num(value, 4 if abs(float(value)) < 1.0 else 2)
    return str(value)


def _furthest_stage(stage_flags: Mapping[str, Any]) -> str:
    if not isinstance(stage_flags, Mapping) or not stage_flags:
        return "registered"
    normalized = apply_stage_prefix(stage_flags)
    furthest = "registered"
    for key in FUNNEL_STAGE_KEYS:
        if bool(normalized.get(key)):
            furthest = key
    return furthest


# ---------------------------------------------------------------------------
# Argument parsers
# ---------------------------------------------------------------------------


def parse_window_arg(
    args: Sequence[str],
    *,
    now_ts: int,
    default_version: str = APC_VERSION,
) -> tuple[Optional[int], str, Optional[str]]:
    """Parse ``[24h|all] [version|all]`` into ``(since_ts, window_label, version)``."""
    tokens = [str(tok).strip() for tok in args if str(tok).strip()]
    since_ts: Optional[int] = int(now_ts) - 86400
    window_label = "24ч"
    version: Optional[str] = default_version

    if tokens:
        first = tokens[0].lower()
        if first in ("all", "все", "всё"):
            since_ts = None
            window_label = "всё время"
        elif first in ("24h", "24ч", "day", "1d"):
            since_ts = int(now_ts) - 86400
            window_label = "24ч"
        else:
            # Allow passing explicit version as single token (e.g. /apc_funnel 1.2.4)
            version = tokens[0].lstrip("vV")

    if len(tokens) >= 2:
        second = tokens[1].lower()
        if second in ("all", "all_versions", "все"):
            version = None
        else:
            version = tokens[1].lstrip("vV")

    return since_ts, window_label, version


def parse_nearmiss_args(args: Sequence[str]) -> tuple[int, Optional[str], str]:
    """Parse ``[N|true|partial|incomplete|all]`` into ``(limit, tier, filter_label)``."""
    tokens = [str(tok).strip().lower() for tok in args if str(tok).strip()]
    limit = 10
    explicit_limit = False
    tier: Optional[str] = None
    label_parts: list[str] = []

    for tok in tokens:
        if tok.isdigit():
            limit = max(1, min(25, int(tok)))
            explicit_limit = True
        elif tok in ("true", "true_near_miss"):
            tier = NEARMISS_TRUE
            label_parts.append("TRUE_NEAR_MISS")
        elif tok in ("partial", "partial_near_miss"):
            tier = NEARMISS_PARTIAL
            label_parts.append("PARTIAL_NEAR_MISS")
        elif tok in ("incomplete", "data_incomplete"):
            tier = NEARMISS_DATA_INCOMPLETE
            label_parts.append("DATA_INCOMPLETE")
        elif tok == "all":
            tier = None
            if not explicit_limit:
                limit = max(limit, 15)
            label_parts.append("all")

    filter_label = ", ".join(label_parts) if label_parts else "priority TRUE→ALL"
    return limit, tier, filter_label


def parse_config_mode(args: Sequence[str]) -> str:
    """Parse ``/apc_config [diff|all]`` mode."""
    tokens = [str(tok).strip().lower() for tok in args if str(tok).strip()]
    if not tokens:
        return "summary"
    first = tokens[0]
    if first in ("diff", "discrepancies", "changes"):
        return "diff"
    if first in ("all", "full"):
        return "all"
    return "summary"


# ---------------------------------------------------------------------------
# View formatters
# ---------------------------------------------------------------------------


def format_funnel_message(
    funnel: Mapping[str, Any],
    *,
    window_label: str = "24ч",
    strategy_version: Optional[str] = APC_VERSION,
    cohort: Optional[Mapping[str, Any]] = None,
) -> str:
    """Format `/apc_funnel` with separate SEQUENTIAL_FUNNEL and INDEPENDENT_CHECK_STATS."""
    data = funnel if isinstance(funnel, Mapping) else {}
    ver_label = f"v{strategy_version}" if strategy_version else "все версии"
    lines = [f"📊 APC — Воронка v{APC_VERSION} ({window_label} · {ver_label})", SEP]

    config_hashes = [str(h) for h in (data.get("config_hashes") or []) if h]
    if bool(data.get("mixed_config_warning")) or len(config_hashes) > 1:
        shown = ", ".join(config_hashes[:4])
        extra = f" (+{len(config_hashes) - 4})" if len(config_hashes) > 4 else ""
        lines.append(
            f"⚠️ MIXED CONFIG HASHES ({len(config_hashes)}): {shown}{extra}"
        )
    elif len(config_hashes) == 1:
        lines.append(f"Config Hash: {config_hashes[0]}")

    registered = int(data.get("registered_candidates") or 0)
    lines.extend(
        [
            "Сущности:",
            f"• Событий: {int(data.get('market_events') or 0)} (символов: {int(data.get('unique_symbols') or 0)})",
            f"• Кандидатов: {registered} (активных: {int(data.get('active_candidates') or 0)})",
            f"• Гипотез оценено: {int(data.get('hypotheses_evaluated') or 0)} · eval-записей: {int(data.get('total_evaluations') or 0)}",
            f"• Попыток исполнения: {int(data.get('execution_attempts') or 0)} · открыто сделок: {int(data.get('opened_virtual_trades') or 0)}",
            SEP,
            "SEQUENTIAL_FUNNEL (уник. кандидаты):",
        ]
    )

    seq = data.get("sequential_funnel")
    if not isinstance(seq, Mapping):
        seq = data

    for key, label in _FUNNEL_STAGE_LABELS:
        raw_cnt = seq.get(key) if key in seq else data.get(key)
        cnt = int(raw_cnt or 0)
        if registered > 0:
            pct = cnt / registered * 100.0
            lines.append(f"• {label}: {cnt} ({pct:.1f}%)")
        else:
            lines.append(f"• {label}: {cnt}")

    lines.extend([SEP, "INDEPENDENT_CHECK_STATS (pass/eval):"])
    indep = data.get("independent_check_stats")
    if isinstance(indep, Mapping) and indep:
        ordered = sorted(
            indep.items(),
            key=lambda kv: (
                101.0
                if not isinstance(kv[1], Mapping) or kv[1].get("pass_rate_pct") is None
                else float(kv[1]["pass_rate_pct"]),
                str(kv[0]),
            ),
        )
        shown_items = ordered[:10]
        for check_key, stats in shown_items:
            if not isinstance(stats, Mapping):
                continue
            ev = int(stats.get("evaluated") or 0)
            ps = int(stats.get("pass") or 0)
            ins = int(stats.get("insufficient_data") or 0)
            rate = stats.get("pass_rate_pct")
            rate_txt = f"{float(rate):.1f}%" if _finite(rate) else "—"
            ins_txt = f" · insuff={ins}" if ins > 0 else ""
            lines.append(f"• {check_key}: {ps}/{ev} ({rate_txt}){ins_txt}")
        if len(ordered) > len(shown_items):
            lines.append(f"  … ещё проверок: {len(ordered) - len(shown_items)}")
    else:
        lines.append("• нет оценённых проверок")

    lines.extend(
        [
            SEP,
            "Техсчётчики и экономика (отдельно):",
            f"• NO_FEASIBLE_STOP_INTERVAL: {int(data.get('no_feasible_stop_interval_count') or 0)}",
            f"• Истекло: EXPIRED {int(data.get('expired_candidates') or 0)} · SIGNAL_EXPIRED {int(data.get('signal_expired_candidates') or 0)}",
            f"• Пропуски окна C: {int(data.get('missed_confirmation_windows') or 0)} · API err: {int(data.get('api_errors') or 0)} · Mapping err: {int(data.get('mapping_errors') or 0)}",
        ]
    )
    raw_violations = int(data.get("raw_stage_flag_violations") or 0)
    if raw_violations > 0:
        lines.append(f"⚠️ Raw stage_flags violations: {raw_violations}")
    if isinstance(cohort, Mapping) and cohort:
        c_n = int(cohort.get("cohort_candidates") or 0)
        c_open = int(cohort.get("opened_trades_from_cohort") or 0)
        c_unfin = int(cohort.get("unfinished_candidates") or 0)
        c_carry = int(cohort.get("carryover_candidates_active_in_window") or 0)
        c_carry_trades = int(cohort.get("window_opened_trades_from_carryover") or 0)
        conv = cohort.get("cohort_conversion_rate")
        conv_txt = f"{float(conv) * 100.0:.2f}%" if _finite(conv) else "—"
        lines.extend(
            [
                SEP,
                "Когорта окна (created_ts ∈ период):",
                f"• Когорта: {c_n} (активных: {c_unfin}) · открыто из когорты: {c_open} (conv={conv_txt})",
                f"• Переходящие из прошлых окон: {c_carry} (сделок в окне из прошлых: {c_carry_trades})",
            ]
        )
    return _clip_message("\n".join(lines))


def format_desync_message(
    stats: Mapping[str, Any],
    *,
    window_label: str = "24ч",
    strategy_version: Optional[str] = APC_VERSION,
) -> str:
    """Format `/apc_desync` with 4-decimal basis percentiles and technical counters."""
    data = stats if isinstance(stats, Mapping) else {}
    ver_label = f"v{strategy_version}" if strategy_version else "все версии"
    total_samples = int(data.get("total_samples") or 0)
    lines = [
        f"🔄 APC — Десинхронизация Ref→Exec v{APC_VERSION} ({window_label} · {ver_label})",
        SEP,
        f"Всего сэмплов: {total_samples}",
    ]
    pairs = data.get("pairs")
    if not isinstance(pairs, Sequence) or not pairs:
        lines.append("Нет данных по базису за выбранный период.")
        return _clip_message("\n".join(lines))

    for pair in pairs:
        if not isinstance(pair, Mapping):
            continue
        ref_ex = _venue_label(pair.get("reference_exchange"))
        exec_ex = _venue_label(pair.get("execution_exchange"))
        n = int(pair.get("samples") or 0)
        lines.append(SEP)
        lines.append(f"{ref_ex} → {exec_ex} (n={n})")
        lines.append(
            f"• signed med: {_fmt_pct4(pair.get('median_signed_basis_pct'), signed=True)}"
            f" · |basis| med {_fmt_pct4(pair.get('median_abs_basis_pct'))}"
        )
        lines.append(
            f"• |basis| p90 {_fmt_pct4(pair.get('p90_abs_basis_pct'))}"
            f" · p95 {_fmt_pct4(pair.get('p95_abs_basis_pct'))}"
            f" · max {_fmt_pct4(pair.get('max_abs_basis_pct'))}"
        )
        lines.append(
            f"• Доля |basis|: >0.08% {_fmt_pct2(pair.get('pct_gt_008'))}"
            f" · >0.12% {_fmt_pct2(pair.get('pct_gt_012'))}"
            f" · >0.20% {_fmt_pct2(pair.get('pct_gt_020'))}"
        )
        lines.append(
            f"• Техпроблемы: stale_ref={int(pair.get('stale_ref_quotes') or 0)}"
            f" · stale_exec={int(pair.get('stale_exec_quotes') or 0)}"
            f" · skew={int(pair.get('time_skew_count') or 0)}"
            f" · mapping/scale={int(pair.get('invalid_mapping_or_scale') or 0)}"
        )
    return _clip_message("\n".join(lines))


def format_health_message(
    health: Mapping[str, Any],
    runtime_status: Optional[Mapping[str, Any]] = None,
    *,
    worker_enabled: Optional[bool] = None,
    now_ts: Optional[int] = None,
) -> str:
    """Format `/apc_health` with SQLite, loop/eval latency, accounting safety and venue RTT."""
    h = health if isinstance(health, Mapping) else {}
    rt = runtime_status if isinstance(runtime_status, Mapping) else {}
    sqlite_ok = bool(h.get("sqlite_ok"))
    db_errors = int(rt.get("db_error_count") or 0)

    lines = [
        f"🩺 APC — Здоровье системы v{APC_VERSION}",
        SEP,
        f"SQLite: {'✅ OK' if sqlite_ok else '⛔ ERROR'} (db_errors: {db_errors})",
    ]
    if "build_commit" in rt or "run_id" in rt:
        bc = str(rt.get("build_commit") or "UNKNOWN")
        bc_ok = bool(rt.get("build_verified")) and bc.upper() != "UNKNOWN"
        bc_icon = "✅" if bc_ok else "⚠️"
        run_id = str(rt.get("run_id") or "—")
        started_utc = str(rt.get("run_started_ts_utc") or "—")
        lines.append(f"Сборка: {bc} {bc_icon} · run={run_id} · старт {started_utc}")
    if worker_enabled is not None or "paused" in rt:
        worker_txt = "—" if worker_enabled is None else ("ВКЛ" if worker_enabled else "ВЫКЛ")
        paused_txt = "—" if "paused" not in rt else ("ПАУЗА" if rt.get("paused") else "АКТИВЕН")
        lines.append(f"Воркер: {worker_txt} · Приём: {paused_txt}")

    acc_halt = bool(rt.get("accounting_halt"))
    acc_errs = int(rt.get("accounting_error_count") or 0)
    last_acc_err = rt.get("last_accounting_error")
    if acc_halt:
        err_suffix = f": {last_acc_err}" if last_acc_err else ""
        lines.append(f"Accounting: ⛔ HALT (ошибок: {acc_errs}{err_suffix})")
    else:
        lines.append(f"Accounting: ✅ OK (ошибок: {acc_errs})")

    lines.extend(
        [
            SEP,
            "Задержки и котировки:",
            f"• Loop latency: last {_fmt_ms(rt.get('loop_latency_ms'))} · p95 {_fmt_ms(rt.get('loop_latency_p95_ms'))}",
            f"• Eval latency p95 (24ч): {_fmt_ms(h.get('eval_latency_p95_ms'))}",
            f"• Quote age p95 (24ч): ref {_fmt_ms(h.get('ref_quote_age_p95_ms'))} · exec {_fmt_ms(h.get('exec_quote_age_p95_ms'))} · skew {_fmt_ms(h.get('quote_skew_p95_ms'))}",
        ]
    )
    mon_sla = rt.get("monitoring_sla")
    if isinstance(mon_sla, Mapping) and mon_sla:
        sla_status = str(mon_sla.get("status") or "MARKET_VALIDATION_NOT_OBSERVED")
        obs_pos = int(mon_sla.get("observed_positions") or 0)
        iv = mon_sla.get("interval_ms") if isinstance(mon_sla.get("interval_ms"), Mapping) else {}
        cov_val = mon_sla.get("coverage")
        cov_txt = f"{float(cov_val) * 100.0:.1f}%" if _finite(cov_val) else "—"
        lines.append(SEP)
        lines.append("Сопровождение (SLA Gate 3A):")
        if sla_status == "MARKET_VALIDATION_NOT_OBSERVED" or obs_pos == 0:
            lines.append(f"• Статус: MARKET_VALIDATION_NOT_OBSERVED (позиций: {obs_pos})")
        else:
            icon = "✅" if sla_status == "PASS" else "⛔"
            lines.append(
                f"• Статус: {icon} {sla_status} · позиций: {obs_pos} · N={int(iv.get('n') or 0)} · cov={cov_txt}"
            )
            lines.append(
                f"• Интервал p50/p95/p99/max: {_fmt_ms(iv.get('p50'))}"
                f" / {_fmt_ms(iv.get('p95'))} / {_fmt_ms(iv.get('p99'))}"
                f" / {_fmt_ms(iv.get('max'))} · >10s: {int(iv.get('over_10s_count') or 0)}"
            )
            if mon_sla.get("bottleneck"):
                lines.append(f"• Узкое место: {mon_sla.get('bottleneck')}")
    lines.extend(
        [
            SEP,
            "Кандидаты и свежесть:",
            f"• Активных: {int(h.get('active_candidates') or 0)} · истекло (24ч): {int(h.get('expired_candidates') or 0)} · пропуски C (24ч): {int(h.get('missed_confirmations') or 0)}",
            f"• Последнее событие: {_fmt_age(h.get('seconds_since_last_event'))} ({_utc_hms(h.get('last_event_ts'))} UTC)",
            f"• Последняя оценка: {_fmt_age(h.get('seconds_since_last_evaluation'))} ({_utc_hms(h.get('last_evaluation_ts'))} UTC)",
            f"• Последний structural setup: {_fmt_age(h.get('seconds_since_last_structural_setup'))} ({_utc_hms(h.get('last_structural_setup_ts'))} UTC)",
            SEP,
            "Биржи (REST RTT буфер):",
        ]
    )

    ex_health = rt.get("exchange_health")
    if isinstance(ex_health, Mapping) and ex_health:
        for venue in sorted(ex_health.keys()):
            v = ex_health.get(venue)
            if not isinstance(v, Mapping):
                continue
            label = _venue_label(venue)
            cnt = int(v.get("sample_count") if v.get("sample_count") is not None else (v.get("samples") or 0))
            cap = int(v.get("buffer_capacity") or 200)
            cov = int(v.get("coverage_sec") or 0)
            sat = bool(v.get("buffer_saturated"))
            ok_cnt = int(v.get("ok_count") or 0)
            err_cnt = int(v.get("error_count") or 0)
            sat_tag = " [SATURATED]" if sat else ""
            circuit = (
                f" · ⛔ circuit {int(v.get('circuit_remaining_sec') or 0)}s"
                if v.get("circuit_open")
                else ""
            )
            last_err = f" · err={v.get('last_error_code')}" if v.get("last_error_code") else ""
            if cnt == 0:
                lines.append(f"• {label}: нет REST-замеров (0/{cap}){circuit}")
            else:
                lines.append(
                    f"• {label}: n={cnt}/{cap} · окно {_fmt_age(cov)}{sat_tag} · ok={ok_cnt} err={err_cnt}{circuit}"
                )
                lines.append(
                    f"  RTT last/med/p95: {_fmt_ms(v.get('last_rtt_ms'))}"
                    f" / {_fmt_ms(v.get('median_rtt_ms'))}"
                    f" / {_fmt_ms(v.get('p95_rtt_ms'))}{last_err}"
                )
    else:
        lines.append("• Нет runtime-телеметрии бирж.")

    return _clip_message("\n".join(lines))


def format_candidates_message(
    candidates: Sequence[Any],
    *,
    now_ts: Optional[int] = None,
    limit: int = 15,
) -> str:
    """Format `/apc_candidates` with state, pullback k, stage progress and TTL."""
    rows = list(candidates or ())
    lines = [f"🎯 APC — Активные кандидаты ({len(rows)})", SEP]
    if not rows:
        lines.append("Активных кандидатов сейчас нет.")
        return _clip_message("\n".join(lines))

    safe_limit = max(1, int(limit))
    for cand in rows[:safe_limit]:
        symbol = str(_get_field(cand, "symbol", "—") or "—")
        direction = str(_get_field(cand, "direction", "—") or "—").upper()
        state = str(_get_field(cand, "state", "—") or "—")
        active_k = _get_field(cand, "active_pullback_k", None)
        eval_ks = _parse_json_safe(_get_field(cand, "evaluated_k_json", "[]"), [])
        if active_k is not None:
            k_text = f"k={active_k}"
        elif eval_ks:
            k_text = f"k_eval={','.join(str(x) for x in eval_ks)}"
        else:
            k_text = "k=—"

        raw_flags = _get_field(cand, "stage_flags", None)
        if not isinstance(raw_flags, Mapping):
            raw_flags = _parse_json_safe(_get_field(cand, "stage_flags_json", "{}"), {})
        stage = _furthest_stage(raw_flags)

        expires_ts = _get_field(cand, "expires_ts", None)
        if now_ts is not None and _finite(expires_ts):
            rem = int(expires_ts) - int(now_ts)
            ttl_text = _fmt_age(rem) if rem > 0 else "истёк"
        elif _finite(expires_ts):
            ttl_text = f"до {_utc_hms(expires_ts)} UTC"
        else:
            ttl_text = "—"

        ref_ex = _venue_label(_get_field(cand, "locked_reference_exchange", None))
        exec_ex = _venue_label(_get_field(cand, "locked_execution_exchange", None))
        attempts = int(_get_field(cand, "execution_attempts", 0) or 0)
        best_score = _get_field(cand, "best_score", None)
        score_text = str(int(best_score)) if _finite(best_score) else "—"
        last_reason = _get_field(cand, "last_reject_reason", None)
        reason_suffix = f" · last={last_reason}" if last_reason else ""

        lines.append(f"• {symbol} {direction} · {state} · {k_text} · TTL {ttl_text}")
        lines.append(
            f"  этап: {stage} · {ref_ex}→{exec_ex} · att={attempts} · score={score_text}{reason_suffix}"
        )

    if len(rows) > safe_limit:
        lines.append(f"… и ещё {len(rows) - safe_limit} кандидатов.")
    return _clip_message("\n".join(lines))


def format_nearmiss_message(
    items: Sequence[Mapping[str, Any]],
    *,
    filter_label: str = "priority TRUE→ALL",
    strategy_version: Optional[str] = APC_VERSION,
) -> str:
    """Format `/apc_nearmiss` with explicit TRUE/PARTIAL/DATA_INCOMPLETE tiers."""
    rows = [row for row in (items or ()) if isinstance(row, Mapping)]
    ver_label = f"v{strategy_version}" if strategy_version else "все версии"
    lines = [
        f"🔍 APC — Near-Miss v{APC_VERSION} ({filter_label} · {ver_label} · {len(rows)})",
        SEP,
    ]
    if not rows:
        lines.append("Near-miss оценок (failed_checks = 1) не найдено.")
        return _clip_message("\n".join(lines))

    tier_counts = {
        NEARMISS_TRUE: 0,
        NEARMISS_PARTIAL: 0,
        NEARMISS_DATA_INCOMPLETE: 0,
    }
    for row in rows:
        t = str(row.get("nearmiss_tier") or NEARMISS_PARTIAL)
        tier_counts[t] = tier_counts.get(t, 0) + 1
    lines.append(
        f"Тиры: TRUE {tier_counts[NEARMISS_TRUE]}"
        f" · PARTIAL {tier_counts[NEARMISS_PARTIAL]}"
        f" · DATA_INCOMPLETE {tier_counts[NEARMISS_DATA_INCOMPLETE]}"
    )

    for row in rows:
        symbol = str(row.get("symbol") or "—")
        ref_ex = _venue_label(row.get("reference_exchange"))
        exec_ex = _venue_label(row.get("execution_exchange") or row.get("exchange"))
        tier = str(row.get("nearmiss_tier") or NEARMISS_PARTIAL)
        group = str(row.get("group") or row.get("stage") or "—")
        check_key = str(row.get("check_key") or "—")
        reason = str(row.get("reason") or "—")
        val_txt = _fmt_check_val(check_key, row.get("value"))
        thr_txt = _fmt_check_val(check_key, row.get("threshold"))
        score = row.get("score")
        score_txt = str(int(score)) if _finite(score) else "—"
        ts_txt = _utc_hms(row.get("eval_ts") or row.get("time"))
        unverified = [str(x) for x in (row.get("unverified_checks") or []) if x]

        lines.append(SEP)
        lines.append(f"• {symbol} ({ref_ex}→{exec_ex}) · {ts_txt} UTC · [{tier}]")
        lines.append(
            f"  Провал: {group}.{check_key} ({reason}) · {val_txt} vs {thr_txt} · score={score_txt}"
        )
        if unverified:
            shown = ", ".join(unverified[:5])
            extra = f" (+{len(unverified) - 5})" if len(unverified) > 5 else ""
            lines.append(f"  Не проверено ({len(unverified)}): {shown}{extra}")
    return _clip_message("\n".join(lines))


def format_explain_message(
    explain: Optional[Mapping[str, Any]],
    *,
    symbol_query: str = "",
) -> str:
    """Format `/apc_explain SYMBOL` with 9 groups, exact tick ECONOMICS and 4dp spread/basis."""
    if not isinstance(explain, Mapping):
        if not str(symbol_query or "").strip():
            return "Использование: /apc_explain <SYMBOL> (например: /apc_explain SOLUSDT)"
        return f"🔎 APC Explain — {str(symbol_query).strip().upper()}: оценок в базе не найдено."

    ev = explain.get("evaluation")
    if not isinstance(ev, Mapping):
        ev = {}
    symbol = str(explain.get("symbol") or ev.get("symbol") or symbol_query or "—")
    side = str(ev.get("side") or "—").upper()
    status = str(ev.get("status") or "—")
    ver = str(ev.get("strategy_version") or APC_VERSION)
    ref_ex = _venue_label(ev.get("reference_exchange"))
    exec_ex = _venue_label(ev.get("exchange"))
    k_val = ev.get("pullback_candles")
    k_txt = f"k={int(k_val)}" if _finite(k_val) else "k=—"
    score = explain.get("score")
    score_txt = str(int(score)) if _finite(score) else "—"
    grade = str(ev.get("grade") or "—")

    lines = [
        f"🔎 APC Explain — {symbol} ({side} · {status} · v{ver})",
        SEP,
        f"Время: {_utc_hms(explain.get('eval_ts'))} UTC · {ref_ex}→{exec_ex} · {k_txt} · Score {score_txt} ({grade})",
        f"Structural: {'YES' if explain.get('structural_signal') else 'NO'}"
        f" · Executable: {'YES' if explain.get('executable_signal') else 'NO'}"
        f" · Failed: {int(explain.get('failed_checks_count') or 0)}",
    ]

    nm_tier = explain.get("nearmiss_tier")
    if nm_tier:
        nm_scope = str(explain.get("nearmiss_scope") or "").strip()
        scope_part = f" ({nm_scope})" if nm_scope else ""
        unv = [str(x) for x in (explain.get("unverified_checks") or []) if x]
        unv_suffix = f" · unverified={len(unv)}" if unv else ""
        lines.append(f"Near-Miss: {nm_tier}{scope_part}{unv_suffix}")

    reasons = [str(r) for r in (explain.get("all_reject_reasons") or []) if r]
    if reasons:
        shown = ", ".join(reasons[:5])
        extra = f" (+{len(reasons) - 5})" if len(reasons) > 5 else ""
        lines.append(f"Причины: {shown}{extra}")

    # 9 check groups
    checks = explain.get("checks")
    groups = checks.get("groups") if isinstance(checks, Mapping) else {}
    items = checks.get("items") if isinstance(checks, Mapping) else {}
    if not isinstance(groups, Mapping):
        groups = {}
    if not isinstance(items, Mapping):
        items = {}

    failed_by_group: dict[str, list[str]] = {}
    for item_key, item_val in items.items():
        if not isinstance(item_val, Mapping):
            continue
        if item_val.get("status") == CHECK_FAIL:
            grp = str(item_val.get("group") or "")
            rsn = str(item_val.get("reason") or item_key)
            failed_by_group.setdefault(grp, []).append(f"{item_key}={rsn}")

    lines.extend([SEP, "9 групп проверок:"])
    for grp in CHECK_GROUPS:
        st = str(groups.get(grp) or CHECK_NOT_EVALUATED)
        icon = _CHECK_STATUS_ICON.get(st, "▫️")
        detail = ""
        if grp in failed_by_group:
            detail = " (" + ", ".join(failed_by_group[grp][:3]) + ")"
        lines.append(f"{icon} {grp}: {st}{detail}")

    # ECONOMICS block
    diag_codes = [str(c) for c in (explain.get("diagnostic_codes") or []) if c]
    econ_feas = explain.get("economic_feasibility")
    no_feasible = (
        econ_feas is False or NO_FEASIBLE_STOP_INTERVAL in diag_codes
    )
    eff_min_ticks = explain.get("effective_min_stop_ticks")
    cfg_min_ticks = explain.get("min_stop_by_config_ticks")
    fric_min_ticks = explain.get("min_stop_by_friction_ticks")
    width_ticks = explain.get("feasible_stop_width_ticks")

    lines.extend(
        [
            SEP,
            "ECONOMICS:",
            f"• Structural SL: {_fmt_pct4(ev.get('structural_stop_pct'))}",
            f"• Configured Min SL: {cfg_min_ticks if cfg_min_ticks is not None else '—'} ticks",
            f"• Effective Min SL: {_fmt_pct4(ev.get('effective_min_stop_pct'))}"
            f" ({eff_min_ticks if eff_min_ticks is not None else '—'} ticks; friction={fric_min_ticks if fric_min_ticks is not None else '—'})",
            f"• Effective Max SL: {_fmt_pct4(explain.get('effective_max_stop_pct'))}"
            f" (target={_fmt_pct4(explain.get('max_stop_by_target_pct'))} · width={width_ticks if width_ticks is not None else '—'} ticks)",
            f"• SL/Friction: {_fmt_num(ev.get('stop_to_friction_ratio'), 2)}"
            f" · Friction: {_fmt_pct4(ev.get('friction_pct'))}"
            f" · Cost share in R: {_fmt_pct2(explain.get('stop_cost_share_pct'))}",
        ]
    )
    if no_feasible:
        lines.append(f"⚠️ {NO_FEASIBLE_STOP_INTERVAL}")

    # Execution / quotes (strictly 4dp for spread and basis)
    spread_val = ev.get("spread_pct_raw")
    if not _finite(spread_val):
        spread_val = ev.get("spread_pct")
    lines.extend(
        [
            SEP,
            "Котировки и исполнение:",
            f"• Spread: {_fmt_pct4(spread_val)}"
            f" · Basis: signed {_fmt_pct4(explain.get('signed_basis_pct'), signed=True)}"
            f" / abs {_fmt_pct4(explain.get('abs_basis_pct'))}",
            f"• Quote age: ref {_fmt_ms(explain.get('ref_quote_age_ms'))}"
            f" · exec {_fmt_ms(explain.get('exec_quote_age_ms'))}"
            f" · skew {_fmt_ms(explain.get('quote_time_skew_ms'))}",
        ]
    )

    attempts = explain.get("execution_attempts")
    if isinstance(attempts, Sequence) and attempts:
        lines.append(f"• Попытки исполнения ({len(attempts)}):")
        for att in list(attempts)[-3:]:
            if not isinstance(att, Mapping):
                continue
            raw_no = att.get("attempt_no")
            no = raw_no if raw_no is not None else "?"
            venue = _venue_label(att.get("venue"))
            if att.get("selected"):
                outcome = "SELECTED"
            elif att.get("reject_reason"):
                outcome = str(att.get("reject_reason"))
            elif att.get("eligible"):
                outcome = "ELIGIBLE"
            else:
                outcome = str(att.get("status") or "REJECTED")
            att_spread = att.get("spread_pct_raw")
            if not _finite(att_spread) and _finite(att.get("spread_bps")):
                att_spread = float(att["spread_bps"]) / 100.0
            if not _finite(att_spread):
                att_spread = att.get("spread_pct")
            att_basis = att.get("signed_basis_pct")
            basis_txt = (
                _fmt_pct4(att_basis, signed=True)
                if _finite(att_basis)
                else _fmt_pct4(att.get("abs_basis_pct"))
            )
            lines.append(
                f"  #{no} {venue}: {outcome} · sp={_fmt_pct4(att_spread)} · bs={basis_txt}"
            )
    else:
        lines.append("• Попытки исполнения: 0")

    return _clip_message("\n".join(lines))


def _safe_cfg_val(value: Any, default: str = "—") -> Any:
    return default if value is None else value


def _normalize_config_report(report: Any) -> dict[str, Any]:
    """Normalize partial or malformed effective-config dicts without raising."""
    data = report if isinstance(report, Mapping) else {}
    raw_params = data.get("parameters")
    params_iter = (
        raw_params
        if isinstance(raw_params, Sequence) and not isinstance(raw_params, (str, bytes))
        else ()
    )
    norm_params: list[dict[str, Any]] = []
    for item in params_iter:
        if not isinstance(item, Mapping):
            continue
        is_eff = bool(item.get("is_effective", True))
        norm_params.append(
            {
                "parameter": _safe_cfg_val(item.get("parameter")),
                "documented_value": _safe_cfg_val(item.get("documented_value")),
                "code_default_value": _safe_cfg_val(item.get("code_default_value")),
                "configured_value": _safe_cfg_val(item.get("configured_value")),
                "effective_value": _safe_cfg_val(item.get("effective_value")),
                "value_source": _safe_cfg_val(item.get("value_source"), "UNKNOWN"),
                "consumed_by": _safe_cfg_val(item.get("consumed_by")),
                "is_effective": is_eff,
                "status": str(
                    item.get("status")
                    or ("EFFECTIVE" if is_eff else CONFIG_PARAMETER_UNUSED)
                ),
                "discrepancy": bool(item.get("discrepancy", False)),
            }
        )

    raw_disc = data.get("discrepancies")
    discrepancies = (
        [str(x) for x in raw_disc if x is not None]
        if isinstance(raw_disc, Sequence) and not isinstance(raw_disc, (str, bytes))
        else [p["parameter"] for p in norm_params if p["discrepancy"]]
    )
    raw_unused = data.get("unused_parameters")
    unused = (
        [str(x) for x in raw_unused if x is not None]
        if isinstance(raw_unused, Sequence) and not isinstance(raw_unused, (str, bytes))
        else [p["parameter"] for p in norm_params if not p["is_effective"]]
    )

    return {
        "strategy_version": _safe_cfg_val(data.get("strategy_version")),
        "signal_model_version": _safe_cfg_val(data.get("signal_model_version")),
        "build_commit": _safe_cfg_val(data.get("build_commit"), "UNKNOWN"),
        "schema_version": _safe_cfg_val(data.get("schema_version")),
        "config_hash": _safe_cfg_val(data.get("config_hash")),
        "historical_v121_status": _safe_cfg_val(
            data.get("historical_v121_status"), "UNKNOWN"
        ),
        "parameters": norm_params,
        "discrepancies": discrepancies,
        "unused_parameters": unused,
    }


def format_config_message(
    report: Mapping[str, Any],
    *,
    mode: str = "summary",
) -> str:
    """Format `/apc_config [diff|all]` without secrets and within Telegram limits."""
    norm = _normalize_config_report(report)
    norm_mode = str(mode or "summary").strip().lower()
    if norm_mode == "diff":
        return _clip_message(
            format_effective_configuration_report(norm, only_discrepancies=True)
        )

    params = norm["parameters"]
    discrepancies = norm["discrepancies"]
    unused = norm["unused_parameters"]

    if norm_mode == "all":
        lines = [
            "APC Effective Configuration (ALL)",
            SEP,
            f"Build: v{norm['strategy_version']} (signal model {norm['signal_model_version']})",
            f"Schema: {norm['schema_version']} · Config Hash: {norm['config_hash']}",
            f"Deployed v1.2.1: {norm['historical_v121_status']}",
            f"Params: {len(params)} · Discrepancies: {len(discrepancies)} · {CONFIG_PARAMETER_UNUSED}: {len(unused)}",
            SEP,
        ]
        for item in params:
            tags: list[str] = []
            if not item["is_effective"]:
                tags.append(str(item["status"]))
            if item["discrepancy"]:
                tags.append("DIFF")
            tag_str = f" [{' '.join(tags)}]" if tags else ""
            lines.append(
                f"{item['parameter']}={item['effective_value']} ({item['value_source']}){tag_str}"
            )
        return _clip_message("\n".join(lines))

    # Default "summary": reserve space for summary_block so CONFIG_PARAMETER_UNUSED is never clipped.
    diff_body = format_effective_configuration_report(norm, only_discrepancies=True)
    unused_text = ", ".join(unused) if unused else "нет"
    summary_block = "\n".join(
        [
            SEP,
            f"Всего параметров: {len(params)} · Расхождений: {len(discrepancies)}",
            f"{CONFIG_PARAMETER_UNUSED}: {unused_text}",
            "Режимы: /apc_config diff · /apc_config all",
        ]
    )
    reserved = len(summary_block) + 1
    if len(diff_body) + reserved <= TELEGRAM_SAFE_LIMIT:
        return f"{diff_body}\n{summary_block}"
    body_budget = max(1, TELEGRAM_SAFE_LIMIT - reserved)
    return f"{_clip_message(diff_body, limit=body_budget)}\n{summary_block}"


# ---------------------------------------------------------------------------
# Unified command router helper for bot/main.py
# ---------------------------------------------------------------------------


def parse_barriers_args(
    args: Sequence[str],
    *,
    now_ts: Optional[int] = None,
) -> tuple[Optional[int], str, Optional[str], bool]:
    """Parse `/apc_barriers [24h|7d|all] [E0|E1|E2|quality]` arguments."""
    now = int(now_ts) if now_ts is not None else int(time.time())
    since_sec: Optional[int] = now - 7 * 86400
    window_label = "7d"
    anchor_filter: Optional[str] = None
    quality_mode = False
    for raw in args:
        token = str(raw or "").strip()
        if not token:
            continue
        low = token.lower()
        upper = token.upper()
        if low in ("24h", "24ч", "1d", "day"):
            since_sec = now - 86400
            window_label = "24h"
        elif low in ("7d", "7д", "week"):
            since_sec = now - 7 * 86400
            window_label = "7d"
        elif low in ("all", "все", "всё"):
            since_sec = None
            window_label = "all"
        elif upper in ("E0", "E1", "E2", "E3", "E4"):
            anchor_filter = upper
        elif upper in ("QUALITY", "Q"):
            quality_mode = True
    since_ms = int(since_sec) * 1000 if since_sec is not None else None
    return since_ms, window_label, anchor_filter, quality_mode


def format_barriers_message(
    report: Mapping[str, Any],
    *,
    window_label: str = "7d",
    quality_mode: bool = False,
) -> str:
    """Format `/apc_barriers` with exact denominators, capacity loss, and DATA QUALITY."""
    r = report or {}
    anchor_label = str(r.get("anchor_filter") or "ALL")
    g35 = r.get("gate35a") or {}
    lines = [
        f"📐 APC BARRIERS | {window_label} ({anchor_label})",
        "Mode: RESEARCH ONLY",
        SEP,
        f"ROOT OPPORTUNITIES: {int(r.get('root_opportunities') or 0)}",
        f"• Sample selected: {int(r.get('sample_selected') or 0)}",
        f"• Capacity admitted: {int(r.get('capacity_admitted') or 0)} (rejected: {int(r.get('capacity_rejected') or 0)})",
        f"• Completed: {int(r.get('trajectories_completed') or 0)} / {int(r.get('trajectories_total') or 0)}"
        + (
            f" (active: {int(r.get('trajectories_active') or 0)}, truncated: {int(r.get('trajectories_truncated') or 0)})"
            if int(r.get("trajectories_active") or 0) > 0 or int(r.get("trajectories_truncated") or 0) > 0
            else ""
        ),
        f"• Capacity loss: {float(r.get('capacity_loss_pct') or 0.0):.2f}% [{r.get('capacity_status') or 'UNKNOWN'}]",
        f"• Incomplete: {float(r.get('incomplete_pct') or 0.0):.2f}%",
    ]
    if not quality_mode:
        lines.extend(
            [
                SEP,
                f"Якорь {anchor_label} (Ref valid: {int(r.get('reference_valid') or 0)} · Exec valid: {int(r.get('executable_valid') or 0)}/{int(r.get('execution_trajectories_count') or 0)} trj · Risk valid: {int(r.get('risk_valid') or 0)})",
                "Observed before INITIAL SL (hits/denom · bounds):",
            ]
        )
        barriers = r.get("barriers") or {}
        for label in ("+0.25R", "+0.50R", "+0.75R", "+1.00R", "+1.50R", "+2.00R", "+3.00R"):
            item = barriers.get(label) or {}
            denom = int(item.get("denom") or 0)
            hits = int(item.get("target_first") or 0)
            if denom > 0:
                pct = float(item.get("hit_pct") or 0.0)
                lo = float(item.get("bounds_lower") or 0.0)
                hi = float(item.get("bounds_upper") or 0.0)
                lines.append(f"• {label}: {pct:.1f}% ({hits}/{denom}) · [{lo:.1f}%..{hi:.1f}%]")
            else:
                lines.append(f"• {label}: — (0/0)")
        mfe = r.get("median_mfe_r")
        mae = r.get("median_mae_r")
        lines.append(
            f"• Median MFE/MAE: {f'{mfe:.2f}R' if mfe is not None else '—'} / {f'{mae:.2f}R' if mae is not None else '—'}"
        )
        lines.append(
            f"• Ambiguous: {float(r.get('ambiguous_pct') or 0.0):.2f}% · Max gap: {int(r.get('max_data_gap_ms') or 0)}ms"
        )

    lines.extend(
        [
            SEP,
            "DATA QUALITY:",
            f"• Unique roots: {int(r.get('root_opportunities') or 0)} · symbols: {int(r.get('unique_symbols') or 0)} · days: {int(r.get('unique_trading_days') or 0)}",
            f"• Ref valid: {int(r.get('reference_valid') or 0)} · Exec coverage: {float(r.get('executable_coverage_pct') or 0.0):.1f}% (exec-trj: {int(r.get('execution_trajectories_count') or 0)}) · TS reliable: {int(r.get('timestamp_reliable_count') or 0)}"
            + (
                f" (act: {int(r.get('timestamp_reliable_active') or 0)}, fin: {int(r.get('timestamp_reliable_finalized') or 0)})"
                if int(r.get("trajectories_active") or 0) > 0
                else ""
            ),
            f"• Data gaps: {int(r.get('total_data_gaps') or 0)} · max: {int(r.get('max_data_gap_ms') or 0)}ms",
            f"• Representative: {r.get('capacity_status') or 'NOT_ESTABLISHED'}",
            f"• Gate 3.5A: {g35.get('verdict') or 'INCONCLUSIVE'}",
        ]
    )
    return _clip_message("\n".join(lines))


def handle_apc_observability_command(
    cmd: str,
    args: Sequence[str],
    *,
    now_ts: Optional[int] = None,
    runtime_status_fn: Optional[Callable[[int], Mapping[str, Any]]] = None,
    worker_enabled: Optional[bool] = None,
    runner_config: Optional[Any] = None,
) -> str:
    """Execute a read-only APC observability command and return Telegram plain text."""
    now = int(now_ts) if now_ts is not None else int(datetime.now(timezone.utc).timestamp())
    command = str(cmd or "").strip().lower()

    if command == "/apc_funnel":
        since_ts, window_label, version = parse_window_arg(
            args, now_ts=now, default_version=apc_storage.APC_STRATEGY_VERSION
        )
        funnel = apc_storage.get_apc_funnel(
            since_ts=since_ts,
            until_ts=(now if since_ts is not None else None),
            strategy_version=version,
        )
        cohort: Optional[Mapping[str, Any]] = None
        if since_ts is not None:
            try:
                cohort = apc_storage.get_apc_funnel_cohort(
                    start_ts=since_ts,
                    end_ts=now,
                    strategy_version=version,
                )
            except Exception:
                cohort = None
        return format_funnel_message(
            funnel,
            window_label=window_label,
            strategy_version=version,
            cohort=cohort,
        )

    if command == "/apc_desync":
        since_ts, window_label, version = parse_window_arg(
            args, now_ts=now, default_version=apc_storage.APC_STRATEGY_VERSION
        )
        stats = apc_storage.get_apc_desync_stats(
            since_ts=since_ts, strategy_version=version
        )
        return format_desync_message(
            stats, window_label=window_label, strategy_version=version
        )

    if command == "/apc_health":
        health = apc_storage.get_apc_system_health(
            now_ts=now, strategy_version=apc_storage.APC_STRATEGY_VERSION
        )
        runtime_status: Optional[Mapping[str, Any]] = None
        if callable(runtime_status_fn):
            try:
                runtime_status = runtime_status_fn(now)
            except Exception:
                runtime_status = None
        return format_health_message(
            health,
            runtime_status,
            worker_enabled=worker_enabled,
            now_ts=now,
        )

    if command == "/apc_candidates":
        candidates = apc_storage.get_active_candidates(
            strategy_version=apc_storage.APC_STRATEGY_VERSION
        )
        return format_candidates_message(candidates, now_ts=now)

    if command == "/apc_nearmiss":
        limit, tier, filter_label = parse_nearmiss_args(args)
        items = apc_storage.get_apc_nearmiss(
            since_ts=None,
            limit=limit,
            strategy_version=apc_storage.APC_STRATEGY_VERSION,
            tier=tier,
        )
        return format_nearmiss_message(
            items,
            filter_label=filter_label,
            strategy_version=apc_storage.APC_STRATEGY_VERSION,
        )

    if command == "/apc_explain":
        symbol = str(args[0]).strip() if args else ""
        if not symbol:
            return format_explain_message(None, symbol_query="")
        version = (
            str(args[1]).strip().lstrip("vV")
            if len(args) >= 2 and str(args[1]).strip()
            else None
        )
        if version and version.lower() in ("all", "все"):
            version = None
        explain = apc_storage.get_apc_symbol_explain(symbol, strategy_version=version)
        return format_explain_message(explain, symbol_query=symbol)

    if command == "/apc_config":
        mode = parse_config_mode(args)
        report = collect_effective_configuration(runner_config=runner_config)
        return format_config_message(report, mode=mode)

    if command == "/apc_barriers":
        from backend.apc.opportunity_tracker import get_barriers_report

        since_ms, window_label, anchor_filter, quality_mode = parse_barriers_args(
            args, now_ts=now
        )
        report = get_barriers_report(
            since_ts_ms=since_ms,
            anchor_type=anchor_filter,
        )
        return format_barriers_message(
            report,
            window_label=window_label,
            quality_mode=quality_mode,
        )

    if command == "/apc_strategies":
        from backend.apc.research.comparison import get_multi_strategy_overview

        since_ms, window_label, _, _ = parse_barriers_args(args, now_ts=now)
        ov = get_multi_strategy_overview(since_ts_ms=since_ms)
        lines = [
            f"🧭 MULTI-STRATEGY RESEARCH ({window_label})",
            "Mode: STRICT SHADOW · LIVE: DISABLED",
            SEP,
        ]
        icons = {"APC": "🔵 APC — Continuation", "VEB": "🟢 VEB — Breakout", "LSR": "🟠 LSR — Reversal"}
        for sid in ("APC", "VEB", "LSR"):
            st = ov["strategies"][sid]
            wr = f"{st['win_rate_pct']:.1f}%" if st["win_rate_pct"] is not None else "—"
            lines.extend(
                [
                    icons[sid],
                    f"• Signals: {st['signals']} · Opened: {st['opened']} · Closed: {st['closed']}",
                    f"• WR: {wr} · Total R: {st['total_r']:+.2f}R · Net: {st['net_pnl_usd']:+.2f} USDT",
                    f"• Sample: {st['sample_adequacy']}",
                ]
            )
        lines.append("Примечание: APC Signals = eval-записи structural_signal=1 (≠ уник. кандидаты).")
        lines.append("EDGE: NOT VALIDATED")
        return _clip_message("\n".join(lines))

    if command == "/apc_strategy":
        from backend.apc.research.comparison import get_strategy_funnel_detail
        from backend.apc.research.types import StrategyId

        target_raw = str(args[0]).strip().upper() if args else "VEB"
        try:
            strat = StrategyId(target_raw)
        except ValueError:
            strat = StrategyId.VEB
        since_ms, window_label, _, _ = parse_barriers_args(args[1:], now_ts=now)
        d = get_strategy_funnel_detail(strat, since_ts_ms=since_ms)
        lines = [
            f"📊 {d['strategy_id']} | {window_label}",
            SEP,
            f"• Universe: {d['universe_symbols']} · Candle evals: {d['candle_evaluations']}",
            f"• Structural: {d['structural_signals']} · Executable: {d['executable_signals']} · Opened: {d['opened_positions']}",
            "TOP REJECTIONS:",
        ]
        if d["top_rejections"]:
            for reason, cnt in d["top_rejections"][:5]:
                lines.append(f"• {reason}: {cnt}")
        else:
            lines.append("• нет")
        return _clip_message("\n".join(lines))

    if command == "/apc_compare":
        from backend.apc.research.comparison import get_multi_strategy_overview

        since_ms, window_label, _, _ = parse_barriers_args(args, now_ts=now)
        ov = get_multi_strategy_overview(since_ts_ms=since_ms)
        lines = [f"⚖️ STRATEGY COMPARISON ({window_label})", SEP]
        for sid in ("APC", "VEB", "LSR"):
            st = ov["strategies"][sid]
            exp = f"{st['expectancy_r']:+.2f}R" if st["expectancy_r"] is not None else "—"
            wr = f"{st['win_rate_pct']:.1f}%" if st["win_rate_pct"] is not None else "—"
            lines.append(
                f"• {sid}: trades={st['closed']} · WR={wr} · E={exp} · Total={st['total_r']:+.2f}R · DD={st['max_drawdown_r']:.2f}R [{st['sample_adequacy']}]"
            )
        return _clip_message("\n".join(lines))

    if command == "/apc_positions":
        from backend.apc.research.comparison import get_all_open_shadow_positions

        pos = get_all_open_shadow_positions()
        lines = [
            "📌 SHADOW POSITIONS",
            SEP,
            f"• APC: {len(pos['APC'])}/8 · VEB: {len(pos['VEB'])}/3 · LSR: {len(pos['LSR'])}/3",
        ]
        for sid, icon in (("VEB", "🟢"), ("LSR", "🟠")):
            for item in pos[sid][:6]:
                lines.append(
                    f"{icon} {sid} {item['direction']} {item['symbol']} ({item['execution_exchange']}) · entry={item['entry_ticks']}"
                )
        if pos["total_open"] == 0:
            lines.append("• Открытых виртуальных позиций нет")
        return _clip_message("\n".join(lines))

    if command == "/apc_regimes":
        from backend.apc.research.comparison import get_regime_breakdown

        since_ms, window_label, _, _ = parse_barriers_args(args, now_ts=now)
        reg = get_regime_breakdown(since_ts_ms=since_ms)
        lines = [f"🌐 MARKET REGIMES ({window_label})", SEP]
        for rg in ("TREND_UP", "TREND_DOWN", "RANGE"):
            lines.append(rg)
            for sid in ("APC", "VEB", "LSR"):
                c = reg[rg][sid]
                lines.append(f"• {sid}: n={c['closed']} · {c['total_r']:+.2f}R [{c['status']}]")
        return _clip_message("\n".join(lines))

    if command == "/apc_missed":
        from backend.apc.research.comparison import get_missed_opportunities_report
        from backend.apc.research.types import StrategyId

        since_ms, window_label, _, _ = parse_barriers_args(args, now_ts=now)
        strat_filter: Optional[StrategyId] = None
        for raw in args:
            up = str(raw or "").strip().upper()
            if up in ("APC", "VEB", "LSR"):
                strat_filter = StrategyId(up)
        rep = get_missed_opportunities_report(since_ts_ms=since_ms, strategy_id=strat_filter)
        lines = [f"🔍 MISSED OPPORTUNITIES ({window_label})", SEP]
        if not rep["strategies"]:
            lines.append("• Пропущенных структурных сигналов нет")
        else:
            for sid, item in sorted(rep["strategies"].items()):
                lines.append(f"• {sid}: rejected={item['rejected_signals']} · tracked={item['tracked']}")
                for rr, cnt in item["top_rejections"][:3]:
                    lines.append(f"  - {rr}: {cnt}")
        return _clip_message("\n".join(lines))

    raise ValueError(f"Unsupported APC observability command: {cmd!r}")


APC_OBSERVABILITY_COMMANDS = (
    "/apc_funnel",
    "/apc_desync",
    "/apc_health",
    "/apc_candidates",
    "/apc_nearmiss",
    "/apc_explain",
    "/apc_config",
    "/apc_barriers",
    "/apc_strategies",
    "/apc_strategy",
    "/apc_compare",
    "/apc_positions",
    "/apc_regimes",
    "/apc_missed",
)

__all__ = [
    "APC_OBSERVABILITY_COMMANDS",
    "TELEGRAM_SAFE_LIMIT",
    "format_barriers_message",
    "format_candidates_message",
    "format_config_message",
    "format_desync_message",
    "format_explain_message",
    "format_funnel_message",
    "format_health_message",
    "format_nearmiss_message",
    "handle_apc_observability_command",
    "parse_barriers_args",
    "parse_config_mode",
    "parse_nearmiss_args",
    "parse_window_arg",
]
