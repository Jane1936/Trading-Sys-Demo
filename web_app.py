"""Minimal Flask web app for abnormal wick events.

Run:
    flask --app 'web_app:create_app()' run --host 0.0.0.0 --port 5000
"""

from __future__ import annotations

import ast
from io import BytesIO
import os
import sqlite3
import threading
import time
from zipfile import ZIP_DEFLATED, ZipFile
from dataclasses import asdict
from decimal import Decimal
from datetime import datetime, timedelta, timezone

from flask import Flask, jsonify, redirect, render_template, request, send_file, url_for
import requests

from binance_account_manager import BinanceAccountConfigError, BinanceAccountManager
from break_even_take_profit import BreakEvenTakeProfitStrategy
import collector
import db_config
import feature_flags
from config_database import initialize_config_database
from cooldown_module import CooldownModule
from openable_symbol_module import OpenableSymbolModule
from openable_symbol_settings import get_settings as get_openable_symbol_settings, set_settings as set_openable_symbol_settings
from pre_safety_module import PreSafetyModule
from partial_take_profit import PartialTakeProfitStrategy
from dynamic_profit_protection import DynamicProfitProtection
from price_gain_take_profit import PriceGainTakeProfit
from price_gain_take_profit_settings import (
    get_settings as get_price_gain_take_profit_settings,
    set_settings as set_price_gain_take_profit_settings,
)
from hard_take_profit_settings import (
    get_settings as get_hard_take_profit_settings,
    set_settings as set_hard_take_profit_settings,
)
from dynamic_profit_protection_settings import (
    get_settings as get_dynamic_profit_protection_settings,
    set_settings as set_dynamic_profit_protection_settings,
)
from margin_budget_settings import get_settings as get_margin_budget_settings, set_settings as set_margin_budget_settings
from trailing_stop_tracker import TrailingStopTracker
from trailing_reduction_tracker import TrailingReductionTracker
from holding_position_scoring import HoldingPositionScoringSystem
from scoring_system import (
    ScoringSystem,
    get_rule_score_weight_settings,
    set_rule_score_weight_settings,
)
from scoring_rule_election import get_settings as get_rule_election_settings, set_settings as set_rule_election_settings
from trading_experiment import ExperimentConfig, TradingExperiment
import real_trading
import backtest_system
from market_filter_module import MarketFilterModule
import allusdt_24h_ticker
import alpha_observer
from market_filter_settings import (
    get_settings as get_market_filter_settings,
    set_settings as set_market_filter_settings,
)
from weak_market_profit_adjustment import (
    WeakMarketProfitAdjustmentModule,
    get_settings as get_weak_market_profit_settings,
    set_settings as set_weak_market_profit_settings,
)
from reduction_module_settings import (
    get_settings as get_reduction_module_settings,
    set_settings as set_reduction_module_settings,
)
from position_limit_settings import (
    get_settings as get_position_limit_settings,
    set_settings as set_position_limit_settings,
)
from add_position_permission_module import AddPositionPermissionModule
from dynamic_open_threshold import (
    DynamicOpenThresholdModule,
    get_settings as get_dynamic_open_threshold_settings,
    set_settings as set_dynamic_open_threshold_settings,
)
from dynamic_add_position_threshold import DynamicAddPositionThresholdModule
from zombie_force_liquidation import ZombieForceLiquidationModule
from zombie_force_liquidation_settings import get_settings as get_zombie_force_settings, set_settings as set_zombie_force_settings
from sqlite_recovery import (
    is_malformed_database_error,
    quick_check_sqlite_database,
)

app = Flask(__name__)

LIVE_ACCOUNT_SNAPSHOT_TABLE = "live_account_equity_snapshots"


def _init_live_account_snapshot_table() -> None:
    """Create the durable source used by the live account equity display."""
    with db_config.connect_sqlite(db_config.REAL_TRADING_CORE_DB_PATH) as conn:
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {LIVE_ACCOUNT_SNAPSHOT_TABLE} (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                recorded_at INTEGER NOT NULL,
                account_balance_usdt TEXT NOT NULL,
                available_balance_usdt TEXT NOT NULL DEFAULT '',
                unrealized_pnl_usdt TEXT NOT NULL DEFAULT '',
                source TEXT NOT NULL DEFAULT 'manual_balance_query'
            )
        """)
        conn.execute(f"CREATE INDEX IF NOT EXISTS idx_{LIVE_ACCOUNT_SNAPSHOT_TABLE}_recorded_at ON {LIVE_ACCOUNT_SNAPSHOT_TABLE}(recorded_at DESC)")


def _record_live_account_snapshot(payload: dict) -> dict:
    balances = payload.get("balances") or []
    usdt = next((row for row in balances if str(row.get("asset", "")).upper() == "USDT"), None)
    if not usdt or usdt.get("balance") in (None, ""):
        return None
    recorded_at = int(payload.get("queried_at") or time.time() * 1000)
    snapshot = {
        "recorded_at": recorded_at,
        "account_balance_usdt": str(usdt.get("balance")),
        "available_balance_usdt": str(usdt.get("available_balance") or ""),
        "unrealized_pnl_usdt": str(usdt.get("cross_un_pnl") or ""),
    }
    _init_live_account_snapshot_table()
    with db_config.connect_sqlite(db_config.REAL_TRADING_CORE_DB_PATH) as conn:
        conn.execute(
            f"INSERT INTO {LIVE_ACCOUNT_SNAPSHOT_TABLE} (recorded_at, account_balance_usdt, available_balance_usdt, unrealized_pnl_usdt) VALUES (?, ?, ?, ?)",
            (snapshot["recorded_at"], snapshot["account_balance_usdt"], snapshot["available_balance_usdt"], snapshot["unrealized_pnl_usdt"]),
        )
    return snapshot


def _live_equity_returns() -> dict[str, float | None]:
    """Return the current live-account returns after a balance snapshot."""
    now_ms = int(time.time() * 1000)
    seven_day_since_ms = now_ms - int(timedelta(days=7).total_seconds() * 1000)
    fifteen_day_since_ms = now_ms - int(timedelta(days=15).total_seconds() * 1000)

    def as_float(value: Decimal | None) -> float | None:
        return float(value) if value is not None else None

    return {
        "seven_day": as_float(
            _equity_return(
                _experiment_equity_trend_rows(
                    seven_day_since_ms, db_config.REAL_TRADING_CORE_DB_PATH
                )
            )
        ),
        "fifteen_day": as_float(
            _equity_return(
                _experiment_equity_trend_rows(
                    fifteen_day_since_ms, db_config.REAL_TRADING_CORE_DB_PATH
                )
            )
        ),
    }

DB_PATH = db_config.BASE_DB_PATH
BASE_DB_PATH = db_config.BASE_DB_PATH
CONFIG_DB_PATH = db_config.CONFIG_DB_PATH
SCORING_DB_PATH = db_config.SCORING_DB_PATH
TRADING_DB_PATH = db_config.TRADING_DB_PATH
MARKET_DB_PATH = db_config.MARKET_DB_PATH
ALPHA_DB_PATH = db_config.ALPHA_DB_PATH
DEFAULT_TRADING_EQUITY_USDT = Decimal("1000")
WEB_SQLITE_QUICK_CHECK_ON_REQUEST = (
    os.getenv("WEB_SQLITE_QUICK_CHECK_ON_REQUEST", "").strip().lower()
    in {"1", "true", "yes", "on"}
)


def _simulation_config() -> ExperimentConfig:
    max_margin_cost = None
    if feature_flags.is_feature_enabled(feature_flags.MARGIN_COST_LIMIT, CONFIG_DB_PATH):
        max_margin_cost = get_margin_budget_settings(CONFIG_DB_PATH)[
            "simulation_max_margin_cost_usdt"
        ]
    return ExperimentConfig(max_margin_cost_usdt=max_margin_cost)


_db_recovery_checked_path: str | None = None

# Analytics are derived from historical tables that change much more often
# than the Alpha universe.  Keying the short-lived cache by the latest Alpha
# snapshot prevents one snapshot's results from leaking into the next one.
ALPHA_ANALYTICS_CACHE_TTL_SECONDS = 45
_alpha_analytics_cache: dict[tuple[str, int], tuple[float, list[dict]]] = {}
_alpha_analytics_cache_lock = threading.Lock()


def _cached_alpha_analytics(module: str, observed_at: int, loader):
    """Return a copy of a cached Alpha analytics result, suppressing stampedes."""
    key = (module, observed_at)
    now = time.monotonic()
    with _alpha_analytics_cache_lock:
        cached = _alpha_analytics_cache.get(key)
        if cached is not None and now - cached[0] < ALPHA_ANALYTICS_CACHE_TTL_SECONDS:
            return [dict(row) for row in cached[1]]

        result = loader()
        _alpha_analytics_cache[key] = (now, [dict(row) for row in result])
        # There can only be one useful snapshot per module.  Keeping stale
        # keys would make a long-running web worker grow without bound.
        for stale_key in list(_alpha_analytics_cache):
            if stale_key[0] == module and stale_key != key:
                del _alpha_analytics_cache[stale_key]
        return [dict(row) for row in result]


def create_app() -> Flask:
    """Initialize and verify all schemas before exposing any Web endpoint.

    Gunicorn must use this factory rather than importing the global ``app``
    directly.  Keeping initialization in the process factory also avoids
    mutating production databases when test code merely imports this module.
    """
    from app import verify_worker_databases_read_only

    verify_worker_databases_read_only()
    return app


def _base_db_path() -> str:
    return DB_PATH

def _scoring_db_path() -> str:
    return DB_PATH if DB_PATH != BASE_DB_PATH else SCORING_DB_PATH

def _trading_db_path() -> str:
    return DB_PATH if DB_PATH != BASE_DB_PATH else TRADING_DB_PATH

def _market_db_path() -> str:
    return DB_PATH if DB_PATH != BASE_DB_PATH else MARKET_DB_PATH



def _current_open_block_notice(openable_round_ts, market_filter_results, dynamic_open_threshold_results):
    """Build the current-round opening restriction shown above openable symbols.

    A dynamic threshold can leave the candidate list empty while still reporting
    ``allow_new_positions=True``.  Surface that minimum explicitly so an empty
    list is not mistaken for an account-balance problem.
    """
    if not openable_round_ts:
        return None
    market_result = next(
        (row for row in market_filter_results if row.decision_round_ts == openable_round_ts),
        None,
    )
    dynamic_result = next(
        (row for row in dynamic_open_threshold_results if row.decision_round_ts == openable_round_ts),
        None,
    )
    reasons = []
    if market_result is not None and not market_result.allow_new_positions:
        reasons.append(f"独立市场过滤模块：{market_result.reason}")
    if dynamic_result is not None and not dynamic_result.allow_new_positions:
        reasons.append(f"动态开仓门槛：{dynamic_result.reason}")
    elif dynamic_result is not None and getattr(dynamic_result, "min_open_total_score", None) is not None:
        reasons.append(
            f"动态开仓门槛：本轮总分需≥{dynamic_result.min_open_total_score}"
            f"（{dynamic_result.reason}）"
        )
    if not reasons:
        return None
    return "；".join(reasons)

def _ensure_web_database_usable() -> None:
    global _db_recovery_checked_path
    if _db_recovery_checked_path == DB_PATH:
        return
    ok, detail = quick_check_sqlite_database(DB_PATH)
    if not ok:
        app.logger.error(
            "SQLite quick_check failed for %s: %s; live quarantine disabled",
            DB_PATH,
            detail,
        )
    _db_recovery_checked_path = DB_PATH


@app.before_request
def _recover_malformed_database_before_request() -> None:
    if WEB_SQLITE_QUICK_CHECK_ON_REQUEST:
        _ensure_web_database_usable()


@app.errorhandler(sqlite3.DatabaseError)
def _handle_sqlite_database_error(exc: sqlite3.DatabaseError):
    if not is_malformed_database_error(exc):
        return jsonify({"error": str(exc)}), 502
    _fence_malformed_databases()
    app.logger.exception("Malformed SQLite database detected and fenced for worker recovery")
    return jsonify({"error": "SQLite database is malformed and is being automatically recovered."}), 503


def _fence_malformed_databases() -> list[str]:
    fenced = []
    for path in db_config.DB_LABELS.values():
        ok, detail = quick_check_sqlite_database(path)
        if ok:
            continue
        marker = db_config.database_recovery_marker(path)
        with open(marker, "w", encoding="utf-8") as fh:
            fh.write(f"web detected: {detail}\n")
        fenced.append(path)
    return fenced



def _safe_page_module(label: str, loader, default):
    """Load one dashboard module without letting its failure break the page."""
    try:
        return loader(), None
    except Exception as exc:
        error_text = str(exc)
        if is_malformed_database_error(exc):
            _fence_malformed_databases()
            checks = []
            for path in db_config.DB_LABELS.values():
                ok, detail = quick_check_sqlite_database(path)
                if not ok:
                    checks.append(f"{path}: {detail}")
            error_text += "; 已禁止新业务访问，worker 正在自动恢复"
            if checks:
                error_text += "；检查失败：" + "; ".join(checks)
        app.logger.exception("Dashboard module failed: %s", label)
        return default, {"label": label, "error": error_text}


def load_settings_context() -> dict:
    """Load only the data needed to render the system settings page."""
    module_errors = []

    def load_setting(label: str, loader, default):
        value, error = _safe_page_module(label, loader, default)
        if error:
            module_errors.append(error)
        return value

    return {
        "module_errors": module_errors,
        "feature_flags": load_setting(
            "功能开关", lambda: feature_flags.list_feature_flags(CONFIG_DB_PATH), []
        ),
        "position_limit_settings": load_setting(
            "最大持仓配置",
            lambda: get_position_limit_settings(CONFIG_DB_PATH),
            {
                "simulation_max_open_positions": 1,
                "live_max_open_positions": 1,
                "max_new_positions_per_round": 5,
                "allusdt_24h_rise_threshold_percent": 4.0,
                "allusdt_24h_rise_max_open_positions": 15,
            },
        ),
        "zombie_force_liquidation_settings": load_setting("僵尸强平时间配置", lambda: get_zombie_force_settings(CONFIG_DB_PATH), {"holding_hours": 24, "allusdt_rise_threshold_percent": 4, "high_rise_holding_hours": 12, "break_even_holding_hours": 48}),
        "margin_budget_settings": load_setting("总仓位成本配置", lambda: get_margin_budget_settings(CONFIG_DB_PATH), {"simulation_max_margin_cost_usdt": Decimal("1000"), "live_max_margin_cost_usdt": Decimal("100")}),
        "dynamic_profit_protection_settings": load_setting(
            "动态利润保护配置",
            lambda: get_dynamic_profit_protection_settings(CONFIG_DB_PATH),
            {
                "enabled": False,
                "simulation_enabled": True,
                "live_enabled": True,
                "allusdt_24h_rise_threshold_percent": 4.0,
                "allusdt_24h_disable_threshold_percent": 10.0,
                "tier_2_min_r": 2,
                "tier_3_min_r": 3,
                "tier_4_min_r": 4,
                "tier_2_drawdown_ratio": 0.4,
                "tier_3_drawdown_ratio": 0.3,
                "tier_4_drawdown_ratio": 0.2,
            },
        ),
        "price_gain_take_profit_settings": load_setting(
            "涨幅止盈配置", lambda: get_price_gain_take_profit_settings(CONFIG_DB_PATH),
            {"simulation_profit_ratio": 0.2, "live_profit_ratio": 0.2},
        ),
        "hard_take_profit_settings": load_setting(
            "硬止盈配置",
            lambda: get_hard_take_profit_settings(CONFIG_DB_PATH),
            {"profit_ratio": 0.2},
        ),
        "market_filter_settings": load_setting(
            "独立市场过滤配置",
            lambda: get_market_filter_settings(CONFIG_DB_PATH),
            {
                "btc_siphon_threshold": 0,
                "market_crash_threshold": 0,
                "allusdt_24h_drop_threshold": -0.05,
                "block_duration_minutes": 1,
            },
        ),
        "dynamic_open_threshold_settings": load_setting(
            "动态开仓门槛配置",
            lambda: get_dynamic_open_threshold_settings(CONFIG_DB_PATH),
            {
                "window_hours": 1,
                "unrestricted_score": 0,
                "restricted_score_floor": 0,
                "min_open_total_score": 0,
            },
        ),
        "scoring_rule_weight_settings": load_setting(
            "评分规则权重", lambda: get_rule_score_weight_settings(CONFIG_DB_PATH), []
        ),
        "scoring_rule_election_settings": load_setting(
            "评分规则选举",
            lambda: get_rule_election_settings(CONFIG_DB_PATH),
            {"combination_mode": "any", "configurations": []},
        ),
        "openable_symbol_settings": load_setting(
            "止损距离与总分映射",
            lambda: get_openable_symbol_settings(CONFIG_DB_PATH),
            {
                "tier_min_percent": 0,
                "tier_max_percent": {"A档": 0, "B档": 0, "C档": 0},
                "bands": [],
            },
        ),
        "weak_market_profit_settings": load_setting(
            "弱势市场止盈配置",
            lambda: get_weak_market_profit_settings(CONFIG_DB_PATH),
            {"trigger_r_multiple": 1.4, "take_profit_fraction": 0.5},
        ),
        "reduction_module_settings": load_setting(
            "减仓模块配置",
            lambda: get_reduction_module_settings(CONFIG_DB_PATH),
            {
                "rule2": {"enabled": False, "reduction_fraction": 0.5},
                "rule5": {"enabled": False, "reduction_fraction": 0.5},
            },
        ),
    }


def load_market_safety_context() -> dict:
    """Load only the data required by the standalone market-safety page."""
    module_errors = []

    def load_module(label: str, loader, default):
        value, error = _safe_page_module(label, loader, default)
        if error:
            module_errors.append(error)
        return value

    return {
        "module_errors": module_errors,
        "active_tab": "tab-market",
        # BTC history remains explicitly user-triggered through /api/btc/5m.
        "btc_5m_rows": [],
        "btc_page": 1,
        "btc_page_size": 24,
        "btc_total_rows": 0,
        "btc_total_pages": 1,
        "market_filter_results": load_module(
            "市场行情过滤",
            lambda: MarketFilterModule(db_path=_market_db_path()).recent_results(limit=100, days=7),
            [],
        ),
        "weak_market_profit_adjustment_results": load_module(
            "弱势市场止盈动态调整",
            lambda: WeakMarketProfitAdjustmentModule(db_path=_market_db_path()).recent_results(limit=100, days=7),
            [],
        ),
        "add_position_permission_results": load_module(
            "加仓权限",
            lambda: AddPositionPermissionModule(db_path=_market_db_path()).recent_results(limit=100, days=7),
            [],
        ),
        "dynamic_add_position_threshold_results": load_module(
            "动态加仓阈值",
            lambda: DynamicAddPositionThresholdModule(db_path=_trading_db_path()).recent_results(limit=100, days=7),
            [],
        ),
        "dynamic_open_threshold_results": load_module(
            "动态开仓门槛",
            lambda: DynamicOpenThresholdModule(db_path=_scoring_db_path()).recent_results(limit=100, days=7),
            [],
        ),
        "dynamic_open_threshold_errors": load_module(
            "动态开仓门槛错误",
            lambda: DynamicOpenThresholdModule.recent_errors(
                error_db_path=_market_db_path(), limit=20, days=7
            ),
            [],
        ),
        "market_filter_settings": load_module(
            "独立市场过滤配置",
            lambda: get_market_filter_settings(CONFIG_DB_PATH),
            {
                "btc_siphon_threshold": 0,
                "market_crash_threshold": 0,
                "allusdt_24h_drop_threshold": -0.05,
                "block_duration_minutes": 1,
            },
        ),
        "weak_market_profit_settings": load_module(
            "弱势市场止盈配置",
            lambda: get_weak_market_profit_settings(CONFIG_DB_PATH),
            {"trigger_r_multiple": 1.4, "take_profit_fraction": 0.5},
        ),
    }


def load_simulation_context() -> dict:
    """Load only paper-trading data required by the simulation page."""
    module_errors = []

    def load_module(label: str, loader, default):
        value, error = _safe_page_module(label, loader, default)
        if error:
            module_errors.append(error)
        return value

    since_ms = int((datetime.now(timezone.utc) - timedelta(days=7)).timestamp() * 1000)
    experiment = TradingExperiment(db_path=_trading_db_path())
    trade_records = load_module(
        "交易实验记录", lambda: experiment.recent_trade_records(limit=100, since_ms=since_ms), []
    )
    positions = load_module("交易持仓快照", lambda: experiment.latest_position_snapshots(limit=100), [])
    equity_rows = load_module("交易权益曲线", lambda: _experiment_equity_trend_rows(since_ms), [])
    fifteen_day_since_ms = since_ms - int(timedelta(days=8).total_seconds() * 1000)
    fifteen_day_equity_rows = load_module(
        "交易权益曲线（近15天）", lambda: _experiment_equity_trend_rows(fifteen_day_since_ms), []
    )
    equity = _latest_trading_equity_usdt(equity_rows)

    holding = HoldingPositionScoringSystem(db_path=_trading_db_path())
    stop_round, stop_checks = load_module("持仓结构止损检查", holding.get_latest_round_checks, (0, []))
    reduction_round, reduction_checks = load_module("持仓减仓检查", holding.get_latest_reduction_checks, (0, []))
    increase_round, increase_checks = load_module("持仓加仓检查", holding.get_latest_increase_checks, (0, []))

    def payload_values(label, loader):
        payload = load_module(label, loader, {"round_ts": 0, "checks": [], "records": []})
        return payload["round_ts"], payload["checks"], payload["records"]

    break_even_round, break_even_checks, break_even_records = payload_values("保本止盈", _break_even_payload)
    trailing_reduction_round, trailing_reduction_checks, trailing_reduction_records = payload_values(
        "移动追踪减仓", _trailing_reduction_payload
    )
    dynamic_round, dynamic_checks, dynamic_records = payload_values("动态利润保护", _dynamic_profit_protection_payload)
    hard_round, hard_checks, hard_records = payload_values("涨幅止盈", _hard_take_profit_payload)

    partial = PartialTakeProfitStrategy(db_path=_trading_db_path())
    partial_round, partial_checks = load_module("分批止盈检查", partial.get_latest_round_checks, (0, []))
    trailing_stop = TrailingStopTracker(db_path=_trading_db_path())
    trailing_stop_round, trailing_stop_checks = load_module(
        "移动追踪止盈检查", trailing_stop.get_latest_round_checks, (0, [])
    )

    return {
        "module_errors": module_errors,
        "active_tab": "tab-simulation",
        "score_band_configs": [],
        "trading_trade_records": trade_records,
        "trading_new_open_symbols": [],
        "trading_position_snapshots": positions,
        "trading_used_margin_usdt": _trading_used_margin_text(positions),
        "trading_equity_usdt": equity,
        "trading_equity_trend_rows": equity_rows,
        "trading_seven_day_return": _equity_return(equity_rows),
        "trading_fifteen_day_return": _equity_return(fifteen_day_equity_rows),
        "trading_open_increase_blocked": _trading_open_increase_blocked(equity, positions),
        "trading_error_records": load_module(
            "交易错误记录", lambda: experiment.recent_error_records(limit=100, since_ms=since_ms), []
        ),
        "zombie_force_liquidation_records": load_module(
            "僵尸强平记录",
            lambda: ZombieForceLiquidationModule(db_path=_trading_db_path()).recent_records(limit=100, since_ms=since_ms),
            [],
        ),
        "holding_stop_loss_round_ts": stop_round,
        "holding_stop_loss_checks": stop_checks,
        "holding_portfolio_risk": load_module("持仓组合风险", holding.get_latest_portfolio_risk, None),
        "holding_reduction_round_ts": reduction_round,
        "holding_reduction_checks": reduction_checks,
        "holding_increase_round_ts": increase_round,
        "holding_increase_checks": increase_checks,
        "holding_increase_pretrigger_rounds": load_module("持仓加仓预触发", holding.latest_pretrigger_increase_rounds, {}),
        "holding_stop_loss_records": load_module("持仓结构止损记录", lambda: holding.recent_stop_loss_records(limit=100), []),
        "holding_reduction_records": load_module("持仓减仓记录", lambda: holding.recent_reduction_records(limit=100), []),
        "holding_reduction_stop_failure_liquidations": load_module("重挂止损失败后强平记录", lambda: holding.recent_reduction_stop_failure_liquidations(limit=100, since_ms=since_ms), []),
        "holding_increase_records": load_module("持仓加仓记录", lambda: holding.recent_increase_records(limit=100, since_ms=since_ms), []),
        "break_even_round_ts": break_even_round, "break_even_checks": break_even_checks, "break_even_records": break_even_records,
        "partial_take_profit_round_ts": partial_round, "partial_take_profit_checks": partial_checks,
        "partial_take_profit_records": load_module("分批止盈记录", lambda: partial.recent_records(limit=100), []),
        "partial_take_profit_errors": load_module("分批止盈错误记录", lambda: partial.recent_errors(limit=100), []),
        "trailing_reduction_round_ts": trailing_reduction_round, "trailing_reduction_checks": trailing_reduction_checks, "trailing_reduction_records": trailing_reduction_records,
        "dynamic_profit_protection_round_ts": dynamic_round, "dynamic_profit_protection_checks": dynamic_checks, "dynamic_profit_protection_records": dynamic_records,
        "hard_take_profit_round_ts": hard_round, "hard_take_profit_checks": hard_checks, "hard_take_profit_records": hard_records,
        "hard_take_profit_settings": load_module("硬止盈配置", lambda: get_hard_take_profit_settings(CONFIG_DB_PATH), {"profit_ratio": 0.2}),
        "trailing_stop_round_ts": trailing_stop_round, "trailing_stop_checks": trailing_stop_checks,
        "trailing_stop_records": load_module("移动追踪止盈记录", lambda: trailing_stop.recent_action_records(limit=100), []),
    }


def load_live_context() -> dict:
    """Load only production-trading data required by the live page."""
    module_errors = []

    def load_module(label: str, loader, default):
        value, error = _safe_page_module(label, loader, default)
        if error:
            module_errors.append(error)
        return value

    since_ms = int((datetime.now(timezone.utc) - timedelta(days=7)).timestamp() * 1000)
    load_module("实盘交易表初始化", real_trading.initialize, None)
    load_module("实盘账户快照表初始化", _init_live_account_snapshot_table, None)
    experiment = load_module("实盘交易实验模块", real_trading.experiment, None)
    trade_records = load_module(
        "实盘交易实验记录",
        lambda: experiment.recent_trade_records(limit=100, since_ms=since_ms),
        [],
    )
    positions = load_module(
        "实盘交易持仓快照", lambda: experiment.latest_position_snapshots(limit=100), []
    )
    equity_rows = load_module(
        "实盘交易权益曲线",
        lambda: _experiment_equity_trend_rows(since_ms, db_config.REAL_TRADING_CORE_DB_PATH),
        [],
    )
    fifteen_day_since_ms = since_ms - int(timedelta(days=8).total_seconds() * 1000)
    fifteen_day_equity_rows = load_module(
        "实盘交易权益曲线（近15天）",
        lambda: _experiment_equity_trend_rows(fifteen_day_since_ms, db_config.REAL_TRADING_CORE_DB_PATH),
        [],
    )
    initial_equity = load_module(
        "实盘初始净值", lambda: real_trading.config().initial_equity_usdt, DEFAULT_TRADING_EQUITY_USDT
    )
    equity = _latest_trading_equity_usdt(equity_rows) if equity_rows else initial_equity
    holding = load_module("实盘持仓评分模块", real_trading.holding_scoring, None)
    stop_round, stop_checks = load_module("实盘持仓结构止损检查", holding.get_latest_round_checks, (0, []))
    reduction_round, reduction_checks = load_module("实盘持仓减仓检查", holding.get_latest_reduction_checks, (0, []))
    increase_round, increase_checks = load_module("实盘持仓加仓检查", holding.get_latest_increase_checks, (0, []))
    portfolio_risk = load_module("实盘持仓组合风险", holding.get_latest_portfolio_risk, None)

    high_frequency_modules = []
    modules = load_module("实盘高频保护模块", real_trading.high_frequency_modules, ())
    definitions = (
        ("break-even", "保本止盈", "recent_records"),
        ("partial-take-profit", "分批止盈", "recent_records"),
        ("trailing-reduction", "移动追踪减仓", "recent_action_records"),
        ("dynamic-profit-protection", "动态利润保护", "recent_action_records"),
        ("hard-take-profit", "涨幅止盈", "recent_action_records"),
        ("trailing-stop", "移动追踪止盈", "recent_action_records"),
    )
    for (key, label, records_method), module in zip(definitions, modules):
        round_ts, checks = load_module(f"实盘{label}检查", module.get_latest_round_checks, (0, []))
        records = load_module(
            f"实盘{label}记录", lambda m=module, method=records_method: getattr(m, method)(limit=100), []
        )
        high_frequency_modules.append({
            "key": f"live-high-frequency-{key}", "api_key": key, "label": label,
            "round_ts": round_ts, "checks": _sync_live_module_checks(checks, positions),
            "records": [asdict(row) if hasattr(row, "__dataclass_fields__") else dict(row) for row in records],
            "tables": LIVE_MODULE_TABLES[key],
        })

    score_bands, _, _, _ = load_module("实盘订单评分档位配置", _score_band_context, ([], "", "", 0))
    return {
        "module_errors": module_errors,
        "active_tab": "tab-live",
        "score_band_configs": score_bands,
        "live_trade_records": trade_records,
        "live_new_open_symbols": [],
        "live_position_snapshots": positions,
        "live_used_margin_usdt": _trading_used_margin_text(positions),
        "live_open_increase_blocked": _trading_open_increase_blocked(equity, positions),
        "live_error_records": load_module("实盘交易错误记录", lambda: experiment.recent_error_records(limit=100, since_ms=since_ms), []),
        "live_zombie_records": load_module("实盘僵尸强平记录", lambda: real_trading.zombie_module().recent_records(limit=100, since_ms=since_ms), []),
        "live_equity_trend_rows": equity_rows,
        "live_trading_equity": equity,
        "live_equity_last_recorded_at": equity_rows[-1]["recorded_at"] if equity_rows else None,
        "live_seven_day_return": _equity_return(equity_rows),
        "live_fifteen_day_return": _equity_return(fifteen_day_equity_rows),
        "live_holding_stop_loss_round_ts": stop_round,
        "live_holding_stop_loss_checks": _sync_live_module_checks(stop_checks, positions),
        "live_holding_portfolio_risk": _sync_live_portfolio_risk(portfolio_risk, positions),
        "live_holding_reduction_round_ts": reduction_round,
        "live_holding_reduction_checks": _sync_live_module_checks(reduction_checks, positions),
        "live_holding_increase_round_ts": increase_round,
        "live_holding_increase_checks": _sync_live_module_checks(increase_checks, positions),
        "live_holding_increase_pretrigger_rounds": load_module("实盘持仓加仓预触发", holding.latest_pretrigger_increase_rounds, {}),
        "live_holding_stop_loss_records": load_module("实盘持仓结构止损记录", lambda: holding.recent_stop_loss_records(limit=100), []),
        "live_holding_reduction_records": load_module("实盘持仓减仓记录", lambda: holding.recent_reduction_records(limit=100), []),
        "live_holding_reduction_stop_failure_liquidations": load_module("实盘重挂止损失败后强平记录", lambda: holding.recent_reduction_stop_failure_liquidations(limit=100, since_ms=since_ms), []),
        "live_holding_increase_records": load_module("实盘持仓加仓记录", lambda: holding.recent_increase_records(limit=100, since_ms=since_ms), []),
        "live_high_frequency_modules": high_frequency_modules,
    }

def _score_band_context() -> tuple[list[dict], str, str, int]:
    module = OpenableSymbolModule(db_path=_scoring_db_path())
    bands = [
        {
            "label": band.label,
            "lower": band.lower,
            "upper": band.upper,
            "distance_threshold": band.distance_threshold,
            "tier_leverages": band.tier_leverages,
            "css_class": band.css_class,
            "chart_color": band.chart_color,
            "chart_border_color": band.chart_border_color,
        }
        for band in module.configured_score_bands()
    ]
    threshold_text = "，".join(
        f"{band['lower']}-{band['upper']}分≤{band['distance_threshold'] * 100:.0f}%" for band in bands
    )
    leverage_text = "；".join(
        f"{band['lower']}-{band['upper']}：A/B/C/D="
        f"{band['tier_leverages']['A档']}/{band['tier_leverages']['B档']}/"
        f"{band['tier_leverages']['C档']}/{band['tier_leverages']['D档']}"
        for band in bands
    )
    return bands, threshold_text, leverage_text, min(band["lower"] for band in bands)


def _table_exists(
    conn: sqlite3.Connection, table_name: str, *, schema: str = "main"
) -> bool:
    row = conn.execute(
        f"SELECT 1 FROM {db_config.quote_identifier(schema)}.sqlite_master "
        "WHERE type = 'table' AND name = ?",
        (table_name,),
    ).fetchone()
    return row is not None


def _qualified_table(schema: str, table_name: str) -> str:
    return (
        f"{db_config.quote_identifier(schema)}."
        f"{db_config.quote_identifier(table_name)}"
    )


def _experiment_equity_trend_rows(
    since_ms: int, db_path: str | None = None
) -> list[sqlite3.Row]:
    """Return one experiment USDT equity point per recorded scan/open timestamp."""
    sources = [
        (LIVE_ACCOUNT_SNAPSHOT_TABLE, "recorded_at", "account_balance_usdt"),
        (TradingExperiment.TRADES_TABLE, "created_at"),
        (BreakEvenTakeProfitStrategy.CHECKS_TABLE, "checked_at"),
        (PartialTakeProfitStrategy.CHECKS_TABLE, "checked_at"),
        (DynamicProfitProtection.CHECKS_TABLE, "checked_at"),
    ]
    try:
        with db_config.connect_sqlite(db_path or _trading_db_path()) as conn:
            conn.row_factory = sqlite3.Row
            union_queries = []
            params: list[int] = []
            for source in sources:
                table_name, ts_column = source[0], source[1]
                value_column = source[2] if len(source) > 2 else "account_equity_usdt"
                if not _table_exists(conn, table_name):
                    continue
                union_queries.append(
                    f"""
                    SELECT {ts_column} AS recorded_at,
                           CAST({value_column} AS REAL) AS account_equity_usdt
                    FROM {table_name}
                    WHERE {ts_column} >= ?
                      AND {value_column} IS NOT NULL
                      AND {value_column} != ''
                    """
                )
                params.append(int(since_ms))
            if not union_queries:
                return []
            rows = conn.execute(
                f"""
                SELECT recorded_at, AVG(account_equity_usdt) AS account_equity_usdt
                FROM ({' UNION ALL '.join(union_queries)})
                WHERE account_equity_usdt IS NOT NULL
                GROUP BY recorded_at
                ORDER BY recorded_at ASC
                """,
                tuple(params),
            ).fetchall()
            return rows
    except sqlite3.DatabaseError as exc:
        app.logger.warning("Skipping experiment equity trend query due to SQLite error: %s", exc)
        return []


def _base_symbol(symbol: str) -> str:
    normalized = str(symbol or "").strip().upper()
    return normalized[:-4] if normalized.endswith("USDT") else normalized


def _decimal_text_equal(left: object, right: object) -> bool:
    try:
        from decimal import Decimal

        return Decimal(str(left)).normalize() == Decimal(str(right)).normalize()
    except Exception:
        return str(left or "").strip() == str(right or "").strip()


def _format_decimal_display(value: Decimal) -> str:
    normalized = format(value.normalize(), "f")
    if "." in normalized:
        normalized = normalized.rstrip("0").rstrip(".")
    return normalized or "0"


def _trading_used_margin(position_snapshots: list[object]) -> Decimal:
    return TradingExperiment()._reserved_margin_from_positions(position_snapshots)


def _trading_unrealized_pnl(position_snapshots: list[object]) -> Decimal:
    return TradingExperiment()._unrealized_pnl_from_positions(position_snapshots)


def _trading_used_margin_text(position_snapshots: list[object]) -> str:
    return _format_decimal_display(_trading_used_margin(position_snapshots))


def _trading_open_increase_blocked(account_equity_usdt: object, position_snapshots: list[object]) -> bool:
    try:
        account_equity = Decimal(str(account_equity_usdt))
    except Exception:
        return False
    if not account_equity.is_finite() or account_equity <= 0:
        return False
    return _trading_used_margin(position_snapshots) > account_equity + _trading_unrealized_pnl(position_snapshots)


def _latest_trading_equity_usdt(equity_trend_rows: list[object]) -> object:
    if not equity_trend_rows:
        return DEFAULT_TRADING_EQUITY_USDT
    latest_row = equity_trend_rows[-1]
    try:
        equity = latest_row["account_equity_usdt"]
    except Exception:
        equity = getattr(latest_row, "account_equity_usdt", None)
    return equity if equity not in (None, "") else DEFAULT_TRADING_EQUITY_USDT


def _seven_day_equity_return(equity_trend_rows: list[object]) -> Decimal | None:
    """Backward-compatible alias for callers that use the original helper name."""
    return _equity_return(equity_trend_rows)


def _equity_return(equity_trend_rows: list[object]) -> Decimal | None:
    """Calculate the return between the oldest and newest points in a window."""
    if len(equity_trend_rows) < 2:
        return None

    def equity_value(row: object) -> Decimal | None:
        try:
            raw_value = row["account_equity_usdt"]
        except Exception:
            raw_value = getattr(row, "account_equity_usdt", None)
        try:
            value = Decimal(str(raw_value))
        except Exception:
            return None
        return value if value.is_finite() else None

    starting_equity = equity_value(equity_trend_rows[0])
    ending_equity = equity_value(equity_trend_rows[-1])
    if starting_equity is None or ending_equity is None or starting_equity <= 0:
        return None
    return (ending_equity - starting_equity) / starting_equity * Decimal("100")


def _raw_response_contains_order_id(raw_response: object, order_id: object) -> bool:
    """Return whether a stored strategy raw response mentions a Binance order id."""
    expected = str(order_id or "").strip()
    if not expected:
        return False
    raw_text = str(raw_response or "")
    if not raw_text:
        return False

    def iter_values(value: object):
        if isinstance(value, dict):
            for key, item in value.items():
                yield key, item
                yield from iter_values(item)
        elif isinstance(value, list):
            for item in value:
                yield from iter_values(item)

    for part in raw_text.split(" | "):
        try:
            parsed = ast.literal_eval(part)
        except Exception:
            continue
        for key, value in iter_values(parsed):
            if str(key) == "orderId" and str(value).strip() == expected:
                return True
    return False


def _filled_order_exit_reason_matches(
    conn: sqlite3.Connection,
    order: dict,
    time_tolerance_ms: int = 5 * 60 * 1000,
    *,
    core_schema: str = "main",
    info_schema: str = "main",
) -> list[dict[str, str]]:
    """Match a filled order to local strategy records.

    Local strategy tables store symbols without the USDT suffix, while Binance
    userTrades returns symbols like BTCUSDT.  The audit rows are written at order
    submission time, so a small time tolerance is used around the fill time.
    Force-liquidation records are matched before BUY fills are checked against
    position increase records.  Automated hard take-profit and force-liquidation
    records prefer stored Binance order ids, with symbol/time/quantity retained
    as the fallback for legacy or incomplete rows.
    """
    side = str(order.get("side", "")).upper()
    if side not in {"SELL", "BUY"}:
        return []
    symbol = _base_symbol(str(order.get("symbol", "")))
    order_time = int(order.get("time") or 0)
    quantity = order.get("quantity", "")
    if not symbol or order_time <= 0 or quantity == "":
        return []

    matches: list[dict[str, str]] = []
    if _table_exists(conn, ZombieForceLiquidationModule.RECORDS_TABLE, schema=core_schema):
        zombie_table = _qualified_table(core_schema, ZombieForceLiquidationModule.RECORDS_TABLE)
        zombie_columns = {
            row["name"]
            for row in conn.execute(
                f"PRAGMA {db_config.quote_identifier(core_schema)}.table_info("
                f"{db_config.quote_identifier(ZombieForceLiquidationModule.RECORDS_TABLE)})"
            ).fetchall()
        }
        zombie_order_id_select = "order_id" if "order_id" in zombie_columns else "'' AS order_id"
        rows = conn.execute(
            f"""
            SELECT checked_at AS matched_at, quantity, {zombie_order_id_select}, raw_response
            FROM {zombie_table}
            WHERE symbol = ?
              AND side = ?
              AND status = 'submitted'
              AND checked_at BETWEEN ? AND ?
            ORDER BY ABS(checked_at - ?) ASC, id DESC
            """,
            (symbol, side, order_time - time_tolerance_ms, order_time + time_tolerance_ms, order_time),
        ).fetchall()
        order_id = order.get("order_id", "")
        for row in rows:
            stored_order_id = str(row["order_id"] or "").strip()
            expected_order_id = str(order_id or "").strip()
            if (stored_order_id and stored_order_id == expected_order_id) or _raw_response_contains_order_id(row["raw_response"], order_id) or _decimal_text_equal(row["quantity"], quantity):
                matches.append({"type": "僵尸强平", "matched_at": str(row["matched_at"] or "")})
                break

    if _table_exists(
        conn,
        HoldingPositionScoringSystem.REDUCTION_STOP_FAILURE_LIQUIDATIONS_TABLE,
        schema=core_schema,
    ):
        liquidation_table = _qualified_table(
            core_schema,
            HoldingPositionScoringSystem.REDUCTION_STOP_FAILURE_LIQUIDATIONS_TABLE,
        )
        rows = conn.execute(
            f"""
            SELECT created_at AS matched_at, quantity, liquidation_market_order_id
            FROM {liquidation_table}
            WHERE symbol = ?
              AND side = ?
              AND status = 'submitted'
              AND created_at BETWEEN ? AND ?
            ORDER BY ABS(created_at - ?) ASC, id DESC
            """,
            (symbol, side, order_time - time_tolerance_ms, order_time + time_tolerance_ms, order_time),
        ).fetchall()
        expected_order_id = str(order.get("order_id", "") or "").strip()
        for row in rows:
            stored_order_id = str(row["liquidation_market_order_id"] or "").strip()
            if (stored_order_id and stored_order_id == expected_order_id) or _decimal_text_equal(row["quantity"], quantity):
                matches.append({"type": "减仓失败强平", "matched_at": str(row["matched_at"] or "")})
                break

    if side == "BUY":
        if _table_exists(
            conn, HoldingPositionScoringSystem.INCREASE_RECORDS_TABLE, schema=core_schema
        ):
            increase_table = _qualified_table(
                core_schema, HoldingPositionScoringSystem.INCREASE_RECORDS_TABLE
            )
            rows = conn.execute(
                f"""
                SELECT created_at AS matched_at, increased_quantity
                FROM {increase_table}
                WHERE symbol = ?
                  AND status = 'submitted'
                  AND created_at BETWEEN ? AND ?
                ORDER BY ABS(created_at - ?) ASC, id DESC
                """,
                (symbol, order_time - time_tolerance_ms, order_time + time_tolerance_ms, order_time),
            ).fetchall()
            for row in rows:
                if _decimal_text_equal(row["increased_quantity"], quantity):
                    matches.append({"type": "加仓", "matched_at": str(row["matched_at"] or "")})
                    break
        return matches

    if _table_exists(conn, PriceGainTakeProfit.RECORDS_TABLE, schema=info_schema):
        hard_take_profit_table = _qualified_table(
            info_schema, PriceGainTakeProfit.RECORDS_TABLE
        )
        # ``CREATE TABLE IF NOT EXISTS`` does not migrate databases created by
        # older deployments.  In particular, production may already have this
        # table without ``close_order_id``.  Keep the analysis query compatible
        # with those rows instead of letting one optional column abort all
        # filled-order annotations.
        hard_take_profit_columns = {
            row["name"]
            for row in conn.execute(
                f"PRAGMA {db_config.quote_identifier(info_schema)}.table_info("
                f"{db_config.quote_identifier(PriceGainTakeProfit.RECORDS_TABLE)})"
            ).fetchall()
        }
        hard_take_profit_order_id_select = (
            "close_order_id" if "close_order_id" in hard_take_profit_columns
            else "'' AS close_order_id"
        )
        rows = conn.execute(
            f"""
            SELECT checked_at AS matched_at, close_quantity, {hard_take_profit_order_id_select}
            FROM {hard_take_profit_table}
            WHERE symbol = ?
              AND triggered = 1
              AND close_status = 'submitted'
              AND checked_at BETWEEN ? AND ?
            ORDER BY ABS(checked_at - ?) ASC, id DESC
            """,
            (
                symbol,
                order_time - time_tolerance_ms,
                order_time + time_tolerance_ms,
                order_time,
            ),
        ).fetchall()
        expected_order_id = str(order.get("order_id", "") or "").strip()
        for row in rows:
            stored_order_id = str(row["close_order_id"] or "").strip()
            if (stored_order_id and stored_order_id == expected_order_id) or _decimal_text_equal(
                row["close_quantity"], quantity
            ):
                matches.append(
                    {"type": "自动化涨幅止盈", "matched_at": str(row["matched_at"] or "")}
                )
                break

    if _table_exists(conn, HoldingPositionScoringSystem.RECORDS_TABLE, schema=core_schema):
        stop_loss_table = _qualified_table(core_schema, HoldingPositionScoringSystem.RECORDS_TABLE)
        rows = conn.execute(
            f"""
            SELECT created_at AS matched_at, quantity, reason
            FROM {stop_loss_table}
            WHERE symbol = ?
              AND side = 'SELL'
              AND created_at BETWEEN ? AND ?
            ORDER BY ABS(created_at - ?) ASC, id DESC
            """,
            (symbol, order_time - time_tolerance_ms, order_time + time_tolerance_ms, order_time),
        ).fetchall()
        for row in rows:
            if _decimal_text_equal(row["quantity"], quantity):
                matches.append({"type": "结构止损", "matched_at": str(row["matched_at"] or "")})
                break

    if _table_exists(conn, HoldingPositionScoringSystem.REDUCTION_RECORDS_TABLE, schema=core_schema):
        reduction_table = _qualified_table(
            core_schema, HoldingPositionScoringSystem.REDUCTION_RECORDS_TABLE
        )
        rows = conn.execute(
            f"""
            SELECT created_at AS matched_at, reduced_quantity
            FROM {reduction_table}
            WHERE symbol = ?
              AND side = 'SELL'
              AND created_at BETWEEN ? AND ?
            ORDER BY ABS(created_at - ?) ASC, id DESC
            """,
            (symbol, order_time - time_tolerance_ms, order_time + time_tolerance_ms, order_time),
        ).fetchall()
        for row in rows:
            if _decimal_text_equal(row["reduced_quantity"], quantity):
                matches.append({"type": "减仓", "matched_at": str(row["matched_at"] or "")})
                break

    if _table_exists(conn, TrailingReductionTracker.RECORDS_TABLE, schema=info_schema):
        trailing_reduction_table = _qualified_table(
            info_schema, TrailingReductionTracker.RECORDS_TABLE
        )
        rows = conn.execute(
            f"""
            SELECT checked_at AS matched_at, reduced_quantity, market_order_id
            FROM {trailing_reduction_table}
            WHERE symbol = ?
              AND status = 'submitted'
              AND checked_at BETWEEN ? AND ?
            ORDER BY ABS(checked_at - ?) ASC, id DESC
            """,
            (symbol, order_time - time_tolerance_ms, order_time + time_tolerance_ms, order_time),
        ).fetchall()
        order_id = str(order.get("order_id", "") or "").strip()
        for row in rows:
            stored_order_id = str(row["market_order_id"] or "").strip()
            if (stored_order_id and stored_order_id == order_id) or _decimal_text_equal(row["reduced_quantity"], quantity):
                matches.append({"type": "移动追踪减仓", "matched_at": str(row["matched_at"] or "")})
                break

    if _table_exists(conn, DynamicProfitProtection.RECORDS_TABLE, schema=info_schema):
        dynamic_profit_table = _qualified_table(
            info_schema, DynamicProfitProtection.RECORDS_TABLE
        )
        rows = conn.execute(
            f"""
            SELECT checked_at AS matched_at, close_quantity
            FROM {dynamic_profit_table}
            WHERE symbol = ?
              AND triggered = 1
              AND close_status = 'submitted'
              AND checked_at BETWEEN ? AND ?
            ORDER BY ABS(checked_at - ?) ASC, checked_at DESC
            LIMIT 5
            """,
            (symbol, order_time - time_tolerance_ms, order_time + time_tolerance_ms, order_time),
        ).fetchall()
        for row in rows:
            if _decimal_text_equal(row["close_quantity"], quantity):
                matches.append({"type": "动态利润保护", "matched_at": str(row["matched_at"] or "")})

    if _table_exists(conn, TrailingStopTracker.RECORDS_TABLE, schema=info_schema):
        trailing_stop_table = _qualified_table(
            info_schema, TrailingStopTracker.RECORDS_TABLE
        )
        rows = conn.execute(
            f"""
            SELECT checked_at AS matched_at, close_quantity
            FROM {trailing_stop_table}
            WHERE symbol = ?
              AND trailing_stop_triggered = 1
              AND close_status = 'submitted'
              AND checked_at BETWEEN ? AND ?
            ORDER BY ABS(checked_at - ?) ASC, id DESC
            """,
            (symbol, order_time - time_tolerance_ms, order_time + time_tolerance_ms, order_time),
        ).fetchall()
        for row in rows:
            if _decimal_text_equal(row["close_quantity"], quantity):
                matches.append({"type": "移动追踪止盈", "matched_at": str(row["matched_at"] or "")})
                break

    if _table_exists(conn, PartialTakeProfitStrategy.RECORDS_TABLE, schema=info_schema):
        partial_take_profit_table = _qualified_table(
            info_schema, PartialTakeProfitStrategy.RECORDS_TABLE
        )
        rows = conn.execute(
            f"""
            SELECT checked_at AS matched_at, take_profit_quantity
            FROM {partial_take_profit_table}
            WHERE symbol = ?
              AND side = 'SELL'
              AND checked_at BETWEEN ? AND ?
            ORDER BY ABS(checked_at - ?) ASC, id DESC
            """,
            (symbol, order_time - time_tolerance_ms, order_time + time_tolerance_ms, order_time),
        ).fetchall()
        for row in rows:
            if _decimal_text_equal(row["take_profit_quantity"], quantity):
                matches.append({"type": "分批止盈", "matched_at": str(row["matched_at"] or "")})
                break
    return matches


def _filled_order_exit_reason_label(order: dict, matches: list[dict[str, str]]) -> str:
    """Return the UI label for a filled order's take-profit / stop-loss reason."""
    side = str(order.get("side", "")).upper()
    match_types = {match.get("type", "") for match in matches}
    if side not in {"SELL", "BUY"}:
        return ""

    if "自动化涨幅止盈" in match_types:
        return "自动化涨幅止盈"
    if "减仓失败强平" in match_types:
        return "减仓失败强平"
    if "僵尸强平" in match_types:
        return "僵尸强平"
    if "结构止损" in match_types:
        return "结构止损"
    if "减仓" in match_types:
        return "减仓"
    if "移动追踪减仓" in match_types:
        return "移动追踪减仓"
    if "动态利润保护" in match_types:
        return "动态利润保护"
    if "移动追踪止盈" in match_types:
        return "移动追踪止盈"
    if "分批止盈" in match_types:
        return "分批止盈"
    if side == "BUY" and "加仓" in match_types:
        return "加仓"

    try:
        realized_pnl = Decimal(str(order.get("realized_pnl", "0") or "0"))
    except Exception:
        realized_pnl = Decimal("0")
    if side == "BUY":
        return ""
    return "硬止盈" if realized_pnl > 0 else "硬止损"


def _filled_order_open_details(
    conn: sqlite3.Connection,
    order: dict,
    *,
    core_schema: str = "main",
    scoring_schema: str = "main",
) -> dict:
    """Return experiment and per-rule scoring details for a Binance fill."""
    empty = {
        "open_total_score": None,
        "open_leverage": None,
        "open_score_matched_at": "",
        **{f"open_rule{i}_score": None for i in range(1, 19)},
    }
    if not _table_exists(conn, TradingExperiment.TRADES_TABLE, schema=core_schema):
        return empty
    trades_table = _qualified_table(core_schema, TradingExperiment.TRADES_TABLE)
    trade_columns = {
        row["name"]
        for row in conn.execute(f"PRAGMA {core_schema}.table_info({TradingExperiment.TRADES_TABLE})").fetchall()
    }
    symbol = _base_symbol(str(order.get("symbol", "")))
    order_time = int(order.get("time") or 0)
    if not symbol or order_time <= 0:
        return empty

    optional_columns = [name for name in ("decision_round_ts", "leverage") if name in trade_columns]
    selected_columns = ", ".join(["total_score", "created_at", *optional_columns])

    side = str(order.get("side", "")).upper()
    if side == "BUY":
        row = conn.execute(
            f"""
            SELECT {selected_columns}
            FROM {trades_table}
            WHERE symbol = ?
              AND status = 'opened'
              AND created_at BETWEEN ? AND ?
              AND total_score IS NOT NULL
            ORDER BY ABS(created_at - ?) ASC, id DESC
            LIMIT 1
            """,
            (symbol, order_time - 5 * 60 * 1000, order_time + 5 * 60 * 1000, order_time),
        ).fetchone()
    else:
        row = conn.execute(
            f"""
            SELECT {selected_columns}
            FROM {trades_table}
            WHERE symbol = ?
              AND status = 'opened'
              AND created_at <= ?
              AND total_score IS NOT NULL
            ORDER BY created_at DESC, id DESC
            LIMIT 1
            """,
            (symbol, order_time),
        ).fetchone()
    if row is None:
        return empty

    details = dict(empty)
    details["open_total_score"] = int(row["total_score"])
    details["open_leverage"] = row["leverage"] if "leverage" in optional_columns else None
    details["open_score_matched_at"] = str(row["created_at"] or "")
    decision_round_ts = row["decision_round_ts"] if "decision_round_ts" in optional_columns else None
    if decision_round_ts is not None and _table_exists(conn, "symbol_total_scores", schema=scoring_schema):
        score_row = conn.execute(
            f"SELECT * FROM {_qualified_table(scoring_schema, 'symbol_total_scores')} "
            "WHERE symbol = ? AND decision_round_ts = ? LIMIT 1",
            (symbol, int(decision_round_ts)),
        ).fetchone()
        if score_row is not None:
            for rule_id in range(1, 19):
                details[f"open_rule{rule_id}_score"] = int(score_row[f"rule{rule_id}_score"])
    return details


def _score_band_label(total_score: int | None) -> str:
    if total_score is None:
        return ""
    band = OpenableSymbolModule.score_band_config_for_total(int(total_score))
    return band.label if band is not None else "未命中开仓档位"


def _annotate_filled_order_exit_reasons(
    payload: dict, *, trading_db_path: str | None = None
) -> dict:
    """Annotate fills from the strategy databases belonging to their account."""
    orders = payload.get("orders")
    if not isinstance(orders, list) or not orders:
        return payload
    try:
        trading_db_path = trading_db_path or _trading_db_path()
        core_db_path = db_config.trading_core_path(trading_db_path)
        info_db_path = db_config.trading_info_path(trading_db_path)
        with db_config.connect_sqlite(trading_db_path) as conn:
            conn.row_factory = sqlite3.Row
            core_schema = "main"
            if os.path.realpath(core_db_path) != os.path.realpath(trading_db_path):
                db_config.attach_databases(conn, [("trading_core", core_db_path)])
                core_schema = "trading_core"
            info_schema = "main"
            if os.path.realpath(info_db_path) != os.path.realpath(trading_db_path):
                db_config.attach_databases(conn, [("trading_info", info_db_path)])
                info_schema = "trading_info"
            scoring_db_path = _scoring_db_path()
            if os.path.realpath(scoring_db_path) != os.path.realpath(trading_db_path):
                db_config.attach_databases(conn, [("scoring", scoring_db_path)])
                scoring_schema = "scoring"
            else:
                scoring_schema = "main"
            for order in orders:
                if not isinstance(order, dict):
                    continue
                matches = _filled_order_exit_reason_matches(
                    conn, order, core_schema=core_schema, info_schema=info_schema
                )
                order["exit_reason"] = _filled_order_exit_reason_label(order, matches)
                order["exit_reason_matches"] = matches
                open_details = _filled_order_open_details(
                    conn, order, core_schema=core_schema, scoring_schema=scoring_schema
                )
                order.update(open_details)
                order["open_score_band"] = _score_band_label(open_details["open_total_score"])
    except sqlite3.DatabaseError:
        for order in orders:
            if isinstance(order, dict):
                matches = []
                order.setdefault("exit_reason_matches", matches)
                order["exit_reason"] = _filled_order_exit_reason_label(order, matches)
                order.setdefault("open_total_score", None)
                order.setdefault("open_score_band", "")
                order.setdefault("open_score_matched_at", "")
                order.setdefault("open_leverage", None)
                for rule_id in range(1, 19):
                    order.setdefault(f"open_rule{rule_id}_score", None)
    return payload

@app.get("/")
def index():
    """Render the lightweight entry point for every standalone dashboard."""
    return render_template("home.html")


@app.get("/settings")
def settings():
    initialize_config_database(CONFIG_DB_PATH, BASE_DB_PATH)
    return render_template("settings.html", **load_settings_context())


@app.get("/safety/market")
def market_safety():
    initialize_config_database(CONFIG_DB_PATH, BASE_DB_PATH)
    return render_template("market.html", **load_market_safety_context())


@app.get("/market/alpha/funding")
def alpha_realtime_funding():
    """Display the latest two 1h realtime funding-rate collection batches."""
    rows = []
    previous_rows = []
    observed_at = None
    previous_observed_at = None
    observed_at_text = None
    previous_observed_at_text = None
    new_symbols = set()
    error = None
    try:
        # Keep the page usable even when Flask is started without the app factory.
        alpha_observer.init_db(ALPHA_DB_PATH)
        with db_config.connect_sqlite(ALPHA_DB_PATH, row_factory=sqlite3.Row) as conn:
            batches = [row["observed_at"] for row in conn.execute(
                """SELECT DISTINCT observed_at
                   FROM alpha_realtime_funding
                   WHERE interval = '1h'
                   ORDER BY observed_at DESC LIMIT 2"""
            ).fetchall()]
            observed_at = batches[0] if batches else None
            previous_observed_at = batches[1] if len(batches) > 1 else None
            if observed_at is not None:
                observed_at_text = datetime.fromtimestamp(
                    int(observed_at) / 1000, timezone.utc
                ).strftime("%Y-%m-%d %H:%M:%S")
                rows = [dict(row) for row in conn.execute(
                    """SELECT symbol, funding_rate, observed_at, interval
                       FROM alpha_realtime_funding
                       WHERE interval = '1h' AND observed_at = ?
                       ORDER BY ABS(funding_rate) DESC, symbol""",
                    (observed_at,),
                ).fetchall()]
            if previous_observed_at is not None:
                previous_observed_at_text = datetime.fromtimestamp(
                    int(previous_observed_at) / 1000, timezone.utc
                ).strftime("%Y-%m-%d %H:%M:%S")
                previous_rows = [dict(row) for row in conn.execute(
                    """SELECT symbol, funding_rate, observed_at, interval
                       FROM alpha_realtime_funding
                       WHERE interval = '1h' AND observed_at = ?
                       ORDER BY ABS(funding_rate) DESC, symbol""",
                    (previous_observed_at,),
                ).fetchall()]
                previous_symbols = {row["symbol"] for row in previous_rows}
                new_symbols = {row["symbol"] for row in rows if row["symbol"] not in previous_symbols}
                for row in rows:
                    row["is_new"] = row["symbol"] in new_symbols
    except (sqlite3.Error, OSError) as exc:
        error = str(exc)
    return render_template(
        "alpha_funding.html",
        rows=rows,
        previous_rows=previous_rows,
        observed_at=observed_at,
        previous_observed_at=previous_observed_at,
        observed_at_text=observed_at_text,
        previous_observed_at_text=previous_observed_at_text,
        error=error,
    )


@app.get("/market/alpha")
def alpha_market():
    """Show the most recently completed hourly Alpha-token snapshot."""
    # Filter submissions replace only one panel in the browser.  Avoid doing
    # the other expensive cross-database calculations for those requests.
    is_partial_filter = request.headers.get("X-Requested-With") == "XMLHttpRequest"
    def _percent_arg(name):
        try:
            value = float(request.args.get(name, ""))
            return value if value >= 0 else None
        except (TypeError, ValueError):
            return None
    oi_min = _percent_arg("oi_min")
    price_max = _percent_arg("price_max")
    funding_min = _percent_arg("funding_min")
    funding_price_max = _percent_arg("funding_price_max")
    # The default browser request is intentionally lightweight.  Filtered and
    # AJAX requests retain the complete server-rendered path for deep links and
    # no-JavaScript clients.
    defer_modules = not is_partial_filter and not request.args
    try:
        consecutive_up_days_min = int(request.args.get("consecutive_up_days_min", "2"))
        consecutive_up_days_min = max(0, consecutive_up_days_min)
    except (TypeError, ValueError):
        consecutive_up_days_min = 2
    try:
        observed_at, rows = alpha_observer.latest_snapshot(ALPHA_DB_PATH)
        realtime_funding_batches = _alpha_realtime_funding_batches()
        try:
            trends = alpha_observer.daily_trends(ALPHA_DB_PATH) if not defer_modules and (not is_partial_filter or "consecutive_up_days_min" in request.args) else []
        except sqlite3.DatabaseError:
            trends = []
        # Always load the complete trend dataset.  The filter is applied in
        # the browser so changing the threshold can reveal symbols that were
        # omitted by the default (2-day) filter on the initial page load.
        database_status = alpha_observer.database_status(ALPHA_DB_PATH)
        try:
            oi_changes = _alpha_oi_changes() if not defer_modules and (not is_partial_filter or "oi_min" in request.args or "price_max" in request.args) else []
        except sqlite3.DatabaseError:
            oi_changes = []
        if oi_min is not None:
            oi_changes = [r for r in oi_changes if r["oi_change"] is not None and r["oi_change"] >= oi_min / 100]
        if price_max is not None:
            oi_changes = [r for r in oi_changes if r["price_change"] is not None and abs(r["price_change"]) <= price_max / 100]
        try:
            funding_changes = _alpha_funding_changes() if not defer_modules and (not is_partial_filter or not request.args) else []
        except sqlite3.DatabaseError:
            funding_changes = []
        if funding_min is not None:
            funding_changes = [r for r in funding_changes if r["funding_change"] is not None and r["funding_change"] >= funding_min / 100]
        if funding_price_max is not None:
            funding_changes = [r for r in funding_changes if r["price_change"] is not None and abs(r["price_change"]) <= funding_price_max / 100]
        # Render the complete snapshot immediately.  The previous first-load
        # optimisation truncated this list to ten rows, but there is no
        # follow-up request for the snapshot panel, so the remaining tokens
        # could never be displayed automatically.
        tokens = [dict(row) for row in rows[:10]]
        error = None
    except Exception as exc:
        app.logger.exception("Alpha observer page failed")
        # Keep the snapshot visible even when an optional analytics table is
        # unavailable (for example during first startup).
        try:
            observed_at, rows = alpha_observer.latest_snapshot(ALPHA_DB_PATH)
            tokens = [dict(row) for row in rows[:10]]
        except Exception:
            observed_at, tokens = None, []
        trends, database_status, oi_changes, funding_changes, error = [], None, [], [], str(exc)
        realtime_funding_batches = {"latest_ts": None, "previous_ts": None, "latest": [], "previous": [], "new_symbols": []}
    observed_time = (
        datetime.fromtimestamp(observed_at / 1000, timezone.utc)
        .strftime("%Y-%m-%d %H:%M:%S UTC")
        if observed_at is not None
        else None
    )
    return render_template(
        "alpha.html",
        tokens=tokens,
        observed_time=observed_time,
        database_status=database_status,
        alpha_error=error,
        trends=trends,
        oi_changes=oi_changes,
        funding_changes=funding_changes,
        oi_min=oi_min,
        price_max=price_max,
        funding_min=funding_min,
        funding_price_max=funding_price_max,
        realtime_funding_batches=realtime_funding_batches,
        consecutive_up_days_min=consecutive_up_days_min,
        module_updated_at={
            "oi": _alpha_module_updated_text("oi"),
            "funding": _alpha_module_updated_text("funding"),
            "trend": _alpha_module_updated_text("trend"),
            "snapshot": observed_time,
        },
    )


@app.get("/market/alpha/data")
def alpha_market_data():
    """Return one deferred Alpha module as JSON for the interactive page."""
    module = request.args.get("module", "")
    try:
        if module == "summary":
            def _summary_percent(name, default):
                try:
                    value = float(request.args.get(name, default))
                    return value / 100 if value >= 0 else default / 100
                except (TypeError, ValueError):
                    return default / 100
            oi_min = _summary_percent("oi_min", 10)
            price_max = _summary_percent("price_max", 3)
            funding_min = _summary_percent("funding_min", 400)
            funding_price_max = _summary_percent("funding_price_max", 2.5)
            observed_at, rows = alpha_observer.latest_snapshot(ALPHA_DB_PATH)
            trends = alpha_observer.daily_trends(ALPHA_DB_PATH)
            oi_changes = _alpha_oi_changes()
            funding_changes = _alpha_funding_changes()
            by_symbol = {str(row.get("symbol", "")).upper().removesuffix("USDT"): row for row in rows}
            trend_by_symbol = {str(row.get("symbol", "")).upper().removesuffix("USDT"): row for row in trends}
            oi_by_symbol = {str(row.get("symbol", "")).upper().removesuffix("USDT"): row for row in oi_changes}
            funding_by_symbol = {str(row.get("symbol", "")).upper().removesuffix("USDT"): row for row in funding_changes}
            strong_tokens = []
            for symbol, token in by_symbol.items():
                activity = token.get("activity_1d", token.get("activity"))
                trend = trend_by_symbol.get(symbol, {})
                oi = oi_by_symbol.get(symbol, {})
                funding = funding_by_symbol.get(symbol, {})
                signals = [
                    activity is not None and float(activity) >= 1,
                    trend.get("consecutive_up_days", 0) >= 2,
                    oi.get("oi_change") is not None and oi.get("oi_change") >= oi_min and oi.get("price_change") is not None and abs(oi["price_change"]) <= price_max,
                    funding.get("funding_change") is not None and funding.get("funding_change") >= funding_min and funding.get("price_change") is not None and abs(funding["price_change"]) <= funding_price_max,
                ]
                if sum(signals) >= 2:
                    strong_tokens.append({"symbol": token.get("symbol", symbol), "name": token.get("name"), "activity_1d": activity, "consecutive_up_days": trend.get("consecutive_up_days", 0), "oi_change": oi.get("oi_change"), "funding_change": funding.get("funding_change"), "signal_count": sum(signals)})
            strong_tokens.sort(key=lambda item: (-item["signal_count"], item["symbol"]))
            data = {
                "total_tokens": len(rows),
                "active_tokens": sum(
                    1
                    for row in rows
                    if row.get("activity_1d", row.get("activity")) is not None
                    and float(row.get("activity_1d", row.get("activity"))) >= 1
                ),
                "two_day_up_tokens": sum(
                    1 for trend in trends if trend["consecutive_up_days"] >= 2
                ),
                "oi_abnormal_tokens": sum(
                    1
                    for row in oi_changes
                    if row["oi_change"] is not None
                    and row["oi_change"] >= oi_min
                    and row["price_change"] is not None
                    and abs(row["price_change"]) <= price_max
                ),
                "funding_abnormal_tokens": sum(
                    1
                    for row in funding_changes
                    if row["funding_change"] is not None
                    and row["funding_change"] >= funding_min
                    and row["price_change"] is not None
                    and abs(row["price_change"]) <= funding_price_max
                ),
                "strong_tokens": strong_tokens,
            }
        elif module == "oi":
            data = _alpha_oi_changes()
        elif module == "funding":
            data = _alpha_funding_changes()
        elif module == "borrow":
            with db_config.connect_sqlite(ALPHA_DB_PATH, row_factory=sqlite3.Row) as conn:
                latest = conn.execute("SELECT MAX(observed_at) FROM alpha_borrow_interest_rates").fetchone()[0]
                data = [] if latest is None else [dict(row) for row in conn.execute("SELECT symbol, daily_interest_rate, annual_interest_rate, observed_at, vip_level FROM alpha_borrow_interest_rates WHERE observed_at = ? ORDER BY symbol", (latest,)).fetchall()]
        elif module == "trend":
            data = alpha_observer.daily_trends(ALPHA_DB_PATH)
        elif module == "snapshot":
            _, rows = alpha_observer.latest_snapshot(ALPHA_DB_PATH)
            data = [dict(row) for row in rows]
        else:
            return jsonify({"error": "unknown module"}), 400
        updated_at = observed_at if module == "summary" else _alpha_module_updated_at(module)
        return jsonify({"module": module, "data": data, "updated_at": updated_at})
    except Exception as exc:
        app.logger.exception("Alpha deferred module failed: %s", module)
        return jsonify({"module": module, "error": str(exc), "data": []}), 503


@app.get("/market/alpha/status")
def alpha_market_status():
    """Return source timestamps so open Alpha pages can detect a completed hour."""
    try:
        return jsonify({
            "oi": _alpha_module_updated_at("oi"),
            "funding": _alpha_module_updated_at("funding"),
            "borrow": _alpha_module_updated_at("borrow"),
        })
    except Exception as exc:
        app.logger.exception("Alpha status check failed")
        return jsonify({"error": str(exc)}), 503


def _alpha_module_updated_at(module):
    """Return the source timestamp used by an Alpha analytics module."""
    if module == "snapshot":
        observed_at, _ = alpha_observer.latest_snapshot(ALPHA_DB_PATH)
        return observed_at
    # Alpha analytics are stored in the standalone Alpha database.
    with db_config.connect_sqlite(ALPHA_DB_PATH, row_factory=sqlite3.Row) as conn:
        if module == "oi":
            row = conn.execute("SELECT MAX(open_time) AS ts FROM alpha_hourly_market WHERE open_interest IS NOT NULL").fetchone()
        elif module == "funding":
            row = conn.execute("SELECT MAX(open_time) AS ts FROM alpha_hourly_market WHERE funding_rate IS NOT NULL").fetchone()
        elif module == "borrow":
            row = conn.execute("SELECT MAX(observed_at) AS ts FROM alpha_borrow_interest_rates").fetchone()
        elif module == "trend":
            # Trend candles live in the Alpha database, not base_data.db.
            with db_config.connect_sqlite(ALPHA_DB_PATH, row_factory=sqlite3.Row) as alpha_conn:
                row = alpha_conn.execute("SELECT MAX(open_time) AS ts FROM alpha_daily_klines").fetchone()
            return row["ts"] if row else None
        else:
            return None
    return row["ts"] if row else None


def _alpha_module_updated_text(module):
    try:
        ts = _alpha_module_updated_at(module)
    except Exception:
        return None
    if ts is None:
        return None
    return datetime.fromtimestamp(int(ts) / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _alpha_oi_changes():
    """Calculate one-hour OI and price changes for the Alpha/futures intersection."""
    observed_at, alpha_rows = alpha_observer.latest_snapshot(ALPHA_DB_PATH)
    symbols = {str(row["symbol"]).upper().removesuffix("USDT") for row in alpha_rows}
    if observed_at is None or not symbols:
        return []

    def load():
      with db_config.connect_sqlite(ALPHA_DB_PATH, row_factory=sqlite3.Row) as conn:
        # Treat a symbol as currently supported only when the collector has
        # written OI for it during the last 24 hours.  The table is a long-
        # lived history, so looking at every historical row would retain
        # delisted/disabled contracts indefinitely.
        cutoff_ms = int((datetime.now(timezone.utc) - timedelta(hours=24)).timestamp() * 1000)
        placeholders = ",".join("?" for _ in symbols)
        params = [*sorted(symbols), cutoff_ms, *sorted(symbols)]
        rows = conn.execute(
            f"""WITH latest_oi AS (
                    SELECT symbol, open_time, open_interest
                    FROM (
                        SELECT symbol, open_time, open_interest,
                               ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY open_time DESC) AS rn
                        FROM alpha_hourly_market
                        WHERE symbol IN ({placeholders}) AND open_time >= ?
                    ) WHERE rn = 1
                ), old_oi AS (
                    SELECT symbol, open_interest
                    FROM (
                        SELECT history.symbol, history.open_interest,
                               ROW_NUMBER() OVER (PARTITION BY history.symbol ORDER BY history.open_time DESC) AS rn
                        FROM alpha_hourly_market AS history
                        JOIN latest_oi AS latest ON latest.symbol = history.symbol
                        WHERE history.open_time <= latest.open_time - 3600000
                    ) WHERE rn = 1
                ), prices AS (
                    SELECT symbol,
                           MAX(CASE WHEN rn = 1 THEN close END) AS latest_close,
                           MAX(CASE WHEN rn = 2 THEN close END) AS previous_close
                    FROM (
                        SELECT symbol, close,
                               ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY open_time DESC) AS rn
                        FROM alpha_hourly_market WHERE symbol IN ({placeholders})
                    ) WHERE rn <= 2 GROUP BY symbol
                )
                SELECT latest.symbol,
                       latest.open_interest,
                       prices.latest_close AS close,
                       CASE WHEN latest.open_interest IS NOT NULL AND prices.latest_close IS NOT NULL
                            THEN latest.open_interest * prices.latest_close END AS oi_value,
                       CASE WHEN old.open_interest != 0
                            THEN latest.open_interest / old.open_interest - 1 END AS oi_change,
                       CASE WHEN prices.previous_close != 0
                            THEN prices.latest_close / prices.previous_close - 1 END AS price_change
                FROM latest_oi AS latest
                LEFT JOIN old_oi AS old USING (symbol)
                LEFT JOIN prices USING (symbol)""",
            params,
        ).fetchall()
        result = [dict(row) for row in rows]
        return sorted(result, key=lambda row: (row["oi_change"] is None, -(row["oi_change"] or 0)))

    return _cached_alpha_analytics("oi", int(observed_at), load)


def _alpha_realtime_funding_batches() -> dict:
    """Return the newest two hourly Alpha funding-rate batches."""
    empty = {"latest_ts": None, "previous_ts": None, "latest": [], "previous": [], "new_symbols": []}
    try:
        with db_config.connect_sqlite(ALPHA_DB_PATH) as conn:
            times = [row[0] for row in conn.execute(
                "SELECT DISTINCT open_time FROM alpha_hourly_market "
                "WHERE funding_rate IS NOT NULL ORDER BY open_time DESC LIMIT 2"
            ).fetchall()]
            if not times:
                return empty
            latest_ts, previous_ts = times[0], (times[1] if len(times) > 1 else None)

            def rows_for(batch_ts):
                if batch_ts is None:
                    return []
                return [
                    {"symbol": row[0], "funding_rate": row[1], "interval": "1h"}
                    for row in conn.execute(
                        "SELECT symbol, funding_rate FROM alpha_hourly_market "
                        "WHERE open_time = ? AND funding_rate IS NOT NULL ORDER BY symbol",
                        (batch_ts,),
                    ).fetchall()
                ]

            latest, previous = rows_for(latest_ts), rows_for(previous_ts)
            previous_symbols = {row["symbol"] for row in previous}
            new_symbols = sorted(row["symbol"] for row in latest if row["symbol"] not in previous_symbols)
            for row in latest:
                row["is_new"] = row["symbol"] not in previous_symbols
            return {"latest_ts": latest_ts, "previous_ts": previous_ts, "latest": latest, "previous": previous, "new_symbols": new_symbols}
    except (sqlite3.Error, OSError):
        return empty


def _alpha_funding_changes():
    """Return one-hour funding-rate and one-hour price changes for Alpha futures."""
    observed_at, alpha_rows = alpha_observer.latest_snapshot(ALPHA_DB_PATH)
    symbols = {str(row["symbol"]).upper().removesuffix("USDT") for row in alpha_rows}
    if observed_at is None or not symbols:
        return []

    def load():
      with db_config.connect_sqlite(ALPHA_DB_PATH, row_factory=sqlite3.Row) as conn:
        placeholders = ",".join("?" for _ in symbols)
        symbol_params = sorted(symbols)
        # The table is append-only, while the collector's current universe is
        # already correct.  Therefore recent funding rows themselves define
        # the active universe; old rows must never make a symbol current.
        # Use wall-clock time for the freshness window, as the OI query does.
        # ``observed_at`` is the Alpha token snapshot timestamp and can lag
        # the hourly market collector (for example after a delayed snapshot),
        # which otherwise filters out every valid funding row.
        cutoff_ms = int((datetime.now(timezone.utc) - timedelta(hours=24)).timestamp() * 1000)
        # Placeholder order: latest_rates symbols + cutoff, latest_prices
        # symbols + cutoff, then the requested-symbol VALUES list.
        query_params = [
            *symbol_params, cutoff_ms,
            *symbol_params, cutoff_ms,
            *symbol_params,
        ]
        rows = conn.execute(
            f"""WITH latest_rates AS (
                    SELECT symbol, open_time, funding_rate
                    FROM (
                        SELECT symbol, open_time, funding_rate,
                               ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY open_time DESC) AS rn
                        FROM alpha_hourly_market
                        WHERE symbol IN ({placeholders})
                          AND open_time >= ?
                          AND funding_rate IS NOT NULL
                    )
                    WHERE rn = 1
                ), rates AS (
                    SELECT latest.symbol,
                           latest.funding_rate AS latest_rate,
                           (
                               SELECT history.funding_rate
                               FROM alpha_hourly_market AS history
                               WHERE history.symbol = latest.symbol
                                 AND history.funding_rate IS NOT NULL
                                 AND history.open_time <= latest.open_time - 3600000
                               ORDER BY history.open_time DESC
                               LIMIT 1
                           ) AS previous_rate
                    FROM latest_rates AS latest
                ), latest_prices AS (
                    SELECT symbol, open_time, close AS latest_close
                    FROM (
                        SELECT symbol, open_time, close,
                               ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY open_time DESC) AS rn
                        FROM alpha_hourly_market
                        WHERE symbol IN ({placeholders}) AND open_time >= ?
                    ) WHERE rn = 1
                ), prices AS (
                    SELECT latest.symbol, latest.latest_close,
                           (
                               SELECT history.close
                               FROM alpha_hourly_market AS history
                               WHERE history.symbol = latest.symbol
                                 AND history.open_time <= latest.open_time - 3600000
                               ORDER BY history.open_time DESC
                               LIMIT 1
                           ) AS previous_close
                    FROM latest_prices AS latest
                ), requested(symbol) AS (VALUES {','.join('(?)' for _ in symbols)})
                SELECT requested.symbol,
                       CASE WHEN rates.previous_rate != 0
                            THEN rates.latest_rate / rates.previous_rate - 1 END AS funding_change,
                       CASE WHEN prices.previous_close != 0
                            THEN prices.latest_close / prices.previous_close - 1 END AS price_change
                FROM requested
                LEFT JOIN rates USING (symbol)
                LEFT JOIN prices USING (symbol)
                WHERE rates.symbol IS NOT NULL""",
            query_params,
        ).fetchall()
        result = [dict(row) for row in rows]
        return sorted(result, key=lambda row: (row["funding_change"] is None, -(row["funding_change"] or 0)))

    return _cached_alpha_analytics("funding", int(observed_at), load)


@app.get("/trading/simulation")

@app.get("/trading/simulation")
def simulation():
    initialize_config_database(CONFIG_DB_PATH, BASE_DB_PATH)
    return render_template("simulation.html", **load_simulation_context())


@app.get("/trading/live")
def live():
    initialize_config_database(CONFIG_DB_PATH, BASE_DB_PATH)
    return render_template("live.html", **load_live_context())


@app.get("/api/safety/score-trend")
def score_trend_api():
    symbol = request.args.get("symbol", default="", type=str).strip()
    days = request.args.get("days", default=3, type=int)
    days = max(1, min(days, 30))

    scoring = ScoringSystem(db_path=_scoring_db_path())
    rows = scoring.get_total_score_trend(symbol, days=days) if symbol else []
    return jsonify(
        {
            "symbol": symbol,
            "days": days,
            "count": len(rows),
            "rows": [
                {
                    "decision_round_ts": int(row["decision_round_ts"]),
                    "total_score": int(row["total_score"]),
                    **{
                        f"rule{rule_id}_score": (
                            int(row[f"rule{rule_id}_score"])
                            if row[f"rule{rule_id}_score"] is not None else None
                        )
                        for rule_id in range(1, 19)
                    },
                }
                for row in rows
            ],
        }
    )


@app.get("/api/safety/score-history")
def score_history_api():
    """Return score-band rows for the history tab without reloading the page."""
    start_value = request.args.get("start", default="", type=str).strip()
    end_value = request.args.get("end", default="", type=str).strip()
    if not start_value or not end_value:
        return jsonify({"error": "开始时间和结束时间必须同时填写"}), 400
    try:
        start_dt = datetime.fromisoformat(start_value.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(end_value.replace("Z", "+00:00"))
        if start_dt.tzinfo is None:
            start_dt = start_dt.replace(tzinfo=timezone.utc)
        if end_dt.tzinfo is None:
            end_dt = end_dt.replace(tzinfo=timezone.utc)
        start_ts = int(start_dt.astimezone(timezone.utc).timestamp() * 1000)
        end_ts = int(end_dt.astimezone(timezone.utc).timestamp() * 1000)
    except ValueError:
        return jsonify({"error": "请输入有效的日期时间"}), 400
    if start_ts > end_ts:
        return jsonify({"error": "开始时间不能晚于结束时间"}), 400

    scoring = ScoringSystem(db_path=_scoring_db_path())
    bands, _, _, _ = _score_band_context()
    rows = []
    for row in scoring.get_total_score_history(start_ts, end_ts):
        total_score = int(row["total_score"])
        band = next(
            (config for config in bands if config["lower"] <= total_score <= config["upper"]),
            None,
        )
        if band is None:
            continue
        rows.append(
            {
                "symbol": str(row["symbol"]),
                "decision_round_ts": int(row["decision_round_ts"]),
                "total_score": total_score,
                "score_band": band["label"],
                "score_band_class": band["css_class"],
            }
        )
    return jsonify({"count": len(rows), "rows": rows})


@app.get("/api/account/balance")
def account_balance_api():
    try:
        payload = BinanceAccountManager().futures_balance()
        return jsonify(payload)
    except BinanceAccountConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    except requests.exceptions.RequestException as exc:
        return jsonify({"error": f"Binance balance request failed: {exc}"}), 502
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 502


@app.get("/api/live/account/balance")
def live_account_balance_api():
    """Read production account balances without changing demo trading mode."""
    try:
        payload = BinanceAccountManager.live().futures_balance()
        snapshot = _record_live_account_snapshot(payload)
        payload["equity_snapshot"] = snapshot
        payload["equity_returns"] = _live_equity_returns()
        return jsonify(payload)
    except BinanceAccountConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    except requests.exceptions.RequestException as exc:
        return jsonify({"error": f"Binance live balance request failed: {exc}"}), 502
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 502


@app.post("/api/live/account/transfer")
def live_account_transfer_api():
    """Transfer production USDT between funding and USD-M Futures wallets."""
    payload = request.get_json(silent=True) or {}
    try:
        return jsonify(
            BinanceAccountManager.live().transfer_usdt(
                direction=payload.get("direction", ""),
                amount=payload.get("amount", ""),
            )
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except BinanceAccountConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    except requests.exceptions.RequestException as exc:
        return jsonify({"error": f"Binance live transfer request failed: {exc}"}), 502
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 502


@app.get("/api/account/filled-sell-orders")
def account_filled_sell_orders_api():
    days = request.args.get("days", default=7, type=int)
    limit = request.args.get("limit", default=1000, type=int)
    start_time = request.args.get("start_time", type=int)
    end_time = request.args.get("end_time", type=int)
    range_requested = "start_time" in request.args or "end_time" in request.args
    try:
        manager = BinanceAccountManager()
        if range_requested:
            if start_time is None or end_time is None:
                return jsonify({"error": "valid start_time and end_time must be provided together"}), 400
            payload = manager.futures_filled_orders(start_time=start_time, end_time=end_time, limit=limit)
        else:
            payload = manager.futures_recent_filled_sell_orders(days=days, limit=limit)
        return jsonify(_annotate_filled_order_exit_reasons(payload))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except BinanceAccountConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    except requests.exceptions.RequestException as exc:
        return jsonify({"error": f"Binance filled sell orders request failed: {exc}"}), 502
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 502


@app.get("/api/live/account/filled-orders")
def live_account_filled_orders_api():
    """Read production fills using only the production API credentials."""
    days = request.args.get("days", default=7, type=int)
    limit = request.args.get("limit", default=1000, type=int)
    start_time = request.args.get("start_time", type=int)
    end_time = request.args.get("end_time", type=int)
    range_requested = "start_time" in request.args or "end_time" in request.args
    try:
        manager = BinanceAccountManager.live()
        if range_requested:
            if start_time is None or end_time is None:
                return jsonify({"error": "valid start_time and end_time must be provided together"}), 400
            payload = manager.futures_filled_orders(start_time=start_time, end_time=end_time, limit=limit)
        else:
            payload = manager.futures_recent_filled_orders(days=days, limit=limit)
        return jsonify(
            _annotate_filled_order_exit_reasons(
                payload, trading_db_path=db_config.REAL_TRADING_DB_PATH
            )
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except BinanceAccountConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    except requests.exceptions.RequestException as exc:
        return jsonify({"error": f"Binance live filled orders request failed: {exc}"}), 502
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 502
    except Exception as exc:
        app.logger.exception("Unexpected live filled-orders query failure")
        return jsonify({"error": f"Unexpected live filled-orders query failure: {exc}"}), 500


FILLED_ORDER_EXPORT_COLUMNS = (
    ("成交时间", "time"),
    ("symbol", "symbol"),
    ("开仓评分档位", "open_score_band"),
    ("开仓杠杆大小", "open_leverage"),
    ("开仓总分", "open_total_score"),
    ("止盈/止损原因", "exit_reason"),
    ("方向", "side"),
    ("order_id", "order_id"),
    ("成交价格", "price"),
    ("成交数量", "quantity"),
    ("成交额", "quote_quantity"),
    ("已实现盈亏", "realized_pnl"),
    ("手续费", "commission"),
    *((f"评分规则{i}", f"open_rule{i}_score") for i in range(1, 19)),
    ("手续费资产", "commission_asset"),
    ("maker", "maker"),
    ("trade_id", "trade_id"),
)


def _filled_orders_excel(orders: list[dict]) -> BytesIO:
    """Build an Excel workbook containing the filled orders visible in the UI."""
    def excel_column_name(number: int) -> str:
        name = ""
        while number:
            number, remainder = divmod(number - 1, 26)
            name = chr(65 + remainder) + name
        return name

    rows = [[label for label, _ in FILLED_ORDER_EXPORT_COLUMNS]]
    for order in orders:
        values = []
        for _, key in FILLED_ORDER_EXPORT_COLUMNS:
            value = order.get(key, "")
            if key == "time":
                try:
                    value = datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
                except (TypeError, ValueError, OSError):
                    value = ""
            elif key == "maker":
                value = "是" if value else "否"
            values.append(value if value is not None else "")
        rows.append(values)

    from xml.sax.saxutils import escape

    xml_rows = []
    for row_number, row in enumerate(rows, start=1):
        cells = []
        for column_number, value in enumerate(row, start=1):
            column_name = excel_column_name(column_number)
            style = ' s="1"' if row_number == 1 else ""
            safe_value = escape(str(value), {'"': "&quot;"})
            cells.append(
                f'<c r="{column_name}{row_number}" t="inlineStr"{style}><is><t>{safe_value}</t></is></c>'
            )
        xml_rows.append(f'<row r="{row_number}">{"".join(cells)}</row>')

    last_row = len(rows)
    worksheet = f'''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/></sheetView></sheetViews>
  <cols><col min="1" max="1" width="23" customWidth="1"/><col min="2" max="15" width="18" customWidth="1"/></cols>
  <sheetData>{''.join(xml_rows)}</sheetData><autoFilter ref="A1:O{last_row}"/>
</worksheet>'''

    output = BytesIO()
    with ZipFile(output, "w", ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/><Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/></Types>''')
        archive.writestr("_rels/.rels", '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>''')
        archive.writestr("xl/workbook.xml", '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="已成交订单" sheetId="1" r:id="rId1"/></sheets></workbook>''')
        archive.writestr("xl/_rels/workbook.xml.rels", '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/><Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/></Relationships>''')
        archive.writestr("xl/styles.xml", '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><fonts count="2"><font/><font><b/></font></fonts><fills count="1"><fill><patternFill patternType="none"/></fill></fills><borders count="1"><border/></borders><cellStyleXfs count="1"><xf/></cellStyleXfs><cellXfs count="2"><xf xfId="0"/><xf xfId="0" fontId="1" applyFont="1"/></cellXfs></styleSheet>''')
        archive.writestr("xl/worksheets/sheet1.xml", worksheet)
    output.seek(0)
    return output


@app.post("/api/account/filled-orders/export")
def account_filled_orders_export_api():
    payload = request.get_json(silent=True)
    orders = payload.get("orders") if isinstance(payload, dict) else None
    if not isinstance(orders, list) or not orders:
        return jsonify({"error": "没有可导出的已成交订单数据"}), 400
    if len(orders) > 10000 or any(not isinstance(order, dict) for order in orders):
        return jsonify({"error": "导出数据格式无效或超过 10000 条限制"}), 400

    filename = f"filled_orders_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.xlsx"
    return send_file(
        _filled_orders_excel(orders),
        as_attachment=True,
        download_name=filename,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )


def _break_even_payload() -> dict:
    strategy = BreakEvenTakeProfitStrategy(db_path=_trading_db_path())
    round_ts, checks = strategy.get_latest_round_checks()
    records = strategy.recent_records(limit=100)
    return {
        "round_ts": round_ts,
        "checks": [asdict(row) for row in checks],
        "records": [asdict(row) for row in records],
    }


@app.get("/api/break-even/summary")
def break_even_summary_api():
    try:
        return jsonify(_break_even_payload())
    except sqlite3.Error as exc:
        return jsonify({"error": str(exc)}), 502


def _partial_take_profit_payload() -> dict:
    strategy = PartialTakeProfitStrategy(db_path=_trading_db_path())
    round_ts, checks = strategy.get_latest_round_checks()
    records = strategy.recent_records(limit=100)
    errors = strategy.recent_errors(limit=100)
    return {
        "round_ts": round_ts,
        "checks": [asdict(row) for row in checks],
        "records": [asdict(row) for row in records],
        "errors": errors,
    }


@app.get("/api/partial-take-profit/summary")
def partial_take_profit_summary_api():
    try:
        return jsonify(_partial_take_profit_payload())
    except sqlite3.Error as exc:
        return jsonify({"error": str(exc)}), 502


def _trailing_reduction_payload() -> dict:
    return TrailingReductionTracker(db_path=_trading_db_path()).summary_payload()


@app.get("/api/trailing-reduction/summary")
def trailing_reduction_summary_api():
    try:
        return jsonify(_trailing_reduction_payload())
    except sqlite3.Error as exc:
        return jsonify({"error": str(exc)}), 502


@app.post("/api/trailing-reduction/refresh-pretrigger")
def trailing_reduction_refresh_pretrigger_api():
    try:
        return jsonify(
            TrailingReductionTracker(
                db_path=_trading_db_path(), config=_simulation_config()
            ).refresh_pretriggered_symbols()
        )
    except BinanceAccountConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    except Exception as exc:
        return jsonify({"error": str(exc)}), 502


def _dynamic_profit_protection_payload() -> dict:
    return DynamicProfitProtection(db_path=_trading_db_path()).summary_payload()


@app.get("/api/dynamic-profit-protection/summary")
def dynamic_profit_protection_summary_api():
    try:
        return jsonify(_dynamic_profit_protection_payload())
    except sqlite3.Error as exc:
        return jsonify({"error": str(exc)}), 502


def _hard_take_profit_payload() -> dict:
    return PriceGainTakeProfit(db_path=_trading_db_path()).summary_payload()


@app.get("/api/hard-take-profit/summary")
def hard_take_profit_summary_api():
    try:
        return jsonify(_hard_take_profit_payload())
    except sqlite3.Error as exc:
        return jsonify({"error": str(exc)}), 502


def _trailing_stop_payload() -> dict:
    return TrailingStopTracker(db_path=_trading_db_path()).summary_payload()


@app.get("/api/trailing-stop/summary")
def trailing_stop_summary_api():
    try:
        return jsonify(_trailing_stop_payload())
    except sqlite3.Error as exc:
        return jsonify({"error": str(exc)}), 502


@app.post("/api/trailing-stop/refresh-pretrigger")
def trailing_stop_refresh_pretrigger_api():
    if not feature_flags.is_feature_enabled(feature_flags.TRAILING_STOP, CONFIG_DB_PATH):
        return jsonify({"error": "移动追踪止盈规则功能开关已关闭"}), 409
    try:
        return jsonify(TrailingStopTracker(db_path=_trading_db_path()).refresh_pretriggered_symbols())
    except BinanceAccountConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    except sqlite3.Error as exc:
        return jsonify({"error": str(exc)}), 502
    except Exception as exc:
        return jsonify({"error": str(exc)}), 502


def _holding_increase_payload() -> dict:
    holding_scoring = HoldingPositionScoringSystem(db_path=_trading_db_path())
    round_ts, checks = holding_scoring.get_latest_increase_checks()
    latest_pretrigger_rounds = holding_scoring.latest_pretrigger_increase_rounds()
    annotated_checks = []
    for row in checks:
        item = dict(row)
        item["latest_pretrigger_round_ts"] = latest_pretrigger_rounds.get(str(item.get("symbol", "")))
        annotated_checks.append(item)
    since_ms = int((datetime.now(timezone.utc) - timedelta(days=7)).timestamp() * 1000)
    records = holding_scoring.recent_increase_records(limit=100, since_ms=since_ms)
    return {
        "round_ts": round_ts,
        "checks": annotated_checks,
        "records": [dict(row) for row in records],
    }


def _live_holding_increase_payload() -> dict:
    """Return only the latest live-account increase module data."""
    holding_scoring = real_trading.holding_scoring()
    round_ts, checks = holding_scoring.get_latest_increase_checks()
    since_ms = int((datetime.now(timezone.utc) - timedelta(days=7)).timestamp() * 1000)
    records = holding_scoring.recent_increase_records(limit=100, since_ms=since_ms)
    snapshots = real_trading.experiment().latest_position_snapshots(limit=100)
    return {
        "round_ts": round_ts,
        "checks": _sync_live_module_checks(checks, snapshots),
        "records": [dict(row) for row in records],
    }


@app.get("/api/live/holding-increase/summary")
def live_holding_increase_summary_api():
    try:
        return jsonify(_live_holding_increase_payload())
    except sqlite3.Error as exc:
        return jsonify({"error": str(exc)}), 502


LIVE_HIGH_FREQUENCY_MODULES = {
    "break-even": (0, "保本止盈", "recent_records"),
    "partial-take-profit": (1, "分批止盈", "recent_records"),
    "trailing-reduction": (2, "移动追踪减仓", "recent_action_records"),
    "dynamic-profit-protection": (3, "动态利润保护", "recent_action_records"),
    "hard-take-profit": (4, "涨幅止盈", "recent_action_records"),
    "trailing-stop": (5, "移动追踪止盈", "recent_action_records"),
}

LIVE_MODULE_TABLES = {
    "break-even": {
        "check_columns": (("检查时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("实验组USDT净值", "account_equity_usdt", "text"), ("R", "r_usdt", "text"), ("未变现盈亏", "unrealized_pnl", "text"), ("开仓价", "entry_price", "text"), ("持仓数量", "position_amt", "text"), ("触发保本", "triggered", "bool"), ("状态", "status", "text"), ("原因", "reason", "text")),
        "record_columns": (("操作时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("方向", "side", "text"), ("持仓数量", "position_amt", "text"), ("开仓价", "entry_price", "text"), ("R", "r_usdt", "text"), ("未变现盈亏", "unrealized_pnl", "text"), ("原止损单", "old_stop_loss_order_id", "text"), ("新止损单", "new_stop_loss_order_id", "text"), ("止损价", "stop_loss_price", "text"), ("状态", "status", "text"), ("原因", "reason", "text")),
    },
    "partial-take-profit": {
        "check_columns": (("检查时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("实验组USDT净值", "account_equity_usdt", "text"), ("R", "r_usdt", "text"), ("触发R", "trigger_r_usdt", "text"), ("未变现盈亏", "unrealized_pnl", "text"), ("开仓价", "entry_price", "text"), ("持仓数量", "position_amt", "text"), ("触发分批止盈", "triggered", "bool"), ("状态", "status", "text"), ("原因", "reason", "text")),
        "record_columns": (("操作时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("方向", "side", "text"), ("原持仓", "position_amt", "text"), ("止盈数量", "take_profit_quantity", "text"), ("开仓价", "entry_price", "text"), ("R", "r_usdt", "text"), ("触发R", "trigger_r_usdt", "text"), ("未变现盈亏", "unrealized_pnl", "text"), ("订单ID", "take_profit_order_id", "text"), ("触发档位", "trigger_label", "text"), ("状态", "status", "text"), ("原因", "reason", "text")),
    },
    "trailing-reduction": {
        "check_columns": (("检查时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("tag", "tag", "text"), ("R", "r_usdt", "text"), ("触发R", "trigger_r_usdt", "text"), ("未变现盈亏", "unrealized_pnl", "text"), ("当前价", "current_price", "text"), ("最近15m low", "latest_15m_low", "text"), ("次近15m low", "second_15m_low", "text"), ("最低价", "lowest_15m_low", "text"), ("ATR(14)", "atr14", "text"), ("最新1m high", "latest_1m_high", "text"), ("最新1m close", "latest_1m_close", "text"), ("开仓以来最高价", "highest_since_open", "text"), ("回撤", "price_drawdown", "text"), ("预触发", "pretriggered", "bool"), ("结构破位", "structure_break_triggered", "bool"), ("原因", "reason", "text")),
        "record_columns": (("操作时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("最高价", "highest_since_open", "text"), ("ATR", "atr14", "text"), ("回撤", "price_drawdown", "text"), ("减仓比例", "reduction_percent", "text"), ("原数量", "original_quantity", "text"), ("减仓数量", "reduced_quantity", "text"), ("剩余数量", "remaining_quantity", "text"), ("市价单", "market_order_id", "text"), ("止盈单", "take_profit_order_id", "text"), ("止损单", "stop_loss_order_id", "text"), ("状态", "status", "text"), ("原因", "reason", "text")),
    },
    "dynamic-profit-protection": {
        "check_columns": (("检查时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("开仓价", "entry_price", "text"), ("持仓数量", "position_amt", "text"), ("浮盈", "unrealized_pnl", "text"), ("新开仓后已实现盈亏", "realized_pnl_since_open", "text"), ("周期累计盈亏", "cycle_total_pnl", "text"), ("R", "r_usdt", "text"), ("最新high", "latest_1m_high", "text"), ("最新close", "latest_1m_close", "text"), ("开仓以来最高价", "highest_since_open", "text"), ("周期累积盈亏历史最高", "highest_cycle_total_pnl", "text"), ("历史最高出现时间", "highest_profit_at", "time"), ("当前档位", "current_tier", "text"), ("回撤", "profit_drawdown_ratio", "text"), ("阈值", "drawdown_threshold", "text"), ("触发", "triggered", "bool"), ("满足前提", "eligible", "bool"), ("原因", "reason", "text")),
        "record_columns": (("操作时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("持仓数量", "position_amt", "text"), ("开仓价", "entry_price", "text"), ("R", "r_usdt", "text"), ("周期盈亏倍数", "profit_r_multiple", "text"), ("新开仓后已实现盈亏", "realized_pnl_since_open", "text"), ("周期累计盈亏", "cycle_total_pnl", "text"), ("close", "latest_1m_close", "text"), ("最高价", "highest_since_open", "text"), ("周期累积盈亏历史最高", "highest_cycle_total_pnl", "text"), ("当前档位", "current_tier", "text"), ("回撤", "profit_drawdown_ratio", "text"), ("阈值", "drawdown_threshold", "text"), ("平仓数量", "close_quantity", "text"), ("订单ID", "close_order_id", "text"), ("状态", "close_status", "text"), ("原因", "reason", "text")),
    },
    "hard-take-profit": {
        "check_columns": (("检查时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("开仓价", "entry_price", "text"), ("持仓数量", "position_amt", "text"), ("未变现盈利", "unrealized_pnl", "text"), ("持仓名义价值", "position_notional", "text"), ("盈利率", "profit_ratio", "text"), ("阈值", "profit_threshold", "text"), ("触发", "triggered", "bool"), ("全部平仓单", "close_order_id", "text"), ("状态", "close_status", "text"), ("原因", "reason", "text")),
        "record_columns": (("操作时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("持仓数量", "position_amt", "text"), ("开仓价", "entry_price", "text"), ("未变现盈利", "unrealized_pnl", "text"), ("持仓名义价值", "position_notional", "text"), ("盈利率", "profit_ratio", "text"), ("阈值", "profit_threshold", "text"), ("平仓数量", "close_quantity", "text"), ("订单ID", "close_order_id", "text"), ("状态", "close_status", "text"), ("原因", "reason", "text")),
    },
    "trailing-stop": {
        "check_columns": (("检查时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("开仓价", "entry_price", "text"), ("持仓数量", "position_amt", "text"), ("持仓小时", "holding_hours", "text"), ("1m high", "kline_high", "text"), ("1m close", "latest_1m_close", "text"), ("开仓以来最高价", "highest_since_open", "text"), ("价格回撤", "price_drawdown", "text"), ("回撤阈值", "drawdown_threshold", "text"), ("ATR(14)", "atr14", "text"), ("波动率", "volatility", "text"), ("tag", "tag", "text"), ("触发止盈", "trailing_stop_triggered", "bool"), ("满足前提", "eligible", "bool"), ("原因", "reason", "text")),
        "record_columns": (("操作时间", "checked_at", "time"), ("symbol", "symbol", "text"), ("持仓数量", "position_amt", "text"), ("开仓价", "entry_price", "text"), ("ATR(14)", "atr14", "text"), ("波动率", "volatility", "text"), ("当下浮盈", "unrealized_pnl_at_high", "text"), ("最大浮盈", "max_unrealized_pnl", "text"), ("价格回撤", "price_drawdown", "text"), ("回撤阈值", "drawdown_threshold", "text"), ("取消止盈单", "cancel_take_profit_order_id", "text"), ("取消状态", "cancel_status", "text"), ("平仓数量", "close_quantity", "text"), ("平仓单", "close_order_id", "text"), ("平仓状态", "close_status", "text"), ("原因", "reason", "text")),
    },
}


def _serialize_live_module_row(row) -> dict:
    return asdict(row) if hasattr(row, "__dataclass_fields__") else dict(row)


def _sync_live_module_checks(checks, position_snapshots) -> list[dict]:
    """Align a module's latest check list with the current live positions.

    A position can be opened after the module's most recent minute scan.  Keep
    it visible as pending until that module writes its first real check, while
    dropping checks for positions which are no longer open.
    """
    serialized_checks = [_serialize_live_module_row(row) for row in checks]
    snapshots = [_serialize_live_module_row(row) for row in position_snapshots]
    active = {}
    for row in snapshots:
        try:
            amount = Decimal(str(row.get("position_amt", row.get("positionAmt", "0")) or "0"))
        except (ArithmeticError, ValueError):
            continue
        if amount != 0:
            symbol = str(row.get("symbol", "")).strip().upper().removesuffix("USDT")
            if symbol:
                active[symbol] = row
    checks_by_symbol = {
        str(row.get("symbol", "")).strip().upper().removesuffix("USDT"): row
        for row in serialized_checks
    }
    synchronized = []
    for symbol, snapshot in sorted(active.items()):
        if symbol in checks_by_symbol:
            synchronized.append(checks_by_symbol[symbol])
            continue
        synchronized.append({
            **snapshot,
            "symbol": symbol,
            "decision_round_ts": snapshot.get("updated_at"),
            "checked_at": snapshot.get("updated_at"),
            "calculated_at": snapshot.get("updated_at"),
            "current_price": snapshot.get("mark_price", snapshot.get("markPrice", "")),
            "unrealized_pnl": snapshot.get("unrealized_pnl", snapshot.get("unRealizedProfit", "")),
            # Increase-check columns do not exist on a position snapshot.  Keep
            # the pending row template-compatible until the first scan writes
            # a real PositionIncreaseCheck instead of exposing Jinja Undefined
            # values (numeric filters such as ``float`` cannot consume them).
            "one_r_usdt": "",
            "latest_total_score": "",
            "previous_total_score": "",
            "latest_reduction_price": "",
            "open_trade_created_at": snapshot.get("opened_at"),
            # Stop-loss checks also pass through this synchronizer.  A newly
            # opened position has no candle/structural-stop values until the
            # next scan, so provide explicit nulls rather than letting Jinja
            # receive Undefined values (which fail when formatted as floats).
            "latest_15m_open_time": None,
            "latest_15m_close": None,
            "latest_structural_stop_loss": None,
            "prev_15m_open_time": None,
            "prev_15m_close": None,
            "prev_structural_stop_loss": None,
            # Reduction checks use several values with Jinja's ``float``
            # filter.  Pending positions do not have a reduction-check row
            # yet, so give those numeric columns neutral values until the
            # first scan completes.
            "open_entry_price": "",
            "ema16": "",
            "ema21": "",
            "score_drawdown": "",
            "atr14": "",
            "two_r_usdt": "",
            "open_total_score": "",
            "latest_15m_open": "",
            "second_15m_open": "",
            "second_15m_close": "",
            "third_15m_open": "",
            "third_15m_close": "",
            "latest_macd": "",
            "second_macd": "",
            "third_macd": "",
            "rule_name": "",
            "tag": "新开仓待扫描",
            "status": "待扫描",
            "triggered": False,
            "reason": "该symbol在模块最近一轮扫描后新开仓，等待下一轮扫描",
        })
    return synchronized


def _sync_live_portfolio_risk(summary, position_snapshots):
    """Keep the portfolio-risk symbol list aligned with live positions."""
    snapshots = [_serialize_live_module_row(row) for row in position_snapshots]
    current_rows = [] if summary is None else [
        _serialize_live_module_row(row) for row in summary.positions
    ]
    synchronized = _sync_live_module_checks(current_rows, snapshots)
    if summary is None:
        summary_data = {
            "decision_round_ts": 0,
            "total_risk": "0",
            "account_equity_usdt": "0",
            "calculated_at": 0,
        }
    else:
        summary_data = _serialize_live_module_row(summary)
    summary_data["positions"] = synchronized
    summary_data["position_count"] = len(synchronized)
    summary_data["pending_count"] = sum(row.get("status") == "待扫描" for row in synchronized)
    return summary_data


@app.get("/api/live/high-frequency/<module_key>/summary")
def live_high_frequency_summary_api(module_key: str):
    config = LIVE_HIGH_FREQUENCY_MODULES.get(module_key)
    if config is None:
        return jsonify({"error": "unknown live module"}), 404
    module_index, label, records_method = config
    try:
        module = real_trading.high_frequency_modules()[module_index]
        round_ts, checks = module.get_latest_round_checks()
        records = getattr(module, records_method)(limit=100)
        snapshots = real_trading.experiment().latest_position_snapshots(limit=100)
        return jsonify({
            "key": module_key,
            "label": label,
            "round_ts": round_ts,
            "checks": _sync_live_module_checks(checks, snapshots),
            "records": [_serialize_live_module_row(row) for row in records],
            "tables": LIVE_MODULE_TABLES[module_key],
        })
    except sqlite3.Error as exc:
        return jsonify({"error": str(exc)}), 502


@app.post("/api/holding-increase/refresh-pretrigger")
def holding_increase_refresh_pretrigger_api():
    try:
        holding_scoring = HoldingPositionScoringSystem(
            db_path=_trading_db_path(), config=_simulation_config()
        )
        result = holding_scoring.refresh_pretrigger_increase_checks()
        payload = _holding_increase_payload()
        payload["action_records"] = payload["records"]
        payload.update(result)
        payload["created_records"] = result.get("records", 0)
        payload["refresh_result"] = result
        return jsonify(payload)
    except BinanceAccountConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    except requests.exceptions.RequestException as exc:
        return jsonify({"error": f"Binance holding increase refresh failed: {exc}"}), 502
    except (RuntimeError, sqlite3.Error) as exc:
        return jsonify({"error": str(exc)}), 502


def _btc_5m_payload(page: int = 1) -> dict:
    page = max(1, page)
    page_size = 24
    since_ms = int((datetime.now(timezone.utc) - timedelta(days=3)).timestamp() * 1000)
    # BTC candles are collector-owned base data.  They were previously read via
    # the trading DB route, which still pointed at the pre-split database.
    with db_config.connect_sqlite(_base_db_path()) as conn:
        total_rows = conn.execute(
            f"""
            SELECT COUNT(1)
            FROM {collector.BTC_5M_TABLE}
            WHERE open_time >= ?
            """,
            (since_ms,),
        ).fetchone()[0]
        total_pages = max(1, (total_rows + page_size - 1) // page_size)
        page = min(page, total_pages)
        offset = (page - 1) * page_size
        table_rows = conn.execute(
            f"""
            SELECT open_time, open, high, low, close, volume, close_time
            FROM {collector.BTC_5M_TABLE}
            WHERE open_time >= ?
            ORDER BY open_time DESC
            LIMIT ? OFFSET ?
            """,
            (since_ms, page_size, offset),
        ).fetchall()
        chart_rows = conn.execute(
            f"""
            SELECT open_time, open, high, low, close, volume, close_time
            FROM {collector.BTC_5M_TABLE}
            WHERE open_time >= ?
            ORDER BY open_time DESC
            """,
            (since_ms,),
        ).fetchall()

    return {
        "days": 3,
        "page": page,
        "page_size": page_size,
        "total_rows": total_rows,
        "total_pages": total_pages,
        "table_rows": [list(row) for row in table_rows],
        "chart_rows": [list(row) for row in chart_rows],
        "queried_at": int(datetime.now(timezone.utc).timestamp() * 1000),
    }


@app.get("/api/btc/5m")
def btc_5m_api():
    page = request.args.get("page", default=1, type=int)
    try:
        return jsonify(_btc_5m_payload(page=page))
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc).lower():
            return jsonify(
                {
                    "days": 3,
                    "page": 1,
                    "page_size": 24,
                    "total_rows": 0,
                    "total_pages": 1,
                    "table_rows": [],
                    "chart_rows": [],
                    "queried_at": int(datetime.now(timezone.utc).timestamp() * 1000),
                }
            )
        return jsonify({"error": str(exc)}), 502


@app.get("/api/market/allusdt-24h")
def allusdt_24h_ticker_api():
    """Proxy the public Binance ticker used by the market-filter headline."""
    try:
        change_percent = allusdt_24h_ticker.fetch_change_percent()
    except (requests.exceptions.RequestException, KeyError, TypeError, ValueError) as exc:
        return jsonify({"error": f"ALLUSDT 24h ticker request failed: {exc}"}), 502

    return jsonify(
        {
            "symbol": "ALLUSDT",
            "price_change_percent": change_percent,
            "refreshed_at": int(datetime.now(timezone.utc).timestamp() * 1000),
        }
    )


@app.get("/api/feature-flags")
def feature_flags_api():
    initialize_config_database(CONFIG_DB_PATH, BASE_DB_PATH)
    flags = feature_flags.list_feature_flags(CONFIG_DB_PATH)
    return jsonify({"flags": feature_flags.flags_to_dict(flags)})


@app.post("/api/feature-flags/<key>")
def update_feature_flag_api(key: str):
    payload = request.get_json(silent=True) or {}
    if "enabled" not in payload:
        return jsonify({"error": "enabled is required"}), 400
    try:
        flag = feature_flags.set_feature_flag(
            key=key,
            enabled=bool(payload["enabled"]),
            db_path=CONFIG_DB_PATH,
        )
    except KeyError:
        return jsonify({"error": f"Unknown feature flag: {key}"}), 404
    return jsonify({"flag": feature_flags.flags_to_dict([flag])[0]})


@app.get("/api/position-limit-settings")
def position_limit_settings_api():
    return jsonify(get_position_limit_settings(CONFIG_DB_PATH))

@app.get("/api/zombie-force-liquidation-settings")
def zombie_force_liquidation_settings_api():
    return jsonify(get_zombie_force_settings(CONFIG_DB_PATH))

@app.put("/api/zombie-force-liquidation-settings")
def update_zombie_force_liquidation_settings_api():
    try:
        return jsonify(set_zombie_force_settings(request.get_json(silent=True) or {}, CONFIG_DB_PATH))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

@app.get("/api/margin-budget-settings")
def margin_budget_settings_api():
    return jsonify({k: str(v) for k, v in get_margin_budget_settings(CONFIG_DB_PATH).items()})

@app.put("/api/margin-budget-settings")
def update_margin_budget_settings_api():
    try:
        values = set_margin_budget_settings(request.get_json(silent=True) or {}, CONFIG_DB_PATH)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify({k: str(v) for k, v in values.items()})


@app.put("/api/position-limit-settings")
def update_position_limit_settings_api():
    try:
        settings = set_position_limit_settings(
            request.get_json(silent=True) or {}, CONFIG_DB_PATH
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify(settings)


@app.get("/api/dynamic-profit-protection-settings")
def dynamic_profit_protection_settings_api():
    return jsonify(get_dynamic_profit_protection_settings(CONFIG_DB_PATH))


@app.put("/api/dynamic-profit-protection-settings")
def update_dynamic_profit_protection_settings_api():
    try:
        return jsonify(set_dynamic_profit_protection_settings(
            request.get_json(silent=True) or {}, CONFIG_DB_PATH
        ))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400



@app.get("/api/price-gain-take-profit-settings")
def price_gain_take_profit_settings_api():
    return jsonify(get_price_gain_take_profit_settings(CONFIG_DB_PATH))


@app.put("/api/price-gain-take-profit-settings")
def update_price_gain_take_profit_settings_api():
    try:
        return jsonify(set_price_gain_take_profit_settings(request.get_json(silent=True) or {}, CONFIG_DB_PATH))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400


@app.get("/api/hard-take-profit-settings")
def hard_take_profit_settings_api():
    return jsonify(get_hard_take_profit_settings(CONFIG_DB_PATH))


@app.put("/api/hard-take-profit-settings")
def update_hard_take_profit_settings_api():
    try:
        return jsonify(set_hard_take_profit_settings(
            request.get_json(silent=True) or {}, CONFIG_DB_PATH
        ))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400


@app.get("/api/dynamic-open-threshold-settings")
def dynamic_open_threshold_settings_api():
    return jsonify(get_dynamic_open_threshold_settings(CONFIG_DB_PATH))


@app.put("/api/dynamic-open-threshold-settings")
def update_dynamic_open_threshold_settings_api():
    try:
        settings = set_dynamic_open_threshold_settings(
            request.get_json(silent=True) or {}, CONFIG_DB_PATH
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify(settings)


@app.get("/api/market-filter-settings")
def market_filter_settings_api():
    return jsonify(get_market_filter_settings(CONFIG_DB_PATH))


@app.put("/api/market-filter-settings")
def update_market_filter_settings_api():
    try:
        return jsonify(set_market_filter_settings(
            request.get_json(silent=True) or {}, CONFIG_DB_PATH
        ))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400


@app.get("/api/scoring-rule-weights")
def scoring_rule_weights_api():
    return jsonify({"rules": get_rule_score_weight_settings(CONFIG_DB_PATH)})


@app.put("/api/scoring-rule-weights")
def update_scoring_rule_weights_api():
    payload = request.get_json(silent=True) or {}
    raw_rules = payload.get("rules")
    if not isinstance(raw_rules, list):
        return jsonify({"error": "rules must be an array containing all 18 rules"}), 400
    try:
        weights = {
            int(item["rule_id"]): item["weight"]
            for item in raw_rules
            if isinstance(item, dict)
        }
        if len(weights) != len(raw_rules):
            raise ValueError("Each rule must have a unique rule_id and weight")
        rules = set_rule_score_weight_settings(weights, CONFIG_DB_PATH)
    except (KeyError, TypeError, ValueError) as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify({"rules": rules})


@app.get("/api/scoring-rule-election")
def scoring_rule_election_api():
    return jsonify(get_rule_election_settings(CONFIG_DB_PATH))


@app.put("/api/scoring-rule-election")
def update_scoring_rule_election_api():
    try:
        return jsonify(set_rule_election_settings(request.get_json(silent=True) or {}, CONFIG_DB_PATH))
    except (TypeError, ValueError) as exc:
        return jsonify({"error": str(exc)}), 400


@app.get("/api/openable-symbol-settings")
def openable_symbol_settings_api():
    return jsonify(get_openable_symbol_settings(CONFIG_DB_PATH))


@app.put("/api/openable-symbol-settings")
def update_openable_symbol_settings_api():
    try:
        return jsonify(set_openable_symbol_settings(request.get_json(silent=True) or {}, CONFIG_DB_PATH))
    except (KeyError, TypeError, ValueError) as exc:
        return jsonify({"error": str(exc)}), 400


@app.get("/api/weak-market-profit-settings")
def weak_market_profit_settings_api():
    return jsonify(get_weak_market_profit_settings(CONFIG_DB_PATH))


@app.put("/api/weak-market-profit-settings")
def update_weak_market_profit_settings_api():
    try:
        return jsonify(set_weak_market_profit_settings(
            request.get_json(silent=True) or {}, CONFIG_DB_PATH
        ))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400


@app.get("/api/reduction-module-settings")
def reduction_module_settings_api():
    return jsonify(get_reduction_module_settings(CONFIG_DB_PATH))


@app.put("/api/reduction-module-settings")
def update_reduction_module_settings_api():
    try:
        return jsonify(
            set_reduction_module_settings(
                request.get_json(silent=True) or {}, CONFIG_DB_PATH
            )
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400


@app.post("/api/trading-experiment/run")
def trading_experiment_run_api():
    try:
        zombie_result = ZombieForceLiquidationModule(db_path=_trading_db_path()).run_round()
        if not feature_flags.is_feature_enabled(feature_flags.TRADING_SYSTEM, CONFIG_DB_PATH):
            return jsonify(
                {
                    "opened": 0,
                    "skipped": 0,
                    "reason": "模拟盘交易系统功能开关已关闭，模拟盘不再开新仓；已有模拟盘仓位风控保护继续运行。",
                    "zombie_force_liquidation": zombie_result,
                }
            )
        result = TradingExperiment(db_path=_trading_db_path()).run_latest_round()
        result["zombie_force_liquidation"] = zombie_result
        return jsonify(result)
    except BinanceAccountConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    except requests.exceptions.RequestException as exc:
        return jsonify({"error": f"Trading experiment request failed: {exc}"}), 502
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 502


def load_scoring_context() -> dict:
    """Load only scoring, abnormal-wick and opening-strategy page data."""
    module_errors = []

    def load_module(label: str, loader, default):
        value, error = _safe_page_module(label, loader, default)
        if error:
            module_errors.append(error)
        return value

    limit = max(1, min(request.args.get("limit", default=100, type=int), 1000))
    symbol = request.args.get("symbol", default="", type=str).strip()
    safety = PreSafetyModule(db_path=_scoring_db_path())
    load_module("异常插针表初始化", safety.init_table, None)
    since_ms = int((datetime.now(timezone.utc) - timedelta(days=3)).timestamp() * 1000)
    should_load_events = request.args.get("wick_refresh") == "1"
    events = load_module(
        "异常插针事件",
        lambda: safety.get_recent_events_by_symbol(symbol=symbol, limit=limit, since_ms=since_ms)
        if symbol else safety.get_recent_events(limit=limit, since_ms=since_ms),
        [],
    ) if should_load_events else []
    symbols = load_module("异常插针 Symbol 列表", lambda: safety.get_event_symbols(since_ms=since_ms), [])
    current_round = load_module("当前决策轮次", safety._decision_round_ts_ms, 0)
    latest_round, latest_symbols = load_module(
        "最新异常插针轮次", lambda: safety.get_latest_round_abnormal_symbols(decision_round_ts=current_round), (0, [])
    )

    cooldown = CooldownModule(db_path=_scoring_db_path())
    load_module("冷却表初始化", cooldown.init_table, None)
    cooldown_round, cooldown_symbols = load_module(
        "冷却 Symbol 轮次", lambda: cooldown.get_latest_round_symbols(decision_round_ts=current_round), (0, [])
    )
    scoring_system = ScoringSystem(db_path=_scoring_db_path())
    rule_loaders = [
        scoring_system.get_latest_round_scores,
        scoring_system.get_latest_round_scores_close_gt_ma20,
        scoring_system.get_latest_round_scores_1h_close_gt_prev,
        scoring_system.get_latest_round_scores_15m_bullish_3of4,
        scoring_system.get_latest_round_scores_15m_close_increasing_3of4,
        scoring_system.get_latest_round_scores_1m_close_gt_5m_ma20,
        scoring_system.get_latest_round_scores_15m_close_near_high_2of4,
        scoring_system.get_latest_round_scores_15m_latest_highest_prev_96,
        scoring_system.get_latest_round_scores_15m_close_desc_3_with_oi_45m,
        scoring_system.get_latest_round_scores_1m_close_gt_60m_open_with_oi_60m,
        scoring_system.get_latest_round_scores_oi_loss_rate_240m,
        scoring_system.get_latest_round_scores_15m_funding_rate_4bars,
        scoring_system.get_latest_round_scores_15m_bullish_volume_breakout,
        scoring_system.get_latest_round_scores_15m_volume_spike_2of3,
        scoring_system.get_latest_round_scores_1h_volume_spike_latest,
        scoring_system.get_latest_round_scores_15m_pullback_low_volume,
        scoring_system.get_latest_round_scores_15m_low_rebound_3bars,
        scoring_system.get_latest_round_scores_structural_stop_loss_distance,
    ]
    context = {}
    for rule_id, loader in enumerate(rule_loaders, 1):
        round_ts, rows = load_module(f"评分规则{rule_id}", loader, (0, []))
        context["score_round_ts" if rule_id == 1 else f"score_rule{rule_id}_round_ts"] = round_ts
        context["round_scores" if rule_id == 1 else f"round_scores_rule{rule_id}"] = rows

    total_round, total_scores = load_module("评分总分", scoring_system.get_latest_round_total_scores, (0, []))
    bands, distance_text, leverage_text, minimum_score = load_module(
        "评分档位配置", _score_band_context, ([], "", "", 0)
    )
    openable = OpenableSymbolModule(db_path=_scoring_db_path())
    load_module("可开仓表初始化", openable.init_table, None)
    _, openable_symbols = load_module(
        "可开仓模块",
        lambda: openable.get_latest_round_symbols(decision_round_ts=total_round) if total_round else (None, []),
        (None, []),
    )
    trend_symbols = load_module("评分趋势 Symbol 列表", scoring_system.get_total_score_symbols, [])
    requested_trend = request.args.get("score_trend_symbol", default="", type=str).strip()
    trend_symbol = requested_trend or (total_scores[0].symbol if total_scores else "")
    if trend_symbol and trend_symbol not in trend_symbols:
        trend_symbols = sorted(set(trend_symbols) | {trend_symbol})
    active_tab = request.args.get("active_tab", default="", type=str).strip()
    if requested_trend:
        active_tab = "tab-score-trend"

    history_error = ""

    def parse_history_ts(raw_value: str, field_name: str) -> int | None:
        nonlocal history_error
        value = (raw_value or "").strip()
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return int(parsed.astimezone(timezone.utc).timestamp() * 1000)
        except ValueError:
            history_error = f"{field_name}请输入有效的日期时间"
            return None

    history_start_value = request.args.get("score_history_start", default="", type=str).strip()
    history_end_value = request.args.get("score_history_end", default="", type=str).strip()
    history_start_ts = parse_history_ts(history_start_value, "开始时间")
    history_end_ts = parse_history_ts(history_end_value, "结束时间")
    should_load_history = bool(history_start_value or history_end_value)
    history_rows = []
    if should_load_history and history_start_ts is not None and history_end_ts is not None:
        if history_start_ts > history_end_ts:
            history_error = "开始时间不能晚于结束时间"
        else:
            history_rows = load_module(
                "历史评分记录",
                lambda: scoring_system.get_total_score_history(history_start_ts, history_end_ts),
                [],
            )
    elif should_load_history and not (history_start_value and history_end_value):
        history_error = "请同时填写开始时间和结束时间"

    history_rows = [
        {
            "symbol": str(row["symbol"]),
            "decision_round_ts": int(row["decision_round_ts"]),
            "total_score": int(row["total_score"]),
            "updated_at": int(row["updated_at"]),
            "score_band": next(
                (
                    band["label"]
                    for band in bands
                    if band["lower"] <= int(row["total_score"]) <= band["upper"]
                ),
                "NA",
            ),
            "score_band_class": next(
                (
                    band["css_class"]
                    for band in bands
                    if band["lower"] <= int(row["total_score"]) <= band["upper"]
                ),
                "score-band-na",
            ),
        }
        for row in history_rows
        if any(
            band["lower"] <= int(row["total_score"]) <= band["upper"]
            for band in bands
        )
    ]
    if history_start_value or history_end_value:
        active_tab = "tab-score-history"

    context.update({
        "module_errors": module_errors, "active_tab": active_tab,
        "events": events, "limit": limit, "symbols": symbols, "selected_symbol": symbol,
        "should_load_abnormal_events": should_load_events,
        "latest_round_ts": latest_round, "latest_round_symbols": latest_symbols,
        "cooldown_round_ts": cooldown_round, "cooldown_symbols": cooldown_symbols,
        "score_total_round_ts": total_round, "round_scores_total": total_scores,
        "score_total_updated_at": load_module("评分更新时间", lambda: scoring_system.get_total_score_round_updated_at(total_round), 0),
        "scoring_ma20_skip_record": load_module("MA20 评分跳过记录", lambda: scoring_system.get_ma20_skip_record_for_round(total_round), None),
        "scoring_symbol_error_round_ts": total_round,
        "scoring_symbol_errors": load_module("评分 Symbol 错误", lambda: scoring_system.get_symbol_errors_for_round(total_round), []),
        "structural_stop_loss_coefficient": scoring_system.structural_stop_loss_coefficient,
        "rule_score_weights": scoring_system.rule_score_weights,
        "score_band_configs": bands, "score_distance_threshold_text": distance_text,
        "score_leverage_mapping_text": leverage_text, "openable_min_total_score": minimum_score,
        "openable_round_ts": total_round, "openable_symbols": openable_symbols,
        "openable_round_history": load_module("可开仓 Symbol 情况记录", lambda: openable.recent_round_summaries(limit=100), []),
        "openable_symbol_settings": load_module("止损距离与总分映射", lambda: get_openable_symbol_settings(CONFIG_DB_PATH), {"tier_min_percent": 0, "tier_max_percent": {"A档": 0, "B档": 0, "C档": 0}}),
        "score_trend_symbols": trend_symbols, "score_trend_symbol": trend_symbol,
        "score_trend_rows": [], "open_block_notice": "",
        "score_history_rows": history_rows,
        "score_history_start": history_start_value,
        "score_history_end": history_end_value,
        "score_history_error": history_error,
        "score_history_loaded": (
            should_load_history
            and history_start_ts is not None
            and history_end_ts is not None
            and history_start_ts <= history_end_ts
        ),
    })
    return context


@app.get("/strategy/scoring")
def scoring():
    initialize_config_database(CONFIG_DB_PATH, BASE_DB_PATH)
    return render_template("scoring.html", **load_scoring_context())


@app.get("/backtest")
def backtest_page():
    return render_template("backtest.html", rules=backtest_system.configured_rules())


@app.put("/api/backtest/weights")
def save_backtest_weights():
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict) or not isinstance(payload.get("weights"), list):
        return jsonify(error="请提交完整的回测分值"), 400
    try:
        return jsonify(rules=backtest_system.configured_rules(payload["weights"]))
    except ValueError as exc:
        return jsonify(error=str(exc)), 400
    except sqlite3.Error:
        return jsonify(error="回测配置保存失败，请稍后重试"), 503



@app.post("/api/backtest/scoring")
def backtest_scoring_api():
    payload=request.get_json(silent=True) or {}
    try:
        items = payload.get("weights") if isinstance(payload, dict) else None
        if items is None or items == []:
            items = backtest_system.configured_rules()
        weights = backtest_system.validate_weights(items)
        result=backtest_system.run_backtest(int(payload["start_ts"]),int(payload["end_ts"]),weights)
        result["entry_rows"]=backtest_system.run_entry_backtest(result["run_id"])
        response = backtest_system.build_backtest_response(result["run_id"])
        response.update({"signals": result["signals"], "start_ts": result["start_ts"], "end_ts": result["end_ts"]})
        return jsonify(response)
    except (KeyError,TypeError,ValueError,sqlite3.Error) as exc:
        return jsonify({"error":str(exc)}),400
    except Exception:
        app.logger.exception("Backtest request failed unexpectedly")
        return jsonify({"error": "回测服务暂时不可用，请查看服务日志"}), 503

@app.get("/api/backtest/<int:run_id>/round/<int:round_ts>")
def backtest_round_details_api(run_id, round_ts):
    return jsonify(backtest_system.backtest_round_details(run_id, round_ts))

@app.get("/api/backtest/dynamic-threshold")
def backtest_dynamic_threshold():
    return jsonify(backtest_system.dynamic_settings())

@app.put("/api/backtest/dynamic-threshold")
def save_backtest_dynamic_threshold():
    try:
        return jsonify(backtest_system.dynamic_settings(request.get_json(silent=True) or {}))
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

@app.get("/api/backtest/election")
def backtest_election():
    return jsonify(backtest_system.election_settings())

@app.put("/api/backtest/election")
def save_backtest_election():
    try:
        return jsonify(backtest_system.election_settings(request.get_json(silent=True) or {}))
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

@app.get("/api/backtest/openable-settings")
def backtest_openable_settings():
    return jsonify(backtest_system.openable_settings())

@app.put("/api/backtest/openable-settings")
def save_backtest_openable_settings():
    try:
        return jsonify(backtest_system.openable_settings(request.get_json(silent=True) or {}))
    except ValueError as exc:
        return jsonify(error=str(exc)), 400

@app.get("/api/backtest/latest")
def latest_backtest_api():
    return jsonify(backtest_system.latest_run() or {})

@app.get("/safety/abnormal-wicks")
def abnormal_wicks():
    """Keep dashboard bookmarks working while serving scoring from its own page."""
    legacy_routes = {
        "tab-feature-flags": "settings", "tab-btc": "market_safety",
        "tab-market-filter": "market_safety", "tab-simulation": "simulation",
        "tab-live": "live",
    }
    endpoint = legacy_routes.get(request.args.get("active_tab", default="", type=str).strip(), "scoring")
    query = request.args.to_dict(flat=False)
    if endpoint != "scoring":
        query.pop("active_tab", None)
    return redirect(url_for(endpoint, **query), code=302)


@app.template_filter("fmt_ms_datetime")
def fmt_ms_datetime(ts_ms: int) -> str:
    dt = datetime.fromtimestamp(int(ts_ms) / 1000, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S UTC")


@app.template_filter("format_km")
def format_km(value) -> str:
    """Format Alpha amount metrics with K/M units for compact tables."""
    if value is None or value == "":
        return "—"
    try:
        number = float(str(value).replace(",", "").strip())
    except (TypeError, ValueError):
        return str(value)
    if not (number == number and abs(number) != float("inf")):
        return "—"
    scale, suffix = (1_000_000, "M") if abs(number) >= 1_000_000 else (1_000, "K")
    scaled = number / scale
    text = f"{scaled:.2f}".rstrip("0").rstrip(".")
    return f"{text}{suffix}"


if __name__ == "__main__":
    create_app().run(host="0.0.0.0", port=5000)
