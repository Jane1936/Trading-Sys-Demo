"""Project entrypoint: run collector task + MA20 processor task together.

- collector task: fetch 1m data and aggregate to 15m/1h/... by schedule
- data processor task: consume DB aggregated candles and emit MA20 updates
- pre-safety task: detect abnormal wick events and cooldown symbols every 15m decision round
"""

from __future__ import annotations

import multiprocessing
import json
import os
import requests
import sqlite3
import threading
import time
import traceback
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Callable, Iterable, List

import collector
import db_config
from config_database import initialize_config_database
import feature_flags
from position_limit_settings import get_settings as get_position_limit_settings, effective_max_open_positions
from margin_budget_settings import get_settings as get_margin_budget_settings
from data_processor import (
    MA20Processor,
    MA20Scheduler,
    MACalcResult,
    init_ema_table,
    init_macd_table,
    init_ma20_table,
    run_loop,
    save_indicator_results,
)
from break_even_take_profit import BreakEvenTakeProfitStrategy
from cooldown_module import CooldownModule
from openable_symbol_module import OpenableSymbol, OpenableSymbolModule
from pre_safety_module import PreSafetyModule
from partial_take_profit import PartialTakeProfitStrategy
from dynamic_profit_protection import DynamicProfitProtection
from price_gain_take_profit import PriceGainTakeProfit
from hard_take_profit_settings import get_settings as get_hard_take_profit_settings
from price_gain_take_profit_settings import get_settings as get_price_gain_take_profit_settings
from trailing_stop_tracker import TrailingStopTracker
from trailing_reduction_tracker import TrailingReductionTracker
from holding_position_scoring import HoldingPositionScoringSystem
from scoring_system import ScoringSystem
from trading_experiment import ExperimentConfig, TradingExperiment
from market_filter_module import MarketFilterModule
import allusdt_24h_ticker
import alpha_observer
import alpha_funding_collector
import alpha_borrow_interest
from weak_market_profit_adjustment import WeakMarketProfitAdjustmentModule
from add_position_permission_module import AddPositionPermissionModule
from dynamic_open_threshold import DynamicOpenThresholdModule
from dynamic_add_position_threshold import DynamicAddPositionThresholdModule
from zombie_force_liquidation import ZombieForceLiquidationModule
import real_trading
from sqlite_recovery import (
    create_sqlite_failure_record,
    finish_sqlite_failure_record,
    is_malformed_database_error,
    is_sqlite_integrity_failure,
    quarantine_sqlite_database,
    quick_check_sqlite_database,
    reindex_sqlite_database,
)

_universe_lock = threading.Lock()
_universe_refresh_interval_sec = 12 * 60 * 60
_universe_refresh_failure_retry_sec = 5 * 60
_universe_last_refresh_ts = 0.0
DATABASE_HEALTH_CHECK_INTERVAL_SEC = 10 * 60
SQLITE_CHECKPOINT_INTERVAL_SEC = 5 * 60
DATABASE_HEALTH_CHECK_LOCK = threading.Lock()
DATABASE_HEALTH_CHECK_CURSOR = 0
DATABASE_HEALTH_CHECK_LAST: dict[str, float] = {}
DATABASE_HEALTH_CHECK_LARGE_DB_BYTES = 5 * 1024**3
DATABASE_HEALTH_CHECK_LARGE_PERIOD_SEC = 24 * 60 * 60
# ``logs`` is mounted to the host by docker-compose (and is also a sensible
# project-relative location for local runs).  The previous ``trade/logs``
# default resolved to ``/app/trade/logs`` in the container, which is not the
# mounted volume and therefore made telemetry appear to be missing.
SQLITE_CHECKPOINT_LOG_DIR = os.getenv("SQLITE_CHECKPOINT_LOG_DIR", "logs")
SQLITE_CHECKPOINT_ALERT_AFTER = int(os.getenv("SQLITE_CHECKPOINT_ALERT_AFTER", "3"))
SQLITE_CHECKPOINT_PENDING_FRAME_THRESHOLD = int(
    os.getenv("SQLITE_CHECKPOINT_PENDING_FRAME_THRESHOLD", "10000")
)
SQLITE_CHECKPOINT_LOG_RETENTION_DAYS = int(
    os.getenv("SQLITE_CHECKPOINT_LOG_RETENTION_DAYS", "14")
)
_checkpoint_abnormal_counts: dict[str, int] = {}
_checkpoint_log_lock = threading.Lock()
_checkpoint_last_log_cleanup_date: str | None = None
_active_scoring_processes: dict[int, multiprocessing.Process] = {}
_active_scoring_processes_lock = threading.Lock()
SCORING_WORKER_DRAIN_TIMEOUT_SEC = float(
    os.getenv("SCORING_WORKER_DRAIN_TIMEOUT_SEC", "15")
)
PROFIT_MARKET_CONVERGENCE_TIMEOUT_SEC = float(
    os.getenv("PROFIT_MARKET_CONVERGENCE_TIMEOUT_SEC", "10")
)
PROFIT_MARKET_CONVERGENCE_POLL_SEC = float(
    os.getenv("PROFIT_MARKET_CONVERGENCE_POLL_SEC", "2")
)


def register_scoring_process(process: multiprocessing.Process) -> None:
    """Make a scoring child visible to database recovery coordination."""
    if process.pid is None:
        return
    with _active_scoring_processes_lock:
        _active_scoring_processes[process.pid] = process


def unregister_scoring_process(process: multiprocessing.Process | None) -> None:
    if process is None or process.pid is None:
        return
    with _active_scoring_processes_lock:
        _active_scoring_processes.pop(process.pid, None)


def drain_scoring_processes(timeout: float | None = None) -> list[int]:
    """Stop scoring children before an exclusive SQLite recovery operation.

    Recovery can be invoked by the parent process while a scoring child still
    owns an attached database connection.  Waiting only on the file lock can
    therefore stall until the normal round deadline.  Ask children to exit,
    then terminate any child that does not cooperate within a short grace
    period.  A child never terminates itself when recovery is called from its
    own process.
    """
    wait_timeout = SCORING_WORKER_DRAIN_TIMEOUT_SEC if timeout is None else max(0.0, timeout)
    current_pid = os.getpid()
    with _active_scoring_processes_lock:
        processes = [
            process
            for pid, process in _active_scoring_processes.items()
            if pid != current_pid and process.is_alive()
        ]
    drained: list[int] = []
    deadline = time.monotonic() + wait_timeout
    for process in processes:
        remaining = max(0.0, deadline - time.monotonic())
        process.join(timeout=remaining)
        if process.is_alive():
            process.terminate()
            process.join(timeout=2)
        if process.is_alive() and hasattr(process, "kill"):
            process.kill()
            process.join(timeout=2)
        if not process.is_alive() and process.pid is not None:
            drained.append(process.pid)
            unregister_scoring_process(process)
    return drained


def simulation_config() -> ExperimentConfig:
    """Build the current paper-account config from persisted settings."""
    max_margin_cost = None
    if feature_flags.is_feature_enabled(feature_flags.MARGIN_COST_LIMIT):
        max_margin_cost = get_margin_budget_settings()["simulation_max_margin_cost_usdt"]
    settings = get_hard_take_profit_settings()
    return ExperimentConfig(max_margin_cost_usdt=max_margin_cost, hard_take_profit_usdt=Decimal(str(settings["simulation_hard_take_profit_usdt"])))


def _allusdt_24h_change_for_filter() -> float | None:
    """Fetch the headline ticker first without preventing the filter on failure."""
    try:
        return allusdt_24h_ticker.fetch_change_percent()
    except (requests.exceptions.RequestException, KeyError, TypeError, ValueError) as exc:
        print(f"⚠️ ALLUSDT 24h ticker unavailable for market filter: {exc}")
        return None


def wait_for_profit_market_convergence(
    adjustment: WeakMarketProfitAdjustmentModule,
    decision_round_ts: int,
    *,
    timeout_sec: float | None = None,
    poll_sec: float | None = None,
) -> tuple[bool, str]:
    """Wait briefly for market inputs without starving position protection.

    A missing ALLUSDT candle previously left the minute-level profit worker in
    an unbounded loop.  Consequently every strategy scheduled after partial
    take-profit (including trailing stop) appeared disabled even when its
    feature flag was on.  On timeout, callers use the latest available market
    inputs and continue through all position-protection strategies.
    """
    timeout = max(
        0.0,
        PROFIT_MARKET_CONVERGENCE_TIMEOUT_SEC
        if timeout_sec is None
        else float(timeout_sec),
    )
    poll = max(
        0.01,
        PROFIT_MARKET_CONVERGENCE_POLL_SEC if poll_sec is None else float(poll_sec),
    )
    deadline = time.monotonic() + timeout
    while True:
        converged, reason = adjustment.is_data_converged_for_round(decision_round_ts)
        if converged:
            return True, reason
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False, reason
        print(f"⏳ weak-market profit adjustment round={decision_round_ts} waiting: {reason}")
        time.sleep(min(poll, remaining))


def _initialize_base_database() -> None:
    """Recreate the complete base schema after startup or file recovery.

    ``collector.init_db`` owns the candle tables, but the indicator tables are
    owned by ``data_processor``.  A recovered base database must initialize
    both sets before the recovery fence is removed; otherwise the processor and
    scoring child can observe a healthy SQLite file with no MA20 table.
    """
    collector.init_db()
    init_ma20_table(db_path=db_config.BASE_DB_PATH)
    init_ema_table(db_path=db_config.BASE_DB_PATH)
    init_macd_table(db_path=db_config.BASE_DB_PATH)


def _initialize_base_data_core_database() -> None:
    collector.init_core_db(db_config.BASE_DATA_CORE_DB_PATH)


def _initialize_alpha_database() -> None:
    alpha_observer.init_db()
    alpha_borrow_interest.init_db()


def _initialize_config_database() -> None:
    """Create config tables and import values left in the legacy base DB."""
    initialize_config_database()


def _database_initializers() -> dict[str, Callable[[], None]]:
    return {
        db_config.BASE_DB_PATH: _initialize_base_database,
        db_config.BASE_DATA_CORE_DB_PATH: _initialize_base_data_core_database,
        db_config.CONFIG_DB_PATH: _initialize_config_database,
        db_config.SCORING_DB_PATH: lambda: (
            PreSafetyModule(db_path=db_config.SCORING_DB_PATH).init_table(),
            CooldownModule(db_path=db_config.SCORING_DB_PATH).init_table(),
            ScoringSystem(db_path=db_config.SCORING_DB_PATH).init_table(),
            OpenableSymbolModule(db_path=db_config.SCORING_DB_PATH).init_table(),
            DynamicOpenThresholdModule(db_path=db_config.SCORING_DB_PATH).init_table(),
        ),
        db_config.MARKET_DB_PATH: lambda: (
            MarketFilterModule(db_path=db_config.MARKET_DB_PATH).init_table(),
            AddPositionPermissionModule(db_path=db_config.MARKET_DB_PATH).init_table(),
        ),
        db_config.ALPHA_DB_PATH: _initialize_alpha_database,
        db_config.TRADING_DB_PATH: lambda: (
            TradingExperiment(db_path=db_config.TRADING_DB_PATH).init_error_tables(),
            HoldingPositionScoringSystem(db_path=db_config.TRADING_DB_PATH).init_tables(),
            BreakEvenTakeProfitStrategy(db_path=db_config.TRADING_DB_PATH).init_tables(),
            PartialTakeProfitStrategy(db_path=db_config.TRADING_DB_PATH).init_tables(),
            DynamicProfitProtection(db_path=db_config.TRADING_DB_PATH).init_tables(),
            PriceGainTakeProfit(db_path=db_config.TRADING_DB_PATH).init_tables(),
            TrailingStopTracker(db_path=db_config.TRADING_DB_PATH).init_tables(),
            TrailingReductionTracker(db_path=db_config.TRADING_DB_PATH).init_tables(),
            DynamicAddPositionThresholdModule(db_path=db_config.TRADING_DB_PATH).init_table(),
        ),
        db_config.TRADING_CORE_DB_PATH: lambda: (
            TradingExperiment(db_path=db_config.TRADING_DB_PATH).init_core_tables(),
            # These tables were moved out of trading.db together.  Recreate
            # them when trading_core.db is recovered independently; otherwise
            # the next holding round fails on its first stop-loss write and the
            # sequential reduction and portfolio-risk stages never run.
            HoldingPositionScoringSystem(
                db_path=db_config.TRADING_DB_PATH
            ).init_tables(),
            PriceGainTakeProfit(db_path=db_config.TRADING_DB_PATH).init_tables(),
            ZombieForceLiquidationModule(db_path=db_config.TRADING_DB_PATH).init_tables(),
        ),
        db_config.TRADING_INFO_DB_PATH: lambda: (
            HoldingPositionScoringSystem(db_path=db_config.TRADING_DB_PATH).init_tables(),
            BreakEvenTakeProfitStrategy(db_path=db_config.TRADING_DB_PATH).init_tables(),
            PartialTakeProfitStrategy(db_path=db_config.TRADING_DB_PATH).init_tables(),
            TrailingReductionTracker(db_path=db_config.TRADING_DB_PATH).init_tables(),
            PriceGainTakeProfit(db_path=db_config.TRADING_DB_PATH).init_tables(),
        ),
        db_config.REAL_TRADING_DB_PATH: real_trading.initialize,
        db_config.REAL_TRADING_INFO_DB_PATH: real_trading.initialize,
        db_config.REAL_TRADING_CORE_DB_PATH: real_trading.initialize,
    }


WEB_DATABASE_PATHS = (
    db_config.BASE_DB_PATH,
    db_config.BASE_DATA_CORE_DB_PATH,
    db_config.CONFIG_DB_PATH,
    db_config.SCORING_DB_PATH,
    db_config.MARKET_DB_PATH,
    db_config.ALPHA_DB_PATH,
)


def _initialize_databases(paths: tuple[str, ...] | None = None) -> None:
    initializers = _database_initializers()
    for db_path in paths or tuple(initializers):
        initialize = initializers[db_path]
        print(f"schema initialization started db={db_path}", flush=True)
        try:
            initialize()
            verify_database_schema(db_path)
        except Exception:
            print(f"schema initialization failed db={db_path}", flush=True)
            raise
        print(f"schema initialization completed db={db_path}", flush=True)


def _database_schema_requirements() -> dict[str, dict[str, set[str]]]:
    """Return the minimum schema contract required before workers may start.

    Initializers remain the owners of complete DDL and migrations.  This
    deliberately small contract catches missing module initializers and partial
    recovery without duplicating every column definition from those owners.
    """
    holding = HoldingPositionScoringSystem(db_path=db_config.TRADING_DB_PATH)
    return {
        db_config.BASE_DB_PATH: {
            "ma20_indicators": {"symbol"},
            "ema_indicators": {"symbol"},
            "macd_indicators": {"symbol"},
        },
        db_config.BASE_DATA_CORE_DB_PATH: {
            "klines_1m": {"symbol", "open_time", "close"},
        },
        db_config.CONFIG_DB_PATH: {
            "feature_flags": {"key", "enabled"},
            "market_filter_settings": {"id", "updated_at"},
            "dynamic_open_threshold_settings": {"id", "updated_at"},
            "weak_market_profit_adjustment_settings": {"id", "updated_at"},
            "dynamic_profit_protection_settings": {"id", "updated_at"},
            "scoring_rule_weights": {"rule_id", "weight"},
            "scoring_rule_election": {"rule_id", "status"},
            "scoring_rule_election_config": {"id", "optional_min"},
            "scoring_rule_election_profiles": {"config_key", "rule_id", "status"},
            "scoring_rule_election_profile_config": {"config_key", "enabled", "optional_min"},
            "scoring_rule_election_combination": {"id", "mode"},
        },
        db_config.SCORING_DB_PATH: {
            "abnormal_wick_events": {"symbol", "decision_round_ts"},
            CooldownModule.TABLE_NAME: {"symbol", "decision_round_ts"},
            "symbol_scores": {"symbol", "decision_round_ts", "score"},
            OpenableSymbolModule.TABLE_NAME: {"symbol", "decision_round_ts"},
            DynamicOpenThresholdModule.TABLE_NAME: {"decision_round_ts"},
        },
        db_config.MARKET_DB_PATH: {
            MarketFilterModule.TABLE_NAME: {"decision_round_ts"},
            AddPositionPermissionModule.TABLE_NAME: {"decision_round_ts"},
        },
        db_config.ALPHA_DB_PATH: {
            "alpha_market_snapshots": {"symbol", "volume_24h", "market_cap", "observed_at"},
            "alpha_realtime_funding": {"symbol", "observed_at", "funding_rate", "interval"},
        },
        db_config.TRADING_DB_PATH: {
            TradingExperiment.ERRORS_TABLE: {"created_at"},
            BreakEvenTakeProfitStrategy.CHECKS_TABLE: {"symbol", "checked_at"},
            DynamicProfitProtection.CHECKS_TABLE: {"symbol", "checked_at"},
            TrailingStopTracker.CHECKS_TABLE: {"symbol", "checked_at"},
            TrailingReductionTracker.CHECKS_TABLE: {"symbol", "decision_round_ts"},
            DynamicAddPositionThresholdModule.TABLE_NAME: {"decision_round_ts"},
        },
        db_config.TRADING_CORE_DB_PATH: {
            TradingExperiment.TRADES_TABLE: {"symbol", "status", "created_at"},
            TradingExperiment.POSITIONS_TABLE: {"symbol", "updated_at"},
            holding.CHECKS_TABLE: {"symbol", "decision_round_ts"},
            holding.PORTFOLIO_RISK_TABLE: {"symbol", "decision_round_ts"},
            holding.REDUCTION_CHECKS_TABLE: {"symbol", "decision_round_ts"},
            ZombieForceLiquidationModule.CHECKS_TABLE: {"symbol", "checked_at"},
        },
        db_config.TRADING_INFO_DB_PATH: {
            BreakEvenTakeProfitStrategy.RECORDS_TABLE: {"symbol", "checked_at"},
            PartialTakeProfitStrategy.RECORDS_TABLE: {"symbol", "checked_at"},
            TrailingReductionTracker.RECORDS_TABLE: {"symbol", "decision_round_ts"},
            holding.INCREASE_RECORDS_TABLE: {"symbol", "decision_round_ts"},
        },
        db_config.REAL_TRADING_DB_PATH: {
            BreakEvenTakeProfitStrategy.CHECKS_TABLE: {"symbol", "checked_at"},
            DynamicProfitProtection.CHECKS_TABLE: {"symbol", "checked_at"},
            TrailingStopTracker.CHECKS_TABLE: {"symbol", "checked_at"},
            TrailingReductionTracker.CHECKS_TABLE: {"symbol", "decision_round_ts"},
        },
        db_config.REAL_TRADING_INFO_DB_PATH: {
            BreakEvenTakeProfitStrategy.RECORDS_TABLE: {"symbol", "checked_at"},
            PartialTakeProfitStrategy.RECORDS_TABLE: {"symbol", "checked_at"},
            TrailingReductionTracker.RECORDS_TABLE: {"symbol", "decision_round_ts"},
        },
        db_config.REAL_TRADING_CORE_DB_PATH: {
            TradingExperiment.TRADES_TABLE: {"symbol", "status", "created_at"},
            TradingExperiment.POSITIONS_TABLE: {"symbol", "updated_at"},
            TradingExperiment.ERRORS_TABLE: {"operation", "created_at"},
            ZombieForceLiquidationModule.CHECKS_TABLE: {"symbol", "checked_at"},
            ZombieForceLiquidationModule.RECORDS_TABLE: {"symbol", "status", "checked_at"},
        },
    }


def verify_database_schema(db_path: str, *, read_only: bool = False) -> None:
    """Fail closed when a configured database has an incomplete schema."""
    requirements = _database_schema_requirements().get(db_path, {})
    if not requirements:
        return
    failures: list[str] = []
    if read_only:
        # Do not let a web worker create a missing database or initialize WAL
        # while it is only performing its startup contract check.
        if not Path(db_path).is_file():
            raise RuntimeError(f"SQLite database file is missing: {db_path}")
        conn = sqlite3.connect(
            f"file:{Path(db_path).resolve()}?mode=ro", uri=True
        )
    else:
        conn = db_config.connect_sqlite(db_path)
    with conn:
        for table, required_columns in requirements.items():
            quoted_table = db_config.quote_identifier(table)
            actual_columns = {
                str(row[1]) for row in conn.execute(f"PRAGMA table_info({quoted_table})")
            }
            if not actual_columns:
                failures.append(f"missing table {table}")
                continue
            missing_columns = sorted(required_columns - actual_columns)
            if missing_columns:
                failures.append(
                    f"table {table} missing columns {', '.join(missing_columns)}"
                )
    if failures:
        raise RuntimeError(
            f"SQLite schema verification failed db={db_path}: {'; '.join(failures)}"
        )


def initialize_worker_databases() -> None:
    """Initialize and verify every database before any worker thread starts."""
    with db_config.sqlite_access_lock(db_config.DATA_DIR + "/.schema-init", exclusive=True):
        _initialize_databases()


def verify_worker_databases_read_only() -> None:
    """Perform only a lightweight, read-only startup contract check.

    Gunicorn workers must not run database integrity checks or schema DDL.
    Database creation, migrations, and recovery belong to the container's
    single-process pre-start step or the independent health/recovery worker.
    """
    for db_path in WEB_DATABASE_PATHS:
        print(f"read-only schema verification started db={db_path}", flush=True)
        verify_database_schema(db_path, read_only=True)
        print(f"read-only schema verification completed db={db_path}", flush=True)


def initialize_web_databases_once() -> None:
    """Create/update schemas once before starting the Gunicorn web workers.

    This is intentionally separate from ``initialize_worker_databases``.
    Container startup needs the DDL/schema contract, but must not run the
    expensive full-database integrity scan for every web worker.
    """
    with db_config.sqlite_access_lock(db_config.DATA_DIR + "/.schema-init", exclusive=True):
        _initialize_databases(WEB_DATABASE_PATHS)


def check_worker_databases(
    *, source: str = "periodic_health_check", trigger_exception: BaseException | None = None,
    db_paths: tuple[str, ...] | None = None,
) -> dict[str, list[str]]:
    """Fence, drain, replace, and initialize each malformed database."""
    recovered: dict[str, list[str]] = {}
    initializers = _database_initializers()
    selected_paths = db_paths or tuple(initializers)
    for db_path in selected_paths:
        initialize = initializers[db_path]
        started = time.monotonic()
        size_bytes = Path(db_path).stat().st_size if Path(db_path).exists() else 0
        print(f"SQLite integrity check started db={db_path} size_bytes={size_bytes}", flush=True)
        ok, detail = quick_check_sqlite_database(db_path)
        elapsed = time.monotonic() - started
        print(
            f"SQLite integrity check completed db={db_path} ok={ok} "
            f"duration_seconds={elapsed:.3f} detail={detail[:200]}", flush=True,
        )
        if ok:
            # Clear a stale fence left by a worker crash after a successful
            # rebuild, or a transient Web-side detection that now checks clean.
            Path(db_config.database_recovery_marker(db_path)).unlink(missing_ok=True)
            continue
        detail_lower = detail.lower()
        if "database is locked" in detail_lower or "database is busy" in detail_lower:
            # A health probe can overlap a legitimately long write transaction.
            # Contention is not corruption: quarantining here would discard a
            # healthy database merely because quick_check exhausted its timeout.
            print(f"⚠️ SQLite health check deferred db={db_path}; detail={detail}")
            continue
        if not is_sqlite_integrity_failure(detail):
            # quick_check itself can fail because the filesystem/device is
            # unhealthy.  Moving a database on that same storage loses the
            # live filename and cannot repair the underlying I/O failure.
            # Leave it untouched and retry on the next health-check cycle.
            print(
                f"⚠️ SQLite health check deferred without quarantine "
                f"db={db_path}; detail={detail}"
            )
            continue
        failure_record = create_sqlite_failure_record(
            db_path, detail=detail, source=source, exc=trigger_exception
        )
        quarantined: list[str] = []
        marker = Path(db_config.database_recovery_marker(db_path))
        marker.write_text(f"pid={os.getpid()} detail={detail}\n", encoding="utf-8")
        drained = drain_scoring_processes()
        if drained:
            print(
                f"🧹 scoring workers drained before SQLite recovery "
                f"db={db_path} pids={drained}"
            )
        # The marker rejects new connections. EX waits until every managed main
        # or ATTACH connection has closed, so no process retains the old inode.
        repaired = False
        with db_config.sqlite_access_lock(db_path, exclusive=True):
            # Preserve the data when quick_check reports an index-only problem.
            # If REINDEX fails or the verification is still dirty, fall back to
            # the existing whole-database quarantine and schema rebuild.
            if not is_malformed_database_error(sqlite3.DatabaseError(detail)):
                repaired, repair_detail = reindex_sqlite_database(db_path)
                if repaired:
                    print(f"✅ SQLite indexes repaired db={db_path}")
                else:
                    print(
                        f"⚠️ SQLite REINDEX did not repair db={db_path}; "
                        f"detail={repair_detail}"
                    )
            if not repaired:
                quarantined = quarantine_sqlite_database(db_path)
        if repaired:
            marker.unlink(missing_ok=True)
            recovered[db_path] = []
            finish_sqlite_failure_record(
                failure_record, status="reindexed", quarantined_files=[]
            )
            continue
        try:
            with db_config.sqlite_recovery_bypass(db_path):
                initialize()
                verify_database_schema(db_path)
                verified, verify_detail = quick_check_sqlite_database(db_path)
            if not verified:
                raise sqlite3.DatabaseError(
                    f"SQLite recovery verification failed db={db_path}: {verify_detail}"
                )
        except Exception as exc:
            # Keep the marker in place: business access must remain fenced if
            # creation or verification failed.
            finish_sqlite_failure_record(
                failure_record,
                status="recovery_failed",
                quarantined_files=quarantined,
                error=exc,
            )
            raise
        else:
            marker.unlink(missing_ok=True)
            recovered[db_path] = quarantined
            finish_sqlite_failure_record(
                failure_record, status="recovered", quarantined_files=quarantined
            )
            print(f"✅ SQLite recovered db={db_path}; quarantined={quarantined}")
            if db_path == db_config.BASE_DB_PATH:
                # Always trigger the bounded rule-window bootstrap after base
                # recovery.  The collector may not have published its cached
                # universe yet, so bootstrap resolves it when necessary and
                # reports failures for the periodic retry.
                try:
                    collector.bootstrap_rule_windows(
                        getattr(collector, "UNIVERSE", None)
                    )
                except Exception as recovery_exc:
                    print(f"⚠️ rule window bootstrap after recovery failed: {recovery_exc}")
    return recovered


def recover_after_worker_error(exc: BaseException) -> bool:
    """Fence and replace a malformed worker database."""
    if not is_malformed_database_error(exc):
        return False
    # Recovery needs an exclusive access lock.  Do not wait on the connection
    # owned by the current round when a nested strategy reports corruption.
    for db_path in db_config.DB_LABELS.values():
        db_config.close_scoped_connection(db_path)
    drain_scoring_processes()
    check_worker_databases(source="runtime_exception", trigger_exception=exc)
    return True


def start_database_health_check_task() -> None:
    """Run one database integrity check per cycle without overlapping scans."""
    global DATABASE_HEALTH_CHECK_CURSOR
    while True:
        try:
            with _active_scoring_processes_lock:
                scoring_running = any(process.is_alive() for process in _active_scoring_processes.values())
            if scoring_running:
                print("SQLite integrity check skipped: scoring round is running", flush=True)
            elif DATABASE_HEALTH_CHECK_LOCK.acquire(blocking=False):
                try:
                    paths = tuple(_database_initializers())
                    now = time.monotonic()
                    path = None
                    for _ in paths:
                        candidate = paths[DATABASE_HEALTH_CHECK_CURSOR % len(paths)]
                        DATABASE_HEALTH_CHECK_CURSOR += 1
                        size = Path(candidate).stat().st_size if Path(candidate).exists() else 0
                        period = DATABASE_HEALTH_CHECK_LARGE_PERIOD_SEC if size >= DATABASE_HEALTH_CHECK_LARGE_DB_BYTES else DATABASE_HEALTH_CHECK_INTERVAL_SEC * len(paths)
                        if now - DATABASE_HEALTH_CHECK_LAST.get(candidate, 0) >= period:
                            path = candidate
                            break
                    if path is not None:
                        check_worker_databases(db_paths=(path,))
                        DATABASE_HEALTH_CHECK_LAST[path] = now
                finally:
                    DATABASE_HEALTH_CHECK_LOCK.release()
            else:
                print("SQLite integrity check skipped: another scan is running", flush=True)
        except Exception as exc:
            print(f"⚠️ SQLite health check failed: {exc}")
        time.sleep(DATABASE_HEALTH_CHECK_INTERVAL_SEC)


def start_sqlite_checkpoint_monitor_task() -> None:
    """Keep WAL checkpoint telemetry at five-minute cadence independently."""
    while True:
        try:
            collect_sqlite_checkpoint_status()
        except Exception as exc:
            print(f"⚠️ SQLite checkpoint monitor failed: {exc}")
        time.sleep(SQLITE_CHECKPOINT_INTERVAL_SEC)


def _checkpoint_file_state(path: str) -> dict[str, object]:
    """Return sidecar metadata without creating or opening the file."""
    try:
        stat_result = os.stat(path)
    except FileNotFoundError:
        return {"exists": False}
    except OSError as exc:
        return {"exists": False, "error": str(exc)}
    return {
        "exists": True,
        "size_bytes": stat_result.st_size,
        "inode": stat_result.st_ino,
        "mtime_epoch": stat_result.st_mtime,
    }


def _write_checkpoint_log(record: dict[str, object]) -> None:
    """Append one JSON record to a daily file and expire old telemetry.

    Daily rotation prevents a single JSONL file from growing without bound.
    Cleanup is performed at most once per UTC day and failures are non-fatal.
    """
    global _checkpoint_last_log_cleanup_date
    try:
        log_dir = Path(SQLITE_CHECKPOINT_LOG_DIR)
        log_dir.mkdir(parents=True, exist_ok=True)
        now = datetime.now(timezone.utc)
        day = now.strftime("%Y%m%d")
        log_path = log_dir / f"sqlite-checkpoint-{day}.jsonl"
        with log_path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
        if (
            SQLITE_CHECKPOINT_LOG_RETENTION_DAYS > 0
            and _checkpoint_last_log_cleanup_date != day
        ):
            cutoff = now - timedelta(days=SQLITE_CHECKPOINT_LOG_RETENTION_DAYS)
            for candidate in log_dir.glob("sqlite-checkpoint-*.jsonl"):
                try:
                    date_text = candidate.stem.removeprefix("sqlite-checkpoint-")
                    candidate_day = datetime.strptime(date_text, "%Y%m%d").replace(
                        tzinfo=timezone.utc
                    )
                except ValueError:
                    continue
                if candidate_day < cutoff:
                    candidate.unlink(missing_ok=True)
            _checkpoint_last_log_cleanup_date = day
    except OSError as exc:
        print(f"⚠️ SQLite checkpoint telemetry write failed: {exc}")


def collect_sqlite_checkpoint_status() -> None:
    """Collect low-impact WAL evidence for the high-volume base database.

    The five-minute experiment intentionally targets only ``base_data.db`` so
    it cannot add checkpoint work to the lower-volume configuration, scoring,
    trading, and auxiliary databases.
    """
    for db_path in (db_config.BASE_DB_PATH, db_config.BASE_DATA_CORE_DB_PATH):
        record: dict[str, object] = {
            "event": "sqlite_checkpoint",
            "timestamp_epoch": time.time(),
            "db_path": str(Path(db_path).resolve()),
            "files": {
                "main": _checkpoint_file_state(db_path),
                "wal": _checkpoint_file_state(f"{db_path}-wal"),
                "shm": _checkpoint_file_state(f"{db_path}-shm"),
            },
        }
        abnormal = False
        try:
            with db_config.connect_sqlite(db_path) as conn:
                row = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
            if row is None or len(row) < 3:
                raise sqlite3.DatabaseError("wal_checkpoint returned no status")
            busy, log_frames, checkpointed_frames = (int(row[0]), int(row[1]), int(row[2]))
            pending_frames = max(0, log_frames - checkpointed_frames)
            # PASSIVE checkpoints commonly leave a small number of frames
            # pending while writers are active. Treat only lock contention or
            # sustained large WAL backlog as abnormal; otherwise normal write
            # traffic creates false recovery alerts.
            abnormal = busy != 0 or pending_frames > SQLITE_CHECKPOINT_PENDING_FRAME_THRESHOLD
            record.update(
                busy=busy,
                log_frames=log_frames,
                checkpointed_frames=checkpointed_frames,
                pending_frames=pending_frames,
                status="ok" if not abnormal else "pending",
            )
        except (sqlite3.DatabaseError, OSError) as exc:
            abnormal = True
            record.update(status="error", error=str(exc))

        with _checkpoint_log_lock:
            count = _checkpoint_abnormal_counts.get(db_path, 0) + 1 if abnormal else 0
            _checkpoint_abnormal_counts[db_path] = count
        record["abnormal_consecutive"] = count
        _write_checkpoint_log(record)
        if count == SQLITE_CHECKPOINT_ALERT_AFTER:
            print(
                "⚠️ SQLite checkpoint abnormal consecutively "
                f"db={db_path} count={count} details={record}"
            )


def verify_db_writable(db_path: str) -> None:
    """Fail fast with actionable diagnostics when DB path is not writable."""
    data_dir = collector.DATA_DIR

    try:
        collector.init_db()
    except sqlite3.OperationalError as exc:
        if "readonly" not in str(exc).lower():
            raise
        dir_writable = os.access(data_dir, os.W_OK)
        file_exists = os.path.exists(db_path)
        file_writable = os.access(db_path, os.W_OK) if file_exists else False
        raise RuntimeError(
            "Database is readonly. "
            f"db_path={db_path}, data_dir={data_dir}, "
            f"data_dir_writable={dir_writable}, "
            f"db_exists={file_exists}, db_writable={file_writable}. "
            "Check host volume permissions (chown/chmod) for the mounted ./data directory."
        ) from exc


def ensure_universe() -> List[str]:
    """Return the universe snapshot, retaining stale data on refresh failure.

    Several independent 15-minute modules share the pre-safety scheduler, and
    that scheduler calls this function at the top of every loop.  A transient
    Binance/universe refresh error used to escape from here and permanently
    kill the daemon thread.  The dynamic opening threshold and every holding
    safety module would consequently stop on exactly the same round.  Once a
    snapshot exists, availability is safer than terminating all those modules:
    keep the last known universe and retry the remote refresh in five minutes.
    Initial startup still raises because there is no safe snapshot to use.
    """
    global _universe_last_refresh_ts
    with _universe_lock:
        now_ts = time.time()
        should_refresh = (
            collector.UNIVERSE is None
            or (now_ts - _universe_last_refresh_ts) >= _universe_refresh_interval_sec
        )
        if should_refresh:
            try:
                collector.UNIVERSE = collector.build_universe()
                _universe_last_refresh_ts = now_ts
            except Exception as exc:
                if collector.UNIVERSE is None:
                    raise
                _universe_last_refresh_ts = (
                    now_ts
                    - _universe_refresh_interval_sec
                    + _universe_refresh_failure_retry_sec
                )
                print(
                    "⚠️ universe refresh failed; retaining "
                    f"{len(collector.UNIVERSE)} cached symbols and retrying in "
                    f"{_universe_refresh_failure_retry_sec}s: {exc}"
                )
        return list(collector.UNIVERSE)


def run_first_experiment_after_openable_round(
    openable_symbols: Iterable[OpenableSymbol], round_ts: int
) -> None:
    """Run the first experiment only after openable-symbol evaluation is complete."""
    openable_rows = list(openable_symbols)
    qualified_openable_count = sum(1 for row in openable_rows if row.qualified)

    try:
        market_result = None
        if feature_flags.is_feature_enabled(feature_flags.MARKET_FILTER):
            market_filter = MarketFilterModule(db_path=db_config.MARKET_DB_PATH)
            allusdt_24h_change = _allusdt_24h_change_for_filter()
            round_kwargs = {"decision_round_ts": round_ts}
            if allusdt_24h_change is not None:
                round_kwargs["allusdt_24h_change_percent"] = allusdt_24h_change
            market_result = market_filter.run_round(**round_kwargs)
            print(
                f"🌐 market filter round={round_ts} allow={market_result.allow_new_positions} "
                f"allusdt_delta={market_result.allusdt_delta} btc_delta={market_result.btc_delta} "
                f"reason={market_result.reason}"
            )
        else:
            print(f"⏸️ market filter disabled before trading round={round_ts}; skipping market block check")

        # Holding age is wall-clock age, not scoring-window age.  In
        # particular, a redeploy can replay the current scoring window after a
        # position was opened inside it.
        zombie_checked_at = int(time.time() * 1000)
        zombie_result = ZombieForceLiquidationModule(
            db_path=db_config.TRADING_DB_PATH
        ).run_round(checked_at=zombie_checked_at)
        print(
            f"🧟 zombie force liquidation before open round={round_ts} "
            f"checked={zombie_result.get('checked', 0)} "
            f"triggered={zombie_result.get('triggered', 0)} "
            f"records={zombie_result.get('records', 0)}"
        )
        live_trading_enabled = feature_flags.is_feature_enabled(
            feature_flags.REAL_TRADING_SYSTEM
        )
        try:
            live_zombie_result = real_trading.zombie_module().run_round(
                checked_at=zombie_checked_at
            )
            print(
                f"🧟 live zombie force liquidation round={round_ts} "
                f"checked={live_zombie_result.get('checked', 0)} "
                f"triggered={live_zombie_result.get('triggered', 0)}"
            )
        except Exception as exc:
            # The opening switch deliberately does not disable protection for
            # positions which already exist in the production account.
            live = real_trading.experiment()
            live.init_error_tables()
            live.record_error(
                symbol="SYSTEM",
                decision_round_ts=round_ts,
                operation="real_zombie_round",
                exc=exc,
            )
            print(f"⚠️ live zombie liquidation failed round={round_ts}: {exc}")
        if qualified_openable_count <= 0:
            print(
                f"🧪 first trading experiment round={round_ts} skipped after zombie force liquidation: no qualified symbols"
            )
            return
        if live_trading_enabled:
            if market_result is not None and not (market_result.live_allow_new_positions if market_result.live_allow_new_positions is not None else market_result.allow_new_positions):
                print(f"🧪 live trading round={round_ts} skipped by market filter: {market_result.reason}")
            else:
                try:
                    live_result = real_trading.experiment().run_round(openable_rows)
                    print(
                        f"💰 live trading round={round_ts} "
                        f"opened={live_result.get('opened', 0)} "
                        f"skipped={live_result.get('skipped', 0)} "
                        f"reason={live_result.get('reason', '')}"
                    )
                except Exception as exc:
                    live = real_trading.experiment()
                    live.init_error_tables()
                    live.record_error(symbol="SYSTEM", decision_round_ts=round_ts, operation="real_open_round", exc=exc)
                    print(f"⚠️ live open failed round={round_ts}: {exc}")
        if market_result is not None and not market_result.allow_new_positions:
            print(f"🧪 simulation trading round={round_ts} skipped by market filter: {market_result.reason}")
            return
        if not feature_flags.is_feature_enabled(feature_flags.TRADING_SYSTEM):
            print(f"⏸️ trading system disabled round={round_ts}; skipping new positions")
            return
        position_limits = get_position_limit_settings()
        current_simulation_config = simulation_config()
        simulation_experiment = TradingExperiment(db_path=db_config.TRADING_DB_PATH)
        simulation_experiment.config = current_simulation_config
        simulation_experiment.max_open_positions = effective_max_open_positions(position_limits["simulation_max_open_positions"], position_limits)
        simulation_experiment.max_new_positions_per_round = position_limits[
            "max_new_positions_per_round"
        ]
        experiment_result = simulation_experiment.run_round(openable_rows)
        print(
            f"🧪 first trading experiment after openable round={round_ts} "
            f"opened={experiment_result.get('opened', 0)} "
            f"skipped={experiment_result.get('skipped', 0)} "
            f"reason={experiment_result.get('reason', '')}"
        )
        # The regular holding round runs before the openable-symbol and trading
        # stages.  When an account starts a decision round with no positions
        # (notably just after a Binance account reset), that first pass quite
        # correctly persists zero portfolio positions; positions opened below
        # would otherwise remain absent from the holding checks and portfolio
        # risk UI until the next 15-minute round.  Re-run the idempotent holding
        # pipeline after a successful open so the current round immediately
        # reflects and protects the newly created positions.
        if int(experiment_result.get("opened", 0) or 0) > 0:
            try:
                refreshed_holding = HoldingPositionScoringSystem(
                    db_path=db_config.TRADING_DB_PATH
                )
                refreshed_holding.config = current_simulation_config
                holding_result = refreshed_holding.run_round(
                    decision_round_ts=round_ts,
                    enable_stop_loss=feature_flags.is_feature_enabled(feature_flags.STOP_LOSS_RULE),
                    enable_reduction=feature_flags.is_feature_enabled(feature_flags.REDUCTION_CONDITIONS),
                    enable_increase=feature_flags.is_feature_enabled(feature_flags.INCREASE_CONDITIONS),
                    enable_portfolio_risk=feature_flags.is_feature_enabled(feature_flags.PORTFOLIO_RISK),
                )
                print(
                    f"📊 holding scoring refreshed after open round={round_ts} "
                    f"checked={holding_result.get('checked', 0)} "
                    f"risk_positions={holding_result.get('risk_position_count', 0)}"
                )
            except Exception as exc:
                recover_after_worker_error(exc)
                print(
                    f"⚠️ holding scoring refresh failed after open "
                    f"round={round_ts}: {exc}"
                )
    except Exception as exc:
        recover_after_worker_error(exc)
        print(
            f"⚠️ first trading experiment failed after openable round={round_ts}: {exc}"
        )


SCORING_WORKER_DEADLINE_MS = 10 * 60_000
SCORING_WORKER_TERMINATE_GRACE_MS = 2 * 60_000


def _scoring_worker_should_stop(
    *,
    decision_round_ts: int,
    deadline_ts: int | None,
    stage: str,
    now_ms: Callable[[], int] | None = None,
) -> bool:
    """Return True when a scoring worker should stop at a safe checkpoint."""
    if deadline_ts is None:
        return False
    clock = now_ms or (lambda: int(time.time() * 1000))
    current_ts = clock()
    if current_ts < deadline_ts:
        return False
    print(
        f"⏱️ scoring worker stopping safely round={decision_round_ts} "
        f"stage={stage} now={current_ts} deadline={deadline_ts}"
    )
    return True


def _reap_or_timeout_scoring_worker(
    *,
    process: multiprocessing.Process | None,
    round_ts: int | None,
    deadline_ts: int | None,
    terminate_after_ts: int | None,
    now_ms: int,
) -> tuple[multiprocessing.Process | None, int | None, int | None, int | None]:
    """Reap finished scoring workers and force-stop workers stuck past grace.

    Workers normally exit at safe checkpoints after the scoring deadline.  If a
    worker gets stuck inside a long-running call and never reaches the next
    checkpoint, the scheduler must eventually clear it so subsequent 15m rounds
    can start.
    """
    if process is None:
        return None, None, None, None

    if not process.is_alive():
        process.join(timeout=0)
        unregister_scoring_process(process)
        status = "✅" if process.exitcode == 0 else "❌"
        print(
            f"{status} scoring worker finished round={round_ts} "
            f"exitcode={process.exitcode}"
        )
        return None, None, None, None

    if terminate_after_ts is not None and now_ms >= terminate_after_ts:
        print(
            f"🛑 scoring round={round_ts} stuck after grace; terminating worker "
            f"pid={process.pid} now={now_ms} terminate_after={terminate_after_ts}"
        )
        process.terminate()
        process.join(timeout=5)
        if process.is_alive():
            print(
                f"🛑 scoring round={round_ts} still alive after terminate; killing worker "
                f"pid={process.pid}"
            )
            process.kill()
            process.join(timeout=5)
        unregister_scoring_process(process)
        print(
            f"✅ scoring worker cleared round={round_ts} "
            f"exitcode={process.exitcode}"
        )
        return None, None, None, None

    if deadline_ts is not None and now_ms >= deadline_ts:
        terminate_after_ts = now_ms + SCORING_WORKER_TERMINATE_GRACE_MS
        print(
            f"⏱️ scoring round={round_ts} exceeded deadline "
            f"deadline={deadline_ts}; waiting for safe worker exit until {terminate_after_ts}"
        )
        deadline_ts = None

    return process, round_ts, deadline_ts, terminate_after_ts


def _is_database_lock_error(exc: BaseException) -> bool:
    """Return True for transient SQLite lock/busy failures."""
    message = str(exc).lower()
    return "database is locked" in message or "database is busy" in message


def run_scoring_round_worker(
    db_path: str,
    decision_round_ts: int,
    symbols: List[str],
    abnormal_symbols: List[str],
    evaluated_at: int,
    deadline_ts: int | None = None,
) -> None:
    """Run a scoring round and abort immediately on an SQLite lock failure."""
    try:
        _run_scoring_round_worker(
            db_path=db_path,
            decision_round_ts=decision_round_ts,
            symbols=symbols,
            abnormal_symbols=abnormal_symbols,
            evaluated_at=evaluated_at,
            deadline_ts=deadline_ts,
        )
    except Exception as exc:
        if not _is_database_lock_error(exc):
            raise
        for path in db_config.DB_LABELS.values():
            db_config.close_scoped_connection(path)
        print(
            f"🛑 scoring round aborted after SQLite lock "
            f"round={decision_round_ts}: {exc}",
            flush=True,
        )


def _run_scoring_round_worker(
    db_path: str,
    decision_round_ts: int,
    symbols: List[str],
    abnormal_symbols: List[str],
    evaluated_at: int,
    deadline_ts: int | None = None,
) -> None:
    """Run one scoring round in an isolated process.

    The parent process owns scheduling, but the child exits only at explicit safe
    checkpoints so SQLite writes are not interrupted by forced termination.
    """
    worker_started = time.monotonic()

    def log_stage(stage: str, status: str, **details: object) -> None:
        detail_text = " ".join(f"{key}={value}" for key, value in details.items())
        print(
            f"🔎 scoring pipeline round={decision_round_ts} pid={os.getpid()} "
            f"stage={stage} status={status} elapsed_sec={time.monotonic() - worker_started:.3f}"
            f"{f' {detail_text}' if detail_text else ''}",
            flush=True,
        )

    log_stage(
        "worker",
        "started",
        universe=len(symbols),
        abnormal=len(set(abnormal_symbols)),
        deadline_ts=deadline_ts,
    )
    log_stage("scoring_init", "started", db_path=db_path)
    scoring = ScoringSystem(db_path=db_path)
    scoring.init_table()
    openable = OpenableSymbolModule(db_path=db_path)
    openable.init_table()
    log_stage("scoring_init", "completed")
    if _scoring_worker_should_stop(
        decision_round_ts=decision_round_ts,
        deadline_ts=deadline_ts,
        stage="before_score_round",
    ):
        log_stage("worker", "stopped", reason="deadline_before_score_round")
        return

    log_stage("score_round", "started", attempt=1)
    try:
        scored = scoring.score_round(
            decision_round_ts=decision_round_ts,
            all_symbols=symbols,
            abnormal_symbols=abnormal_symbols,
        )
    except Exception as exc:
        log_stage(
            "score_round",
            "failed",
            attempt=1,
            error_type=type(exc).__name__,
            error=repr(exc),
        )
        print(traceback.format_exc(), flush=True)
        if not is_malformed_database_error(exc):
            raise

        # A connection can report SQLITE_CORRUPT even when a subsequent
        # file-level quick_check is healthy (for example after a transient WAL
        # or replaced-connection condition).  Report both physical databases
        # used to build the score round, run the existing guarded recovery, and
        # retry once with a brand-new ScoringSystem/writer.  All scoring writes
        # are UPSERTs keyed by symbol and round, so repeating the round is safe.
        scoring_ok, scoring_detail = quick_check_sqlite_database(db_path)
        base_ok, base_detail = quick_check_sqlite_database(db_config.BASE_DB_PATH)
        log_stage(
            "score_round_integrity_check",
            "completed",
            scoring_ok=scoring_ok,
            scoring_detail=repr(scoring_detail),
            base_ok=base_ok,
            base_detail=repr(base_detail),
        )
        recovered = recover_after_worker_error(exc)
        log_stage("score_round_recovery", "completed", recovered=recovered)

        scoring = ScoringSystem(db_path=db_path)
        scoring.init_table()
        log_stage("score_round", "started", attempt=2)
        try:
            scored = scoring.score_round(
                decision_round_ts=decision_round_ts,
                all_symbols=symbols,
                abnormal_symbols=abnormal_symbols,
            )
        except Exception as retry_exc:
            log_stage(
                "score_round",
                "failed",
                attempt=2,
                error_type=type(retry_exc).__name__,
                error=repr(retry_exc),
            )
            print(traceback.format_exc(), flush=True)
            raise
    print(
        f"🧮 scoring round={decision_round_ts} universe={len(symbols)} "
        f"abnormal={len(set(abnormal_symbols))} scored={len(scored)}"
    )
    log_stage("score_round", "completed", scored=len(scored))

    # Dynamic-threshold evaluation and openable rows belong immediately after
    # a completed score round.  Publish them before any
    # trading/account work, which can be slow enough to exhaust the worker
    # deadline.  Otherwise scoring appears current while both dashboard
    # modules remain pinned to an older round (or contain no rows at all).
    # The dynamic threshold is an optional restriction on an otherwise
    # completed scoring round.  A missing result must fail open: it must not
    # strand openable-symbol publication or silently behave like a zero/blocked
    # threshold.  Keep initialization here as well so a threshold-table problem
    # cannot prevent scoring from running.
    dynamic_threshold_result = None
    log_stage("dynamic_open_threshold", "started")
    try:
        dynamic_open_threshold = DynamicOpenThresholdModule(db_path=db_path)
        dynamic_open_threshold.init_table()
        dynamic_threshold_result = dynamic_open_threshold.run_round(
            decision_round_ts=decision_round_ts, evaluated_at=evaluated_at
        )
        print(
            f"🚦 dynamic open threshold round={decision_round_ts} "
            f"highest={dynamic_threshold_result.highest_total_score} "
            f"min_open={dynamic_threshold_result.min_open_total_score} "
            f"allow={dynamic_threshold_result.allow_new_positions} "
            f"policy={dynamic_threshold_result.policy}"
        )
        log_stage(
            "dynamic_open_threshold",
            "completed",
            allow=dynamic_threshold_result.allow_new_positions,
            min_open=dynamic_threshold_result.min_open_total_score,
        )
    except Exception as exc:
        log_stage(
            "dynamic_open_threshold",
            "failed",
            error_type=type(exc).__name__,
            error=repr(exc),
        )
        print(traceback.format_exc(), flush=True)
        if _is_database_lock_error(exc):
            raise
        recover_after_worker_error(exc)
        try:
            DynamicOpenThresholdModule.record_error(
                error_db_path=db_config.MARKET_DB_PATH,
                decision_round_ts=decision_round_ts,
                error=str(exc),
                created_at=evaluated_at,
            )
        except Exception as record_exc:
            if _is_database_lock_error(record_exc):
                raise
            recover_after_worker_error(record_exc)
            print(
                f"⚠️ dynamic open threshold error record failed "
                f"round={decision_round_ts}: {record_exc}"
            )
        print(
            f"⚠️ dynamic open threshold unavailable round={decision_round_ts}; "
            f"continuing without a minimum opening score: {exc}"
        )

    market_filter_result = None
    log_stage("market_filter_evaluation", "started")
    if feature_flags.is_feature_enabled(feature_flags.MARKET_FILTER):
        try:
            # Re-evaluate the independent market filter for this scoring round
            # immediately before selecting openable symbols.  Looking up the
            # persisted row alone can replay a stale decision written earlier
            # in the round (or a prior blocked evaluation) while the market
            # data has since advanced.  ``run_round`` upserts the same round
            # atomically, so the decision used here is also the one shown in
            # the market-filter history.
            market_filter = MarketFilterModule(db_path=db_config.MARKET_DB_PATH)
            allusdt_24h_change = _allusdt_24h_change_for_filter()
            market_filter_kwargs = {"decision_round_ts": decision_round_ts}
            if allusdt_24h_change is not None:
                market_filter_kwargs["allusdt_24h_change_percent"] = allusdt_24h_change
            market_filter_result = market_filter.run_round(**market_filter_kwargs)
        except Exception as exc:
            if _is_database_lock_error(exc):
                raise
            recover_after_worker_error(exc)
            print(f"⚠️ market filter evaluation failed round={decision_round_ts}: {exc}")
            log_stage(
                "market_filter_evaluation",
                "failed",
                error_type=type(exc).__name__,
                error=repr(exc),
            )
        else:
            log_stage(
                "market_filter_evaluation",
                "completed",
                allow=market_filter_result.allow_new_positions,
                reason=market_filter_result.reason,
            )
    else:
        log_stage("market_filter_evaluation", "skipped", reason="feature_flag_disabled")

    # No current-round dynamic result means no dynamic minimum or dynamic
    # opening ban.  Independent filters below still retain their authority.
    allow_new_positions = (
        dynamic_threshold_result.allow_new_positions
        if dynamic_threshold_result is not None
        else True
    )
    min_open_total_score = (
        dynamic_threshold_result.min_open_total_score
        if dynamic_threshold_result is not None
        else None
    )
    openable_reason = (
        dynamic_threshold_result.reason
        if dynamic_threshold_result is not None
        else "dynamic_threshold_unavailable_no_minimum"
    )
    if market_filter_result is not None and not market_filter_result.allow_new_positions:
        dynamic_allow_new_positions = allow_new_positions
        allow_new_positions = False
        openable_reason = f"market_filter_blocked:{market_filter_result.reason}"
        print(
            f"🚫 openable round={decision_round_ts} blocked by independent market filter "
            f"despite dynamic_threshold_allow={dynamic_allow_new_positions}: "
            f"{market_filter_result.reason}"
        )

    log_stage(
        "openable_symbols",
        "started",
        allow_new_positions=allow_new_positions,
        min_open=min_open_total_score,
    )
    openable_kwargs = dict(
        decision_round_ts=decision_round_ts,
        evaluated_at=evaluated_at,
        min_total_score=min_open_total_score,
        allow_new_positions=allow_new_positions,
        threshold_reason=openable_reason,
    )
    if (
        market_filter_result is not None
        and market_filter_result.allusdt_24h_delta is not None
    ):
        openable_kwargs["allusdt_24h_change_percent"] = (
            market_filter_result.allusdt_24h_delta * 100
        )
    openable_symbols = openable.run_round(**openable_kwargs)
    qualified_openable_count = sum(1 for row in openable_symbols if row.qualified)
    print(
        f"🚪 openable round={decision_round_ts} candidates={len(openable_symbols)} "
        f"qualified={qualified_openable_count}"
    )
    log_stage(
        "openable_symbols",
        "completed",
        candidates=len(openable_symbols),
        qualified=qualified_openable_count,
    )

    log_stage("holding_pipeline", "started", trading_db=db_config.TRADING_DB_PATH)
    try:
        # A completed score round must always publish the holding stop-loss
        # judgement that consumes it.  Previously the generic scoring deadline
        # could return at either of the two checkpoints above this block.  When
        # scoring used most of its time budget (for example after schema work
        # during a database split), the holding table then appeared to have
        # stopped even though scoring itself completed successfully.  Keep the
        # deadline for optional downstream work, but never strand this
        # safety-critical result between two decision rounds.
        holding_scoring = HoldingPositionScoringSystem(
            db_path=db_config.TRADING_DB_PATH,
            config=simulation_config(),
        )
        trailing_reduction = TrailingReductionTracker(
            db_path=db_config.TRADING_DB_PATH,
            config=simulation_config(),
        )
        holding_flags = {
            "stop_loss": feature_flags.is_feature_enabled(feature_flags.STOP_LOSS_RULE),
            "reduction": feature_flags.is_feature_enabled(feature_flags.REDUCTION_CONDITIONS),
            "increase": feature_flags.is_feature_enabled(feature_flags.INCREASE_CONDITIONS),
            "portfolio_risk": feature_flags.is_feature_enabled(feature_flags.PORTFOLIO_RISK),
        }
        log_stage("holding_feature_flags", "completed", **holding_flags)
        holding_result = holding_scoring.run_round(
            decision_round_ts=decision_round_ts,
            enable_stop_loss=holding_flags["stop_loss"],
            enable_reduction=holding_flags["reduction"],
            enable_increase=holding_flags["increase"],
            enable_portfolio_risk=holding_flags["portfolio_risk"],
        )
        print(
            f"📊 holding scoring round={decision_round_ts} "
            f"checked={holding_result.get('checked', 0)} "
            f"triggered={holding_result.get('triggered', 0)} "
            f"records={holding_result.get('records', 0)} "
            f"reduction_checked={holding_result.get('reduction_checked', 0)} "
            f"reduction_triggered={holding_result.get('reduction_triggered', 0)}"
        )
        if not feature_flags.is_feature_enabled(feature_flags.TRAILING_REDUCTION):
            print("⏸️ trailing reduction skipped: feature flag disabled")
        else:
            trailing_reduction_result = trailing_reduction.run_round(decision_round_ts=decision_round_ts)
            print(
                f"🧭 trailing reduction round={decision_round_ts} "
                f"checked={trailing_reduction_result.get('checked', 0)} "
                f"eligible={trailing_reduction_result.get('eligible', 0)} "
                f"pretriggered={trailing_reduction_result.get('pretriggered', 0)} "
                f"2R={trailing_reduction_result.get('trigger_r_usdt', '')}"
            )
        log_stage(
            "holding_pipeline",
            "completed",
            stop_loss_checked=holding_result.get("checked", 0),
            reduction_checked=holding_result.get("reduction_checked", 0),
            increase_checked=holding_result.get("increase_checked", 0),
            risk_positions=holding_result.get("risk_position_count", 0),
        )

        # Production positions use the same low-frequency rules and shared
        # market/scoring inputs, but all checks, actions and locks are routed to
        # real_trading_core.db and all exchange calls use the live REST client.
        live_holding_result = real_trading.holding_scoring().run_round(
            decision_round_ts=decision_round_ts,
            enable_stop_loss=feature_flags.is_feature_enabled(
                feature_flags.REAL_STOP_LOSS_RULE
            ),
            enable_reduction=feature_flags.is_feature_enabled(
                feature_flags.REAL_REDUCTION_CONDITIONS
            ),
            enable_increase=feature_flags.is_feature_enabled(
                feature_flags.REAL_INCREASE_CONDITIONS
            ),
            enable_portfolio_risk=feature_flags.is_feature_enabled(
                feature_flags.REAL_PORTFOLIO_RISK
            ),
        )
        log_stage(
            "live_holding_pipeline",
            "completed",
            stop_loss_checked=live_holding_result.get("checked", 0),
            reduction_checked=live_holding_result.get("reduction_checked", 0),
            increase_checked=live_holding_result.get("increase_checked", 0),
            risk_positions=live_holding_result.get("risk_position_count", 0),
        )
    except Exception as exc:
        log_stage(
            "holding_pipeline",
            "failed",
            error_type=type(exc).__name__,
            error=repr(exc),
        )
        print(traceback.format_exc(), flush=True)
        if _is_database_lock_error(exc):
            for path in db_config.DB_LABELS.values():
                db_config.close_scoped_connection(path)
            print(
                f"🛑 scoring round aborted after holding-pipeline lock "
                f"round={decision_round_ts}: {exc}",
                flush=True,
            )
            return
        recover_after_worker_error(exc)
        print(f"⚠️ holding scoring failed round={decision_round_ts}: {exc}")

    if _scoring_worker_should_stop(
        decision_round_ts=decision_round_ts,
        deadline_ts=deadline_ts,
        stage="before_first_experiment",
    ):
        log_stage("worker", "stopped", reason="deadline_before_first_experiment")
        return

    log_stage("first_experiment", "started")
    run_first_experiment_after_openable_round(openable_symbols, decision_round_ts)
    log_stage("worker", "completed")


def start_break_even_take_profit_task() -> None:
    """Run break-even protection first, then partial take-profit, every minute."""
    strategy = BreakEvenTakeProfitStrategy(db_path=db_config.TRADING_DB_PATH)
    partial_strategy = PartialTakeProfitStrategy(db_path=db_config.TRADING_DB_PATH)
    dynamic_profit_protection = DynamicProfitProtection(db_path=db_config.TRADING_DB_PATH)
    price_gain_take_profit = PriceGainTakeProfit(db_path=db_config.TRADING_DB_PATH)
    trailing_stop_tracker = TrailingStopTracker(db_path=db_config.TRADING_DB_PATH)
    weak_market_adjustment = WeakMarketProfitAdjustmentModule(db_path=db_config.MARKET_DB_PATH)
    print("🟢 Price-gain take-profit, break-even, partial take-profit, dynamic profit protection and trailing stop tracker task started")
    while True:
        current_simulation_config = simulation_config()
        strategy.config = current_simulation_config
        partial_strategy.config = current_simulation_config
        dynamic_profit_protection.config = current_simulation_config
        try:
            reconcile_result = TradingExperiment(
                db_path=db_config.TRADING_DB_PATH
            ).reconcile_missing_exit_orders()
            print(
                f"🧩 exit-order reconcile checked={reconcile_result.get('checked', 0)} "
                f"created={reconcile_result.get('created', 0)} "
                f"errors={reconcile_result.get('errors', 0)}"
            )
        except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ exit-order reconcile failed: {exc}")

        # This protection remains independent of preceding modules, but has its
        # own switch and reloads its threshold before every scan.
        if feature_flags.is_feature_enabled(feature_flags.HARD_TAKE_PROFIT):
            try:
                price_gain_take_profit.profit_threshold = Decimal(str(
                    get_price_gain_take_profit_settings()["simulation_profit_ratio"]
                ))
                hard_result = price_gain_take_profit.run_round()
                print(
                    f"🟢 price-gain take-profit checked={hard_result.get('checked', 0)} "
                    f"triggered={hard_result.get('triggered', 0)}"
                )
            except Exception as exc:
                recover_after_worker_error(exc)
                print(f"⚠️ price-gain take-profit failed: {exc}")
        else:
            print("⏸️ price-gain take-profit skipped: feature flag disabled")

        if feature_flags.is_feature_enabled(feature_flags.BREAK_EVEN_TAKE_PROFIT):
          try:
            result = strategy.run_round()
            print(
                f"🟢 break-even take-profit checked={result.get('checked', 0)} "
                f"triggered={result.get('triggered', 0)} "
                f"records={result.get('records', 0)} R={result.get('r_usdt', '')}"
            )
          except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ break-even take-profit failed: {exc}")

        try:
            scan_ms = int(time.time() * 1000)
            market_round_ts = WeakMarketProfitAdjustmentModule.decision_round_ts(scan_ms)
            # The first minute-level scan observed in every quarter-hour must
            # not overtake the adjustment, even when this worker started late.
            if weak_market_adjustment.latest_result_for_round(market_round_ts) is None:
                converged, convergence_reason = wait_for_profit_market_convergence(
                    weak_market_adjustment, market_round_ts
                )
                if not converged:
                    print(
                        f"⚠️ weak-market profit adjustment round={market_round_ts} "
                        f"convergence timeout ({convergence_reason}); using latest data "
                        "so position-protection strategies can continue"
                    )
                adjustment = weak_market_adjustment.run_round(market_round_ts)
                print(f"📉 weak-market profit adjustment round={market_round_ts} weak={adjustment.weak_market} trigger={adjustment.trigger_r_multiple}R fraction={adjustment.take_profit_fraction}")
            partial_result = partial_strategy.run_round(decision_round_ts=scan_ms) if feature_flags.is_feature_enabled(feature_flags.PARTIAL_TAKE_PROFIT) else {"checked": 0, "triggered": 0, "records": 0}
            print(
                f"🟢 partial take-profit checked={partial_result.get('checked', 0)} "
                f"triggered={partial_result.get('triggered', 0)} "
                f"records={partial_result.get('records', 0)} 2R={partial_result.get('trigger_r_usdt', '')}"
            )
        except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ partial take-profit failed: {exc}")

        if feature_flags.is_feature_enabled(feature_flags.DYNAMIC_PROFIT_PROTECTION):
          try:
            dynamic_result = dynamic_profit_protection.run_round()
            print(
                f"🟢 dynamic profit protection checked={dynamic_result.get('checked', 0)} "
                f"eligible={dynamic_result.get('eligible', 0)} "
                f"triggered={dynamic_result.get('triggered', 0)} R={dynamic_result.get('r_usdt', '')}"
            )
          except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ dynamic profit protection failed: {exc}")

        if feature_flags.is_feature_enabled(feature_flags.TRAILING_STOP):
            try:
                trailing_result = trailing_stop_tracker.run_round()
                print(
                    f"🟢 trailing stop tracker checked={trailing_result.get('checked', 0)} "
                    f"eligible={trailing_result.get('eligible', 0)} "
                    f"updated={trailing_result.get('updated', 0)}"
                )
            except Exception as exc:
                recover_after_worker_error(exc)
                print(f"⚠️ trailing stop tracker failed: {exc}")
        else:
            print("⏸️ trailing stop tracker skipped: feature flag disabled")

        _run_live_high_frequency_round()
        time.sleep(60)


def _run_live_high_frequency_round() -> None:
    """Run the live protection modules with isolated DBs and live REST."""
    break_even, partial, _reduction, dynamic, hard, trailing = real_trading.high_frequency_modules()
    hard.profit_threshold = Decimal(str(get_price_gain_take_profit_settings()["live_profit_ratio"]))
    modules = (
        (feature_flags.REAL_BREAK_EVEN_TAKE_PROFIT, "live break-even", break_even.run_round),
        (feature_flags.REAL_PARTIAL_TAKE_PROFIT, "live partial take-profit", partial.run_round),
        (feature_flags.REAL_DYNAMIC_PROFIT_PROTECTION, "live dynamic profit protection", dynamic.run_round),
        (feature_flags.REAL_HARD_TAKE_PROFIT, "live price-gain take-profit", hard.run_round),
        (feature_flags.REAL_TRAILING_STOP, "live trailing stop", trailing.run_round),
    )
    try:
        real_trading.experiment().reconcile_missing_exit_orders()
    except Exception as exc:
        recover_after_worker_error(exc)
        print(f"⚠️ live exit-order reconcile failed: {exc}")
    for flag, label, runner in modules:
        if not feature_flags.is_feature_enabled(flag):
            print(f"⏸️ {label} skipped: feature flag disabled")
            continue
        try:
            result = runner()
            print(f"🟢 {label} result={result}")
        except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ {label} failed: {exc}")


def start_pre_safety_task() -> None:
    """Run pre-safety abnormal wick detection in an isolated daemon thread.

    This task only reads existing 5m candle data and writes its own event table,
    so it will not interfere with collector/MA20 pipelines.
    """
    module = PreSafetyModule(db_path=db_config.SCORING_DB_PATH)
    module.init_table()
    cooldown = CooldownModule(db_path=db_config.SCORING_DB_PATH)
    cooldown.init_table()
    ScoringSystem(db_path=db_config.SCORING_DB_PATH).init_table()
    OpenableSymbolModule(db_path=db_config.SCORING_DB_PATH).init_table()
    market_filter = MarketFilterModule(db_path=db_config.MARKET_DB_PATH)
    market_filter.init_table()
    add_permission = AddPositionPermissionModule(db_path=db_config.MARKET_DB_PATH)
    add_permission.init_table()
    DynamicOpenThresholdModule(db_path=db_config.SCORING_DB_PATH).init_table()
    dynamic_add_threshold = DynamicAddPositionThresholdModule(db_path=db_config.TRADING_DB_PATH)
    dynamic_add_threshold.init_table()

    last_pre_safety_round_ts = None
    last_scoring_started_round_ts = None
    last_add_permission_round_ts = None
    active_scoring_process: multiprocessing.Process | None = None
    active_scoring_round_ts: int | None = None
    active_scoring_deadline_ts: int | None = None
    active_scoring_terminate_after_ts: int | None = None
    round_ms = 15 * 60_000

    print("🛡️ Pre-safety task started")
    while True:
        symbols = ensure_universe()
        now_ms = int(time.time() * 1000)
        round_ts = (now_ms // round_ms) * round_ms

        scoring_execute_ts = round_ts + 30_000
        scoring_enabled = feature_flags.is_feature_enabled(feature_flags.SCORING_SYSTEM)
        market_filter_enabled = feature_flags.is_feature_enabled(feature_flags.MARKET_FILTER)

        if round_ts != last_pre_safety_round_ts:
            if scoring_enabled:
                for symbol in symbols:
                    try:
                        events = module.detect_for_symbol(symbol, now_ms=now_ms)
                        for event in events:
                            print(
                                f"🚨 abnormal wick {event.symbol} "
                                f"round={event.decision_round_ts} "
                                f"candle_index={event.candle_index} "
                                f"first_open={event.first_candle_open_time} "
                                f"cond1={event.cond1_ratio:.6f} cond2={event.cond2_ratio:.6f}"
                            )
                    except Exception as exc:  # keep this side-task isolated
                        recover_after_worker_error(exc)
                        print(f"⚠️ pre-safety detect failed symbol={symbol}: {exc}")
            else:
                print(f"⏸️ scoring system disabled round={round_ts}; skipping pre-safety, cooldown and scoring")

            if market_filter_enabled:
                try:
                    allusdt_24h_change = _allusdt_24h_change_for_filter()
                    round_kwargs = {
                        "decision_round_ts": round_ts,
                        "evaluated_at": now_ms,
                    }
                    if allusdt_24h_change is not None:
                        round_kwargs["allusdt_24h_change_percent"] = allusdt_24h_change
                    market_result = market_filter.run_round(**round_kwargs)
                    print(
                        f"🌐 market filter round={round_ts} allow={market_result.allow_new_positions} "
                        f"allusdt_delta={market_result.allusdt_delta} btc_delta={market_result.btc_delta} "
                        f"reason={market_result.reason}"
                    )
                    dynamic_add_result = dynamic_add_threshold.run_round(decision_round_ts=round_ts, evaluated_at=now_ms)
                    print(
                        f"📈 dynamic add-position threshold round={round_ts} "
                        f"success_rate={dynamic_add_result.success_rate} "
                        f"success={dynamic_add_result.success_count}/{dynamic_add_result.sample_size} "
                        f"threshold={dynamic_add_result.threshold_r_multiple}R"
                    )
                except Exception as exc:
                    recover_after_worker_error(exc)
                    print(f"⚠️ market filter failed round={round_ts}: {exc}")
            else:
                print(f"⏸️ market filter disabled round={round_ts}; skipping market filter and add-position permission")

            if scoring_enabled:
                try:
                    cooldown_symbols = cooldown.run_round(
                        symbols=symbols, decision_round_ts=round_ts, now_ms=now_ms
                    )
                    print(
                        f"🧊 cooldown round={round_ts} universe={len(symbols)} "
                        f"cooldown={len(cooldown_symbols)}"
                    )
                except Exception as exc:
                    recover_after_worker_error(exc)
                    print(f"⚠️ cooldown failed round={round_ts}: {exc}")

            last_pre_safety_round_ts = round_ts

        if market_filter_enabled and last_add_permission_round_ts != round_ts:
            try:
                data_converged, convergence_reason = add_permission.is_data_converged_for_round(round_ts)
                if data_converged:
                    add_permission_result = add_permission.run_round(decision_round_ts=round_ts, evaluated_at=now_ms)
                    last_add_permission_round_ts = round_ts
                    print(
                        f"➕ add-position permission round={round_ts} allow={add_permission_result.allow_add_positions} "
                        f"allusdt_delta={add_permission_result.allusdt_delta} btc_delta={add_permission_result.btc_delta} "
                        f"reason={add_permission_result.reason}"
                    )
                else:
                    print(
                        f"⏳ add-position permission round={round_ts} waiting for data convergence: "
                        f"{convergence_reason}"
                    )
            except Exception as exc:
                recover_after_worker_error(exc)
                print(f"⚠️ add-position permission failed round={round_ts}: {exc}")

        (
            active_scoring_process,
            active_scoring_round_ts,
            active_scoring_deadline_ts,
            active_scoring_terminate_after_ts,
        ) = _reap_or_timeout_scoring_worker(
            process=active_scoring_process,
            round_ts=active_scoring_round_ts,
            deadline_ts=active_scoring_deadline_ts,
            terminate_after_ts=active_scoring_terminate_after_ts,
            now_ms=now_ms,
        )

        if (
            active_scoring_process is None
            and round_ts != last_scoring_started_round_ts
            and now_ms >= scoring_execute_ts
        ):
            if not scoring_enabled:
                last_scoring_started_round_ts = round_ts
                time.sleep(5)
                continue
            try:
                _, abnormal_symbols = module.get_latest_round_abnormal_symbols(
                    decision_round_ts=round_ts
                )
                active_scoring_deadline_ts = round_ts + SCORING_WORKER_DEADLINE_MS
                active_scoring_terminate_after_ts = None
                active_scoring_round_ts = round_ts
                active_scoring_process = multiprocessing.Process(
                    target=run_scoring_round_worker,
                    args=(
                        db_config.SCORING_DB_PATH,
                        round_ts,
                        list(symbols),
                        list(abnormal_symbols),
                        now_ms,
                        active_scoring_deadline_ts,
                    ),
                    name=f"scoring-round-{round_ts}",
                )
                active_scoring_process.start()
                register_scoring_process(active_scoring_process)
                last_scoring_started_round_ts = round_ts
                print(
                    f"🚀 scoring worker started round={round_ts} "
                    f"pid={active_scoring_process.pid} deadline={active_scoring_deadline_ts}"
                )
            except Exception as exc:
                recover_after_worker_error(exc)
                print(f"⚠️ scoring worker start failed round={round_ts}: {exc}")
                active_scoring_process = None
                active_scoring_round_ts = None
                active_scoring_deadline_ts = None
                active_scoring_terminate_after_ts = None

        time.sleep(5)


def start_increase_pretrigger_refresh_task() -> None:
    """Refresh pre-triggered first-add symbols once per minute."""
    holding_scoring = HoldingPositionScoringSystem(
        db_path=db_config.TRADING_DB_PATH, config=simulation_config()
    )
    print("🟣 Increase pre-trigger refresh task started")
    while True:
        if not feature_flags.is_feature_enabled(feature_flags.INCREASE_CONDITIONS):
            print("⏸️ increase pretrigger refresh skipped: feature flag disabled")
            time.sleep(60)
            continue
        try:
            holding_scoring.config = simulation_config()
            with db_config.sqlite_connection_scope(
                db_config.TRADING_DB_PATH, row_factory=sqlite3.Row
            ):
                result = holding_scoring.refresh_pretrigger_increase_checks()
            if result.get("refreshed", 0):
                print(
                    f"🟣 increase pretrigger refresh round={result.get('round_ts')} "
                    f"refreshed={result.get('refreshed', 0)} "
                    f"triggered={result.get('triggered', 0)} "
                    f"records={result.get('records', 0)}"
                )
        except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ increase pretrigger refresh failed: {exc}")
        time.sleep(60)


def on_ma20_result(result: MACalcResult) -> None:
    """Log a calculated result; interval completion persists the whole batch."""
    print(
        f"📈 MA20 {result.symbol} {result.interval} "
        f"open_time={result.open_time} close={result.close:.6f} ma20={result.ma20:.6f}"
    )
    if (
        result.interval == "15m"
        and result.ema12 is not None
        and result.ema16 is not None
        and result.ema21 is not None
        and result.ema26 is not None
    ):
        print(
            f"📈 EMA {result.symbol} {result.interval} "
            f"open_time={result.open_time} close={result.close:.6f} "
            f"ema12={result.ema12:.6f} ema16={result.ema16:.6f} "
            f"ema21={result.ema21:.6f} ema26={result.ema26:.6f}"
        )


def on_indicator_interval_complete(interval: str, results: List[MACalcResult]) -> None:
    """Persist all indicators for the completed interval in one transaction."""
    saved = save_indicator_results(db_config.BASE_DB_PATH, results)

    for result in results:
        if (
            result.macd_dif is None
            or result.macd_dea is None
            or result.macd_histogram is None
        ):
            continue
        print(
            f"📈 MACD {result.symbol} {result.interval} "
            f"open_time={result.open_time} close={result.close:.6f} "
            f"dif={result.macd_dif:.6f} dea={result.macd_dea:.6f} "
            f"macd={result.macd_histogram:.6f}"
        )

    print(
        f"📈 indicator {interval} round committed in one batch, "
        f"ma20={saved['ma20']} ema={saved['ema']} macd={saved['macd']}"
    )


def start_collector_task(symbols: List[str]) -> None:
    collector.init_db()
    collector.UNIVERSE = list(symbols)
    # The database may have been rebuilt before this deployment.  Bootstrap
    # only missing rule 8/11 windows after the collector owns a universe;
    # complete symbols are skipped by the gap scan.
    bootstrap_thread = threading.Thread(
        target=collector.bootstrap_rule_windows,
        args=(collector.UNIVERSE,),
        name="rule-window-bootstrap",
        daemon=True,
    )
    bootstrap_thread.start()

    def _run_with_fresh_universe(job_func):
        if not feature_flags.is_feature_enabled(feature_flags.BASE_DATA_COLLECTION):
            print(f"⏸️ base data collection disabled; skipping {job_func.__name__}")
            return
        ensure_universe()
        job_func()

    def _rule_window_bootstrap_job():
        if not feature_flags.is_feature_enabled(feature_flags.BASE_DATA_COLLECTION):
            print("⏸️ base data collection disabled; skipping rule-window bootstrap")
            return
        ensure_universe()
        collector.bootstrap_rule_windows(collector.UNIVERSE)

    scheduler = collector.BlockingScheduler()
    scheduler.add_job(ensure_universe, "interval", hours=12)
    scheduler.add_job(
        _rule_window_bootstrap_job,
        "interval",
        minutes=15,
        max_instances=1,
        coalesce=True,
    )
    scheduler.add_job(
        lambda: _run_with_fresh_universe(collector.kline_job), "cron", second=0
    )
    scheduler.add_job(
        lambda: _run_with_fresh_universe(collector.oi_job), "cron", second=20
    )
    scheduler.add_job(
        lambda: _run_with_fresh_universe(collector.funding_job),
        "cron",
        minute=1,
        second=40,
    )
    scheduler.add_job(
        lambda: _run_with_fresh_universe(collector.btc_5m_job),
        "cron",
        minute="*/5",
        second=10,
    )

    print("🚀 Collector task started")
    scheduler.start()


def start_atr_15m_task(symbols: List[str]) -> None:
    """Run 15m ATR collection in its own scheduler thread.

    ATR is deliberately isolated from the scoring scheduler/process so a failed
    ATR round is logged by ``collector.atr_15m_job`` and cannot block scoring.
    """
    collector.init_db()
    collector.UNIVERSE = list(symbols)

    def _run_with_fresh_universe():
        if not feature_flags.is_feature_enabled(feature_flags.BASE_DATA_COLLECTION):
            print("⏸️ base data collection disabled; skipping atr_15m_job")
            return
        ensure_universe()
        collector.atr_15m_job()
        if not feature_flags.is_feature_enabled(feature_flags.TRAILING_REDUCTION):
            print("⏸️ trailing reduction after ATR skipped: feature flag disabled")
            return
        try:
            with db_config.sqlite_connection_scope(
                db_config.TRADING_DB_PATH, row_factory=sqlite3.Row
            ):
                result = TrailingReductionTracker(
                    db_path=db_config.TRADING_DB_PATH,
                    config=simulation_config(),
                ).run_round(decision_round_ts=int(time.time() * 1000))
            print(
                f"🧭 trailing reduction after ATR checked={result.get('checked', 0)} "
                f"eligible={result.get('eligible', 0)} pretriggered={result.get('pretriggered', 0)}"
            )
        except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ trailing reduction after ATR failed: {exc}")
        if feature_flags.is_feature_enabled(feature_flags.REAL_TRAILING_REDUCTION):
            try:
                live_tracker = real_trading.high_frequency_modules()[2]
                result = live_tracker.run_round(decision_round_ts=int(time.time() * 1000))
                print(f"🧭 live trailing reduction after ATR result={result}")
            except Exception as exc:
                recover_after_worker_error(exc)
                print(f"⚠️ live trailing reduction after ATR failed: {exc}")

    scheduler = collector.BlockingScheduler()
    scheduler.add_job(ensure_universe, "interval", hours=12)
    scheduler.add_job(_run_with_fresh_universe, "cron", minute="*/15", second=30)

    print("🚀 ATR 15m task started")
    scheduler.start()



def start_trailing_reduction_refresh_task() -> None:
    tracker = TrailingReductionTracker(
        db_path=db_config.TRADING_DB_PATH, config=simulation_config()
    )
    scheduler = collector.BlockingScheduler()

    def _job():
        if not feature_flags.is_feature_enabled(feature_flags.TRAILING_REDUCTION):
            print("⏸️ trailing reduction refresh skipped: feature flag disabled")
            return
        try:
            tracker.config = simulation_config()
            with db_config.sqlite_connection_scope(
                db_config.TRADING_DB_PATH, row_factory=sqlite3.Row
            ):
                result = tracker.refresh_pretriggered_symbols()
            print(
                f"🧭 trailing reduction refresh refreshed={result.get('refreshed', 0)} "
                f"triggered={result.get('triggered', 0)} "
                f"created_records={result.get('created_records', 0)}"
            )
        except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ trailing reduction refresh failed: {exc}")
        if feature_flags.is_feature_enabled(feature_flags.REAL_TRAILING_REDUCTION):
            try:
                live_tracker = real_trading.high_frequency_modules()[2]
                with db_config.sqlite_connection_scope(
                    db_config.REAL_TRADING_DB_PATH, row_factory=sqlite3.Row
                ):
                    result = live_tracker.refresh_pretriggered_symbols()
                print(f"🧭 live trailing reduction refresh result={result}")
            except Exception as exc:
                recover_after_worker_error(exc)
                print(f"⚠️ live trailing reduction refresh failed: {exc}")

    scheduler.add_job(_job, "cron", second=45)
    print("🚀 Trailing reduction pretrigger refresh task started")
    scheduler.start()

def start_processor_task(symbols: List[str]) -> None:
    init_ma20_table(db_path=db_config.BASE_DB_PATH)
    init_ema_table(db_path=db_config.BASE_DB_PATH)
    init_macd_table(db_path=db_config.BASE_DB_PATH)
    processor = MA20Processor(db_path=db_config.BASE_DB_PATH)
    scheduler = MA20Scheduler(grace_seconds=5)

    print(f"🚀 MA20/MACD processor task started, symbols={len(symbols)}")
    run_loop(
        symbols=symbols,
        processor=processor,
        scheduler=scheduler,
        on_result=on_ma20_result,
        symbol_provider=lambda: ensure_universe()
        if feature_flags.is_feature_enabled(feature_flags.BASE_DATA_COLLECTION)
        else [],
        poll_seconds=20,
        on_interval_complete=on_indicator_interval_complete,
    )


def start_alpha_borrow_interest_task() -> None:
    scheduler = collector.BlockingScheduler()

    def _job():
        try:
            count = alpha_borrow_interest.collect_once()
            print(f"💰 Alpha VIP 0 borrowing rates collected symbols={count}", flush=True)
        except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ Alpha borrowing-rate collection failed: {exc}", flush=True)

    _job()
    scheduler.add_job(_job, "cron", minute=0, second=15, timezone="UTC", max_instances=1, coalesce=True)
    scheduler.start()


def start_alpha_realtime_funding_task() -> None:
    """Run real-time 1h funding collection in its own Alpha worker thread."""
    scheduler = collector.BlockingScheduler()

    def _job() -> None:
        try:
            count = alpha_funding_collector.collect_once(db_config.ALPHA_DB_PATH)
            print(f"💰 Alpha realtime funding collected symbols={count}")
        except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ Alpha realtime funding collection failed: {exc}")

    # Collect once on startup so a deployment does not wait for the next
    # hourly boundary and so connectivity/response-shape failures are visible.
    _job()
    scheduler.add_job(
        _job,
        "cron",
        minute=1,
        second=0,
        timezone="UTC",
        max_instances=1,
        coalesce=True,
    )
    print("🚀 Alpha realtime funding task started (hourly at :01:00 UTC)")
    scheduler.start()


def start_alpha_observer_task() -> None:
    """Collect Alpha snapshots hourly and automatically repair 24h gaps."""
    alpha_observer.init_db()
    scheduler = collector.BlockingScheduler()

    def _job() -> None:
        try:
            repaired = alpha_observer.backfill_recent_hours()
            count = alpha_observer.collect_snapshot()
            market_count = alpha_observer.collect_hourly_market_data()
            try:
                # Fetch the newest daily candles on every hourly run.  This
                # backfills downtime immediately instead of waiting 24 hours.
                alpha_observer.backfill_recent_daily_klines()
            except Exception as exc:
                print(f"⚠️ Alpha daily kline collection failed: {exc}")
            print(f"🅰️ Alpha observer collected tokens={count}, hourly_market={market_count}, backfilled={repaired}")
        except Exception as exc:
            recover_after_worker_error(exc)
            print(f"⚠️ Alpha observer collection failed: {exc}")

    _job()
    scheduler.add_job(
        _job,
        "cron",
        minute=0,
        second=30,
        timezone="UTC",
        max_instances=1,
        coalesce=True,
    )
    print("🚀 Alpha observer task started (hourly at :00:30 UTC)")
    scheduler.start()


if __name__ == "__main__":
    collector.database_error_handler = recover_after_worker_error
    verify_db_writable(db_config.BASE_DB_PATH)
    # No collector, strategy, or Web-facing worker is allowed to observe a
    # partially initialized schema. Recovery uses the same verification before
    # removing its access fence.
    initialize_worker_databases()
    threading.Thread(target=start_alpha_borrow_interest_task, daemon=True).start()
    # Alpha is deliberately started before the universe refresh.  Universe
    # construction performs a remote Binance request and can fail at startup;
    # that must not prevent the independent Alpha observer from being created.
    alpha_observer_thread = threading.Thread(
        target=start_alpha_observer_task, daemon=True
    )
    alpha_observer_thread.start()

    alpha_realtime_funding_thread = threading.Thread(
        target=start_alpha_realtime_funding_task, daemon=True
    )
    alpha_realtime_funding_thread.start()

    # 预先构建一次 universe，并按12小时周期刷新
    symbols = ensure_universe()

    collector_thread = threading.Thread(
        target=start_collector_task, args=(symbols,), daemon=True
    )
    collector_thread.start()

    atr_15m_thread = threading.Thread(
        target=start_atr_15m_task, args=(symbols,), daemon=True
    )
    atr_15m_thread.start()

    pre_safety_thread = threading.Thread(target=start_pre_safety_task, daemon=True)
    pre_safety_thread.start()

    break_even_thread = threading.Thread(
        target=start_break_even_take_profit_task, daemon=True
    )
    break_even_thread.start()

    increase_pretrigger_thread = threading.Thread(
        target=start_increase_pretrigger_refresh_task, daemon=True
    )
    increase_pretrigger_thread.start()

    trailing_reduction_refresh_thread = threading.Thread(
        target=start_trailing_reduction_refresh_task, daemon=True
    )
    trailing_reduction_refresh_thread.start()

    database_health_thread = threading.Thread(
        target=start_database_health_check_task, daemon=True
    )
    database_health_thread.start()
    sqlite_checkpoint_thread = threading.Thread(
        target=start_sqlite_checkpoint_monitor_task, daemon=True
    )
    sqlite_checkpoint_thread.start()

    # 主线程跑 processor task
    start_processor_task(symbols)
