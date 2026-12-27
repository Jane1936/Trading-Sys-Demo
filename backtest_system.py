from __future__ import annotations
import json
import sqlite3
import time
import heapq
from contextlib import closing, contextmanager
from scoring_system import RULE_SCORE_NAMES, RULE_SCORE_WEIGHT_MAX, load_rule_score_weights
from pathlib import Path
import db_config
from openable_symbol_settings import get_settings as get_openable_settings, _validate as validate_openable_settings
from dynamic_open_threshold import DEFAULT_SETTINGS as DYNAMIC_DEFAULTS
from scoring_rule_election import get_settings as get_rule_election_settings, apply_automation, CONFIG_KEYS, COMBINATION_MODES, RULE_STATUSES
BACKTEST_DB_PATH=f"{db_config.DATA_DIR}/backtest.db"


_CONFIG_TABLES = {
    "backtest_openable_symbol_settings": ("config_json TEXT NOT NULL", "config_json"),
    "backtest_hit_scores": (
        "rule_id INTEGER PRIMARY KEY, weight INTEGER NOT NULL CHECK(weight BETWEEN 0 AND 100)",
        "rule_id, weight",
    ),
    "backtest_dynamic_open_threshold": (
        "id INTEGER PRIMARY KEY CHECK(id=1), window_hours INTEGER, unrestricted_score INTEGER, "
        "restricted_score_floor INTEGER, min_open_total_score INTEGER",
        "id, window_hours, unrestricted_score, restricted_score_floor, min_open_total_score",
    ),
    "backtest_election_settings": (
        "id INTEGER PRIMARY KEY CHECK(id=1), config_json TEXT NOT NULL",
        "id, config_json",
    ),
}

def openable_settings(items=None):
    with _config_connection() as db:
        if items is not None:
            items = validate_openable_settings(items)
            db.execute("DELETE FROM backtest_openable_symbol_settings")
            db.execute("INSERT INTO backtest_openable_symbol_settings VALUES(?)", (json.dumps(items, ensure_ascii=False),))
        row = db.execute("SELECT config_json FROM backtest_openable_symbol_settings LIMIT 1").fetchone()
    return json.loads(row[0]) if row else get_openable_settings(db_config.CONFIG_DB_PATH)


def _initialize_config(db, legacy):
    # Only the dedicated config file uses this schema version. Recheck after
    # acquiring the writer lock in case another Gunicorn worker migrated it.
    current_version = db.execute("PRAGMA user_version").fetchone()[0]
    if current_version >= 2:
        return
    with db:
        db.execute("BEGIN IMMEDIATE")
        for table, (schema, _) in _CONFIG_TABLES.items():
            db.execute(f"CREATE TABLE IF NOT EXISTS {table} ({schema})")
        if legacy.exists():
            uri = legacy.resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True)) as source:
                source.execute("BEGIN")
                tables = {r[0] for r in source.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'")}
                for table, (_, columns) in _CONFIG_TABLES.items():
                    if table not in tables:
                        continue
                    rows = source.execute(f"SELECT {columns} FROM {table}")
                    params = ",".join("?" for _ in rows.description)
                    db.executemany(
                        f"INSERT INTO {table} ({columns}) VALUES ({params}) ON CONFLICT DO NOTHING",
                        rows,
                    )
        db.execute("PRAGMA user_version=2")


@contextmanager
def _config_connection():
    legacy = Path(BACKTEST_DB_PATH)
    path = legacy.with_name("backtest_config.db")
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=30.0)) as db:
        db.execute("PRAGMA busy_timeout=30000")
        db.execute("PRAGMA journal_mode=WAL")
        _initialize_config(db, legacy)
        with db:
            yield db


def election_settings(items=None):
    with _config_connection() as db:
        if items is not None:
            if not isinstance(items, dict) or items.get("combination_mode") not in COMBINATION_MODES:
                raise ValueError("评分规则选举配置无效")
            configs = items.get("configurations")
            if not isinstance(configs, list) or [c.get("key") for c in configs] != list(CONFIG_KEYS):
                raise ValueError("评分规则选举必须包含 A、B、C、D、E")
            for config in configs:
                if not isinstance(config.get("enabled"), bool) or not isinstance(config.get("optional_min"), int):
                    raise ValueError("评分规则选举配置格式无效")
                if not isinstance(config.get("rules"), list) or len(config["rules"]) != 18:
                    raise ValueError("每个选举配置必须包含 18 条规则")
                if any(r.get("status") not in RULE_STATUSES for r in config["rules"]):
                    raise ValueError("规则状态必须是 required、optional 或 ignored")
            if not any(c["enabled"] for c in configs):
                raise ValueError("至少启用一个评分规则选举配置")
            automation = items.get("automation", {})
            if not automation:
                automation = {"enabled": False, "threshold_percent": -1.0, "config_key": "A"}
            if not isinstance(automation, dict) or not isinstance(automation.get("enabled"), bool) or automation.get("config_key") not in CONFIG_KEYS:
                raise ValueError("自动选举配置无效")
            try:
                threshold = float(automation.get("threshold_percent"))
            except (TypeError, ValueError) as exc:
                raise ValueError("自动选举阈值必须是数字") from exc
            if not -100 <= threshold <= 100:
                raise ValueError("自动选举阈值必须在 -100 到 100 之间")
            items = dict(items)
            items["automation"] = {"enabled": automation["enabled"], "threshold_percent": threshold, "config_key": automation["config_key"]}
            db.execute("INSERT OR REPLACE INTO backtest_election_settings VALUES(1,?)", (json.dumps(items, ensure_ascii=False, sort_keys=True),))
        row = db.execute("SELECT config_json FROM backtest_election_settings WHERE id=1").fetchone()
    return json.loads(row[0]) if row else get_rule_election_settings(db_config.CONFIG_DB_PATH)


def validate_weights(items):
    if not isinstance(items, list) or len(items) != len(RULE_SCORE_NAMES):
        raise ValueError("请完整填写 18 条规则")
    weights = {}
    for item in items:
        if not isinstance(item, dict):
            raise ValueError("规则格式错误")
        key, weight = item.get("rule_id"), item.get("weight")
        if type(key) is not int or key not in RULE_SCORE_NAMES or key in weights:
            raise ValueError("规则编号无效或重复")
        if type(weight) is not int or not 0 <= weight <= RULE_SCORE_WEIGHT_MAX:
            raise ValueError("命中分值必须为 0–100 的整数")
        weights[key] = weight
    return weights


def configured_rules(items=None):
    with _config_connection() as db:
        if items is not None:
            weights = validate_weights(items)
            db.executemany("INSERT OR REPLACE INTO backtest_hit_scores VALUES (?, ?)", weights.items())
        saved = dict(db.execute("SELECT rule_id, weight FROM backtest_hit_scores"))
    defaults = load_rule_score_weights()
    return [dict(rule_id=i, name=name, default_score=defaults[i], weight=saved.get(i, defaults[i]))
            for i, name in RULE_SCORE_NAMES.items()]


def dynamic_settings(items=None):
    with _config_connection() as db:
        if items is not None:
            required=set(DYNAMIC_DEFAULTS); 
            if set(items)!=required: raise ValueError("动态开仓门槛配置不完整")
            if not (1<=int(items['window_hours'])<=168 and 0<=int(items['restricted_score_floor'])<int(items['unrestricted_score'])<=100 and 0<=int(items['min_open_total_score'])<=100): raise ValueError("动态开仓门槛配置无效")
            db.execute("INSERT OR REPLACE INTO backtest_dynamic_open_threshold VALUES(1,?,?,?,?)", tuple(int(items[k]) for k in DYNAMIC_DEFAULTS))
        row=db.execute("SELECT window_hours,unrestricted_score,restricted_score_floor,min_open_total_score FROM backtest_dynamic_open_threshold WHERE id=1").fetchone()
    values=dict(zip(DYNAMIC_DEFAULTS,row)) if row else dict(DYNAMIC_DEFAULTS)
    return values

def run_backtest(start_ts: int, end_ts: int, weights: dict[int, int]) -> dict:
    if end_ts <= start_ts or end_ts - start_ts > 10 * 86400000:
        raise ValueError("回测区间必须大于零且不超过 10 天")
    if end_ts > int(time.time() * 1000):
        raise ValueError("回测结束时间不能晚于当前时间")
    source = Path(db_config.SCORING_DB_PATH).resolve().as_uri() + "?mode=ro"
    Path(BACKTEST_DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    election_snapshot = election_settings()
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as out, out, closing(sqlite3.connect(source, uri=True)) as src:
        out.execute('CREATE TABLE IF NOT EXISTS backtest_runs (id INTEGER PRIMARY KEY, started_at INTEGER, start_ts INTEGER, end_ts INTEGER, weights_json TEXT NOT NULL, election_config_json TEXT, openable_settings_json TEXT)')
        run_columns = {row[1] for row in out.execute('PRAGMA table_info(backtest_runs)')}
        if 'election_config_json' not in run_columns:
            out.execute('ALTER TABLE backtest_runs ADD COLUMN election_config_json TEXT')
        if 'openable_settings_json' not in run_columns:
            out.execute('ALTER TABLE backtest_runs ADD COLUMN openable_settings_json TEXT')
        out.execute('CREATE TABLE IF NOT EXISTS backtest_signals (run_id INTEGER, decision_round_ts INTEGER, symbol TEXT, raw_total_score INTEGER, weighted_total_score REAL, is_open_signal INTEGER, PRIMARY KEY(run_id,decision_round_ts,symbol))')
        signal_columns = {row[1] for row in out.execute('PRAGMA table_info(backtest_signals)')}
        for name, definition in (("rule10_er", "REAL"), ("rule10_source_ts", "INTEGER"), ("rule10_score", "INTEGER")):
            if name not in signal_columns:
                out.execute(f'ALTER TABLE backtest_signals ADD COLUMN {name} {definition}')
        out.execute('CREATE TABLE IF NOT EXISTS backtest_entry_signals (run_id INTEGER,decision_round_ts INTEGER,symbol TEXT,weighted_total_score REAL,is_openable INTEGER,rejection_reason TEXT,PRIMARY KEY(run_id,decision_round_ts,symbol))')
        out.execute('CREATE INDEX IF NOT EXISTS idx_backtest_signals_run_round ON backtest_signals(run_id, decision_round_ts, weighted_total_score DESC)')
        out.execute('CREATE INDEX IF NOT EXISTS idx_backtest_entry_run_round ON backtest_entry_signals(run_id, decision_round_ts, weighted_total_score DESC)')
        out.execute('DELETE FROM backtest_entry_signals'); out.execute('DELETE FROM backtest_signals'); out.execute('DELETE FROM backtest_runs')
        openable_snapshot = openable_settings()
        run_id=out.execute('INSERT INTO backtest_runs (started_at,start_ts,end_ts,weights_json,election_config_json,openable_settings_json) VALUES(?,?,?,?,?,?)',(int(time.time()*1000),start_ts,end_ts,json.dumps({"mode": "nonzero_hit_v1", "scores": weights}, sort_keys=True),json.dumps(election_snapshot, sort_keys=True),json.dumps(openable_snapshot, ensure_ascii=False, sort_keys=True))).lastrowid
        cols=', '.join(f'rule{i}_score' for i in range(1,19))
        signals = 0
        cache_exists = src.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='rule10_er_cache'").fetchone()
        er_join = "LEFT JOIN rule10_er_cache AS e ON e.symbol=t.symbol AND e.decision_round_ts=t.decision_round_ts" if cache_exists else ""
        er_column = "e.er AS rule10_er" if cache_exists else "NULL AS rule10_er"
        rows=src.execute(f'''SELECT t.symbol,t.decision_round_ts,t.total_score,{cols},{er_column}
            FROM symbol_total_scores AS t {er_join}
            WHERE t.decision_round_ts BETWEEN ? AND ?
            ORDER BY t.decision_round_ts,t.total_score DESC,t.symbol''',(start_ts,end_ts))
        signal_values = []
        for row in rows:
            # Historical zero cannot distinguish a miss from a zero-point hit.
            values = list(row[3:21])
            er_score = 5 if row[21] is not None and float(row[21]) >= 0.7 else 0
            values[9] = er_score
            score = sum(weights[i] for i, value in enumerate(values, 1)
                        if value is not None and value != 0)
            signals += int(score > 0)
            signal_values.append((run_id,row[1],row[0],row[2],score,int(score>0),row[21],row[1],er_score))
        out.executemany('INSERT INTO backtest_signals (run_id,decision_round_ts,symbol,raw_total_score,weighted_total_score,is_open_signal,rule10_er,rule10_source_ts,rule10_score) VALUES(?,?,?,?,?,?,?,?,?)', signal_values)
    return {'run_id':run_id,'signals':signals,'start_ts':start_ts,'end_ts':end_ts}
def latest_results(run_id:int)->list[dict]:
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as conn:
        conn.row_factory=sqlite3.Row
        return [dict(r) for r in conn.execute('SELECT * FROM backtest_signals WHERE run_id=? ORDER BY decision_round_ts,weighted_total_score DESC',(run_id,))]


def dynamic_threshold_results(run_id: int) -> list[dict]:
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as conn:
        conn.row_factory = sqlite3.Row
        table = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='backtest_dynamic_threshold_rounds'").fetchone()
        if table is None:
            return []
        return [dict(r) for r in conn.execute(
            'SELECT * FROM backtest_dynamic_threshold_rounds WHERE run_id=? ORDER BY decision_round_ts',
            (run_id,))]


def build_backtest_response(run_id: int) -> dict:
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as db:
        db.row_factory = sqlite3.Row
        run = db.execute("SELECT * FROM backtest_runs WHERE id=?", (run_id,)).fetchone()
        if run is None:
            return {}
        result = dict(run)
        result["rows"] = [dict(r) for r in db.execute("SELECT decision_round_ts,COUNT(*) AS signal_count,MAX(weighted_total_score) AS highest_weighted_score FROM backtest_signals WHERE run_id=? GROUP BY decision_round_ts ORDER BY decision_round_ts", (run_id,))]
        result["entry_rows"] = [dict(r) for r in db.execute("SELECT * FROM backtest_entry_signals WHERE run_id=? AND is_openable=1 ORDER BY decision_round_ts,weighted_total_score DESC", (run_id,))]
        status_rows = db.execute("SELECT decision_round_ts,market_filter_available,market_filter_allow_new_positions,market_filter_reason FROM backtest_entry_signals WHERE run_id=? GROUP BY decision_round_ts", (run_id,)).fetchall()
        status = {int(r[0]): dict(market_filter_available=bool(r[1]), market_filter_allow_new_positions=bool(r[2]), market_filter_reason=r[3]) for r in status_rows}
        for row in result["rows"]:
            row.update(status.get(int(row["decision_round_ts"]), {"market_filter_available": False, "market_filter_allow_new_positions": False, "market_filter_reason": "market_filter_result_missing"}))
        result["dynamic_threshold_rounds"] = [dict(r) for r in db.execute("SELECT * FROM backtest_dynamic_threshold_rounds WHERE run_id=? ORDER BY decision_round_ts", (run_id,))]
        result["run_id"] = result.pop("id")
        return result

def backtest_round_details(run_id: int, round_ts: int) -> dict:
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as db:
        db.row_factory = sqlite3.Row
        run = db.execute("SELECT weights_json FROM backtest_runs WHERE id=?", (run_id,)).fetchone()
        snapshot = json.loads(run[0]) if run and run[0] else {}
        configured_weights = {int(k): int(v) for k, v in snapshot.get("scores", {}).items()}
        rows = [dict(r) for r in db.execute("SELECT * FROM backtest_signals WHERE run_id=? AND decision_round_ts=? ORDER BY weighted_total_score DESC,symbol", (run_id, round_ts))]
        source = Path(db_config.SCORING_DB_PATH).resolve().as_uri() + "?mode=ro"
        symbols = [r["symbol"] for r in rows]
        scores = {}
        er_values = {}
        if symbols:
            marks = ",".join("?" for _ in symbols)
            cols = ",".join(f"rule{i}_score" for i in range(1, 19))
            with closing(sqlite3.connect(source, uri=True)) as src:
                scores = {str(r[0]): r[1:] for r in src.execute(f"SELECT symbol,{cols} FROM symbol_total_scores WHERE decision_round_ts=? AND symbol IN ({marks})", [round_ts, *symbols]).fetchall()}
                cache = src.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='rule10_er_cache'").fetchone()
                if cache:
                    er_values = {str(r[0]): r[1] for r in src.execute(f"SELECT symbol,er FROM rule10_er_cache WHERE decision_round_ts=? AND symbol IN ({marks})", [round_ts, *symbols]).fetchall()}
        for row in rows:
            values = scores.get(str(row["symbol"]), ())
            for index in range(1, 19):
                raw_score = values[index - 1] if len(values) >= index else None
                if index == 10 and str(row["symbol"]) in er_values:
                    raw_score = 5 if er_values[str(row["symbol"])] is not None and float(er_values[str(row["symbol"])]) >= 0.7 else 0
                # Detail rows show the score used by this backtest snapshot,
                # rather than the production rule's historical point value.
                row[f"rule{index}_score"] = (
                    configured_weights[index] if raw_score not in (None, 0) and index in configured_weights
                    else 0 if raw_score is not None else None
                )
            if row.get("rule10_score") is not None:
                row["rule10_score"] = int(row["rule10_score"])
        entries = [dict(r) for r in db.execute("SELECT * FROM backtest_entry_signals WHERE run_id=? AND decision_round_ts=? ORDER BY weighted_total_score DESC,symbol", (run_id, round_ts))]
        return {"rows": rows, "entry_rows": entries}

def latest_run() -> dict | None:
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as db:
        db.row_factory = sqlite3.Row
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='backtest_runs'").fetchone():
            return None
        run = db.execute('SELECT * FROM backtest_runs ORDER BY id DESC LIMIT 1').fetchone()
        if run is None: return None
        result = dict(run); result['rows'] = latest_results(result['id'])
        result['entry_rows'] = [dict(r) for r in db.execute('SELECT * FROM backtest_entry_signals WHERE run_id=? ORDER BY decision_round_ts,weighted_total_score DESC',(result['id'],))]
        table = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='backtest_dynamic_threshold_rounds'").fetchone()
        result['dynamic_threshold_rounds'] = ([dict(r) for r in db.execute('SELECT * FROM backtest_dynamic_threshold_rounds WHERE run_id=? ORDER BY decision_round_ts',(result['id'],))] if table else [])
        result['run_id'] = result.pop('id')
        return result

def _ensure_entry_schema(db):
    db.execute("CREATE TABLE IF NOT EXISTS backtest_entry_signals (run_id INTEGER, decision_round_ts INTEGER, symbol TEXT, weighted_total_score REAL, is_openable INTEGER, rejection_reason TEXT, PRIMARY KEY(run_id, decision_round_ts, symbol))")
    columns = {row[1] for row in db.execute("PRAGMA table_info(backtest_entry_signals)")}
    for name, definition in (("market_filter_available", "INTEGER NOT NULL DEFAULT 0"), ("market_filter_allow_new_positions", "INTEGER NOT NULL DEFAULT 0"), ("market_filter_reason", "TEXT NOT NULL DEFAULT ''"), ("dynamic_threshold", "INTEGER"), ("dynamic_allow_new_positions", "INTEGER NOT NULL DEFAULT 0"), ("dynamic_policy", "TEXT NOT NULL DEFAULT ''"), ("dynamic_reason", "TEXT NOT NULL DEFAULT ''"), ("score_band", "TEXT"), ("stop_loss_distance_ratio", "REAL"), ("distance_threshold", "REAL"), ("distance_tier", "TEXT"), ("opening_leverage", "TEXT"), ("previous_total_score", "REAL"), ("previous_score_band", "TEXT")):
        if name not in columns:
            db.execute(f"ALTER TABLE backtest_entry_signals ADD COLUMN {name} {definition}")


def _ensure_dynamic_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS backtest_dynamic_threshold_rounds (
        run_id INTEGER NOT NULL, decision_round_ts INTEGER NOT NULL,
        window_start_ts INTEGER NOT NULL, window_end_ts INTEGER NOT NULL,
        highest_total_score REAL, highest_symbol TEXT, highest_score_round_ts INTEGER,
        min_open_total_score INTEGER, allow_new_positions INTEGER NOT NULL,
        policy TEXT NOT NULL, reason TEXT NOT NULL,
        PRIMARY KEY(run_id, decision_round_ts))""")


def _calculate_dynamic_rounds(db, run_id: int, rows: list[tuple], settings: dict) -> dict[int, dict]:
    _ensure_dynamic_schema(db)
    window_ms = int(settings["window_hours"]) * 60 * 60_000
    grouped = {}
    for ts, _symbol, score in rows:
        grouped.setdefault(int(ts), []).append(float(score))
    results = {}
    ordered = sorted((int(ts), float(score), str(symbol)) for ts, symbol, score in rows)
    heap = []
    cursor = 0
    expiry_cursor = 0
    active = set()
    for ts in sorted(grouped):
        start = ts - window_ms
        while cursor < len(ordered) and ordered[cursor][0] <= ts:
            item = ordered[cursor]
            active.add(cursor)
            heapq.heappush(heap, (-item[1], -item[0], item[2], cursor))
            cursor += 1
        while expiry_cursor < cursor and ordered[expiry_cursor][0] <= start:
            active.discard(expiry_cursor)
            expiry_cursor += 1
        while heap and (heap[0][3] not in active):
            heapq.heappop(heap)
        row = ordered[heap[0][3]] if heap else None
        highest = row[1] if row else None
        if highest is None:
            threshold, allow, policy = None, False, "no_new_positions"
            reason = f"no_scores_in_last_{settings['window_hours']}h"
        elif highest >= settings["unrestricted_score"]:
            threshold, allow, policy = None, True, "no_min_open_threshold"
            reason = f"highest_score_gte_{settings['unrestricted_score']}"
        elif highest >= settings["restricted_score_floor"]:
            threshold, allow, policy = settings["min_open_total_score"], True, "trend_standard_or_above_only"
            reason = f"highest_score_{settings['restricted_score_floor']}_to_{settings['unrestricted_score'] - 1}"
        else:
            threshold, allow, policy = None, False, "no_new_positions"
            reason = f"highest_score_lt_{settings['restricted_score_floor']}"
        result = {"window_start_ts": start, "window_end_ts": ts, "highest_total_score": highest,
                  "highest_symbol": row[2] if row else None, "highest_score_round_ts": row[0] if row else None,
                  "min_open_total_score": threshold, "allow_new_positions": allow,
                  "policy": policy, "reason": reason}
        results[ts] = result
        db.execute("""INSERT OR REPLACE INTO backtest_dynamic_threshold_rounds
            (run_id,decision_round_ts,window_start_ts,window_end_ts,highest_total_score,highest_symbol,
             highest_score_round_ts,min_open_total_score,allow_new_positions,policy,reason)
            VALUES(?,?,?,?,?,?,?,?,?,?,?)""", (run_id, ts, start, ts, highest, result["highest_symbol"],
            result["highest_score_round_ts"], threshold, int(allow), policy, reason))
    return results


def _evaluate_election(election: dict, rule_scores: dict[int, int | float | None], market_delta=None) -> dict:
    effective = apply_automation(election, None if market_delta is None else float(market_delta) * 100)
    results = []
    for config in effective.get("configurations", []):
        if not config.get("enabled"):
            continue
        required = [r["rule_id"] for r in config.get("rules", []) if r.get("status") == "required"]
        optional = [r["rule_id"] for r in config.get("rules", []) if r.get("status") == "optional"]
        missing = [rule_id for rule_id in required if not rule_scores.get(rule_id)]
        optional_hits = sum(bool(rule_scores.get(rule_id)) for rule_id in optional)
        qualified = not missing and optional_hits >= int(config.get("optional_min", 0))
        results.append({"key": config.get("key", ""), "qualified": qualified,
                        "missing_required_rules": missing, "optional_hits": optional_hits,
                        "optional_min": int(config.get("optional_min", 0))})
    qualified = (all(item["qualified"] for item in results)
                 if effective.get("combination_mode") == "all"
                 else any(item["qualified"] for item in results))
    if not results:
        qualified = False
    return {"qualified": qualified, "configurations": results,
            "automation_triggered": bool(effective.get("automation_triggered", False)),
            "effective_configurations": [c["key"] for c in effective.get("configurations", []) if c.get("enabled")],
            "reason": "" if qualified else "scoring_rule_election_not_satisfied"}

def _evaluate_distance(score, ratio, settings):
    band = next((b for b in settings["bands"] if int(b["lower"]) <= score <= int(b["upper"])), None)
    if band is None:
        return {"qualified": False, "score_band": "NA", "distance_threshold": None, "distance_tier": "NA", "opening_leverage": "NA", "reason": "total_score_not_in_openable_distance_band"}
    ratio = None if ratio is None else float(ratio)
    minimum = float(settings.get("tier_min_percent", 0)) / 100
    threshold = float(band["distance_threshold_percent"]) / 100
    tier = "NA" if ratio is None or ratio <= 0 else ("A档" if ratio <= float(settings["tier_max_percent"]["A档"])/100 else "B档" if ratio <= float(settings["tier_max_percent"]["B档"])/100 else "C档" if ratio <= float(settings["tier_max_percent"]["C档"])/100 else "D档")
    qualified = ratio is not None and minimum < ratio <= threshold
    reason = "" if qualified else "rule18_distance_ratio_missing" if ratio is None else "zero_distance_ratio_not_openable" if ratio <= 0 else "stop_loss_distance_not_qualified"
    leverage = band.get("leverages", {}).get(tier, "NA")
    return {"qualified": qualified, "score_band": band["label"], "distance_threshold": threshold, "distance_tier": tier, "opening_leverage": leverage, "stop_loss_distance_ratio": ratio, "reason": reason}

def _score_band(score, settings):
    if score is None:
        return "NA"
    band = next((b for b in settings["bands"] if int(b["lower"]) <= int(score) <= int(b["upper"])), None)
    return band["label"] if band else "NA"

def _previous_band_is_lower(previous_score, current_score, settings):
    previous = _score_band(previous_score, settings)
    current = _score_band(current_score, settings)
    labels = [b["label"] for b in settings["bands"]]
    return previous in labels and current in labels and labels.index(previous) < labels.index(current), previous, current

def run_entry_backtest(run_id:int)->list[dict]:
    settings = dynamic_settings()
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as db, closing(sqlite3.connect(Path(db_config.SCORING_DB_PATH).resolve().as_uri()+'?mode=ro',uri=True)) as src, closing(sqlite3.connect(Path(db_config.MARKET_DB_PATH).resolve().as_uri()+'?mode=ro',uri=True)) as market:
        run = db.execute('SELECT election_config_json,openable_settings_json FROM backtest_runs WHERE id=?',(run_id,)).fetchone()
        election = json.loads(run[0]) if run and run[0] else election_settings()
        distance_settings = json.loads(run[1]) if run and run[1] else openable_settings()
        rows=db.execute('SELECT decision_round_ts,symbol,weighted_total_score FROM backtest_signals WHERE run_id=?',(run_id,)).fetchall(); result=[]
        dynamic_rounds = _calculate_dynamic_rounds(db, run_id, rows, settings)
        timestamps = sorted({int(row[0]) for row in rows})
        symbols = sorted({str(row[1]) for row in rows})
        market_rows = {}
        if timestamps:
            placeholders = ",".join("?" for _ in timestamps)
            market_rows = {int(row[0]): row for row in market.execute(
                f"SELECT decision_round_ts,allow_new_positions,reason,allusdt_24h_delta FROM market_filter_rounds WHERE decision_round_ts IN ({placeholders})",
                timestamps).fetchall()}
        score_rows = {}
        if timestamps and symbols:
            ts_placeholders = ",".join("?" for _ in timestamps)
            symbol_placeholders = ",".join("?" for _ in symbols)
            score_columns = ",".join(f"rule{i}_score" for i in range(1, 19))
            score_rows = {(int(row[0]), str(row[1])): row[2:] for row in src.execute(
                f"SELECT decision_round_ts,symbol,{score_columns} FROM symbol_total_scores "
                f"WHERE decision_round_ts IN ({ts_placeholders}) AND symbol IN ({symbol_placeholders})",
                [*timestamps, *symbols]).fetchall()}
        abnormal_keys = set()
        cooldown_keys = set()
        distance_rows = {}
        previous_scores = {}
        election_rounds = {}
        if timestamps and symbols:
            placeholders_ts = ",".join("?" for _ in timestamps)
            placeholders_symbol = ",".join("?" for _ in symbols)
            params = [*timestamps, *symbols]
            abnormal_keys = {(int(row[0]), str(row[1])) for row in src.execute(
                f"SELECT decision_round_ts,symbol FROM abnormal_wick_events WHERE decision_round_ts IN ({placeholders_ts}) AND symbol IN ({placeholders_symbol})",
                params).fetchall()}
            cooldown_keys = {(int(row[0]), str(row[1])) for row in src.execute(
                f"SELECT decision_round_ts,symbol FROM current_round_cooldown_symbols WHERE decision_round_ts IN ({placeholders_ts}) AND symbol IN ({placeholders_symbol})",
                params).fetchall()}
            distance_rows = {(int(row[0]), str(row[1])): row[2] for row in src.execute(
                f"SELECT decision_round_ts,symbol,stop_loss_distance_ratio FROM symbol_scores_structural_stop_loss_distance WHERE decision_round_ts IN ({placeholders_ts}) AND symbol IN ({placeholders_symbol})", params).fetchall()}
            previous_rows = src.execute(
                f"SELECT t.symbol,t.decision_round_ts,t.total_score FROM symbol_total_scores t "
                f"JOIN (SELECT symbol,MAX(decision_round_ts) AS decision_round_ts FROM symbol_total_scores "
                f"WHERE decision_round_ts < ? AND symbol IN ({placeholders_symbol}) GROUP BY symbol) p "
                f"ON p.symbol=t.symbol AND p.decision_round_ts=t.decision_round_ts",
                [min(timestamps), *symbols]).fetchall()
            previous_scores = {str(row[0]): (int(row[1]), int(row[2])) for row in previous_rows}
        for ts,symbol,score in rows:
            score_values = score_rows.get((int(ts), str(symbol)))
            rule_scores = {i: score_values[i-1] for i in range(1,19)} if score_values else {}
            market_row = market_rows.get(int(ts))
            election_key = int(ts)
            election_result = election_rounds.get(election_key)
            if election_result is None:
                election_result = {"market_delta": market_row[3] if market_row else None}
                election_rounds[election_key] = election_result
            election_result = _evaluate_election(election, rule_scores, election_result["market_delta"])
            dynamic_result = dynamic_rounds[ts]
            distance_result = _evaluate_distance(float(score), distance_rows.get((int(ts), str(symbol))), distance_settings)
            prior_row = previous_scores.get(str(symbol))
            prior = prior_row[1] if prior_row and prior_row[0] < int(ts) else None
            previous_lower, previous_band, current_band = _previous_band_is_lower(prior, score, distance_settings)
            abnormal=(int(ts), str(symbol)) in abnormal_keys
            cooldown=(int(ts), str(symbol)) in cooldown_keys
            market_ok=market_row is not None and bool(market_row[1])
            threshold_ok = dynamic_result['min_open_total_score'] is None or score >= dynamic_result['min_open_total_score']
            ok=dynamic_result['allow_new_positions'] and threshold_ok and election_result['qualified'] and market_ok and not abnormal and not cooldown and distance_result['qualified'] and not previous_lower
            reason = '' if ok else 'dynamic_threshold_no_new_positions' if not dynamic_result['allow_new_positions'] else 'scoring_rule_election_not_satisfied' if not election_result['qualified'] else 'market_filter_missing_or_blocked' if not market_ok else 'score_below_threshold' if not threshold_ok else 'abnormal_wick' if abnormal else 'cooldown' if cooldown else 'previous_score_band_lower_than_current' if previous_lower else distance_result['reason']
            if not ok and distance_result['reason'] and reason == '': reason = distance_result['reason']
            result.append({'decision_round_ts':ts,'symbol':symbol,'weighted_total_score':score,'is_openable':ok,'rejection_reason':reason, 'election_result': election_result, 'distance_result': distance_result, 'previous_total_score': prior, 'previous_score_band': previous_band, 'previous_score_band_lower': previous_lower, 'dynamic_threshold': dynamic_result['min_open_total_score'], 'dynamic_allow_new_positions': dynamic_result['allow_new_positions'], 'dynamic_policy': dynamic_result['policy'], 'dynamic_reason': dynamic_result['reason'], 'market_filter_available':market_row is not None, 'market_filter_allow_new_positions':bool(market_row[1]) if market_row else False, 'market_filter_reason':market_row[2] if market_row else 'market_filter_result_missing'})
            previous_scores[str(symbol)] = (int(ts), int(score))
        _ensure_entry_schema(db)
        columns = {row[1] for row in db.execute('PRAGMA table_info(backtest_entry_signals)')}
        if 'election_result_json' not in columns:
            db.execute("ALTER TABLE backtest_entry_signals ADD COLUMN election_result_json TEXT NOT NULL DEFAULT '{}' ")
        db.executemany('INSERT OR REPLACE INTO backtest_entry_signals (run_id,decision_round_ts,symbol,weighted_total_score,is_openable,rejection_reason,market_filter_available,market_filter_allow_new_positions,market_filter_reason,election_result_json,dynamic_threshold,dynamic_allow_new_positions,dynamic_policy,dynamic_reason,score_band,stop_loss_distance_ratio,distance_threshold,distance_tier,opening_leverage,previous_total_score,previous_score_band) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',[(run_id,r['decision_round_ts'],r['symbol'],r['weighted_total_score'],int(r['is_openable']),r['rejection_reason'],int(r['market_filter_available']),int(r['market_filter_allow_new_positions']),r['market_filter_reason'],json.dumps(r['election_result'], sort_keys=True),r['dynamic_threshold'],int(r['dynamic_allow_new_positions']),r['dynamic_policy'],r['dynamic_reason'],r['distance_result'].get('score_band'),r['distance_result'].get('stop_loss_distance_ratio'),r['distance_result'].get('distance_threshold'),r['distance_result'].get('distance_tier'),r['distance_result'].get('opening_leverage'),r['previous_total_score'],r['previous_score_band']) for r in result]); db.commit()
    return result
