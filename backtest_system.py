from __future__ import annotations
import json
import sqlite3
import time
from contextlib import closing
from scoring_system import RULE_SCORE_NAMES, RULE_SCORE_WEIGHT_MAX, load_rule_score_weights
from pathlib import Path
import db_config
from openable_symbol_settings import get_settings as get_openable_settings
from dynamic_open_threshold import DEFAULT_SETTINGS as DYNAMIC_DEFAULTS
BACKTEST_DB_PATH=f"{db_config.DATA_DIR}/backtest.db"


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
    Path(BACKTEST_DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS backtest_hit_scores (
            rule_id INTEGER PRIMARY KEY, weight INTEGER NOT NULL CHECK(weight BETWEEN 0 AND 100))""")
        if items is not None:
            weights = validate_weights(items)
            db.executemany("INSERT OR REPLACE INTO backtest_hit_scores VALUES (?, ?)", weights.items())
        saved = dict(db.execute("SELECT rule_id, weight FROM backtest_hit_scores"))
    defaults = load_rule_score_weights()
    return [dict(rule_id=i, name=name, default_score=defaults[i], weight=saved.get(i, defaults[i]))
            for i, name in RULE_SCORE_NAMES.items()]


def dynamic_settings(items=None):
    Path(BACKTEST_DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS backtest_dynamic_open_threshold (id INTEGER PRIMARY KEY CHECK(id=1), window_hours INTEGER, unrestricted_score INTEGER, restricted_score_floor INTEGER, min_open_total_score INTEGER)")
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
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as out, out, closing(sqlite3.connect(source, uri=True)) as src:
        out.execute('CREATE TABLE IF NOT EXISTS backtest_runs (id INTEGER PRIMARY KEY, started_at INTEGER, start_ts INTEGER, end_ts INTEGER, weights_json TEXT NOT NULL)')
        out.execute('CREATE TABLE IF NOT EXISTS backtest_signals (run_id INTEGER, decision_round_ts INTEGER, symbol TEXT, raw_total_score INTEGER, weighted_total_score REAL, is_open_signal INTEGER, PRIMARY KEY(run_id,decision_round_ts,symbol))')
        out.execute('CREATE TABLE IF NOT EXISTS backtest_entry_signals (run_id INTEGER,decision_round_ts INTEGER,symbol TEXT,weighted_total_score REAL,is_openable INTEGER,rejection_reason TEXT,PRIMARY KEY(run_id,decision_round_ts,symbol))')
        out.execute('DELETE FROM backtest_entry_signals'); out.execute('DELETE FROM backtest_signals'); out.execute('DELETE FROM backtest_runs')
        run_id=out.execute('INSERT INTO backtest_runs VALUES(NULL,?,?,?,?)',(int(time.time()*1000),start_ts,end_ts,json.dumps({"mode": "nonzero_hit_v1", "scores": weights}, sort_keys=True))).lastrowid
        cols=', '.join(f'rule{i}_score' for i in range(1,19))
        signals = 0
        rows=src.execute(f'SELECT symbol,decision_round_ts,total_score,{cols} FROM symbol_total_scores WHERE decision_round_ts BETWEEN ? AND ? ORDER BY decision_round_ts,total_score DESC,symbol',(start_ts,end_ts))
        for row in rows:
            # Historical zero cannot distinguish a miss from a zero-point hit.
            score = sum(weights[i] for i, value in enumerate(row[3:], 1)
                        if value is not None and value != 0)
            signals += int(score > 0)
            out.execute('INSERT INTO backtest_signals (run_id,decision_round_ts,symbol,raw_total_score,weighted_total_score,is_open_signal) VALUES(?,?,?,?,?,?)',(run_id,row[1],row[0],row[2],score,int(score>0)))
    return {'run_id':run_id,'signals':signals,'start_ts':start_ts,'end_ts':end_ts}
def latest_results(run_id:int)->list[dict]:
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as conn:
        conn.row_factory=sqlite3.Row
        return [dict(r) for r in conn.execute('SELECT * FROM backtest_signals WHERE run_id=? ORDER BY decision_round_ts,weighted_total_score DESC',(run_id,))]

def latest_run() -> dict | None:
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as db:
        db.row_factory = sqlite3.Row
        run = db.execute('SELECT * FROM backtest_runs ORDER BY id DESC LIMIT 1').fetchone()
        if run is None: return None
        result = dict(run); result['rows'] = latest_results(result['id'])
        result['entry_rows'] = [dict(r) for r in db.execute('SELECT * FROM backtest_entry_signals WHERE run_id=? ORDER BY decision_round_ts,weighted_total_score DESC',(result['id'],))]
        result['run_id'] = result.pop('id')
        return result

def _ensure_entry_schema(db):
    db.execute("CREATE TABLE IF NOT EXISTS backtest_entry_signals (run_id INTEGER, decision_round_ts INTEGER, symbol TEXT, weighted_total_score REAL, is_openable INTEGER, rejection_reason TEXT, PRIMARY KEY(run_id, decision_round_ts, symbol))")
    columns = {row[1] for row in db.execute("PRAGMA table_info(backtest_entry_signals)")}
    for name, definition in (("market_filter_available", "INTEGER NOT NULL DEFAULT 0"), ("market_filter_allow_new_positions", "INTEGER NOT NULL DEFAULT 0"), ("market_filter_reason", "TEXT NOT NULL DEFAULT ''")):
        if name not in columns:
            db.execute(f"ALTER TABLE backtest_entry_signals ADD COLUMN {name} {definition}")

def run_entry_backtest(run_id:int)->list[dict]:
    threshold=dynamic_settings()["min_open_total_score"]
    with closing(sqlite3.connect(BACKTEST_DB_PATH)) as db, closing(sqlite3.connect(Path(db_config.SCORING_DB_PATH).resolve().as_uri()+'?mode=ro',uri=True)) as src, closing(sqlite3.connect(Path(db_config.MARKET_DB_PATH).resolve().as_uri()+'?mode=ro',uri=True)) as market:
        rows=db.execute('SELECT decision_round_ts,symbol,weighted_total_score FROM backtest_signals WHERE run_id=?',(run_id,)).fetchall(); result=[]
        market_rows={}
        for ts, *_ in rows:
            market_rows[ts]=market.execute('SELECT allow_new_positions,reason,allusdt_24h_delta FROM market_filter_rounds WHERE decision_round_ts=?',(ts,)).fetchone()
        for ts,symbol,score in rows:
            abnormal=src.execute('SELECT 1 FROM abnormal_wick_events WHERE decision_round_ts=? AND symbol=?',(ts,symbol)).fetchone() is not None
            cooldown=src.execute('SELECT 1 FROM current_round_cooldown_symbols WHERE decision_round_ts=? AND symbol=?',(ts,symbol)).fetchone() is not None
            market_ok=market_rows[ts] is not None and bool(market_rows[ts][0])
            ok=score>=threshold and market_ok and not abnormal and not cooldown
            result.append({'decision_round_ts':ts,'symbol':symbol,'weighted_total_score':score,'is_openable':ok,'rejection_reason':'' if ok else 'market_filter_missing_or_blocked' if not market_ok else 'score_below_threshold' if score<threshold else 'abnormal_wick' if abnormal else 'cooldown', 'market_filter_available':market_rows[ts] is not None, 'market_filter_allow_new_positions':bool(market_rows[ts][0]) if market_rows[ts] else False, 'market_filter_reason':market_rows[ts][1] if market_rows[ts] else 'market_filter_result_missing'})
        _ensure_entry_schema(db)
        db.executemany('INSERT OR REPLACE INTO backtest_entry_signals (run_id,decision_round_ts,symbol,weighted_total_score,is_openable,rejection_reason,market_filter_available,market_filter_allow_new_positions,market_filter_reason) VALUES(?,?,?,?,?,?,?,?,?)',[(run_id,r['decision_round_ts'],r['symbol'],r['weighted_total_score'],int(r['is_openable']),r['rejection_reason'],int(r['market_filter_available']),int(r['market_filter_allow_new_positions']),r['market_filter_reason']) for r in result]); db.commit()
    return result
