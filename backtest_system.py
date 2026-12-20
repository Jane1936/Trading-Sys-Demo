from __future__ import annotations
import json, sqlite3, time
from pathlib import Path
import db_config
BACKTEST_DB_PATH=f"{db_config.DATA_DIR}/backtest.db"
def run_backtest(start_ts:int,end_ts:int,weights:dict[int,int])->dict:
    if end_ts<=start_ts or end_ts-start_ts>10*86400000: raise ValueError('回测时间范围必须在1到10天内')
    if end_ts>int(time.time()*1000): raise ValueError('回测结束时间不能晚于当前时间')
    Path(db_config.DATA_DIR).mkdir(parents=True,exist_ok=True)
    with sqlite3.connect(BACKTEST_DB_PATH) as out, sqlite3.connect(db_config.SCORING_DB_PATH) as src:
        out.execute('CREATE TABLE IF NOT EXISTS backtest_runs (id INTEGER PRIMARY KEY, started_at INTEGER, start_ts INTEGER, end_ts INTEGER, weights_json TEXT NOT NULL)')
        out.execute('CREATE TABLE IF NOT EXISTS backtest_signals (run_id INTEGER, decision_round_ts INTEGER, symbol TEXT, raw_total_score INTEGER, weighted_total_score REAL, is_open_signal INTEGER, PRIMARY KEY(run_id,decision_round_ts,symbol))')
        run_id=out.execute('INSERT INTO backtest_runs VALUES(NULL,?,?,?,?)',(int(time.time()*1000),start_ts,end_ts,json.dumps(weights,sort_keys=True))).lastrowid
        cols=', '.join(f'rule{i}_score' for i in range(1,19))
        rows=src.execute(f'SELECT symbol,decision_round_ts,total_score,{cols} FROM symbol_total_scores WHERE decision_round_ts BETWEEN ? AND ? ORDER BY decision_round_ts,total_score DESC,symbol',(start_ts,end_ts)).fetchall()
        for row in rows:
            score=sum(row[3+i]*int(weights.get(i+1,1)) for i in range(18))
            out.execute('INSERT INTO backtest_signals VALUES(?,?,?,?,?,?)',(run_id,row[1],row[0],row[2],score,int(score>0)))
    return {'run_id':run_id,'signals':len(rows),'start_ts':start_ts,'end_ts':end_ts}
def latest_results(run_id:int)->list[dict]:
    with sqlite3.connect(BACKTEST_DB_PATH) as conn:
        conn.row_factory=sqlite3.Row
        return [dict(r) for r in conn.execute('SELECT * FROM backtest_signals WHERE run_id=? ORDER BY decision_round_ts,weighted_total_score DESC',(run_id,))]
