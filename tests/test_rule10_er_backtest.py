import sqlite3

from scoring_system import ScoringSystem


def test_rule10_er_uses_four_closed_15m_candles_and_utc_round(tmp_path):
    path = tmp_path / "scoring.db"
    scoring = ScoringSystem(db_path=str(path))
    scoring.init_table()
    with sqlite3.connect(path) as db:
        db.execute(
            "CREATE TABLE klines_15m (symbol TEXT, open_time INTEGER, close REAL)"
        )
        # The candle at decision_round_ts is still open and must be excluded.
        db.executemany(
            "INSERT INTO klines_15m VALUES ('BTC', ?, ?)",
            [(600_000, 200), (700_000, 110), (800_000, 100),
             (900_000, 90), (1_000_000, 999)],
        )
    with scoring._connect_writer() as db:
        scoring._save_rule10_er_cache(["BTC"], 1_000_000, 1_001_000, db)
        row = db.execute(
            "SELECT c0,c1,c2,c3,er,score FROM rule10_er_cache WHERE symbol='BTC'"
        ).fetchone()
    assert row[:4] == (90.0, 100.0, 110.0, 200.0)
    assert row[4] == (90 - 200) / (10 + 10 + 90)
    assert row[5] == 0


def test_rule10_er_scores_five_when_efficiency_reaches_threshold(tmp_path):
    path = tmp_path / "scoring.db"
    scoring = ScoringSystem(db_path=str(path))
    scoring.init_table()
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE klines_15m (symbol TEXT, open_time INTEGER, close REAL)")
        db.executemany("INSERT INTO klines_15m VALUES ('ETH', ?, ?)",
                       [(i * 900_000, value) for i, value in enumerate((97, 98, 99, 100), 1)])
    with scoring._connect_writer() as db:
        scoring._save_rule10_er_cache(["ETH"], 4_000_000, 1, db)
        assert db.execute("SELECT score FROM rule10_er_cache").fetchone()[0] == 5
