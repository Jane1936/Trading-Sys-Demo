import sqlite3

import pytest
from jinja2 import Environment, FileSystemLoader

import backtest_system as bt


@pytest.fixture
def rules(tmp_path, monkeypatch):
    monkeypatch.setattr(bt, "BACKTEST_DB_PATH", str(tmp_path / "backtest.db"))
    monkeypatch.setattr(bt.db_config, "SCORING_DB_PATH", str(tmp_path / "scores.db"))
    return bt.configured_rules()


def test_round_trip_and_render(rules):
    assert len(rules) == 18
    assert bt.validate_weights(rules) == bt.load_rule_score_weights()
    rules[0]["weight"] = 100
    bt.configured_rules(rules)
    assert bt.configured_rules() == rules
    template = Environment(loader=FileSystemLoader("templates")).get_template("backtest.html")
    html = template.render(rules=rules, url_for=lambda endpoint, **kwargs: endpoint)
    assert html.count("data-rule=") == 18
    assert 'data-rule="1" value="100"' in html


@pytest.mark.parametrize("invalid", [-1, 101, True, 1.2, "1"])
def test_invalid_does_not_overwrite(rules, invalid):
    bt.configured_rules(rules)
    with pytest.raises(ValueError):
        bt.configured_rules([*rules[:-1], dict(rules[-1], weight=invalid)])
    with pytest.raises(ValueError):
        bt.configured_rules(rules[:-1])
    with pytest.raises(ValueError):
        bt.configured_rules([rules[0]] * 18)
    assert bt.configured_rules() == rules


def test_preview_is_isolated(rules):
    with sqlite3.connect(bt.db_config.SCORING_DB_PATH) as db:
        cols = ",".join(f"rule{i}_score" for i in range(1, 19))
        db.execute(f"CREATE TABLE symbol_total_scores(symbol,decision_round_ts,total_score,{cols})")
        db.execute("INSERT INTO symbol_total_scores VALUES('BTC',900000,4,4" + ",0"*17 + ")")
    weights = bt.validate_weights(rules)
    for points in (0, 3):
        weights[1] = points
        result = bt.run_backtest(1, 900000, weights)
        assert result["signals"] == int(points > 0)
        assert bt.latest_results(result["run_id"])[0]["weighted_total_score"] == points
    assert bt.configured_rules() == rules


def test_old_multipliers_are_not_scores(rules):
    with sqlite3.connect(bt.BACKTEST_DB_PATH) as db:
        db.execute("CREATE TABLE backtest_weights(rule_id INTEGER PRIMARY KEY, weight INTEGER)")
        db.execute("INSERT INTO backtest_weights VALUES(1, 99)")
    assert bt.configured_rules() == rules
    bt.configured_rules([dict(r, weight=7) for r in rules])
    with sqlite3.connect(bt.BACKTEST_DB_PATH) as db:
        assert db.execute("SELECT weight FROM backtest_weights").fetchone() == (99,)


def test_nonzero_hits_sum_once(rules):
    with sqlite3.connect(bt.db_config.SCORING_DB_PATH) as db:
        cols = ",".join(f"rule{i}_score" for i in range(1, 19))
        db.execute(f"CREATE TABLE symbol_total_scores(symbol,decision_round_ts,total_score,{cols})")
        db.execute("INSERT INTO symbol_total_scores VALUES('ETH',900000,7,9" + ",0"*16 + ",-2)")
    weights = bt.validate_weights(rules)
    weights[1], weights[18] = 6, 20
    result = bt.run_backtest(1, 900000, weights)
    row = bt.latest_results(result["run_id"])[0]
    assert (row["raw_total_score"], row["weighted_total_score"]) == (7, 26)


def test_run_snapshot_contains_election_settings(rules, monkeypatch, tmp_path):
    settings = {"configurations": [{"key": "A", "enabled": True, "optional_min": 1,
                                    "rules": [{"rule_id": 1, "status": "required"}]}],
                "combination_mode": "any", "automation": {"enabled": False}}
    monkeypatch.setattr(bt, "get_rule_election_settings", lambda _path: settings)
    with sqlite3.connect(bt.db_config.SCORING_DB_PATH) as db:
        cols = ",".join(f"rule{i}_score" for i in range(1, 19))
        db.execute(f"CREATE TABLE symbol_total_scores(symbol,decision_round_ts,total_score,{cols})")
        db.execute("INSERT INTO symbol_total_scores VALUES('BTC',900000,4,4" + ",0"*17 + ")")
    result = bt.run_backtest(1, 900000, bt.validate_weights(rules))
    with sqlite3.connect(bt.BACKTEST_DB_PATH) as db:
        snapshot = db.execute("SELECT election_config_json FROM backtest_runs WHERE id=?", (result["run_id"],)).fetchone()[0]
    assert '"combination_mode": "any"' in snapshot


def test_election_evaluates_required_and_optional_rules():
    election = {"combination_mode": "any", "configurations": [{
        "key": "A", "enabled": True, "optional_min": 1,
        "rules": [{"rule_id": 1, "status": "required"},
                  {"rule_id": 2, "status": "optional"},
                  {"rule_id": 3, "status": "optional"}]}]}
    assert bt._evaluate_election(election, {1: 1, 2: 0, 3: 2})["qualified"] is True
    result = bt._evaluate_election(election, {1: 0, 2: 2, 3: 0})
    assert result["qualified"] is False
    assert result["configurations"][0]["missing_required_rules"] == [1]


def test_config_import_once_and_isolation(tmp_path, monkeypatch):
    import json
    legacy = tmp_path / "backtest.db"
    monkeypatch.setattr(bt, "BACKTEST_DB_PATH", str(legacy))
    election = {"combination_mode": "all", "configurations": [
        {"key": key, "enabled": key == "B", "optional_min": 0,
         "rules": [{"rule_id": i, "status": "required"} for i in range(1, 19)]}
        for key in "ABCDE"
    ]}
    with sqlite3.connect(legacy) as db:
        db.executescript("""
            CREATE TABLE backtest_hit_scores(rule_id, weight);
            INSERT INTO backtest_hit_scores VALUES(1, 49);
            CREATE TABLE backtest_dynamic_open_threshold(id, window_hours, unrestricted_score,
                restricted_score_floor, min_open_total_score);
            INSERT INTO backtest_dynamic_open_threshold VALUES(1, 6, 95, 75, 82);
            CREATE TABLE backtest_election_settings(id, config_json);
            CREATE TABLE backtest_runs(id, election_config_json);
            INSERT INTO backtest_runs VALUES(1, 'snapshot');
        """)
        db.execute("INSERT INTO backtest_election_settings VALUES(1, ?)", (json.dumps(election),))
    original = legacy.read_bytes()
    assert bt.configured_rules()[0]["weight"] == 49
    assert bt.dynamic_settings()["window_hours"] == 6
    assert bt.election_settings() == election
    bt.configured_rules([dict(r, weight=17) for r in bt.configured_rules()])
    bt.dynamic_settings(dict(bt.DYNAMIC_DEFAULTS, window_hours=8))
    bt.election_settings(dict(election, combination_mode="any"))
    assert bt.configured_rules()[0]["weight"] == 17
    assert bt.dynamic_settings()["window_hours"] == 8
    assert bt.election_settings()["combination_mode"] == "any"
    assert legacy.read_bytes() == original
    with sqlite3.connect(tmp_path / "backtest_config.db") as db:
        assert {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")} == set(bt._CONFIG_TABLES)


def test_config_import_rolls_back_and_retries(tmp_path, monkeypatch):
    legacy = tmp_path / "backtest.db"
    monkeypatch.setattr(bt, "BACKTEST_DB_PATH", str(legacy))
    with sqlite3.connect(legacy) as db:
        db.execute("CREATE TABLE backtest_hit_scores(rule_id, weight)")
        db.execute("INSERT INTO backtest_hit_scores VALUES(1, 123)")
    with pytest.raises(sqlite3.IntegrityError):
        bt.configured_rules()
    with sqlite3.connect(tmp_path / "backtest_config.db") as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 0
    with sqlite3.connect(legacy) as db:
        db.execute("UPDATE backtest_hit_scores SET weight=23")
    assert bt.configured_rules()[0]["weight"] == 23


def test_fresh_config_does_not_create_results_database(rules, tmp_path):
    assert (tmp_path / "backtest_config.db").is_file()
    assert not (tmp_path / "backtest.db").exists()
    assert bt.latest_run() is None
