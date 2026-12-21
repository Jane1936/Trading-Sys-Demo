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
    assert len(rules) == 18 and all(r["weight"] == 1 for r in rules)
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
    for multiplier in (0, 3):
        weights[1] = multiplier
        result = bt.run_backtest(1, 900000, weights)
        assert result["signals"] == int(multiplier > 0)
        assert bt.latest_results(result["run_id"])[0]["weighted_total_score"] == 4 * multiplier
    assert bt.configured_rules() == rules
