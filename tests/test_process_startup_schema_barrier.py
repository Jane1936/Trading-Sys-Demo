from pathlib import Path
import re

import app as worker_app
import web_app


def test_web_factory_runs_read_only_schema_check(monkeypatch):
    calls = []
    monkeypatch.setattr(worker_app, "verify_worker_databases_read_only", lambda: calls.append("read_only"))

    created_app = web_app.create_app()

    assert created_app is web_app.app
    assert calls == ["read_only"]


def test_deployed_web_process_uses_schema_barrier_factory():
    entrypoint = Path("docker_entrypoint.sh").read_text(encoding="utf-8")

    assert "web_app:create_app()" in entrypoint
    assert "initialize_web_databases_once" in entrypoint


def test_web_initialization_excludes_trading_databases():
    assert worker_app.WEB_DATABASE_PATHS == (
        worker_app.db_config.BASE_DB_PATH,
        worker_app.db_config.BASE_DATA_CORE_DB_PATH,
        worker_app.db_config.CONFIG_DB_PATH,
        worker_app.db_config.SCORING_DB_PATH,
        worker_app.db_config.MARKET_DB_PATH,
        worker_app.db_config.ALPHA_DB_PATH,
    )


def test_web_read_only_verification_uses_web_database_paths(monkeypatch):
    checked = []
    monkeypatch.setattr(worker_app, "verify_database_schema", lambda path, **kwargs: checked.append((path, kwargs)))
    worker_app.verify_worker_databases_read_only()
    assert [path for path, _ in checked] == list(worker_app.WEB_DATABASE_PATHS)
    assert all(kwargs == {"read_only": True} for _, kwargs in checked)


def test_schema_initializers_use_shared_lock(monkeypatch):
    calls = []

    class Lock:
        def __enter__(self):
            calls.append("enter")
        def __exit__(self, *args):
            calls.append("exit")

    monkeypatch.setattr(worker_app.db_config, "sqlite_access_lock", lambda *args, **kwargs: Lock())
    monkeypatch.setattr(worker_app, "check_worker_databases", lambda **kwargs: None)
    monkeypatch.setattr(worker_app, "_initialize_databases", lambda *args: None)
    worker_app.initialize_worker_databases()
    worker_app.initialize_web_databases_once()
    assert calls == ["enter", "exit", "enter", "exit"]


def test_worker_initialization_does_not_run_integrity_scan(monkeypatch):
    calls = []
    monkeypatch.setattr(worker_app, "check_worker_databases", lambda **kwargs: calls.append(kwargs))
    monkeypatch.setattr(worker_app, "_initialize_databases", lambda *args: None)
    class Lock:
        def __enter__(self): pass
        def __exit__(self, *args): pass
    monkeypatch.setattr(worker_app.db_config, "sqlite_access_lock", lambda *args, **kwargs: Lock())
    worker_app.initialize_worker_databases()
    assert calls == []


def test_standalone_process_entries_use_unified_schema_barrier():
    for entrypoint in ("app.py", "collector.py", "trading_experiment.py"):
        source = Path(entrypoint).read_text(encoding="utf-8")
        main_block = source.rsplit('if __name__ == "__main__":', maxsplit=1)[1]

        assert "initialize_worker_databases()" in main_block


def test_runtime_modules_do_not_defensively_call_self_init_tables():
    runtime_sources = list(Path(".").glob("*.py"))

    offenders = {
        str(path): match.start()
        for path in runtime_sources
        if (match := re.search(r"\bself\.init_tables\(\)", path.read_text(encoding="utf-8")))
    }

    assert offenders == {}
