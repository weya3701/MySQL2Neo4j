import os
import shutil

import pytest

from neo4jmodels import cli
from tests.test_config import ROOT


@pytest.fixture
def workdir(tmp_path, monkeypatch, sqlite_env):
    saved = dict(os.environ)
    for key in list(os.environ):
        if key.startswith(("ETLSQL", "neo_", "dbengine", "host", "db", "data_base_model", "formatter_base")):
            monkeypatch.delenv(key, raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "conf").mkdir()
    shutil.copy(ROOT / "yaml" / "demo.yaml", tmp_path / "conf" / "demo.yaml")
    (tmp_path / ".env").write_text(
        f"dbengine=sqlite:///{{db}}\ndb={sqlite_env.db}\ndata_base_model=examples.sql_models\n"
        "neo_token=must-not-be-logged\n",
        encoding="utf-8",
    )
    yield tmp_path
    os.environ.clear()
    os.environ.update(saved)


def test_dry_run_succeeds_and_logs_by_config_stem(workdir):
    assert cli.main(["conf/demo.yaml", "--dry-run", "--batch-size", "2"]) == cli.EXIT_OK
    log = (workdir / "logs" / "demo.log").read_text(encoding="utf-8")
    assert "status=success" in log
    assert "relations[0] 客戶-其他資訊: read=6 filtered=1 skipped=2 written=3" in log
    assert "must-not-be-logged" not in log
    assert not (workdir / "logs" / "demo.checkpoint.json").exists()


def test_config_error_exit_code(workdir):
    (workdir / "bad.yaml").write_text("nodes:\n  - model_name: X\n", encoding="utf-8")
    assert cli.main(["bad.yaml", "--dry-run"]) == cli.EXIT_CONFIG
    assert "merge_keys" in (workdir / "logs" / "bad.log").read_text(encoding="utf-8")


def test_missing_neo4j_settings_is_a_config_error(workdir):
    assert cli.main(["conf/demo.yaml"]) == cli.EXIT_CONFIG
    assert "neo_conn" in (workdir / "logs" / "demo.log").read_text(encoding="utf-8")


def test_bad_batch_size(workdir):
    with pytest.raises(SystemExit):
        cli.main(["conf/demo.yaml", "--batch-size", "0"])


@pytest.mark.parametrize(
    "flags",
    [
        ["--verify", "--dry-run"],
        ["--verify", "--verify-only"],
        ["--verify-only", "--dry-run"],
        ["--max-rejects", "-1"],
    ],
)
def test_invalid_flag_combinations(workdir, flags):
    with pytest.raises(SystemExit):
        cli.main(["conf/demo.yaml", *flags])


@pytest.mark.parametrize(
    "args",
    [
        ["--verify-only", "--sync-deletes"],
        ["--verify-only", "--full"],
        ["--max-delete-ratio", "0"],
        ["--max-delete-ratio", "1.5"],
    ],
)
def test_sync_option_errors(workdir, args):
    with pytest.raises(SystemExit) as exc:
        cli.main(["conf/demo.yaml", *args])
    assert exc.value.code == 2


def test_dry_run_reads_but_does_not_save_watermarks(workdir):
    text = (workdir / "conf" / "demo.yaml").read_text(encoding="utf-8")
    text = text.replace(
        "    merge_keys:\n      - 客戶\n",
        "    incremental:\n      column: updated_at\n    merge_keys:\n      - 客戶\n",
    )
    (workdir / "conf" / "demo.yaml").write_text(text, encoding="utf-8")
    assert cli.main(["conf/demo.yaml", "--dry-run", "--state-dir", "st"]) == cli.EXIT_OK
    log = (workdir / "logs" / "demo.log").read_text(encoding="utf-8")
    assert "full read (no watermark yet)" in log
    assert not (workdir / "st").exists()
