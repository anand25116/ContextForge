from pathlib import Path

import psycopg
import pytest

from contextforge.cli import main

pytestmark = pytest.mark.integration


def test_cli_end_to_end(
    conn: psycopg.Connection,
    database_url: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db = ["--database-url", database_url]
    data = ["--data-dir", str(tmp_path)]
    assert main([*db, "init-db"]) == 0
    assert main([*db, "generate-sample", *data, "--orders", "40"]) == 0
    assert main([*db, "load-olist", *data]) == 0
    assert main([*db, "simulate", "--reset", "--fast", "--max-events", "25"]) == 0
    assert main([*db, "simulate", "--fast"]) == 0
    assert main([*db, "status"]) == 0
    out = capsys.readouterr().out
    assert "finished=True" in out
    assert "shop.orders" in out
    row = conn.execute("SELECT count(*) FROM shop.orders").fetchone()
    assert row == (40,)


def test_cli_reports_missing_data(database_url: str, tmp_path: Path) -> None:
    assert main(["--database-url", database_url, "load-olist", "--data-dir", str(tmp_path)]) == 1
    assert main(["download-olist", "--zip", str(tmp_path / "missing.zip")]) == 1
