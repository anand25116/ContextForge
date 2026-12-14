from datetime import UTC, datetime

from contextforge.cli import build_parser
from contextforge.db import schema_files


def test_simulate_arguments() -> None:
    args = build_parser().parse_args(
        ["simulate", "--fast", "--until", "2017-06-01", "--max-events", "10"]
    )
    assert args.fast is True
    assert args.until == datetime(2017, 6, 1, tzinfo=UTC)
    assert args.max_events == 10


def test_schema_files_are_bundled_in_order() -> None:
    names = [name for name, _ in schema_files()]
    assert names == sorted(names)
    assert names[0] == "001_schemas.sql"
    assert len(names) >= 4
