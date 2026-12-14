import os
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest

from contextforge.db import connect, init_db
from contextforge.ingest.load import load_olist, seed_shop_reference_data
from contextforge.ingest.sample import generate_sample

# A separate variable from DATABASE_URL on purpose: these tests drop and recreate schemas.
TEST_DB_ENV = "CONTEXTFORGE_TEST_DATABASE_URL"


@pytest.fixture(scope="session")
def database_url() -> str:
    url = os.environ.get(TEST_DB_ENV)
    if not url:
        pytest.skip(f"set {TEST_DB_ENV} to run integration tests (they wipe that database)")
    return url


@pytest.fixture(scope="session")
def sample_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("olist")
    generate_sample(path, n_orders=300, seed=11)
    return path


@pytest.fixture
def conn(database_url: str, sample_dir: Path) -> Iterator[psycopg.Connection]:
    """A freshly built database with the sample dataset loaded."""
    with connect(database_url) as c:
        c.execute("DROP PUBLICATION IF EXISTS contextforge_cdc")
        c.execute("DROP SCHEMA IF EXISTS olist_source, shop, sim CASCADE")
        init_db(c)
        load_olist(c, sample_dir)
        seed_shop_reference_data(c)
        yield c
