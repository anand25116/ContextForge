import zipfile
from pathlib import Path

import pytest

from contextforge.ingest.download import (
    KaggleCredentialsError,
    extract_olist_zip,
    kaggle_credentials,
)
from contextforge.ingest.olist_files import (
    OLIST_TABLES,
    OlistFilesError,
    read_header,
    validate_olist_dir,
)
from contextforge.ingest.sample import generate_sample


def test_sample_matches_olist_layout(tmp_path: Path) -> None:
    generate_sample(tmp_path, n_orders=50)
    found = validate_olist_dir(tmp_path)
    assert set(found) == {spec.table for spec in OLIST_TABLES}


def test_sample_is_deterministic(tmp_path: Path) -> None:
    a = generate_sample(tmp_path / "a", n_orders=30, seed=7)
    b = generate_sample(tmp_path / "b", n_orders=30, seed=7)
    for table in a:
        assert a[table].read_bytes() == b[table].read_bytes()


def test_bom_header_is_handled(tmp_path: Path) -> None:
    files = generate_sample(tmp_path, n_orders=10)
    path = files["product_category_name_translation"]
    assert path.read_bytes().startswith(b"\xef\xbb\xbf")
    assert read_header(path) == ["product_category_name", "product_category_name_english"]


def test_validate_reports_missing_and_wrong_columns(tmp_path: Path) -> None:
    generate_sample(tmp_path, n_orders=10)
    (tmp_path / "olist_sellers_dataset.csv").unlink()
    (tmp_path / "olist_orders_dataset.csv").write_text("order_id,oops\n")
    with pytest.raises(OlistFilesError) as exc:
        validate_olist_dir(tmp_path)
    assert "missing olist_sellers_dataset.csv" in str(exc.value)
    assert "olist_orders_dataset.csv: expected columns" in str(exc.value)


def test_validate_missing_dir(tmp_path: Path) -> None:
    with pytest.raises(OlistFilesError, match="download-olist"):
        validate_olist_dir(tmp_path / "nope")


def test_extract_zip_flattens_and_ignores_unexpected_entries(tmp_path: Path) -> None:
    src = tmp_path / "src"
    generate_sample(src, n_orders=10)
    archive = tmp_path / "olist.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        for f in src.iterdir():
            zf.write(f, f"nested/{f.name}")
        zf.writestr("../../evil.csv", "pwned")
        zf.writestr("README.txt", "ignored")
    out = tmp_path / "out"
    extract_olist_zip(archive, out)
    assert sorted(p.name for p in out.iterdir()) == sorted(s.filename for s in OLIST_TABLES)
    assert not (tmp_path / "evil.csv").exists()
    validate_olist_dir(out)


def test_extract_zip_requires_all_files(tmp_path: Path) -> None:
    archive = tmp_path / "partial.zip"
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr("olist_orders_dataset.csv", "order_id\n")
    with pytest.raises(OlistFilesError, match="missing"):
        extract_olist_zip(archive, tmp_path / "out")


def test_kaggle_credentials_from_env_and_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("KAGGLE_USERNAME", raising=False)
    monkeypatch.delenv("KAGGLE_KEY", raising=False)
    monkeypatch.setenv("KAGGLE_CONFIG_DIR", str(tmp_path))
    with pytest.raises(KaggleCredentialsError):
        kaggle_credentials()
    (tmp_path / "kaggle.json").write_text('{"username": "me", "key": "k1"}')
    assert kaggle_credentials() == ("me", "k1")
    monkeypatch.setenv("KAGGLE_USERNAME", "env-user")
    monkeypatch.setenv("KAGGLE_KEY", "env-key")
    assert kaggle_credentials() == ("env-user", "env-key")
