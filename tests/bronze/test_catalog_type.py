"""The catalog switch: JDBC on SQLite locally, the Glue Data Catalog in the cloud (ADR-0030), filesystem for experiments."""

import pytest

from gh_events.bronze.spark import build_session, catalog_type


def test_default_is_the_local_jdbc_catalog(monkeypatch):
    monkeypatch.delenv("GH_CATALOG_TYPE", raising=False)
    assert catalog_type() == "jdbc"


@pytest.mark.parametrize("kind", ["glue", "hadoop"])
def test_other_catalogs_are_accepted(monkeypatch, kind):
    monkeypatch.setenv("GH_CATALOG_TYPE", kind)
    assert catalog_type() == kind


@pytest.mark.parametrize("kind, lakehouse", [("glue", "data/lake/lakehouse"), ("jdbc", "s3://b/lakehouse"),
                                             ("hadoop", "s3://b/lakehouse")])
def test_catalog_and_lakehouse_must_match(monkeypatch, kind, lakehouse):
    # glue with a local path would write table files to the container's disk; a filesystem catalog on S3 is unsafe
    # (no atomic rename). Both fail before Spark starts.
    monkeypatch.setenv("GH_CATALOG_TYPE", kind)
    with pytest.raises(ValueError, match="lakehouse"):
        build_session(lakehouse)


def test_a_typo_fails_loudly_instead_of_falling_back(monkeypatch):
    # A silent fallback to "jdbc" in the cloud would create a SQLite catalog inside the container, lost on exit.
    monkeypatch.setenv("GH_CATALOG_TYPE", "hadop")
    with pytest.raises(ValueError, match="GH_CATALOG_TYPE"):
        catalog_type()
