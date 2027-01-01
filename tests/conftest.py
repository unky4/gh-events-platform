"""One local Spark session (and its lakehouse) shared by the bronze and silver tests.

The Iceberg and SQLite jars must be in the Ivy cache (~/.ivy2), downloaded once by any first Spark run.
"""

import pytest

from gh_events.bronze.spark import build_session


@pytest.fixture(scope="session")
def lakehouse(tmp_path_factory):
    return tmp_path_factory.mktemp("lakehouse")


@pytest.fixture(scope="session")
def spark(lakehouse):
    session = build_session(
        lakehouse, master="local[2]", driver_memory="2g", shuffle_partitions=2, app="gh-events-tests"
    )
    yield session
    session.stop()
