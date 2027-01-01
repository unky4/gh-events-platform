"""Resources shared by the assets: where the lake is, a lazily started Spark session, and per-attempt timeouts."""

from __future__ import annotations

import threading
from contextlib import contextmanager
from pathlib import Path

import dagster as dg
from pydantic import PrivateAttr

from gh_events.bronze.schema import Bronze
from gh_events.ingest.storage import LocalStorage
from gh_events.silver.schema import Silver


class Lake(dg.ConfigurableResource):
    """The storage root (raw zone, manifest, lakehouse), the same layout every CLI uses."""

    root: str

    def storage(self) -> LocalStorage:
        return LocalStorage(Path(self.root))

    def bronze(self) -> Bronze:
        return Bronze.from_root(self.root)

    def silver(self) -> Silver:
        return Silver.from_root(self.root)


class SparkSession(dg.ConfigurableResource):
    """One Spark session per run, started on first use (raw-only runs never pay the JVM start) and stopped after."""

    lakehouse: str
    driver_memory: str = "16g"
    local_dir: str = "./data/spark-tmp"
    app: str = "gh-dagster"
    _session = PrivateAttr(default=None)

    def get(self):
        if self._session is None:
            from gh_events.bronze.spark import build_session

            self._session = build_session(
                Path(self.lakehouse),
                driver_memory=self.driver_memory,
                app=self.app,
                local_dir=Path(self.local_dir).resolve(),
                catalog_v1=True,
            )
        return self._session

    def teardown_after_execution(self, context) -> None:
        if self._session is not None:
            self._session.stop()
            self._session = None


class AttemptTimeout(RuntimeError):
    """An attempt ran longer than its budget and was cancelled (ADR-0020: treated as transient, so retried)."""


@contextmanager
def attempt_timeout(seconds: float, cancel, what: str):
    """Run the block; if it is still running after ``seconds``, call ``cancel()`` (e.g. Spark's ``cancelAllJobs``,
    or terminating the dbt process) and turn the resulting error into ``AttemptTimeout``.

    A per-attempt limit, unlike Dagster's run-level ``dagster/max_runtime``, which also counts the retries' waits.
    """
    fired = threading.Event()

    def fire():
        fired.set()
        cancel()

    timer = threading.Timer(seconds, fire)
    timer.daemon = True
    timer.start()
    try:
        yield
    except Exception as e:
        if fired.is_set():
            raise AttemptTimeout(f"{what}: cancelled after {seconds / 60:.0f} min") from e
        raise
    finally:
        timer.cancel()


class NoStorage(dg.IOManager):
    """The assets write to the lake themselves and pass nothing between steps; don't pickle ``None`` per partition."""

    def handle_output(self, context, obj) -> None:
        return None

    def load_input(self, context):
        return None
