"""Local-mode Spark retries failed tasks (Module 7 Break it: one S3 "Connection reset" used to kill a whole run)."""

import pytest
from pyspark import TaskContext

from gh_events.bronze.spark import with_task_retries


@pytest.mark.parametrize(
    "master, expected",
    [
        ("local[4]", "local[4,4]"),
        ("local[*]", "local[*,4]"),
        ("local[2,8]", "local[2,8]"),  # an explicit retry count is kept
        ("local", "local"),  # one thread, no brackets: left alone
        ("spark://host:7077", "spark://host:7077"),  # a cluster already retries (spark.task.maxFailures)
    ],
)
def test_local_masters_get_task_retries(master, expected):
    assert with_task_retries(master) == expected


def test_a_task_that_fails_once_is_retried(spark):
    """Every task's first attempt raises (a stand-in for a transient S3 error); the job must still succeed."""

    def flaky(rows):
        if TaskContext.get().attemptNumber() == 0:
            raise OSError("Connection reset (simulated)")
        return rows

    assert spark.sparkContext.parallelize(range(10), 2).mapPartitions(flaky).sum() == 45
