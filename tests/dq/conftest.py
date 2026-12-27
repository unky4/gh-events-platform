"""DQ tests reuse the silver fixtures: a tiny raw zone → bronze → silver per test, in its own namespaces."""

from tests.bronze.conftest import lake  # noqa: F401  (fixture)
from tests.silver.conftest import sl  # noqa: F401  (fixture)
