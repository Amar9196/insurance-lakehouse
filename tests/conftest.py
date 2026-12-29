"""Shared fixtures: a session-wide local SparkSession and a loader for Lakeflow pipeline files.

The pipeline files call `spark.conf.get(...)` and `import dlt` at import time, and both exist only
in the Lakeflow runtime. `load_pipeline` runs the unmodified file with a fake `dlt` module (the
decorators record their arguments and return the function unchanged) and a stub `spark`.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _java_available() -> bool:
    """True when a working JVM exists (macOS ships a /usr/bin/java stub that fails to run)."""
    java = shutil.which("java")
    if os.environ.get("JAVA_HOME"):
        java = str(Path(os.environ["JAVA_HOME"]) / "bin" / "java")
    if not java:
        return False
    try:
        return subprocess.run([java, "-version"], capture_output=True).returncode == 0
    except OSError:
        return False


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """One local SparkSession for the whole run (a JVM start costs several seconds)."""
    pytest.importorskip("pyspark")
    if not _java_available():
        pytest.skip("no Java runtime")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("insurance-lakehouse-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .getOrCreate()
    )
    yield session
    session.stop()


class FakeDlt(types.ModuleType):
    """Records what the pipeline file registers instead of building a pipeline."""

    def __init__(self):
        super().__init__("dlt")
        self.tables: dict[str, dict] = {}
        self.views: dict[str, dict] = {}
        self.streaming_tables: list[dict] = []
        self.cdc_flows: list[dict] = []

    def table(self, name=None, **kwargs):
        def deco(fn):
            key = name or fn.__name__
            self.tables[key] = {
                "fn": fn,
                "comment": kwargs.get("comment"),
                "table_properties": kwargs.get("table_properties", {}),
                "expectations": list(getattr(fn, "_expectations", [])),
            }
            return fn

        return deco

    def view(self, name=None, **kwargs):
        def deco(fn):
            self.views[name or fn.__name__] = {"fn": fn, **kwargs}
            return fn

        return deco

    def _expect(self, kind):
        def factory(*args):
            def deco(fn):
                fn._expectations = [*getattr(fn, "_expectations", []), (kind, *args)]
                return fn

            return deco

        return factory

    def expect(self, name, expr):
        return self._expect("expect")(name, expr)

    def expect_or_drop(self, name, expr):
        return self._expect("expect_or_drop")(name, expr)

    def expect_all_or_drop(self, rules):
        return self._expect("expect_all_or_drop")(rules)

    def create_streaming_table(self, **kwargs):
        self.streaming_tables.append(kwargs)

    def create_auto_cdc_flow(self, **kwargs):
        self.cdc_flows.append(kwargs)


class Fluent:
    """Stands in for `spark.readStream` / a streaming DataFrame: every call is recorded and
    returns the same object, so a whole `readStream.table(...).select(...)` chain can run."""

    def __init__(self):
        self.calls: list[tuple] = []

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)

        def call(*args, **kwargs):
            self.calls.append((name, args, kwargs))
            return self

        return call

    def args_of(self, name):
        return [a for n, a, _ in self.calls if n == name]


class LoadedPipeline:
    def __init__(self, module, dlt, spark_stub):
        self.module, self.dlt, self.spark = module, dlt, spark_stub

    def __getattr__(self, item):
        return getattr(self.module, item)


def _load(path: str, conf: dict[str, str]) -> LoadedPipeline:
    file = ROOT / path
    fake = FakeDlt()
    stub = MagicMock(name="spark")
    stub.conf.get.side_effect = lambda key, *default: conf[key]
    stub.sql.side_effect = lambda text: text
    stub.readStream = Fluent()
    module = types.ModuleType(file.stem)
    module.__file__ = str(file)
    module.spark = stub
    saved = sys.modules.get("dlt")
    sys.modules["dlt"] = fake
    try:
        exec(compile(file.read_text(), str(file), "exec"), module.__dict__)
    finally:
        if saved is None:
            sys.modules.pop("dlt", None)
        else:
            sys.modules["dlt"] = saved
    return LoadedPipeline(module, fake, stub)


@pytest.fixture(scope="session")
def load_pipeline():
    return _load


def local_sql(text: str, catalog: str = "insurance_dev") -> str:
    """Make pipeline SQL runnable on a local session without Unity Catalog.

    `<catalog>.<schema>.<table>` becomes the temp view `<schema>_<table>`. Unqualified names
    (fact_claim, dim_policy, ...) are used as they are, so tests register temp views of that name.
    """
    for schema in ("bronze", "silver", "gold", "ops"):
        text = text.replace(f"{catalog}.{schema}.", f"{schema}_")
    return text


def make_view(spark, name: str, schema: str, rows: list[tuple]) -> None:
    spark.createDataFrame(rows, schema).createOrReplaceTempView(name)
