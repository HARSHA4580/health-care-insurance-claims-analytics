import os
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("claims-tests")
         .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def contracts_dir():
    return os.path.join(os.path.dirname(__file__), "..", "contracts")


@pytest.fixture(scope="session")
def rules():
    from claims_pipeline.pipeline import load_rules
    return load_rules(os.path.join(os.path.dirname(__file__), "..", "config", "business_rules.json"))
