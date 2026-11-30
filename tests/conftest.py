import os
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))


@pytest.fixture(scope="session")
def spark():
    """Sesión de Spark: la del notebook en Databricks o una local si hay pyspark instalado."""
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession
    return SparkSession.getActiveSession() or SparkSession.builder.appName("tests-dp750").getOrCreate()
