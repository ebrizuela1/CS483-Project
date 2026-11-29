import pytest


@pytest.fixture(scope="session")
def spark():
    from tradingcs483.spark import session
    sp = session({"spark_master": "local[2]", "shuffle_partitions": 2})
    yield sp
    sp.stop()
