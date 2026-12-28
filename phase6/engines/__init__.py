from .queries import NATIVE
from .base import Engine
from .mongodb import MongoDB
from .polars import Polars
from .duckdb import DuckDB
from .clickhouse import ClickHouse
from .trino import Trino

ADAPTERS={"AN0":MongoDB,"AN1":Polars,"AN2":DuckDB,"AN3":ClickHouse,"AN4":Trino}


def create(engine_id: str) -> Engine:
    return ADAPTERS[engine_id]()
