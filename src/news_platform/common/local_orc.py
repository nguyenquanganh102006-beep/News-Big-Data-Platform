"""Local ORC Snappy I/O with read compatibility for archived Parquet inputs."""

from base64 import b64decode, b64encode
from pathlib import Path
import os

import pyarrow as pa
import pyarrow.compute as pc
from pyarrow import orc, parquet

from news_platform.storage.orc_v2 import _timezone_db

_TYPE = b"news.arrow.field"


def _physical(t):
    if pa.types.is_null(t):
        return pa.string()
    if pa.types.is_unsigned_integer(t):
        return pa.decimal128(20, 0) if t.bit_width == 64 else pa.int64()
    if pa.types.is_large_string(t) or pa.types.is_string_view(t):
        return pa.string()
    if pa.types.is_large_binary(t):
        return pa.binary()
    if pa.types.is_timestamp(t):
        return pa.timestamp("ns", tz="UTC" if t.tz else None)
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return pa.list_(_physical(t.value_type))
    if pa.types.is_struct(t):
        return pa.struct([(f.name, _physical(f.type)) for f in t])
    if pa.types.is_dictionary(t):
        return _physical(t.value_type)
    if isinstance(t, pa.BaseExtensionType):
        return _physical(t.storage_type)
    return t


def _convert(col, typ):
    if col.type == typ:
        return col
    if pa.types.is_null(typ):
        if col.null_count != len(col):
            raise ValueError("Non-null values in a logical null column")
        return pa.nulls(len(col))
    try:
        return pc.cast(col, typ)
    except (pa.ArrowNotImplementedError, pa.ArrowInvalid):
        return pa.array(col.to_pylist(), type=typ)


def _encode(table):
    fields, columns = [], []
    for field, col in zip(table.schema, table.columns):
        typ = _physical(field.type)
        meta = (
            {_TYPE: b64encode(pa.schema([field]).serialize().to_pybytes())}
            if typ != field.type
            else None
        )
        fields.append(pa.field(field.name, typ, metadata=meta))
        columns.append(_convert(col, typ))
    return pa.Table.from_arrays(columns, schema=pa.schema(fields))


def _decode(table):
    columns = []
    for f, col in zip(table.schema, table.columns):
        spec = (f.metadata or {}).get(_TYPE)
        if spec:
            typ = pa.ipc.read_schema(pa.BufferReader(b64decode(spec)))[0].type
            col = _convert(col, typ)
        columns.append(col)
    return pa.Table.from_arrays(columns, names=table.column_names)


def _input(source):
    _timezone_db()
    if isinstance(source, (str, os.PathLike)):
        with Path(source).open("rb") as stream:
            magic = stream.read(4)
        return str(source), magic
    if isinstance(source, (bytes, bytearray, memoryview, pa.Buffer)):
        return pa.BufferReader(source), bytes(source[:4])
    source.seek(0)
    magic = source.read(4)
    source.seek(0)
    return source, magic


def read_table(path, columns=None):
    source, magic = _input(path)
    if magic == b"PAR1":
        return parquet.ParquetFile(source).read(columns=columns)
    table = _decode(orc.ORCFile(source).read(columns=columns))
    # Arrow ORC projects in file order. Callers may unpack rows positionally.
    return table.select(columns) if columns and isinstance(columns[0], str) else table


def num_rows(path):
    source, magic = _input(path)
    if magic == b"PAR1":
        return parquet.ParquetFile(source).metadata.num_rows
    return orc.ORCFile(source).nrows


def write_table(table, path):
    _timezone_db()
    if isinstance(path, os.PathLike):
        path = str(path)
    orc.write_table(_encode(table), path, compression="snappy")


def read_frame(path, columns=None):
    import polars as pl

    table = read_table(path, columns)
    for idx, f in enumerate(table.schema):
        if isinstance(f.type, pa.BaseExtensionType):
            table = table.set_column(idx, f.name, table.column(idx).cast(f.type.storage_type))
    return pl.from_arrow(table)


def write_frame(frame, path):
    write_table(frame.to_arrow(), path)
