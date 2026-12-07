# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from __future__ import annotations

import gc
import weakref
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal

import pyarrow as pa
import pytest
from datafusion import SessionContext, VarProvider, VarType


class Variables(VarProvider):
    def __init__(self, values, types=None):
        self.values = values
        self.types = types or {k: pa.scalar(v).type for k, v in values.items()}
        self.calls = []

    def get_type(self, name):
        self.calls.append(("type", tuple(name)))
        return self.types.get(tuple(name))

    def get_value(self, name):
        self.calls.append(("value", tuple(name)))
        return self.values[tuple(name)]


def test_categories_and_components(ctx):
    user = Variables({("@number",): 41, ("@session", "region"): "south"})
    system = Variables({("@@version",): "custom"})
    ctx.register_variable(VarType.USER_DEFINED, user)
    ctx.register_variable(VarType.SYSTEM, system)
    assert ctx.sql(
        "SELECT @number + 1 AS n, @session.region AS r, @@version AS v"
    ).to_pydict() == {"n": [42], "r": ["south"], "v": ["custom"]}
    assert ("value", ("@session", "region")) in user.calls


@pytest.mark.parametrize(
    ("value", "dtype"),
    [
        (42, pa.int64()),
        ("south", pa.string()),
        (True, pa.bool_()),
        (pa.scalar(Decimal("12.34"), type=pa.decimal128(8, 2)), pa.decimal128(8, 2)),
        (
            pa.scalar(
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                type=pa.timestamp("us", tz="UTC"),
            ),
            pa.timestamp("us", tz="UTC"),
        ),
        (pa.scalar(42, type=pa.int32()), pa.int32()),
        (pa.scalar(None, type=pa.int64()), pa.int64()),
    ],
)
def test_values(ctx, value, dtype):
    ctx.register_variable(
        VarType.USER_DEFINED, Variables({("@x",): value}, {("@x",): dtype})
    )
    result = ctx.sql("SELECT @x AS x").to_arrow_table()
    assert result.schema.field("x").type == dtype
    assert result.to_pydict() == {
        "x": [value.as_py() if isinstance(value, pa.Scalar) else value]
    }


@pytest.mark.parametrize("value", [42, "wrong", None])
def test_type_mismatch(ctx, value):
    ctx.register_variable(
        VarType.USER_DEFINED, Variables({("@x",): value}, {("@x",): pa.int32()})
    )
    with pytest.raises(Exception, match="expected Int32, received"):
        ctx.sql("SELECT @x").collect()


def test_unknown(ctx):
    ctx.register_variable(VarType.USER_DEFINED, Variables({}))
    with pytest.raises(Exception, match="no type information"):
        ctx.sql("SELECT @missing")


@pytest.mark.parametrize("invalid", [True, False])
def test_type_callback_failure(ctx, caplog, invalid):
    class Broken(Variables):
        def get_type(self, name):
            if invalid:
                return "int64"
            msg = "type callback failed"
            raise RuntimeError(msg)

    ctx.register_variable(VarType.USER_DEFINED, Broken({}))
    with pytest.raises(Exception, match="no type information"):
        ctx.sql("SELECT @x")
    assert "VarProvider.get_type" in caplog.text
    assert "@x" in caplog.text


@pytest.mark.parametrize("invalid", [True, False])
def test_value_callback_failure(ctx, invalid):
    class Broken(Variables):
        def get_value(self, name):
            if invalid:
                return object()
            msg = "value callback failed"
            raise RuntimeError(msg)

    ctx.register_variable(VarType.USER_DEFINED, Broken({("@x",): 1}))
    with pytest.raises(Exception, match=r"VarProvider\.get_value"):
        ctx.sql("SELECT @x").collect()


def test_type_failure_after_planning(ctx):
    provider = Variables({("@x",): 1})
    ctx.register_variable(VarType.USER_DEFINED, provider)
    df = ctx.sql("SELECT @x AS x")
    provider.types.clear()
    with pytest.raises(Exception, match="no type information"):
        df.collect()


def test_replacement_values_and_lifetime(ctx):
    provider = Variables({("@x",): 1})
    ref = weakref.ref(provider)
    ctx.register_variable(VarType.USER_DEFINED, provider)
    df = ctx.sql("SELECT @x AS x")
    assert not any(kind == "value" for kind, _ in provider.calls)
    provider.values[("@x",)] = 2
    assert df.to_pydict() == {"x": [2]}
    provider.values[("@x",)] = 3
    assert df.to_pydict() == {"x": [3]}
    ctx.register_variable(VarType.USER_DEFINED, Variables({("@x",): 9}))
    assert ctx.sql("SELECT @x AS x").to_pydict() == {"x": [9]}
    assert df.to_pydict() == {"x": [3]}
    del provider
    gc.collect()
    assert ref() is not None
    del df
    gc.collect()
    assert ref() is None


def test_concurrent_contexts():
    def query(number):
        ctx = SessionContext()
        ctx.register_variable(VarType.USER_DEFINED, Variables({("@x",): number}))
        return ctx.sql("SELECT @x AS x").to_pydict()["x"][0]

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert list(pool.map(query, range(12))) == list(range(12))


def test_concurrent_queries(ctx):
    ctx.register_variable(VarType.USER_DEFINED, Variables({("@x",): 7}))
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(
            pool.map(lambda _: ctx.sql("SELECT @x AS x").to_pydict(), range(12))
        )
    assert results == [{"x": [7]}] * 12


def test_registration_validation(ctx):
    with pytest.raises(TypeError, match="var_type"):
        ctx.register_variable("user_defined", Variables({}))
    with pytest.raises(TypeError, match="provider"):
        ctx.register_variable(VarType.USER_DEFINED, object())


def test_physical_plan_keeps_resolved_value(ctx):
    provider = Variables({("@x",): 1})
    ctx.register_variable(VarType.USER_DEFINED, provider)
    df = ctx.sql("SELECT @x AS x")
    plan = df.execution_plan()
    provider.values[("@x",)] = 2
    for _ in range(2):
        batches = [batch.to_pyarrow() for batch in ctx.execute(plan, 0)]
        assert pa.Table.from_batches(batches).to_pydict() == {"x": [1]}
    assert df.to_pydict() == {"x": [2]}


def test_type_exception_during_value_resolution(ctx):
    class Broken(Variables):
        broken = False

        def get_type(self, name):
            if self.broken:
                msg = "late type failure"
                raise RuntimeError(msg)
            return super().get_type(name)

    provider = Broken({("@x",): 1})
    ctx.register_variable(VarType.USER_DEFINED, provider)
    df = ctx.sql("SELECT @x")
    provider.broken = True
    with pytest.raises(Exception, match="late type failure"):
        df.collect()


def test_metadata_reentrant_callback(ctx):
    class Reentrant(Variables):
        def get_value(self, name):
            assert ctx.session_id()
            return 8

    ctx.register_variable(VarType.USER_DEFINED, Reentrant({("@x",): 1}))
    assert ctx.sql("SELECT @x AS x").to_pydict() == {"x": [8]}


def test_unknown_does_not_log_failure(ctx, caplog):
    ctx.register_variable(VarType.USER_DEFINED, Variables({}))
    with pytest.raises(Exception, match="no type information"):
        ctx.sql("SELECT @missing")
    assert "VarProvider.get_type" not in caplog.text


def test_replacement_finalizer_can_read_session(ctx):
    finalized = []

    class Finalized(Variables):
        def __del__(self):
            finalized.append(ctx.catalog_names())

    ctx.register_variable(VarType.USER_DEFINED, Finalized({("@x",): 1}))
    ctx.register_variable(VarType.USER_DEFINED, Variables({("@x",): 2}))
    gc.collect()
    assert finalized == [{"datafusion"}]


def test_concurrent_failures_are_isolated():
    def query(fail):
        ctx = SessionContext()
        provider = Variables({("@x",): "bad" if fail else 1}, {("@x",): pa.int64()})
        ctx.register_variable(VarType.USER_DEFINED, provider)
        if fail:
            with pytest.raises(Exception, match="expected Int64, received"):
                ctx.sql("SELECT @x AS x").collect()
            return None
        return ctx.sql("SELECT @x AS x").to_pydict()

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert list(pool.map(query, [True, False] * 4)) == [None, {"x": [1]}] * 4
