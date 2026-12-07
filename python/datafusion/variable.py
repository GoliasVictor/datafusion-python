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

"""Session variable providers for SQL references."""

from __future__ import annotations

from abc import ABC, abstractmethod
from enum import Enum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pyarrow as pa

from datafusion._internal import VarType as VarTypeInternal


class VarType(Enum):
    """Category of SQL variable resolved by a provider."""

    SYSTEM = VarTypeInternal.SYSTEM
    USER_DEFINED = VarTypeInternal.USER_DEFINED


class VarProvider(ABC):
    """Resolve SQL variables with stable types and potentially changing values.

    Names preserve the prefixes and components supplied by DataFusion, such as
    ``["@region"]`` or ``["@@version"]``. Types must remain stable while queries
    using this provider exist. See :ref:`sql_variable_providers`.
    """

    @abstractmethod
    def get_type(self, name: list[str]) -> pa.DataType | None:
        """Return the variable type, or ``None`` for an unknown variable.

        Exceptions and invalid types are logged and treated as missing types
        during planning. This callback is also called when validating a value.

        Examples:
            >>> import pyarrow as pa
            >>> types = {"@number": pa.int64()}
            >>> types.get("@number")
            DataType(int64)
        """

    @abstractmethod
    def get_value(self, name: list[str]) -> pa.Scalar:
        """Return a scalar or a Python value convertible to a scalar.

        The converted type must equal ``get_type(name)``; no implicit cast is
        applied. Use an explicitly typed scalar for nulls and specific types.
        Callback and conversion failures become query errors.

        Examples:
            >>> import pyarrow as pa
            >>> pa.scalar(None, type=pa.int64())
            <pyarrow.Int64Scalar: None>
        """
