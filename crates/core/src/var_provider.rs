// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::pyarrow::PyArrowType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::variable::{VarProvider, VarType};
use pyo3::prelude::*;

use crate::common::data_type::PyScalarValue;

// Match the uppercase members of the public Python enum.
#[allow(clippy::upper_case_acronyms)]
#[derive(Debug, Clone, PartialEq, Eq)]
#[pyclass(from_py_object, frozen, eq, name = "VarType", module = "datafusion")]
pub enum PyVarType {
    SYSTEM,
    #[allow(non_camel_case_types)]
    USER_DEFINED,
}

impl From<PyVarType> for VarType {
    fn from(value: PyVarType) -> Self {
        match value {
            PyVarType::SYSTEM => Self::System,
            PyVarType::USER_DEFINED => Self::UserDefined,
        }
    }
}

#[derive(Debug)]
pub struct PythonVarProvider {
    pub provider: Py<PyAny>,
}

impl PythonVarProvider {
    fn get_type_inner(&self, py: Python<'_>, names: &[String]) -> PyResult<Option<DataType>> {
        let value = self
            .provider
            .bind(py)
            .call_method1("get_type", (names.to_vec(),))?;
        if value.is_none() {
            Ok(None)
        } else {
            value.extract::<PyArrowType<DataType>>().map(|v| Some(v.0))
        }
    }
}

impl VarProvider for PythonVarProvider {
    fn get_type(&self, names: &[String]) -> Option<DataType> {
        Python::attach(|py| self.get_type_inner(py, names)).unwrap_or_else(|err| {
            log::error!("VarProvider.get_type({names:?}) failed: {err}");
            None
        })
    }

    fn get_value(&self, names: Vec<String>) -> Result<ScalarValue> {
        Python::attach(|py| {
            let expected = self
                .get_type_inner(py, &names)
                .map_err(|err| {
                    DataFusionError::Execution(format!(
                        "VarProvider.get_type({names:?}) failed: {err}"
                    ))
                })?
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Variable {names:?} has no type information"
                    ))
                })?;
            let value = self
                .provider
                .bind(py)
                .call_method1("get_value", (names.clone(),))
                .and_then(|v| v.extract::<PyScalarValue>())
                .map_err(|err| {
                    DataFusionError::Execution(format!(
                        "VarProvider.get_value({names:?}) failed: {err}"
                    ))
                })?
                .0;
            let actual = value.data_type();
            if actual != expected {
                return Err(DataFusionError::Execution(format!(
                    "Variable {names:?}: expected {expected:?}, received {actual:?}"
                )));
            }
            Ok(value)
        })
    }
}
