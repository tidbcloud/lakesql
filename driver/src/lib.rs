// Copyright 2025 TiDB Cloud
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod client;
pub mod conn;
mod params;
mod placeholder;
pub mod rest_api;

pub use client::Client;
pub use client::Connection;
pub use client::FromRowORM;
pub use client::InsertCursor;
pub use client::LoadMethod;
pub use client::QueryCursor;
pub use client::RowORM;
pub use conn::ConnectionInfo;
pub use params::Param;
pub use params::Params;

// pub use for convenience
pub use lake_client::schema::{DataType, DecimalSize, Field, NumberDataType, Schema, SchemaRef};
pub use lake_driver_core::error::{Error, Result};
pub use lake_driver_core::rows::{Row, RowIterator, RowStatsIterator, RowWithStats, ServerStats};
pub use lake_driver_core::value::Interval;
pub use lake_driver_core::value::{NumberValue, Value};

pub use lake_driver_macros::serde_bend;

#[doc(hidden)]
pub mod _macro_internal {
    pub use lake_driver_core::_macro_internal::*;

    /// Decodes the next result column into a `serde_bend` field.
    ///
    /// `index` is the zero-based position among the fields that are read, and
    /// `expected` is the column name that `?fields` generates for the field.
    /// Result column names are reported in errors but not used for matching.
    pub fn decode_orm_field<T: TryFrom<Value>>(
        schema: &crate::Schema,
        values: &mut impl Iterator<Item = Value>,
        index: usize,
        expected: &str,
    ) -> Result<T> {
        use lake_driver_core::error::ConvertError;

        let position = index + 1;
        let target = std::any::type_name::<T>();
        let Some(value) = values.next() else {
            let count = schema.fields().len();
            let plural = if count == 1 { "" } else { "s" };
            return Err(ConvertError::new(target, format!("column {position}"))
                .with_message(format!(
                    "missing column for `{expected}`; the result has {count} column{plural}"
                ))
                .into());
        };
        T::try_from(value).map_err(|_| {
            let (actual, data_type) = schema
                .fields()
                .get(index)
                .map(|field| (field.name.as_str(), field.data_type.to_string()))
                .unwrap_or(("?", "unknown type".to_owned()));
            ConvertError::new(target, format!("column {position} `{actual}`"))
                .with_message(format!(
                    "expected column `{expected}`; cannot convert from {data_type}"
                ))
                .into()
        })
    }
}
