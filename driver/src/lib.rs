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

    pub fn decode_orm_field<T: TryFrom<Value>>(
        schema: &crate::Schema,
        row: &Row,
        name: &str,
    ) -> Result<T> {
        use lake_driver_core::error::ConvertError;

        let error = |reason| {
            ConvertError::new(std::any::type_name::<T>(), format!("column {name:?}"))
                .with_message(reason)
        };
        let mut matches = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| field.name == name);
        let (index, field) = matches
            .next()
            .ok_or_else(|| error("missing column".into()))?;
        if matches.next().is_some() {
            return Err(error("ambiguous column name; use a unique alias".into()).into());
        }
        let value = row
            .values()
            .get(index)
            .ok_or_else(|| error("missing value".into()))?;
        T::try_from(value.clone())
            .map_err(|_| error(format!("cannot convert from {}", field.data_type)).into())
    }
}
