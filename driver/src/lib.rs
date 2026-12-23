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
mod conn;
mod iterator;
mod params;
mod placeholder;
mod rest_api;
mod stage;

pub use client::{
    Client, Connection, ExecBuilder, FromRow, InsertCursor, LoadMethod, QueryBuilder, ToRow,
};
pub use conn::{ConnectionInfo, Reader};
pub use iterator::{RowIterator, RowStatsIterator};
pub use params::{Param, Params};

// pub use for convenience
pub use lake_client::schema::{DataType, DecimalSize, Field, NumberDataType, Schema, SchemaRef};
pub use lake_driver_core::error::{Error, Result};
pub use lake_driver_core::rows::{Row, RowWithStats, ServerStats};
pub use lake_driver_core::value::Interval;
pub use lake_driver_core::value::{NumberValue, Value};

// Traits and derive macros share names but live in different namespaces.
pub use lake_driver_macros::{FromRow, ToRow};

#[doc(hidden)]
pub mod _macro_internal {
    pub use lake_driver_core::_macro_internal::*;
}
