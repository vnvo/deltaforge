//! The MongoDB source: one change stream per source over the selected
//! collections (`specs/mongodb-source-design.md`).

pub mod checkpoint;
pub mod decode;
mod generation;
pub mod health;
mod jobs;
mod online;
pub mod schema;
pub mod schema_loader;
pub mod selection;
pub mod source;
pub mod txn;
pub mod values;
pub mod versions;
