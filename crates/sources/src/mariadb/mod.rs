//! The MariaDB source (in progress; refused at startup until it is
//! complete). MariaDB shares the MySQL binlog format but not its GTIDs,
//! server identity or catalog, so it has its own position type and stream.

pub mod catalog;
pub mod checkpoint;
pub mod ddl_index;
pub mod ddl_reader;
pub mod gtid_position;
pub mod prover;
pub(crate) mod session;
pub mod source;
