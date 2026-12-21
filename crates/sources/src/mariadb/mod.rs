//! The MariaDB source (in progress; refused at startup until it is
//! complete). MariaDB shares the MySQL binlog format but not its GTIDs,
//! server identity or catalog, so it has its own position type and stream.

pub mod gtid_position;
