# DeltaForge patch of mysql-binlog-connector-rust 0.3.3

Upstream: https://github.com/apecloud/mysql-binlog-connector-rust (MIT OR
Apache-2.0, license files kept). Used through `[patch.crates-io]` in the
workspace manifest. Changes are in `src/event/table_map/` (metadata parsing)
and one addition in `src/network/packet_channel.rs` / `src/binlog_stream.rs`
(abortive close); row decoding changes are listed under "Row images".

The optional TableMap metadata (`binlog_row_metadata=FULL`) was parsed onto
the wrong columns, which DeltaForge's schema-signature comparison (design
spec 7.14 #4) cannot accept. Fixes, matching MySQL's writer
(`Table_map_log_event` metadata fields):

- **Signedness:** MySQL's numeric set includes YEAR; without it every bit
  after the first YEAR column shifted onto the next numeric column and the
  last bits were never read. A set bit means UNSIGNED, so `is_signed` is its
  negation (it was stored as-is).
- **COLUMN_CHARSET / ENUM_AND_SET_COLUMN_CHARSET:** one collation per
  eligible column in column order (character columns: string and BLOB
  types, binary included, not ENUM/SET/JSON/GEOMETRY; ENUM/SET columns),
  instead of columns 0, 1, 2, ...
- **DEFAULT_CHARSET / ENUM_AND_SET_DEFAULT_CHARSET:** expanded to every
  eligible column, applying the `(index among eligible columns, collation)`
  exceptions.
- **GEOMETRY_TYPE:** one subtype per GEOMETRY column, instead of columns
  0, 1, 2, ...
- **Primary key:** `TableMetadata::primary_key` keeps the key in key order
  with prefix lengths (SIMPLE_PRIMARY_KEY / PRIMARY_KEY_WITH_PREFIX); the
  per-column flags were order-less.
- More collations or geometry types than eligible columns is an error.
- `TableMetadata` and `DefaultCharset` derive `PartialEq`/`Eq` so a parsed
  TableMap can be compared as part of a signature (in
  `src/event/table_map/default_charset.rs` as well).

Verified by the crate's unit tests (two updated to MySQL's signedness
semantics, six added) and by DeltaForge's live test
`mysql_signature::tests::live::a_real_table_map_matches_its_captured_schema`
(MySQL 8.4, every supported type, composite prefixed key, invisible column,
charset exceptions; FULL and MINIMAL).

## Abortive close (`abort_on_drop`, `linger`)

`PacketChannel::abort_on_drop` / `BinlogStream::abort_on_drop` set
`SO_LINGER` to zero on the connection's socket, so dropping it resets the
connection instead of closing it gracefully. A MySQL binlog dump thread does
not read from its connection; it notices a closed client only when a write
fails. After a reset its next write (a heartbeat on an idle server) fails at
once. DeltaForge's binlog interval scanner uses it to end its short-lived
dump sessions promptly without killing any connection by id. It acts only on
the connection it is called on.

`PacketChannel::linger` / `BinlogStream::linger` read the socket's
`SO_LINGER`, so callers and tests can verify the abortive close is armed.
DeltaForge arms it right after the TCP connection is established, before
any other awaited step, so a cancelled open also resets the connection.

## Structured temporal values and YEAR 0

`ColumnValue::Date`, `Time` and `DateTime` carry the stored parts
(`MysqlDate`, `MysqlTime`, `MysqlDateTime`) instead of formatted strings, so
DeltaForge's schema-driven decoder reads the exact value without parsing
text: zero date parts, a signed TIME duration with its microseconds, and
DATETIME's microseconds. The pre-5.6.4 TIME format is read as the signed
`HHMMSS` integer it is. YEAR's stored byte 0 is the zero year (MySQL shows
`0000`), not 1900. File: `src/column/column_value.rs`.

## Files and lint policy

Files changed from upstream 0.3.3 (each is listed as `patched` in
`scripts/vendor-crates.txt`, so DeltaForge's gate holds it to rustfmt and
clippy with no findings, while the rest of the crate stays as upstream ships
it): `src/binlog_stream.rs`, `src/column/column_value.rs`,
`src/event/table_map/default_charset.rs`,
`src/event/table_map/table_metadata.rs`, `src/network/packet_channel.rs`.
The patched files are formatted with rustfmt; `manual_div_ceil` and
`bool_assert_comparison` findings in them are fixed (`div_ceil`, `assert!`),
with no behavior change.


## A start position for a GTID dump (`gtid_start`)

`BinlogClient::gtid_start` (default `None`) gives a GTID-mode dump the
binlog file and offset to start at. `DumpBinlogGtidCommand` sends them in
the `COM_BINLOG_DUMP_GTID` packet's file name and position fields, which
the vendored code always sent empty and 4. The server then starts at that
offset and still skips the transactions in the GTID set. Without it, the
server picks the first file not covered by the set and reads it from its
start, which costs time proportional to the file's earlier events (about
1.8 s per dump at 1 GiB of single-row transactions on a laptop). With
`None` the packet is byte-identical to before.

DeltaForge's proof scanner sets it only to a transaction boundary it has
observed in a binlog stream, and validates the first events the server
sends before trusting the dump (`docs/design/mysql-proof-seek.md`). Changed
files: `src/binlog_client.rs`, `src/command/command_util.rs` and
`src/command/dump_binlog_gtid_command.rs`, with two unit tests of the
packet encoding.

## Cancel-safe packet reads

`PacketChannel::read` (and `read_with_sequece`) keep the bytes read from the
socket in the channel, not in the read's future, and take a packet out only
once all of it (all chunks of a large packet) has arrived. Each socket read
appends what it read before its future completes. A read dropped at any
await point (a `select!` or a timeout around it) therefore loses nothing:
the next read returns the same packet. The vendored code read the header
and the body into local buffers with `read_exact`, so a cancelled read
dropped part of a packet and the next read misframed the stream. Socket
reads are still bounded by `timeout_secs` each, and zero-length reads are
still counted the same way, inside a packet's body. DeltaForge's binlog loop needs this to bound
an activation window by time (`docs/design/mysql-proof-seek.md`) and
already raced reads against credential-rotation activity. File:
`src/network/packet_channel.rs`. Unit tests: a read cancelled inside the
header and inside the payload, repeated cancellation across one packet,
packets arriving a byte at a time, a peer closing inside a packet (an error,
never a short packet), a peer closing at a packet boundary (an error at
once: as in the vendored code, end of stream before a complete header fails
immediately, and zero-length reads are retried only inside a packet's body), a large packet in chunks, and 300 packets of random
sizes sent in random fragments and read with random cancellations (each
arrives once, exactly, in order). The five cancellation tests fail against
the vendored code. Upstream: not yet proposed; a follow-up is to offer it to
`apecloud/mysql-binlog-connector-rust`, as for the other patches.

## Bounded table maps and unmapped table ids

`BinlogParser` kept every `TableMapEvent` it parsed, by table id, for the
life of the stream. MySQL can give a table a new table id each time it
reopens the table after evicting it from its table cache, so with sustained
churn the map grew without bound. A rows event only references the table
maps of its own statement, which MySQL writes right before the statement's
rows.

- `BinlogParser::transaction_end` (default `None`: upstream behavior) is a
  rule the caller installs; when it returns true for a parsed event, the
  parser releases its table maps. DeltaForge's rule
  (`mysql_event::release_table_maps_at_transaction_ends`) ends a
  transaction at an XID, a query that completes it (`COMMIT`, `ROLLBACK`, a
  DDL outside `BEGIN`, using the same rule as its dispatcher) or a
  compressed transaction, with GTIDs on or off.
- `BinlogParser::table_maps_installed` counts table maps installed (an id
  not mapped at the time), for DeltaForge's metrics.
- `BinlogParser::new` builds a parser; `BinlogClient::connect` and the
  compressed-transaction parser use it.
- A rows event whose table id has no table map returns
  `BinlogError::UnmappedTableId` instead of panicking (`unwrap`).

Files: `src/binlog_parser.rs`, `src/binlog_error.rs`, `src/binlog_client.rs`,
`src/event/transaction_payload_event.rs`, `src/event/write_rows_event.rs`,
`src/event/update_rows_event.rs`, `src/event/delete_rows_event.rs`. Tested by
DeltaForge (`mysql_event::tests::table_map_retention`, and the live
`mysql_reconnect_boundaries_e2e` churn cases).

## GTID text in one buffer

`GtidEvent::parse` writes the event's `uuid:gno` text into one buffer: the
UUID's 16 bytes as lowercase hex digits with hyphens after the 4th, 6th, 8th
and 10th byte, then `:` and the decimal transaction number. It formatted
each byte with `write!` into its own string and joined them with `format!`,
which ran for every transaction. The text is unchanged; `read_uuid` (used by
`PreviousGtidsEvent`) shares the writer. File: `src/event/gtid_event.rs`, with
unit tests of the exact text (a real server UUID, every byte value, the
number extremes) and of a truncated event.

## GTID commit timestamps

`GtidEvent::parse` also reads the transaction's commit timestamps after the
GTID: the logical clock (type code 2, `last_committed`, `sequence_number`),
then `immediate_commit_timestamp` (7 bytes) and, when its top bit is set,
`original_commit_timestamp` (7 bytes). `original_commit_us` is the original
one (the immediate one when the original is not written), in microseconds;
`None` for an event without them. DeltaForge versions Elasticsearch and
ClickHouse rows by it. File: `src/event/gtid_event.rs`, with a unit test of
both forms and of an event without timestamps.

## Shared and reused table maps

Table maps are shared, not copied: `BinlogParser::table_map_event_by_table_id`
holds `Arc<TableMapEvent>` and `EventData::TableMap` carries the same `Arc`
(serde's `rc` feature serializes it as the map itself). The parser also keeps
the last TABLE_MAP it parsed for each table id with the event's bytes, across
transaction ends; the same bytes again (the table's next transaction) reuse
that parsed map instead of parsing it, since parsing depends on those bytes
alone. Different bytes under the id are parsed and replace it. The kept maps
are emptied when they hold `TABLE_MAP_REUSE_MAX` (4096) ids and a new one
arrives; `BinlogParser::reusable_table_maps` reports how many are kept. The
table maps a rows event can use are unchanged: still released at each
transaction end. Files: `src/binlog_parser.rs`, `src/event/event_data.rs`,
`src/event/write_rows_event.rs`, `src/event/update_rows_event.rs`,
`src/event/delete_rows_event.rs`, `Cargo.toml`. Tested by
DeltaForge (`mysql_event::tests::table_map_retention`).

## TLS (DeltaForge patch)

The upstream connector has no TLS. Added, for DeltaForge's MySQL TLS
(`ssl-mode`, `VERIFY_IDENTITY` by default):

- `network/packet_channel.rs`: the connection is `Plain` or `Tls`
  (futures-rustls over the async-std `TcpStream`); `upgrade_tls(config, name)`
  runs the handshake (bounded by the read timeout) and refuses buffered
  bytes; socket options (keepalive, abortive close, shutdown) act on the
  inner `TcpStream`; `is_tls()`.
- `command/authenticator.rs`: `with_tls(Some((ClientConfig, ServerName)))`.
  After the greeting, the server must offer `CLIENT_SSL`; the client sends
  the 32-byte SSL request (sequence 1), upgrades, then sends its handshake
  response on the encrypted channel with `CLIENT_SSL` set. Full
  `caching_sha2_password` authentication over TLS sends the password itself
  (NUL-terminated), as the MySQL client does, instead of the RSA exchange.
- `binlog_error.rs`: `BinlogError::TlsError(String)` (setup refused,
  handshake or certificate failure, with its causes).
- Fix (also without TLS): after `caching_sha2_password` fast authentication
  (`0x01 0x03`) the server sends an OK or error packet, which the upstream
  code left unread, so a refusal (for example `require_secure_transport`)
  surfaced at the next command; it is now read and checked.

Verified by DeltaForge's `sources/tests/mysql_tls_e2e.rs` against MySQL 8.4
with `require_secure_transport=ON` (full and fast authentication over TLS,
untrusted CA, name mismatch, client certificate, plaintext refused at
authentication) and by every MySQL source suite running its replication
sessions over TLS against the shared test server.

## MariaDB ed25519 authentication (DeltaForge patch)

The upstream connector knows `mysql_native_password` and
`caching_sha2_password` only. Added, for MariaDB accounts
`IDENTIFIED VIA ed25519`:

- `command/auth_ed25519_command.rs`: `ed25519_response(password, nonce)`,
  the 64-byte signature MariaDB's `client_ed25519` plugin sends (Ed25519 with
  the password in place of the seed). It uses `curve25519-dalek` 4.1.3 and
  `sha2`, because the pinned mysql_common 0.32 has no ed25519 code; DeltaForge
  checks it byte for byte against mysql_common 0.35's implementation.
- `command/auth_plugin.rs`: `AuthPlugin::ClientEd25519` (`client_ed25519`).
- `network/auth_plugin_switch_packet.rs`: `plugin_data`, the switch data as
  sent. The ed25519 nonce is 32 random bytes; the upstream text field reads
  it to the first zero byte and replaces bytes that are not UTF-8.
- `command/authenticator.rs`: on a switch to `client_ed25519`, the response
  to the first 32 bytes of the plugin data; a greeting that names it gets a
  native response, so that the server switches with its nonce; after the
  response, only OK, an error or another switch is accepted. The error for
  an unknown plugin names the plugin.

## Row images

- **Partial row images** (`binlog_row_image` MINIMAL or NOBLOB):
  `RowEvent::parse` read the null bitmap with one bit per table column and
  put `ColumnValue::None` for every column the image did not include. MySQL
  writes one null bit per INCLUDED column and only their values, so a wide
  table with few included columns read the wrong bytes, and a consumer
  could not tell an omitted column from NULL. `column_values` now holds one
  value per included column, in column order. Unit tests in
  `src/event/row_event.rs`.
- **PARTIAL_UPDATE_ROWS** (event 39, `binlog_row_value_options=PARTIAL_JSON`)
  was `NotSupported`. It is now parsed as `EventData::UpdateRows`: each after
  image starts with `value_options` (packed) and, when bit 0 is set, one bit
  per included JSON column; a JSON column in partial form is
  `ColumnValue::JsonDiff` (operation, path, binary JSON value; empty: no
  change). `skip_rows` skips it like the other rows events. Unit test in
  `src/event/update_rows_event.rs` on bytes MySQL 8.4 wrote.

## MariaDB events and GTID dump

- **Events** (`src/event/mariadb_event.rs`): GTID (162, domain, server id
  from the header, sequence, flags, group commit id), GTID_LIST (163),
  ANNOTATE_ROWS (160) and BINLOG_CHECKPOINT (161) were `NotSupported`; they
  are now parsed into their own `EventData` variants. The other MariaDB
  types (164-171) are named in `EventType`.
- **Compressed events** (`log_bin_compress`): QUERY_COMPRESSED (165) is
  parsed as `EventData::Query` and the compressed rows events (166-171) as
  the rows events, after `mariadb_event::uncompress` (header byte with
  zlib only, big-endian length, zlib stream; any other header or a length
  mismatch is an error). Only the rows of a rows event are compressed, not
  its header and bitmaps. `skip_rows` skips them like the other rows
  events. Needs `flate2`.
- **GTID dump** (`BinlogClient::mariadb_gtid`, `StartPosition::MariadbGtid`):
  `SET @mariadb_slave_capability=4`, `SET @slave_connect_state='<pos>'`,
  then COM_BINLOG_DUMP with no file name. The position is sent only as the
  canonical text of `mariadb_connect_state` (digits, one GTID per domain),
  checked before the connection opens. The server refuses a GTID of a known
  domain that is not in its binlog; it accepts a domain it never had and
  sends sequence numbers out of order, so the caller checks both.

Verified by unit tests on two binlog files MariaDB 11.4 wrote
(`tests/fixtures/`, `src/mariadb_fixture_tests.rs`: every event of a binlog
with plain and compressed DDL and rows on two domains) and by DeltaForge's
live suite `sources/mariadb_binlog_e2e` (MariaDB 11.4, compressed binlog).
