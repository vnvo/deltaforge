use std::io::{Cursor, Seek, SeekFrom};

use crate::{binlog_error::BinlogError, ext::cursor_ext::CursorExt};

pub struct AuthPluginSwitchPacket {
    pub auth_plugin_name: String,
    pub scramble: String,
    /// DeltaForge patch: the plugin data as sent (every byte after the
    /// plugin name), for plugins whose data is not text (ed25519).
    pub plugin_data: Vec<u8>,
}

impl AuthPluginSwitchPacket {
    pub fn new(packet: &Vec<u8>) -> Result<Self, BinlogError> {
        // refer to: https://mariadb.com/kb/en/connection/#authentication-switch-request
        let mut cursor = Cursor::new(packet);
        cursor.seek(SeekFrom::Current(1))?;

        let auth_plugin_name = cursor.read_null_terminated_string()?;
        let plugin_data = packet[cursor.position() as usize..].to_vec();
        let scramble = cursor.read_null_terminated_string()?;
        Ok(Self {
            auth_plugin_name,
            scramble,
            plugin_data,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::AuthPluginSwitchPacket;

    #[test]
    fn the_switch_packet_keeps_raw_plugin_data() {
        // A random ed25519 nonce: a zero byte and bytes that are not UTF-8.
        let nonce: Vec<u8> = (0u8..32).map(|i| i.wrapping_mul(37) ^ 0x80).collect();
        assert!(nonce.contains(&0x80) && String::from_utf8(nonce.clone()).is_err());
        let mut nonce = nonce;
        nonce[5] = 0;
        let mut packet = vec![0xfe];
        packet.extend_from_slice(b"client_ed25519\0");
        packet.extend_from_slice(&nonce);
        let p = AuthPluginSwitchPacket::new(&packet).unwrap();
        assert_eq!(p.auth_plugin_name, "client_ed25519");
        assert_eq!(p.plugin_data, nonce);
    }
}
