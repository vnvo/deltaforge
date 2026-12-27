use std::sync::Arc;

use async_recursion::async_recursion;
use byteorder::{LittleEndian, WriteBytesExt};
use futures_rustls::rustls::{pki_types::ServerName, ClientConfig};
use percent_encoding::percent_decode_str;
use url::Url;

use crate::{
    binlog_error::BinlogError,
    constants::{ClientCapabilities, MysqlRespCode},
    network::{
        auth_plugin_switch_packet::AuthPluginSwitchPacket,
        greeting_packet::GreetingPacket,
        packet_channel::{KeepAliveConfig, PacketChannel},
    },
};

use super::{
    auth_ed25519_command::ed25519_response,
    auth_native_password_command::AuthNativePasswordCommand, auth_plugin::AuthPlugin,
    auth_sha2_password_command::AuthSha2PasswordCommand,
    auth_sha2_rsa_password_command::AuthSha2RsaPasswordCommand, command_util::CommandUtil,
};

pub struct Authenticator {
    host: String,
    port: String,
    username: String,
    password: String,
    schema: String,
    scramble: String,
    collation: u8,
    timeout_secs: u64,
    keepalive_config: Option<KeepAliveConfig>,
    /// DeltaForge patch: TLS to set up before authenticating.
    tls: Option<(Arc<ClientConfig>, ServerName<'static>)>,
}

impl Authenticator {
    pub fn new(
        url: &str,
        timeout_secs: u64,
        keepalive_config: Option<KeepAliveConfig>,
    ) -> Result<Self, BinlogError> {
        // url example: mysql://root:123456@127.0.0.1:3307/test_db?ssl-mode=disabled
        let url_info = Url::parse(url)?;
        let host = url_info.host_str().unwrap_or("");
        let port = format!("{}", url_info.port().unwrap_or(3306));
        let username = url_info.username();
        let password = url_info.password().unwrap_or("");
        let mut schema = "";
        let pathes = url_info.path_segments().map(|c| c.collect::<Vec<_>>());
        if let Some(vec) = pathes {
            if !vec.is_empty() {
                schema = vec[0];
            }
        }

        Ok(Self {
            host: percent_decode_str(host).decode_utf8_lossy().to_string(),
            port,
            username: percent_decode_str(username).decode_utf8_lossy().to_string(),
            password: percent_decode_str(password).decode_utf8_lossy().to_string(),
            schema: percent_decode_str(schema).decode_utf8_lossy().to_string(),
            scramble: String::new(),
            collation: 0,
            timeout_secs,
            keepalive_config,
            tls: None,
        })
    }

    /// DeltaForge patch: encrypt the connection before authenticating,
    /// verifying the server as `config` says for `name`. The server must
    /// offer TLS; the credentials are sent only over the encrypted channel.
    pub fn with_tls(mut self, tls: Option<(Arc<ClientConfig>, ServerName<'static>)>) -> Self {
        self.tls = tls;
        self
    }

    /// DeltaForge patch: the client's SSL request (the handshake response's
    /// first 32 bytes: capabilities with SSL, maximum packet size,
    /// collation, reserved).
    fn ssl_request(&self) -> Result<Vec<u8>, BinlogError> {
        let mut caps = ClientCapabilities::LONG_FLAG
            | ClientCapabilities::PROTOCOL_41
            | ClientCapabilities::SECURE_CONNECTION
            | ClientCapabilities::PLUGIN_AUTH
            | ClientCapabilities::PLUGIN_AUTH_LENENC_CLIENT_DATA
            | ClientCapabilities::SSL;
        if !self.schema.is_empty() {
            caps |= ClientCapabilities::CONNECT_WITH_DB;
        }
        let mut buf = Vec::with_capacity(32);
        buf.write_u32::<LittleEndian>(caps)?;
        buf.write_u32::<LittleEndian>(0)?;
        buf.write_u8(self.collation)?;
        buf.extend_from_slice(&[0u8; 23]);
        Ok(buf)
    }

    pub async fn connect(&mut self) -> Result<PacketChannel, BinlogError> {
        // connect to hostname:port
        let mut channel = PacketChannel::new(
            &self.host,
            &self.port,
            self.timeout_secs,
            &self.keepalive_config,
        )
        .await?;

        // read and parse greeting packet
        let (greeting_buf, sequence) = channel.read_with_sequece().await?;
        let greeting_packet = GreetingPacket::new(greeting_buf)?;

        self.collation = greeting_packet.server_collation;
        self.scramble = greeting_packet.scramble;

        // DeltaForge patch: TLS first, when asked; the handshake response
        // then follows on the encrypted channel with the next sequence.
        let mut sequence = sequence;
        if let Some((config, name)) = self.tls.clone() {
            if u32::from(greeting_packet.server_capabilities) & ClientCapabilities::SSL == 0 {
                return Err(BinlogError::TlsError(
                    "the server does not offer TLS".into(),
                ));
            }
            channel.write(&self.ssl_request()?, sequence + 1).await?;
            channel.upgrade_tls(config, name).await?;
            sequence += 1;
        }

        // authenticate
        self.authenticate(
            &mut channel,
            &greeting_packet.plugin_provided_data,
            sequence,
        )
        .await?;

        Ok(channel)
    }

    async fn authenticate(
        &mut self,
        channel: &mut PacketChannel,
        auth_plugin_name: &str,
        sequence: u8,
    ) -> Result<(), BinlogError> {
        let command_buf = match AuthPlugin::from_name(auth_plugin_name) {
            // DeltaForge patch: the ed25519 nonce comes only in an auth
            // switch, so a greeting that names `client_ed25519` gets a
            // native response and the server switches with its nonce.
            AuthPlugin::MySqlNativePassword | AuthPlugin::ClientEd25519 => {
                AuthNativePasswordCommand {
                    schema: self.schema.clone(),
                    username: self.username.clone(),
                    password: self.password.clone(),
                    scramble: self.scramble.clone(),
                    collation: self.collation,
                }
                .to_bytes()?
            }

            AuthPlugin::CachingSha2Password => AuthSha2PasswordCommand {
                schema: self.schema.clone(),
                username: self.username.clone(),
                password: self.password.clone(),
                scramble: self.scramble.clone(),
                collation: self.collation,
            }
            .to_bytes()?,

            AuthPlugin::Unsupported => {
                return Err(BinlogError::ConnectError(format!(
                    "unsupported auth plugin: {auth_plugin_name}"
                )));
            }
        };

        // DeltaForge patch: on an encrypted channel the response says so.
        let mut command_buf = command_buf;
        if channel.is_tls() {
            command_buf[1] |= (ClientCapabilities::SSL >> 8) as u8;
        }
        channel.write(&command_buf, sequence + 1).await?;
        let (auth_res, sequence) = channel.read_with_sequece().await?;
        self.handle_auth_result(channel, auth_plugin_name, sequence, &auth_res)
            .await
    }

    async fn handle_auth_result(
        &mut self,
        channel: &mut PacketChannel,
        auth_plugin_name: &str,
        sequence: u8,
        auth_res: &Vec<u8>,
    ) -> Result<(), BinlogError> {
        // parse result
        match auth_res[0] {
            MysqlRespCode::OK => return Ok(()),

            MysqlRespCode::ERROR => return CommandUtil::check_error_packet(auth_res),

            MysqlRespCode::AUTH_PLUGIN_SWITCH => {
                return self
                    .handle_auth_plugin_switch(channel, sequence, auth_res)
                    .await;
            }

            _ => match AuthPlugin::from_name(auth_plugin_name) {
                AuthPlugin::MySqlNativePassword => {
                    return Err(BinlogError::ConnectError(format!(
                        "unexpected auth result for mysql_native_password: {}",
                        auth_res[0]
                    )));
                }

                AuthPlugin::CachingSha2Password => {
                    return self
                        .handle_sha2_auth_result(channel, sequence, auth_res)
                        .await;
                }

                // DeltaForge patch: after the ed25519 response only OK, an
                // error or a switch is valid.
                AuthPlugin::ClientEd25519 => {
                    return Err(BinlogError::ConnectError(format!(
                        "unexpected auth result for client_ed25519: {}",
                        auth_res[0]
                    )));
                }

                // won't happen
                _ => {}
            },
        };

        Ok(())
    }

    #[async_recursion]
    async fn handle_auth_plugin_switch(
        &mut self,
        channel: &mut PacketChannel,
        sequence: u8,
        auth_res: &Vec<u8>,
    ) -> Result<(), BinlogError> {
        let switch_packet = AuthPluginSwitchPacket::new(auth_res)?;
        let auth_plugin_name = &switch_packet.auth_plugin_name;
        self.scramble = switch_packet.scramble;

        let encrypted_password = match AuthPlugin::from_name(auth_plugin_name) {
            AuthPlugin::CachingSha2Password => AuthSha2PasswordCommand {
                schema: self.schema.clone(),
                username: self.username.clone(),
                password: self.password.clone(),
                scramble: self.scramble.clone(),
                collation: self.collation,
            }
            .encrypted_password()?,

            AuthPlugin::MySqlNativePassword => AuthNativePasswordCommand {
                schema: self.schema.clone(),
                username: self.username.clone(),
                password: self.password.clone(),
                scramble: self.scramble.clone(),
                collation: self.collation,
            }
            .encrypted_password()?,

            // DeltaForge patch: the signature of the raw 32-byte nonce.
            AuthPlugin::ClientEd25519 => {
                let nonce = &switch_packet.plugin_data;
                let nonce = &nonce[..nonce.len().min(32)];
                ed25519_response(self.password.as_bytes(), nonce).to_vec()
            }

            _ => {
                return Err(BinlogError::ConnectError(format!(
                    "unexpected auth plugin for auth plugin switch: {}",
                    auth_plugin_name
                )));
            }
        };

        channel.write(&encrypted_password, sequence + 1).await?;
        let (encrypted_auth_res, sequence) = channel.read_with_sequece().await?;
        self.handle_auth_result(channel, auth_plugin_name, sequence, &encrypted_auth_res)
            .await
    }

    async fn handle_sha2_auth_result(
        &self,
        channel: &mut PacketChannel,
        sequence: u8,
        auth_res: &[u8],
    ) -> Result<(), BinlogError> {
        // buf[0] is the length of buf, always 1
        match auth_res[1] {
            // DeltaForge patch: fast authentication success is followed by
            // the server's OK or error packet (for example a refused
            // insecure transport); read it, so a refusal fails here and is
            // not left for the next command to misread.
            0x03 => {
                let (res, _) = channel.read_with_sequece().await?;
                CommandUtil::parse_result(&res)
            }

            0x04 => self.sha2_rsa_authenticate(channel, sequence).await,

            _ => Err(BinlogError::ConnectError(format!(
                "unexpected auth result for caching_sha2_password: {}",
                auth_res[1]
            ))),
        }
    }

    async fn sha2_rsa_authenticate(
        &self,
        channel: &mut PacketChannel,
        sequence: u8,
    ) -> Result<(), BinlogError> {
        // DeltaForge patch: over TLS the full authentication sends the
        // password itself (NUL-terminated), as the MySQL client does; the
        // channel is encrypted, so no RSA key exchange.
        if channel.is_tls() {
            let mut password = self.password.as_bytes().to_vec();
            password.push(0);
            channel.write(&password, sequence + 1).await?;
            let (auth_res, _) = channel.read_with_sequece().await?;
            return CommandUtil::parse_result(&auth_res);
        }
        // refer: https://mariadb.com/kb/en/caching_sha2_password-authentication-plugin/
        // try to get RSA key from server
        channel.write(&[0x02], sequence + 1).await?;
        let (rsa_res, sequence) = channel.read_with_sequece().await?;
        match rsa_res[0] {
            0x01 => {
                // try sha2 authentication with rsa
                let mut command = AuthSha2RsaPasswordCommand {
                    rsa_res: rsa_res[1..].to_vec(),
                    password: self.password.clone(),
                    scramble: self.scramble.clone(),
                };
                channel.write(&command.to_bytes()?, sequence + 1).await?;

                let (auth_res, _) = channel.read_with_sequece().await?;
                CommandUtil::parse_result(&auth_res)
            }

            _ => Err(BinlogError::ConnectError(format!(
                "failed to get RSA key from server for caching_sha2_password: {}",
                rsa_res[0]
            ))),
        }
    }
}
