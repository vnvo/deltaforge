use core::str;

#[derive(PartialEq, Clone)]
pub enum AuthPlugin {
    Unsupported,
    MySqlNativePassword,
    CachingSha2Password,
    /// DeltaForge patch: MariaDB's ed25519 plugin.
    ClientEd25519,
}

impl AuthPlugin {
    pub fn to_str(&self) -> &str {
        match self {
            AuthPlugin::MySqlNativePassword => "mysql_native_password",
            AuthPlugin::CachingSha2Password => "caching_sha2_password",
            AuthPlugin::ClientEd25519 => "client_ed25519",
            _ => "unsupported",
        }
    }

    pub fn from_name(name: &str) -> Self {
        match name.to_lowercase().as_str() {
            "mysql_native_password" => AuthPlugin::MySqlNativePassword,
            "caching_sha2_password" => AuthPlugin::CachingSha2Password,
            "client_ed25519" => AuthPlugin::ClientEd25519,
            _ => AuthPlugin::Unsupported,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::AuthPlugin;

    #[test]
    fn client_ed25519_is_known() {
        assert!(AuthPlugin::from_name("client_ed25519") == AuthPlugin::ClientEd25519);
        assert_eq!(AuthPlugin::ClientEd25519.to_str(), "client_ed25519");
    }
}
