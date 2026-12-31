//! The AWS SDK configuration of the SQS and SNS sinks: the region, an
//! endpoint override, the credentials (the default provider chain, the
//! resolved `*_ref` secrets, or an assumed role) and an HTTPS client on
//! rustls with the `ring` provider (the provider the rest of the process
//! uses).

use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_credential_types::Credentials;
use aws_credential_types::provider::SharedCredentialsProvider;
use deltaforge_config::AwsMessageCfg;
use zeroize::Zeroizing;

/// The resolved `*_ref` credentials of a sink (zeroized on drop).
#[derive(Default)]
pub(crate) struct AwsSecrets {
    access_key_id: Option<Zeroizing<String>>,
    secret_access_key: Option<Zeroizing<String>>,
    session_token: Option<Zeroizing<String>>,
}

impl AwsSecrets {
    pub(crate) fn from_creds(creds: &crate::ResolvedSinkCreds) -> Self {
        let get = |f: &str| creds.get(f).map(|v| Zeroizing::new(v.to_string()));
        Self {
            access_key_id: get("access_key_id"),
            secret_access_key: get("secret_access_key"),
            session_token: get("session_token"),
        }
    }
}

/// The SDK configuration of a sink.
pub(crate) async fn sdk_config(
    cfg: &AwsMessageCfg,
    secrets: &AwsSecrets,
    target_region: Option<&str>,
) -> SdkConfig {
    use aws_smithy_http_client::tls;
    let http = aws_smithy_http_client::Builder::new()
        .tls_provider(tls::Provider::Rustls(
            tls::rustls_provider::CryptoMode::Ring,
        ))
        .build_https();
    let mut loader =
        aws_config::defaults(BehaviorVersion::latest()).http_client(http);
    if let Some(r) = cfg.region.as_deref().or(target_region) {
        loader = loader.region(Region::new(r.to_string()));
    }
    if let Some(e) = &cfg.endpoint {
        loader = loader.endpoint_url(e.clone());
    }
    if let (Some(ak), Some(sk)) =
        (&secrets.access_key_id, &secrets.secret_access_key)
    {
        loader = loader.credentials_provider(Credentials::new(
            ak.as_str(),
            sk.as_str(),
            secrets.session_token.as_ref().map(|t| t.to_string()),
            None,
            "deltaforge-secret-ref",
        ));
    }
    let base = loader.load().await;
    let Some(role) = &cfg.role_arn else {
        return base;
    };
    let assumed = aws_config::sts::AssumeRoleProvider::builder(role.clone())
        .session_name("deltaforge")
        .configure(&base)
        .build()
        .await;
    base.into_builder()
        .credentials_provider(SharedCredentialsProvider::new(assumed))
        .build()
}

/// Whether an AWS service error code is worth a resend (throttling or a
/// server-side fault); every other code is fatal.
pub(crate) fn retryable_code(code: &str) -> bool {
    matches!(
        code,
        "Throttling"
            | "ThrottlingException"
            | "RequestThrottled"
            | "RequestLimitExceeded"
            | "TooManyRequestsException"
            | "ServiceUnavailable"
            | "InternalError"
            | "InternalFailure"
            | "KMSThrottlingException"
            | "KMSThrottling"
            | "KmsThrottled"
            | "Throttled"
            | "ThrottledException"
    )
}

/// Whether an HTTP status of a service error is worth a resend.
pub(crate) fn retryable_status(status: u16) -> bool {
    status == 429 || status >= 500
}

/// The region in an SQS queue URL (`https://sqs.<region>.amazonaws.com/...`)
/// or an ARN (`arn:aws:<service>:<region>:...`).
pub(crate) fn region_of_target(target: &str) -> Option<String> {
    if let Some(rest) = target.strip_prefix("arn:") {
        let region = rest.split(':').nth(2)?;
        return (!region.is_empty()).then(|| region.to_string());
    }
    let host = target.split("://").nth(1)?.split('/').next()?;
    let mut parts = host.split('.');
    let (service, region) = (parts.next()?, parts.next()?);
    (matches!(service, "sqs" | "sns") && host.ends_with(".amazonaws.com"))
        .then(|| region.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn throttling_and_server_faults_are_retryable() {
        for code in [
            "Throttled",
            "KMSThrottling",
            "RequestThrottled",
            "ThrottlingException",
        ] {
            assert!(retryable_code(code), "{code}");
        }
        assert!(!retryable_code("AccessDenied"));
        assert!(
            retryable_status(429)
                && retryable_status(503)
                && retryable_status(500)
        );
        assert!(!retryable_status(400) && !retryable_status(403));
    }

    #[test]
    fn the_region_comes_from_the_target() {
        assert_eq!(
            region_of_target("https://sqs.eu-west-1.amazonaws.com/1/q")
                .as_deref(),
            Some("eu-west-1")
        );
        assert_eq!(
            region_of_target("arn:aws:sns:ap-south-1:1:t.fifo").as_deref(),
            Some("ap-south-1")
        );
        assert_eq!(
            region_of_target("http://127.0.0.1:4566/000000000000/q"),
            None
        );
    }
}
