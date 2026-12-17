//! Bearer-token authentication of the REST API, with two roles.
//!
//! The token file holds one token per line: `admin <token>` or
//! `read <token>`. Blank lines and lines that start with `#` are ignored.
//! `/health` and `/ready` are open. A `read` token may use `GET` and `HEAD`;
//! an `admin` token may use every method.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::recovery::AdminToken;
use crate::reload::Reloading;

/// Routes that need no token.
const OPEN: &[&str] = &["/health", "/ready"];

/// What a token may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// `GET` and `HEAD`.
    Read,
    /// Every method.
    Admin,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Read => "read",
            Role::Admin => "admin",
        }
    }
}

/// The tokens of a token file, kept only as hashes.
#[derive(Debug)]
pub struct ApiTokens(Vec<(Role, AdminToken)>);

impl ApiTokens {
    /// Parse a token file. Every token must pass the admin token checks
    /// (at least 32 bytes); a duplicate token is refused.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut tokens: Vec<(Role, AdminToken, String)> = Vec::new();
        for (n, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let n = n + 1;
            let (role, token) =
                line.split_once(char::is_whitespace).ok_or_else(|| {
                    format!(
                        "line {n}: expected `admin <token>` or `read <token>`"
                    )
                })?;
            let role = match role {
                "admin" => Role::Admin,
                "read" => Role::Read,
                other => {
                    return Err(format!(
                        "line {n}: unknown role {other:?}; use admin or read"
                    ));
                }
            };
            let token = token.trim();
            let hashed =
                AdminToken::new(token).map_err(|e| format!("line {n}: {e}"))?;
            if tokens.iter().any(|(_, _, t)| t == token) {
                return Err(format!("line {n}: a duplicate token"));
            }
            tokens.push((role, hashed, token.to_string()));
        }
        if tokens.is_empty() {
            return Err("the token file has no token".into());
        }
        Ok(Self(tokens.into_iter().map(|(r, h, _)| (r, h)).collect()))
    }

    /// The role of `presented`. Every token is compared, so the time does
    /// not tell which token matched.
    pub fn role_of(&self, presented: &[u8]) -> Option<Role> {
        let mut found = None;
        for (role, token) in &self.0 {
            if token.matches(presented) && found.is_none() {
                found = Some(*role);
            }
        }
        found
    }
}

/// The text of a private file: a regular file, UTF-8, at most 64 KiB, that
/// gives no access to others and group read at most (see `check_mode`).
/// Symlinks are followed (a Kubernetes Secret mount is a chain of them);
/// the checks apply to the file that was opened. `what` names the file in
/// errors (for example `API token file`).
pub fn read_private_file(path: &Path, what: &str) -> Result<String, String> {
    use std::io::Read;
    let shown = path.display();
    let file = std::fs::File::open(path)
        .map_err(|e| format!("{what} {shown}: {e}"))?;
    let meta = file
        .metadata()
        .map_err(|e| format!("{what} {shown}: {e}"))?;
    if !meta.is_file() {
        return Err(format!("{what} {shown} is not a regular file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // The metadata of the open file, so a swap of the path after the
        // open cannot change what is checked.
        check_mode(meta.mode(), meta.uid())
            .map_err(|e| format!("{what} {shown} {e}"))?;
    }
    let mut raw = Vec::new();
    file.take(64 * 1024)
        .read_to_end(&mut raw)
        .map_err(|e| format!("{what} {shown}: {e}"))?;
    String::from_utf8(raw).map_err(|_| format!("{what} {shown} is not UTF-8"))
}

/// The access a private file may give, from its permission bits and its
/// owner's uid: no access by others ever; group read only when root owns
/// the file (a Kubernetes Secret mount with `fsGroup` is `root:<group>`,
/// mode `0440` or `0640`); else no group access.
#[cfg(unix)]
fn check_mode(mode: u32, owner: u32) -> Result<(), String> {
    let mode = mode & 0o777;
    let allowed_group = if owner == 0 { 0o040 } else { 0 };
    if mode & 0o077 & !allowed_group != 0 {
        return Err(format!(
            "is accessible by group or others (mode {mode:o}, owner uid \
             {owner}); restrict it with `chmod 600`, or own it by root \
             with mode 0640 or less"
        ));
    }
    Ok(())
}

/// The tokens of the API, loaded again when the token file changes.
#[derive(Clone)]
pub struct ApiAuth(Arc<Reloading<ApiTokens>>);

impl ApiAuth {
    /// Load the token file at `path`: an invalid file is a startup error.
    pub fn from_file(path: PathBuf) -> Result<Self, String> {
        let p = path.clone();
        let load = move || {
            let text = read_private_file(&p, "API token file")?;
            ApiTokens::parse(&text)
                .map_err(|e| format!("API token file {}: {e}", p.display()))
        };
        Ok(Self(Arc::new(Reloading::new(
            "API token file",
            vec![path],
            load,
        )?)))
    }

    /// The role of the request's bearer token, if any.
    fn role(&self, req: &Request) -> Option<Role> {
        let value = req.headers().get(header::AUTHORIZATION)?.to_str().ok()?;
        let (scheme, token) = value.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("bearer") {
            return None;
        }
        self.0.current().role_of(token.trim().as_bytes())
    }
}

/// The middleware of [`ApiAuth`] for every route of the API router.
pub async fn require_token(
    State(auth): State<ApiAuth>,
    mut req: Request,
    next: Next,
) -> Response {
    if OPEN.contains(&req.uri().path()) {
        return next.run(req).await;
    }
    let Some(role) = auth.role(&req) else {
        let mut resp = (
            StatusCode::UNAUTHORIZED,
            "a valid bearer token is required\n",
        )
            .into_response();
        resp.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Bearer"),
        );
        return resp;
    };
    let read_only = matches!(*req.method(), Method::GET | Method::HEAD);
    if !read_only && role != Role::Admin {
        return (StatusCode::FORBIDDEN, "this request needs an admin token\n")
            .into_response();
    }
    if !read_only {
        tracing::info!(
            method = %req.method(),
            path = %req.uri().path(),
            role = role.as_str(),
            "API write request"
        );
    }
    req.extensions_mut().insert(role);
    next.run(req).await
}

/// The router with the token check on every route.
pub fn protect(router: axum::Router, auth: ApiAuth) -> axum::Router {
    router.layer(axum::middleware::from_fn_with_state(auth, require_token))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Body;
    use axum::routing::get;
    use tower::ServiceExt as _;

    const ADMIN: &str = "admin-token-0123456789abcdefghijklmnop";
    const READ: &str = "read-token-0123456789abcdefghijklmnopqr";

    #[test]
    fn a_token_file_parses_roles_comments_and_blank_lines() {
        let t = ApiTokens::parse(&format!(
            "# operators\n\nadmin {ADMIN}\n  read   {READ}  \n"
        ))
        .unwrap();
        assert_eq!(t.role_of(ADMIN.as_bytes()), Some(Role::Admin));
        assert_eq!(t.role_of(READ.as_bytes()), Some(Role::Read));
        assert_eq!(t.role_of(b"another-token-0123456789abcdefghijk"), None);
        assert_eq!(t.role_of(b""), None);
    }

    #[test]
    fn bad_token_files_are_refused() {
        let err = |text: &str| ApiTokens::parse(text).unwrap_err();
        assert!(err("").contains("no token"));
        assert!(err("# only a comment\n").contains("no token"));
        assert!(err(&format!("owner {ADMIN}")).contains("unknown role"));
        assert!(err("admin short").contains("shorter than 32"));
        assert!(err(ADMIN).contains("expected"));
        assert!(
            err(&format!("admin {ADMIN}\nread {ADMIN}")).contains("duplicate")
        );
    }

    fn app(text: &str) -> Router {
        let dir = std::env::temp_dir().join(format!(
            "df-api-auth-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tokens");
        std::fs::write(&path, text).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(
                &path,
                std::fs::Permissions::from_mode(0o600),
            )
            .unwrap();
        }
        let auth = ApiAuth::from_file(path).unwrap();
        protect(
            Router::new()
                .route("/health", get(|| async { "ok" }))
                .route("/ready", get(|| async { "ok" }))
                .route(
                    "/pipelines",
                    get(|| async { "list" }).post(|| async { "created" }),
                ),
            auth,
        )
    }

    async fn status(
        app: &Router,
        method: &str,
        uri: &str,
        token: Option<&str>,
    ) -> u16 {
        let mut req = axum::http::Request::builder().method(method).uri(uri);
        if let Some(t) = token {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        app.clone()
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
            .as_u16()
    }

    #[tokio::test]
    async fn roles_decide_per_method_and_health_is_open() {
        let app = app(&format!("admin {ADMIN}\nread {READ}\n"));
        assert_eq!(status(&app, "GET", "/health", None).await, 200);
        assert_eq!(status(&app, "GET", "/ready", None).await, 200);
        assert_eq!(status(&app, "GET", "/pipelines", None).await, 401);
        assert_eq!(
            status(
                &app,
                "GET",
                "/pipelines",
                Some("wrong-token-0123456789abcdefghijklmn")
            )
            .await,
            401
        );
        assert_eq!(status(&app, "GET", "/pipelines", Some(READ)).await, 200);
        assert_eq!(status(&app, "POST", "/pipelines", Some(READ)).await, 403);
        assert_eq!(status(&app, "GET", "/pipelines", Some(ADMIN)).await, 200);
        assert_eq!(status(&app, "POST", "/pipelines", Some(ADMIN)).await, 200);
    }

    #[tokio::test]
    async fn an_unauthorized_reply_asks_for_a_bearer_token() {
        let app = app(&format!("admin {ADMIN}\n"));
        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/pipelines")
                    .header("authorization", format!("Basic {ADMIN}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 401);
        assert_eq!(resp.headers()["www-authenticate"], "Bearer");
    }

    #[cfg(unix)]
    #[test]
    fn a_root_owned_file_may_be_group_readable_and_nothing_more() {
        // A Kubernetes Secret mount with fsGroup: root:<group>, 0440 or
        // 0640.
        assert!(check_mode(0o440, 0).is_ok());
        assert!(check_mode(0o640, 0).is_ok());
        assert!(check_mode(0o400, 0).is_ok());
        assert!(check_mode(0o600, 0).is_ok());
        // Group write or execute, or any access by others: refused.
        assert!(check_mode(0o660, 0).is_err());
        assert!(check_mode(0o650, 0).is_err());
        assert!(check_mode(0o644, 0).is_err());
        assert!(check_mode(0o604, 0).is_err());
        // Another owner: no group or other access at all.
        assert!(check_mode(0o600, 10001).is_ok());
        assert!(check_mode(0o400, 10001).is_ok());
        assert!(check_mode(0o640, 10001).is_err());
        assert!(check_mode(0o440, 10001).is_err());
        assert!(check_mode(0o604, 10001).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_to_a_private_file_is_read() {
        // The layout of a Kubernetes Secret mount:
        // tokens -> ..data/tokens, ..data -> ..<timestamp>/.
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = std::env::temp_dir()
            .join(format!("df-api-auth-link-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let real = dir.join("..2026_12_17_00_00_00.1");
        std::fs::create_dir_all(&real).unwrap();
        let file = real.join("tokens");
        std::fs::write(&file, format!("admin {ADMIN}\n")).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600))
            .unwrap();
        symlink("..2026_12_17_00_00_00.1", dir.join("..data")).unwrap();
        symlink("..data/tokens", dir.join("tokens")).unwrap();
        let auth = ApiAuth::from_file(dir.join("tokens"));
        // The target's mode still counts.
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644))
            .unwrap();
        let open = read_private_file(&dir.join("tokens"), "API token file");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(auth.is_ok(), "{:?}", auth.err());
        assert!(open.unwrap_err().contains("mode 644"));
    }

    #[cfg(unix)]
    #[test]
    fn a_token_file_readable_by_others_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let path = std::env::temp_dir()
            .join(format!("df-api-auth-open-{}", std::process::id()));
        std::fs::write(&path, format!("admin {ADMIN}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))
            .unwrap();
        let err = ApiAuth::from_file(path.clone()).err().unwrap();
        assert!(err.contains("chmod 600"), "{err}");
        let _ = std::fs::remove_file(path);
    }
}
