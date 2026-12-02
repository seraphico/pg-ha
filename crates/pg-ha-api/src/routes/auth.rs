//! Basic Auth middleware for protected management endpoints.

use super::error::ApiError;
use axum::{
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::Next,
    response::IntoResponse,
};

use super::router_state::RouterState;

/// Basic Auth middleware — checks credentials on protected management endpoints.
/// If auth is not configured, all requests pass through.
pub(crate) async fn basic_auth_middleware(
    State(state): State<RouterState>,
    request: Request,
    next: Next,
) -> impl IntoResponse {
    if !state.auth.is_enabled() {
        // Auth not configured — pass through
        return next.run(request).await.into_response();
    }

    let expected_user = state.auth.username.as_deref().unwrap_or("");
    let expected_pass = state.auth.password.as_deref().unwrap_or("");

    // Extract Authorization header
    let auth_header = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());

    let authorized = if let Some(auth_value) = auth_header {
        if let Some(encoded) = auth_value.strip_prefix("Basic ") {
            use base64::Engine;
            base64::engine::general_purpose::STANDARD
                .decode(encoded.trim())
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .and_then(|decoded| {
                    decoded.split_once(':').map(|(u, p)| {
                        // Evaluate both so the time does not show which one failed.
                        let user_ok = constant_time_eq(u.as_bytes(), expected_user.as_bytes());
                        let pass_ok = constant_time_eq(p.as_bytes(), expected_pass.as_bytes());
                        user_ok & pass_ok
                    })
                })
                .unwrap_or(false)
        } else {
            false
        }
    } else {
        false
    };

    if authorized {
        next.run(request).await.into_response()
    } else {
        (
            [(header::WWW_AUTHENTICATE, "Basic realm=\"pg-ha\"")],
            ApiError::new(StatusCode::UNAUTHORIZED, "unauthorized", "Unauthorized"),
        )
            .into_response()
    }
}

/// Compare two byte strings without stopping at the first difference. The
/// length is not secret-protected beyond this: a length mismatch only adds
/// to the result, the loop still covers the longer input.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::constant_time_eq;

    #[test]
    fn constant_time_eq_matches_only_identical_bytes() {
        assert!(constant_time_eq(b"", b""));
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secreT"));
        assert!(!constant_time_eq(b"secret", b"secre"));
        assert!(!constant_time_eq(b"secre", b"secret"));
        assert!(!constant_time_eq(b"", b"x"));
        // A zero byte in the longer input is not mistaken for padding.
        assert!(!constant_time_eq(b"ab", b"ab\0"));
    }
}
