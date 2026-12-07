//! Opt-in gate for Python and JavaScript steps on workers.
//!
//! A worker runs shipped Python or JavaScript only when code shipping is enabled
//! (`Config::allow_code_shipping`, env `ATOMIC_ALLOW_CODE_SHIPPING=1`) and a non-empty cluster
//! auth token is configured. Otherwise the step fails with a typed [`CodeShippingError`]; the
//! worker keeps running and the driver receives a failure envelope.

use std::sync::atomic::{AtomicBool, Ordering};

use thiserror::Error;

use crate::error::ComputeError;

static ENABLED_BY_CONFIG: AtomicBool = AtomicBool::new(false);

/// Why a Python or JavaScript step was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CodeShippingError {
    #[error(
        "code_shipping_disabled: this worker does not run Python or JavaScript steps; set \
         ATOMIC_ALLOW_CODE_SHIPPING=1 (and an auth token) to enable them"
    )]
    Disabled,
    #[error(
        "code_shipping_no_token: Python and JavaScript steps require a non-empty auth token \
         (ATOMIC_AUTH_TOKEN) on the worker"
    )]
    MissingToken,
}

impl CodeShippingError {
    /// Stable tag, also the prefix of the error message.
    pub fn code(self) -> &'static str {
        match self {
            Self::Disabled => "code_shipping_disabled",
            Self::MissingToken => "code_shipping_no_token",
        }
    }
}

impl From<CodeShippingError> for ComputeError {
    fn from(e: CodeShippingError) -> Self {
        ComputeError::InvalidPayload(e.to_string())
    }
}

/// Record the configured policy. Called when a context starts; it only ever enables, so a
/// second context in the same process cannot silently switch the policy off under a running
/// worker.
pub fn apply_config(allow_code_shipping: bool) {
    if allow_code_shipping {
        ENABLED_BY_CONFIG.store(true, Ordering::SeqCst);
    }
}

fn env_enabled() -> bool {
    std::env::var("ATOMIC_ALLOW_CODE_SHIPPING")
        .map(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "True"))
        .unwrap_or(false)
}

/// The decision, as a pure function of its inputs.
pub fn evaluate(allowed: bool, token: Option<&str>) -> Result<(), CodeShippingError> {
    if !allowed {
        return Err(CodeShippingError::Disabled);
    }
    match token {
        Some(t) if !t.is_empty() => Ok(()),
        _ => Err(CodeShippingError::MissingToken),
    }
}

/// Check the current process against the policy.
pub fn check_code_shipping() -> Result<(), CodeShippingError> {
    let allowed = ENABLED_BY_CONFIG.load(Ordering::SeqCst) || env_enabled();
    let token = atomic_data::env::get_auth_token();
    evaluate(allowed, token.as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_disabled_default() {
        assert_eq!(evaluate(false, Some("t")), Err(CodeShippingError::Disabled));
    }

    #[test]
    fn test_token_required() {
        assert_eq!(evaluate(true, None), Err(CodeShippingError::MissingToken));
        assert_eq!(
            evaluate(true, Some("")),
            Err(CodeShippingError::MissingToken)
        );
    }

    #[test]
    fn test_enabled_ok() {
        assert_eq!(evaluate(true, Some("secret")), Ok(()));
    }
}
