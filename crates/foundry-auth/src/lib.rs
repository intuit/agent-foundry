//! Request identity and resource permissions for the Foundry gateway.
//!
//! A [`Verifier`] turns request headers into an [`Identity`]. The [`Authorizer`]
//! checks that identity against a resource and the requested [`Action`].

pub mod authz;
pub mod verifier;

pub use authz::{Action, Authorizer, ResourceRef, Sharer};
pub use verifier::{
    Auditor, DisabledVerifier, Identity, OidcVerifier, ProxyHeaderVerifier, SYSTEM_SUBJECT,
    SessionScope, SessionVerifier, StaticJwtVerifier, Verifier, verifier_from_env,
};
