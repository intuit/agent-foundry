use std::fmt;
use std::str::FromStr;
use std::sync::OnceLock;

use uuid::Uuid;

use crate::error::{FoundryError, Result};

/// Runtime roles a single `foundry` binary can take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeRole {
    /// Single-binary mode: HTTP API + scheduler. Starts the separate distributed
    /// runner worker and run dispatcher only when `FOUNDRY_DISTRIBUTED=1` is set
    /// (otherwise workflows and invocations run directly in-process).
    All,
    /// Stateless REST gateway only.
    Api,
    /// Consumes workflow runs and invocation requests.
    Runner,
    /// Runs leader-elected cron tick loop.
    Scheduler,
}

impl RuntimeRole {
    pub fn from_env() -> Result<Self> {
        match std::env::var("FOUNDRY_ROLE") {
            Ok(v) => Self::from_str(&v),
            Err(_) => Ok(Self::All),
        }
    }

    /// Returns this process's unique lease identity, rejecting `:` because
    /// lease holders use `{pod_id}:{claim_uuid}` as an unambiguous prefix format.
    pub fn validated_pod_id() -> Result<String> {
        if let Ok(v) = std::env::var("FOUNDRY_POD_NAME") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                if trimmed.contains(':') {
                    return Err(FoundryError::BadRequest(format!(
                        "FOUNDRY_POD_NAME {trimmed:?} must not contain ':'"
                    )));
                }
                return Ok(trimmed.to_string());
            }
        }
        if let Ok(raw_host) = std::env::var("HOSTNAME") {
            let trimmed = raw_host.trim();
            if trimmed.contains(':') {
                return Err(FoundryError::BadRequest(format!(
                    "HOSTNAME {trimmed:?} must not contain ':' (set FOUNDRY_POD_NAME without ':')"
                )));
            }
        }
        Ok(Self::pod_id())
    }

    /// Returns this process's unique lease identity (sanitizing any `:` to `-`
    /// so `{pod_id}:{claim_uuid}` prefix matching is never ambiguous).
    pub fn pod_id() -> String {
        if let Ok(v) = std::env::var("FOUNDRY_POD_NAME")
            && !v.trim().is_empty()
        {
            return v.trim().replace(':', "-");
        }
        static PROCESS_POD_ID: OnceLock<String> = OnceLock::new();
        PROCESS_POD_ID
            .get_or_init(|| {
                let host = std::env::var("HOSTNAME")
                    .ok()
                    .map(|s| s.trim().replace(':', "-"))
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "pod-local".to_string());
                let suffix = &Uuid::new_v4().simple().to_string()[..8];
                format!("{host}-{}-{suffix}", std::process::id())
            })
            .clone()
    }

    pub fn enable_api(self) -> bool {
        matches!(self, Self::All | Self::Api)
    }

    pub fn enable_runner(self) -> bool {
        matches!(self, Self::All | Self::Runner)
    }

    pub fn enable_scheduler(self) -> bool {
        matches!(self, Self::All | Self::Scheduler)
    }
}

impl FromStr for RuntimeRole {
    type Err = FoundryError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "all" => Ok(Self::All),
            "api" => Ok(Self::Api),
            "runner" => Ok(Self::Runner),
            "scheduler" => Ok(Self::Scheduler),
            other => Err(FoundryError::BadRequest(format!(
                "unknown role {other:?} (want one of: all, api, runner, scheduler)"
            ))),
        }
    }
}

impl fmt::Display for RuntimeRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::All => f.write_str("all"),
            Self::Api => f.write_str("api"),
            Self::Runner => f.write_str("runner"),
            Self::Scheduler => f.write_str("scheduler"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_roles() {
        assert_eq!("".parse::<RuntimeRole>().unwrap(), RuntimeRole::All);
        assert_eq!("api".parse::<RuntimeRole>().unwrap(), RuntimeRole::Api);
        assert_eq!(
            "RUNNER".parse::<RuntimeRole>().unwrap(),
            RuntimeRole::Runner
        );
        assert_eq!(
            "scheduler".parse::<RuntimeRole>().unwrap(),
            RuntimeRole::Scheduler
        );
        assert!("bogus".parse::<RuntimeRole>().is_err());
        assert!(RuntimeRole::All.enable_api());
        assert!(RuntimeRole::All.enable_runner());
        assert!(RuntimeRole::All.enable_scheduler());
        assert!(RuntimeRole::Api.enable_api());
        assert!(!RuntimeRole::Api.enable_runner());
        assert!(RuntimeRole::Runner.enable_runner());
        assert!(!RuntimeRole::Runner.enable_api());
        assert!(RuntimeRole::Scheduler.enable_scheduler());
    }

    #[test]
    fn enable_matrix_and_display_are_exhaustive() {
        let cases = [
            (RuntimeRole::All, "all", (true, true, true)),
            (RuntimeRole::Api, "api", (true, false, false)),
            (RuntimeRole::Runner, "runner", (false, true, false)),
            (RuntimeRole::Scheduler, "scheduler", (false, false, true)),
        ];
        for (role, text, (api, runner, scheduler)) in cases {
            assert_eq!(role.to_string(), text);
            assert_eq!(role.enable_api(), api, "{text} api");
            assert_eq!(role.enable_runner(), runner, "{text} runner");
            assert_eq!(role.enable_scheduler(), scheduler, "{text} scheduler");
            assert_eq!(text.parse::<RuntimeRole>().unwrap(), role);
        }
        assert_eq!("  Api\t".parse::<RuntimeRole>().unwrap(), RuntimeRole::Api);
        assert!(matches!(
            "bogus".parse::<RuntimeRole>(),
            Err(FoundryError::BadRequest(_))
        ));
    }

    #[test]
    fn pod_id_env_override_and_validation() {
        // SAFETY: this is the only test in the crate mutating these vars; other
        // tests do not read them.
        unsafe {
            std::env::set_var("FOUNDRY_POD_NAME", "  my-pod:x  ");
            assert_eq!(RuntimeRole::pod_id(), "my-pod-x");
            assert!(matches!(
                RuntimeRole::validated_pod_id(),
                Err(FoundryError::BadRequest(_))
            ));
            std::env::set_var("FOUNDRY_POD_NAME", "  clean-pod  ");
            assert_eq!(RuntimeRole::validated_pod_id().unwrap(), "clean-pod");
            std::env::remove_var("FOUNDRY_POD_NAME");
            std::env::set_var("HOSTNAME", "bad:host");
            if std::env::var("FOUNDRY_POD_NAME").is_err() {
                assert!(matches!(
                    RuntimeRole::validated_pod_id(),
                    Err(FoundryError::BadRequest(_))
                ));
            }
            std::env::remove_var("HOSTNAME");
        }
    }
}
