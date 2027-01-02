//! Repository-wide admission control, serialized with lease creation.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BrakeLevel {
    #[default]
    Green,
    Amber,
    Red,
    Incident,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkKind {
    #[default]
    Feature,
    Repair,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Brake {
    pub level: BrakeLevel,
    pub reason: Option<String>,
}

#[derive(Debug, thiserror::Error, Serialize)]
#[error("admission brake is {level:?}: feature work is blocked. {next_action}")]
pub struct AdmissionDenied {
    pub level: BrakeLevel,
    pub reason: Option<String>,
    pub next_action: &'static str,
}

impl Brake {
    pub(crate) fn admit(self, kind: WorkKind) -> Result<(), AdmissionDenied> {
        if kind == WorkKind::Feature && matches!(self.level, BrakeLevel::Red | BrakeLevel::Incident) {
            return Err(AdmissionDenied {
                level: self.level,
                reason: self.reason,
                next_action: "Wait for green or amber. For a repair, use `git mq wt new <name> --kind repair`.",
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_absent_state_defaults_to_green() {
        use crate::engine::lock::{write_atomic, MqPaths};

        let tmp = tempfile::tempdir().unwrap();
        let paths = MqPaths::from_common_dir(tmp.path());
        assert_eq!(Brake::status(&paths).unwrap(), Brake::default());
        write_atomic(&paths.root.join("brake.json"), b"{}").unwrap();
        assert!(Brake::status(&paths).is_err());
        let brake = Brake {
            level: BrakeLevel::Incident,
            reason: Some("queue backlog".into()),
        };
        brake.set(&paths).unwrap();
        assert_eq!(Brake::status(&paths).unwrap(), brake);
        Brake::default().set(&paths).unwrap();
        assert_eq!(Brake::status(&paths).unwrap(), Brake::default());
    }

    #[test]
    fn repairs_always_pass_and_features_require_green_or_amber() {
        use BrakeLevel::*;
        for level in [Green, Amber, Red, Incident] {
            let brake = || Brake { level, reason: None };
            assert!(brake().admit(WorkKind::Repair).is_ok());
            assert_eq!(brake().admit(WorkKind::Feature).is_ok(), matches!(level, Green | Amber));
        }
    }
}
