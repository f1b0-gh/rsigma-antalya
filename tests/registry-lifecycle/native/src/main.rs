//! Process boundary for native lifecycle qualification on host-verified inputs.
#![forbid(unsafe_code)]
use detectr::{
    ProjectionPlan, RetainedNormalizedInput, project_events,
    registry::{NativeConfig, RegistryPackage, processing_digest},
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{env, fs, io, path::Path};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("expected bindings, project, activate or evaluate and a private fixture directory")]
    Arguments,
    #[error("mismatched activation unexpectedly admitted")]
    UnexpectedAdmission,
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Native(#[from] detectr::Error),
}

fn read<T: DeserializeOwned>(path: &Path) -> Result<T, Error> {
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

fn execute(root: &Path, action: &str, pin: Option<&str>) -> Result<Value, Error> {
    match action {
        "bindings" => Ok(json!(processing_digest(&NativeConfig::default())?)),
        "project" => {
            let input = RetainedNormalizedInput::admit(
                &fs::read(root.join("input.json"))?,
                &fs::read_to_string(root.join("input.sha256"))?,
            )?;
            let plan = ProjectionPlan::admit(&fs::read(root.join("projection.json"))?)?;
            Ok(serde_json::to_value(project_events(
                &plan,
                &input,
                1_794_312_001,
            )?)?)
        }
        "activate" | "evaluate" | "refuse-context" => {
            let package = RegistryPackage::admit(
                &fs::read(root.join("current.json"))?,
                pin.ok_or(Error::Arguments)?,
                &read(&root.join("scope.json"))?,
                &read(&root.join("native-context.json"))?,
                NativeConfig::default(),
            );
            if action == "refuse-context" {
                return match package {
                    Err(detectr::Error::Registry(
                        rsigma_data::registry::RegistryError::Context,
                    )) => Ok(
                        json!({"package_sha256":pin,"target":"native","refusal":"RegistryContext"}),
                    ),
                    Err(error) => Err(error.into()),
                    Ok(_) => Err(Error::UnexpectedAdmission),
                };
            }
            let package = package?;
            let response = if action == "activate" {
                json!({"package_sha256":package.package_id(), "generation":package.generation(),
                       "lease":package.valid_until(),"target":"native"})
            } else {
                serde_json::to_value(package.evaluate(&read(&root.join("batch.json"))?)?)?
            };
            package.validate_live()?;
            Ok(response)
        }
        _ => Err(Error::Arguments),
    }
}

fn main() -> Result<(), Error> {
    let params: Vec<_> = env::args().skip(1).collect();
    let (action, root, pin) = match params.as_slice() {
        [action, root] => (action, root, None),
        [action, root, pin] => (action, root, Some(pin.as_str())),
        _ => return Err(Error::Arguments),
    };
    serde_json::to_writer(io::stdout().lock(), &execute(Path::new(root), action, pin)?)?;
    Ok(())
}
