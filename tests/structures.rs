//! Tests for verifying that:
//! - every `nexus_structure` in `structures/` gives expected output when parsed
//! - the (generated) committed JSON schema is up to date
use kafka_file_writer::writer_modules::default_registry;
use std::path::{Path, PathBuf};
use std::process::Command;

const EXPECTED_FAILURES: &[&str] = &["broken.json", "invalid_modules.json"];

/// Run the `structure_verify` binary on a given file.
fn verify(path: &Path) -> Result<(), String> {
    let output = Command::new(env!("CARGO_BIN_EXE_structure_verify"))
        .arg(path)
        .output()
        .map_err(|e| e.to_string())?;
    if output.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&output.stderr).into_owned())
    }
}

fn structures() -> Vec<PathBuf> {
    std::fs::read_dir(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("structures"))
        .unwrap()
        .map(|f| f.unwrap().path())
        .collect()
}

#[test]
fn all_structures_verify_as_expected() {
    let mut problems = vec![];
    for path in &structures() {
        match (
            verify(path),
            EXPECTED_FAILURES.contains(&path.file_name().unwrap().to_str().unwrap()),
        ) {
            (Ok(()), false) | (Err(_), true) => {}
            (Ok(()), true) => problems.push(format!("{path:?}: unexpectedly passed")),
            (Err(e), false) => problems.push(format!("{path:?}: failed:\n{e}")),
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n\n"));
}

#[test]
fn schema_agrees_with_parser() {
    let schema = serde_json::to_value(
        default_registry()
            .json_schema()
            .expect("schema generation should succeed"),
    )
    .expect("serializable");
    let validator = jsonschema::validator_for(&schema).expect("schema should be valid");
    let mut problems = vec![];
    for path in &structures() {
        let text = std::fs::read_to_string(path).expect("readable fixture");
        // Fixtures that aren't valid JSON can't be checked against a schema.
        let Ok(instance) = serde_json::from_str::<serde_json::Value>(&text) else {
            continue;
        };
        if validator.is_valid(&instance)
            == EXPECTED_FAILURES.contains(&path.file_name().unwrap().to_str().unwrap())
        {
            problems.push(format!("{path:?}: schema disagrees with the parser"));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn committed_schema_is_up_to_date() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("schemas/nexus_structure.schema.json");
    let committed: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("schema file should exist"))
            .expect("schema file should be valid JSON");
    let generated = serde_json::to_value(
        default_registry()
            .json_schema()
            .expect("schema generation should succeed"),
    )
    .expect("serializable");
    assert_eq!(
        committed, generated,
        "{path:?} is out of date, regenerate with:\n  cargo run --bin generate_nexus_structure_schema"
    );
}
