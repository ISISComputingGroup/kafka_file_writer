//! Regenerate the JSON schema for `nexus_structure`.
//!
//! ```shell
//! cargo run --bin generate_nexus_structure_schema
//! ```

use kafka_file_writer::writer_modules::default_registry;
use miette::{IntoDiagnostic, Result};
use std::path::PathBuf;

fn main() -> Result<()> {
    let schema =
        serde_json::to_string_pretty(&default_registry().json_schema()?).into_diagnostic()?;
    std::fs::write(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("schemas")
            .join("nexus_structure.schema.json"),
        schema + "\n",
    )
    .into_diagnostic()
}
