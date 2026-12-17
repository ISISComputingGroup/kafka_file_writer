//! Contains the definitions of all writer modules implemented by this file-writer.
use crate::run_writer::nexus_structure::NexusFileStructure;
use crate::writer_module_factories::WriterModuleFactories;
use crate::writer_modules::program_name::ProgramName;
use crate::writer_modules::run_time_metadata::RunTimeMetadata;
use ixseblock::IXseblock;
use nxevent_data::NXeventdata;
use schemars::Schema;
use schemars::generate::SchemaSettings;
use serde_json::{Value, json};

pub mod ixseblock;
pub mod nxevent_data;
pub mod program_name;
pub mod run_time_metadata;

/// The set of writer-modules available in this file writer.
///
/// New writer modules must be added to this list in order to be usable.
pub fn default_registry() -> WriterModuleFactories {
    let mut registry = WriterModuleFactories::empty();
    registry.register_module::<IXseblock>();
    registry.register_module::<NXeventdata>();
    registry.register_module::<RunTimeMetadata>();
    registry.register_module::<ProgramName>();
    registry
}

/// Generate a JSON schema for `nexus_structure`, including the config of each
/// writer module
pub fn json_schema() -> Schema {
    let mut generator = SchemaSettings::draft2020_12().into_generator();
    let modules: Vec<Value> = default_registry()
        .config_schemas(&mut generator)
        .into_iter()
        .map(|(name, config, config_required)| {
            json!({
                "type": "object",
                "properties": {
                    "type": { "const": "module" },
                    "module": { "const": name },
                    "config": config,
                },
                "required": if config_required {
                    json!(["type", "module", "config"])
                } else {
                    json!(["type", "module"])
                },
                "additionalProperties": false,
            })
        })
        .collect();

    // The derived `module` variant accepts any `config`, because config is only
    // parsed once the module name is known - swap it for one variant per module.
    let mut schema = generator.into_root_schema_for::<NexusFileStructure>();
    let module_variant = schema
        .pointer_mut("/$defs/NexusStructureItem/oneOf")
        .and_then(Value::as_array_mut)
        .and_then(|variants| {
            variants
                .iter_mut()
                .find(|variant| variant.pointer("/properties/type/const") == Some(&json!("module")))
        })
        .expect("derived schema should contain a `module` variant");
    *module_variant = json!({ "oneOf": modules });
    schema
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_registry_does_not_have_duplicate_names() {
        assert!(
            !default_registry().has_duplicated_module_names(),
            "Default registry has modules with duplicate names"
        );
    }
}
