//! Codex-native project and user instruction discovery declarations.

use eliot_core::api::InstructionInventoryPath;
use eliot_core::api::InstructionReadStatus::Documented;
use eliot_core::api::harness::{ProjectInstructionRead, UserInstructionFiles};
use eliot_plugin::capabilities::{
    check_instruction_path, check_other_instruction_path, duplicate_instruction_error, leak_str,
    leak_strs,
};
use serde_json::{Map, Value};

pub(super) struct Instructions {
    pub inventory: &'static [InstructionInventoryPath],
    pub project_read: Option<ProjectInstructionRead>,
    pub user_files: Option<UserInstructionFiles>,
}

pub(super) fn validate_local(settings: &crate::settings::CodexSettings) -> eliot_core::Result<()> {
    check_instruction_path(
        "codex",
        "instructions.agents_file",
        &settings.instructions.agents_file,
    )?;
    check_instruction_path(
        "codex",
        "instructions.override_file",
        &settings.instructions.override_file,
    )?;
    check_instruction_path("codex", "files.home_dir", &settings.files.home_dir)?;
    if settings.instructions.agents_file == settings.instructions.override_file {
        return Err(duplicate_instruction_error(
            "codex",
            "instructions.override_file",
            &settings.instructions.override_file,
        ));
    }
    Ok(())
}

pub(super) fn validate_duplicates(
    settings: &crate::settings::CodexSettings,
) -> eliot_core::Result<()> {
    check_other_instruction_path(
        "codex",
        "instructions.agents_file",
        &settings.instructions.agents_file,
    )?;
    check_other_instruction_path(
        "codex",
        "instructions.override_file",
        &settings.instructions.override_file,
    )
}

pub(super) fn declare(settings: &crate::settings::CodexSettings) -> Instructions {
    let agents = leak_str(&settings.instructions.agents_file);
    let override_file = leak_str(&settings.instructions.override_file);
    let inventory = Box::leak(
        vec![
            InstructionInventoryPath {
                path: agents,
                inventory_rank: 0,
                primary_rank: 0,
            },
            InstructionInventoryPath {
                path: override_file,
                inventory_rank: 1,
                primary_rank: 1,
            },
        ]
        .into_boxed_slice(),
    );
    let paths =
        Box::leak(vec![(agents, Documented), (override_file, Documented)].into_boxed_slice());
    let user_files = Some(UserInstructionFiles {
        root_override_env: Some(leak_str(&settings.files.home_env)),
        home_subdir: leak_str(&settings.files.home_dir),
        paths: leak_strs([override_file, agents]),
    });
    Instructions {
        inventory,
        project_read: Some(ProjectInstructionRead {
            paths,
            report_version: false,
            byte_limit: Some(project_doc_max_bytes),
        }),
        user_files,
    }
}

fn project_doc_max_bytes(profile: &Value) -> u64 {
    profile
        .as_object()
        .and_then(project_doc_override)
        .unwrap_or_else(|| {
            crate::settings::load_or_defaults()
                .instructions
                .default_max_bytes
        })
}

/// The native override shared by the launch report and Codex argv.
pub(super) fn project_doc_override(profile: &Map<String, Value>) -> Option<u64> {
    profile.get("project_doc_max_bytes").and_then(Value::as_u64)
}
