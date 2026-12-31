//! Muse native project instruction discovery declarations.

use eliot_core::api::InstructionReadStatus::NotNative;
use eliot_core::api::harness::ProjectInstructionRead;
use eliot_plugin::capabilities::{check_instruction_path, duplicate_instruction_error, leak_str};

pub(super) fn validate_local(settings: &crate::settings::MuseSettings) -> eliot_core::Result<()> {
    check_instruction_path(
        "muse",
        "instructions.agents_file",
        &settings.instructions.agents_file,
    )?;
    check_instruction_path(
        "muse",
        "instructions.override_file",
        &settings.instructions.override_file,
    )?;
    if settings.instructions.agents_file == settings.instructions.override_file {
        return Err(duplicate_instruction_error(
            "muse",
            "instructions.override_file",
            &settings.instructions.override_file,
        ));
    }
    Ok(())
}

pub(super) fn project_read(
    settings: &crate::settings::MuseSettings,
) -> Option<ProjectInstructionRead> {
    let agents = leak_str(&settings.instructions.agents_file);
    let override_file = leak_str(&settings.instructions.override_file);
    Some(ProjectInstructionRead {
        paths: Box::leak(vec![(agents, NotNative), (override_file, NotNative)].into_boxed_slice()),
        report_version: false,
        byte_limit: None,
    })
}
