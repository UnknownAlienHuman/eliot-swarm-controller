//! OpenCode native project and user instruction discovery declarations.

use eliot_core::api::InstructionInventoryPath;
use eliot_core::api::InstructionReadStatus::{Conditional, Documented};
use eliot_core::api::harness::{ProjectInstructionRead, UserInstructionFiles};
use eliot_plugin::capabilities::{
    check_instruction_path, duplicate_instruction_error, leak_one, leak_str,
};

pub(super) struct Instructions {
    pub inventory: &'static [InstructionInventoryPath],
    pub project_read: Option<ProjectInstructionRead>,
    pub user_files: Option<UserInstructionFiles>,
}

pub(super) fn validate_local(
    settings: &crate::settings::OpencodeSettings,
) -> eliot_core::Result<()> {
    check_instruction_path("opencode", "files.agents_file", &settings.files.agents_file)?;
    check_instruction_path(
        "opencode",
        "instructions.claude_file",
        &settings.instructions.claude_file,
    )?;
    check_instruction_path(
        "opencode",
        "files.config_dir_name",
        &settings.files.config_dir_name,
    )?;
    check_instruction_path(
        "opencode",
        "files.config_fallback_dir",
        &settings.files.config_fallback_dir,
    )?;
    if settings.files.agents_file == settings.instructions.claude_file {
        return Err(duplicate_instruction_error(
            "opencode",
            "instructions.claude_file",
            &settings.instructions.claude_file,
        ));
    }
    Ok(())
}

pub(super) fn declare(settings: &crate::settings::OpencodeSettings) -> Instructions {
    let agents = leak_str(&settings.files.agents_file);
    let claude = leak_str(&settings.instructions.claude_file);
    let project_read = Some(ProjectInstructionRead {
        paths: Box::leak(vec![(agents, Documented), (claude, Conditional)].into_boxed_slice()),
        report_version: false,
        byte_limit: None,
    });
    let user_path = leak_str(&format!(
        "{}/{}",
        settings.files.config_dir_name, settings.files.agents_file
    ));
    let user_files = Some(UserInstructionFiles {
        root_override_env: Some(leak_str(&settings.env.xdg_config_home)),
        home_subdir: leak_str(&settings.files.config_fallback_dir),
        paths: leak_one(user_path),
    });
    Instructions {
        inventory: &[],
        project_read,
        user_files,
    }
}
