//! Antigravity native user instruction discovery declaration.

use eliot_core::api::InstructionInventoryPath;
use eliot_core::api::harness::UserInstructionFiles;
use eliot_plugin::capabilities::{
    check_instruction_path, check_other_instruction_path, leak_str, leak_strs,
};

pub(super) struct Instructions {
    pub inventory: &'static [InstructionInventoryPath],
    pub user_files: Option<UserInstructionFiles>,
}

pub(super) fn validate_local(
    settings: &crate::settings::AntigravitySettings,
) -> eliot_core::Result<()> {
    check_instruction_path(
        "antigravity",
        "files.instructions_project_path",
        &settings.files.instructions_project_path,
    )?;
    check_instruction_path(
        "antigravity",
        "files.instructions_home_subdir",
        &settings.files.instructions_home_subdir,
    )?;
    for path in &settings.files.instructions_user_paths {
        check_instruction_path("antigravity", "files.instructions_user_paths", path)?;
    }
    Ok(())
}

pub(super) fn validate_duplicates(
    settings: &crate::settings::AntigravitySettings,
) -> eliot_core::Result<()> {
    check_other_instruction_path(
        "antigravity",
        "files.instructions_project_path",
        &settings.files.instructions_project_path,
    )
}

pub(super) fn declare(settings: &crate::settings::AntigravitySettings) -> Instructions {
    let project_path = leak_str(&settings.files.instructions_project_path);
    let inventory = Box::leak(
        vec![InstructionInventoryPath {
            path: project_path,
            inventory_rank: 6,
            primary_rank: 4,
        }]
        .into_boxed_slice(),
    );
    let user_files = Some(UserInstructionFiles {
        root_override_env: None,
        home_subdir: leak_str(&settings.files.instructions_home_subdir),
        paths: leak_strs(&settings.files.instructions_user_paths),
    });
    Instructions {
        inventory,
        user_files,
    }
}
