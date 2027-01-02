//! Antigravity project instruction discovery.

use eliot_core::api::InstructionInventoryPath;
use eliot_plugin::capabilities::{check_instruction_path, check_other_instruction_path, leak_str};

pub(super) struct Instructions {
    pub inventory: &'static [InstructionInventoryPath],
}

pub(super) fn validate_local(
    settings: &crate::settings::AntigravitySettings,
) -> eliot_core::Result<()> {
    check_instruction_path(
        "antigravity",
        "files.instructions_project_path",
        &settings.files.instructions_project_path,
    )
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
    Instructions { inventory }
}
