//! Claude Code native project and user instruction discovery declarations.

use eliot_core::api::InstructionInventoryPath;
use eliot_core::api::InstructionReadStatus::{Documented, Unknown};
use eliot_core::api::harness::{ProjectInstructionRead, UserInstructionFiles};
use eliot_plugin::capabilities::{
    check_instruction_path, check_other_instruction_path, duplicate_instruction_error, leak_one,
    leak_str,
};

pub(super) struct Instructions {
    pub inventory: &'static [InstructionInventoryPath],
    pub project_read: Option<ProjectInstructionRead>,
    pub user_files: Option<UserInstructionFiles>,
}

fn inventory_paths(settings: &crate::settings::ClaudeSettings) -> [(&'static str, String); 4] {
    let dir = &settings.files.project_settings_dir;
    let claude = &settings.instructions.claude_md;
    let local = &settings.instructions.claude_local_md;
    [
        ("instructions.claude_md", claude.clone()),
        ("instructions.claude_local_md", local.clone()),
        ("instructions.claude_md", format!("{dir}/{claude}")),
        ("instructions.claude_local_md", format!("{dir}/{local}")),
    ]
}

pub(super) fn validate_local(settings: &crate::settings::ClaudeSettings) -> eliot_core::Result<()> {
    check_instruction_path(
        "claude",
        "instructions.agents_file",
        &settings.instructions.agents_file,
    )?;
    check_instruction_path(
        "claude",
        "instructions.claude_md",
        &settings.instructions.claude_md,
    )?;
    check_instruction_path(
        "claude",
        "instructions.claude_local_md",
        &settings.instructions.claude_local_md,
    )?;
    check_instruction_path(
        "claude",
        "files.project_settings_dir",
        &settings.files.project_settings_dir,
    )?;
    check_instruction_path("claude", "files.home_dir", &settings.files.home_dir)?;
    let paths = inventory_paths(settings);
    for (index, (key, path)) in paths.iter().enumerate() {
        if paths[..index].iter().any(|(_, prior)| prior == path) {
            return Err(duplicate_instruction_error("claude", key, path));
        }
    }
    Ok(())
}

pub(super) fn validate_duplicates(
    settings: &crate::settings::ClaudeSettings,
) -> eliot_core::Result<()> {
    for (key, path) in inventory_paths(settings) {
        check_other_instruction_path("claude", key, &path)?;
    }
    Ok(())
}

pub(super) fn declare(settings: &crate::settings::ClaudeSettings) -> Instructions {
    let agents = leak_str(&settings.instructions.agents_file);
    let claude = leak_str(&settings.instructions.claude_md);
    let local = leak_str(&settings.instructions.claude_local_md);
    let project_dir = leak_str(&settings.files.project_settings_dir);
    let nested_claude = leak_str(&format!("{project_dir}/{claude}"));
    let nested_local = leak_str(&format!("{project_dir}/{local}"));
    let inventory = Box::leak(
        vec![
            InstructionInventoryPath {
                path: claude,
                inventory_rank: 2,
                primary_rank: 2,
            },
            InstructionInventoryPath {
                path: local,
                inventory_rank: 3,
                primary_rank: 5,
            },
            InstructionInventoryPath {
                path: nested_claude,
                inventory_rank: 4,
                primary_rank: 3,
            },
            InstructionInventoryPath {
                path: nested_local,
                inventory_rank: 5,
                primary_rank: 6,
            },
        ]
        .into_boxed_slice(),
    );
    let project_read = Some(ProjectInstructionRead {
        paths: Box::leak(
            vec![
                (agents, Unknown),
                (claude, Documented),
                (local, Documented),
                (nested_claude, Documented),
                (nested_local, Unknown),
            ]
            .into_boxed_slice(),
        ),
        report_version: true,
        byte_limit: None,
    });
    let user_files = Some(UserInstructionFiles {
        root_override_env: Some(leak_str(&settings.files.config_dir_env)),
        home_subdir: leak_str(&settings.files.home_dir),
        paths: leak_one(claude),
    });
    Instructions {
        inventory,
        project_read,
        user_files,
    }
}
