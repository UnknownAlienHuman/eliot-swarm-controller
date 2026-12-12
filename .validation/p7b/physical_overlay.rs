
#[cfg(all(test, windows))]
mod p7b_physical_fixture {
    use super::*;
    use crate::platform::script_file::CleanupPath;

    fn git(cwd: &Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git").current_dir(cwd).args(args)
            .env("GIT_CONFIG_NOSYSTEM", "1").env("GIT_CONFIG_GLOBAL", cwd.parent().unwrap().join("git-global.empty"))
            .env("GIT_TERMINAL_PROMPT", "0").output().unwrap();
        assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }

    #[test]
    fn held_root_and_late_namespace_match_only_the_created_worktree() {
        let root = std::env::temp_dir().join(format!("swarm-p7b-fixture-{}", ulid::Ulid::generate()));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("git-global.empty"), b"").unwrap();
        let repo = root.join("repo");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-b", "main"]);
        git(&repo, &["-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-m", "fixture"]);
        let path = root.join("worktree");
        let path_text = path.to_str().unwrap();
        git(&repo, &["worktree", "add", "-b", "fixture", path_text]);
        let identity = CleanupPath::open(&path).unwrap().creation_identity().unwrap();
        let tip = git(&path, &["rev-parse", "HEAD"]);
        let preparation = WorkspacePreparation {
            agent: "p7b-fixture".into(), target_generation: 1, start_command_id: "start".into(),
            project: "fixture".into(), repo_path: repo.to_str().unwrap().into(),
            repo_common_dir: repo.join(".git").to_str().unwrap().into(), requested_branch: "fixture".into(),
            base_ref: None, base_oid: tip.clone(), worktree_path: path_text.into(),
            frozen_setup: Vec::new(), phase: WorkspacePhase::Removing, setup_index: 0,
            outcome: Some(json!({"worktree_identity":identity, "native_git_write_dispatched":false})),
            updated_at: 0,
        };
        let expected = retained_worktree_identity(&preparation).unwrap();
        {
            let mut guard = WorktreeWriteGuard::prepare(&path).unwrap();
            guard.require_creation_identity(expected).unwrap();
            guard.activate().unwrap();
            require_present_worktree_identity(&preparation).unwrap();
            guard.restore().unwrap();
        }
        let aside = root.join("old-root");
        std::fs::rename(&path, &aside).unwrap();
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("leave-alone.txt"), b"fixture replacement").unwrap();
        let guard = WorktreeWriteGuard::prepare(&path).unwrap();
        assert_eq!(guard.require_creation_identity(expected).unwrap_err().code, ErrorCode::IdentityChanged);
        drop(guard);
        assert_eq!(require_present_worktree_identity(&preparation).unwrap_err().code, ErrorCode::IdentityChanged);
        assert_eq!(std::fs::read(path.join("leave-alone.txt")).unwrap(), b"fixture replacement");
        assert_eq!(git(&repo, &["rev-parse", "refs/heads/fixture"]), tip);
        std::fs::remove_file(path.join("leave-alone.txt")).unwrap();
        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(&aside, &path).unwrap();
        let mut guard = WorktreeWriteGuard::prepare(&path).unwrap();
        guard.require_creation_identity(expected).unwrap();
        guard.activate().unwrap();
        require_present_worktree_identity(&preparation).unwrap();
        git(&repo, &["worktree", "remove", "--", path_text]);
        guard.restore().unwrap();
        assert!(!path.exists());
        assert_eq!(git(&repo, &["rev-parse", "refs/heads/fixture"]), tip);
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn creation_mismatch_refusal_preserves_prior_scratch_uncertainty() {
        let prep: WorkspacePreparation = serde_json::from_value(json!({
            "agent":"fixture", "target_generation":1, "start_command_id":"start",
            "project":"fixture", "repo_path":"C:/unused/repo", "repo_common_dir":"C:/unused/repo/.git",
            "requested_branch":"fixture", "base_ref":null, "base_oid":"fixture",
            "worktree_path":"C:/unused/worktree", "frozen_setup":[], "phase":"removing",
            "setup_index":0, "outcome":{"native_git_write_dispatched":false},"updated_at":0
        })).unwrap();
        let slot = Slot::default();
        slot.begin_removal("remove", &prep);
        assert!(matches!(slot.refuse_removal("remove", &prep, "identity_changed", "fixture", "creation_identity"),
            WorkspaceRemovalOutcome::Failed { .. }));
        slot.note_removal_effect("remove");
        assert!(matches!(slot.refuse_removal("remove", &prep, "identity_changed", "fixture", "creation_identity"),
            WorkspaceRemovalOutcome::Unknown { .. }));
    }
}
