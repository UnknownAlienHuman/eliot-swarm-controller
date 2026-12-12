#[cfg(test)]
mod soft_close_fixture {
    use super::{
        Job, close_desktop, filetime_ticks, observed_process_state, open_observed_process,
    };
    use eliot_core::ProcessState;
    use serde_json::{Value, json};
    use std::{
        env, fs,
        path::{Path, PathBuf},
        time::Duration,
    };
    use tokio::{
        process::{Child, Command},
        time::{sleep, timeout},
    };

    fn hosted_temp() -> PathBuf {
        for (key, expected) in [
            ("GITHUB_ACTIONS", "true"),
            ("RUNNER_ENVIRONMENT", "github-hosted"),
            ("RUNNER_OS", "Windows"),
        ] {
            assert_eq!(env::var(key).as_deref(), Ok(expected));
        }
        PathBuf::from(env::var_os("RUNNER_TEMP").unwrap())
            .canonicalize()
            .unwrap()
    }

    fn launch(exe: &Path, job: &Job, root: &Path, token: &str) -> Child {
        let mut command = Command::new(exe);
        command.env_clear().kill_on_drop(true);
        for key in [
            "SystemRoot",
            "WINDIR",
            "PATH",
            "TEMP",
            "TMP",
            "GITHUB_ACTIONS",
            "RUNNER_ENVIRONMENT",
            "RUNNER_OS",
            "RUNNER_TEMP",
        ] {
            if let Some(value) = env::var_os(key) {
                command.env(key, value);
            }
        }
        command
            .env("SWARM_CLOSE_ROOT", root)
            .env("SWARM_CLOSE_TOKEN", token);
        super::super::custody::spawn_windows_job_child(&mut command, job, |_| Ok(())).unwrap()
    }

    async fn receipt(root: &Path, name: &str) -> Value {
        timeout(Duration::from_secs(8), async {
            loop {
                if let Ok(bytes) = fs::read(root.join(name))
                    && let Ok(value) = serde_json::from_slice(&bytes)
                {
                    return value;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("fixture readback missing; don't signal a PID")
    }

    #[tokio::test(flavor = "current_thread")]
    #[ignore = "ephemeral Windows-owned Win32 windows only"]
    async fn parent() {
        let temp = hosted_temp();
        let exe = PathBuf::from(env::var_os("SWARM_CLOSE_CHILD").unwrap())
            .canonicalize()
            .unwrap();
        assert_eq!(
            exe.file_name().and_then(|s| s.to_str()),
            Some("swarm-soft-close-child.exe")
        );
        let names = [(); 2].map(|()| format!("{:032x}", ulid::Ulid::generate().0));
        let roots = names
            .each_ref()
            .map(|name| temp.join(format!("swarm-close-{name}")));
        for root in &roots {
            fs::create_dir(root).unwrap();
        }
        let job = Job::new_kill_on_close().unwrap();
        let mut candidate = launch(&exe, &job, &roots[0], &names[0]);
        let mut sibling = launch(&exe, &job, &roots[1], &names[1]);
        let candidate_pid = candidate.id().unwrap();
        let sibling_pid = sibling.id().unwrap();
        let ready = receipt(&roots[0], "ready.json").await;
        let sibling_ready = receipt(&roots[1], "ready.json").await;
        let (candidate_handle, candidate_birth, _, _) =
            open_observed_process(candidate_pid).unwrap();
        let (sibling_handle, sibling_birth, _, _) = open_observed_process(sibling_pid).unwrap();
        let birth = filetime_ticks(candidate_birth);
        assert_eq!(
            ready,
            json!({"token":names[0],"pid":candidate_pid,"birth":birth})
        );
        assert_eq!(
            sibling_ready,
            json!({"token":names[1],"pid":sibling_pid,"birth":filetime_ticks(sibling_birth)})
        );
        assert_ne!(candidate_pid, sibling_pid);

        close_desktop(candidate_pid, birth.wrapping_add(1)).unwrap();
        sleep(Duration::from_millis(200)).await;
        assert_eq!(
            observed_process_state(&candidate_handle).unwrap(),
            ProcessState::Running
        );
        assert!(!roots[0].join("closed.json").exists());
        assert!(!roots[1].join("closed.json").exists());

        close_desktop(candidate_pid, birth).unwrap();
        assert!(candidate.wait().await.unwrap().success());
        assert_eq!(receipt(&roots[0], "closed.json").await, ready);
        assert_eq!(
            observed_process_state(&candidate_handle).unwrap(),
            ProcessState::Exited
        );
        assert_eq!(
            observed_process_state(&sibling_handle).unwrap(),
            ProcessState::Running
        );
        assert!(!roots[1].join("closed.json").exists());

        // Finish only the other known fixture, not a foreign process.
        close_desktop(sibling_pid, filetime_ticks(sibling_birth)).unwrap();
        assert!(sibling.wait().await.unwrap().success());
        assert_eq!(receipt(&roots[1], "closed.json").await, sibling_ready);
        assert_eq!(
            observed_process_state(&sibling_handle).unwrap(),
            ProcessState::Exited
        );
        for root in roots {
            fs::remove_file(root.join("ready.json")).unwrap();
            fs::remove_file(root.join("closed.json")).unwrap();
            fs::remove_dir(root).unwrap();
        }
        println!(
            "P5b owned WM_CLOSE: wrong birth sent no close, exact close exited the same handle, sibling survived"
        );
    }
}
