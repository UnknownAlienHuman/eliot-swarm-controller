#[cfg(test)]
mod wmi_parity_fixture {
    use super::{Job, LocalPeer};
    use eliot_client::platform::windows::{
        filetime_ticks, observed_process_state, open_observed_process,
    };
    use eliot_core::ProcessState;
    use serde_json::{Value, json};
    use std::{
        env,
        ffi::OsStr,
        fs::{self, OpenOptions},
        path::{Path, PathBuf},
        process::Stdio,
        time::Duration,
    };
    use tokio::{
        process::Command,
        time::{Instant, sleep, timeout},
    };

    mod legacy {
        include!("wmi_parity_legacy.rs");
    }

    const ARGS: [&str; 4] = ["", "with space", "quote\" and trailing\\", "знач=漢"];
    const KEEP: &str = "знач=漢";
    const DRIVER: &str = "platform::windows::wmi_parity_fixture::driver";

    fn hosted() -> PathBuf {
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

    fn read_existing(
        root: &Path,
        pid: u32,
        birth: u64,
        image: &Path,
    ) -> eliot_client::platform::windows::ProcessHandle {
        let (handle, creation, _, _) = open_observed_process(pid).unwrap();
        let path = super::process_image_path(handle.raw()).unwrap();
        let path = eliot_core::display_path(&path);
        assert!(eliot_client::identity_data_dirs_equal(
            Path::new(&path),
            image
        ));
        assert_eq!(filetime_ticks(creation), birth);
        assert!(root.is_dir());
        assert!(matches!(
            observed_process_state(&handle).unwrap(),
            ProcessState::Running
        ));
        handle
    }

    async fn receipt(path: &Path, wait: Duration) -> Value {
        timeout(wait, async {
            loop {
                if let Ok(bytes) = fs::read(path)
                    && let Ok(value) = serde_json::from_slice(&bytes)
                {
                    return value;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("exact fixture receipt not confirmed; do not retry")
    }

    #[tokio::test(flavor = "current_thread")]
    #[ignore = "ephemeral hosted Windows parity driver only"]
    async fn driver() {
        let temp = hosted();
        let root = PathBuf::from(env::var_os("SWARM_PARITY_ROOT").unwrap())
            .canonicalize()
            .unwrap();
        assert_eq!(root.parent(), Some(temp.as_path()));
        let nonce = env::var("SWARM_PARITY_NONCE").unwrap();
        assert!(nonce.len() == 32 && nonce.bytes().all(|c| c.is_ascii_hexdigit()));
        let image = PathBuf::from(env::var_os("SWARM_PARITY_CHILD").unwrap())
            .canonicalize()
            .unwrap();
        assert_eq!(
            image.file_name(),
            Some(OsStr::new("swarm-wmi-inert-child.exe"))
        );
        let hidden = match env::var("SWARM_PARITY_HIDDEN").as_deref() {
            Ok("yes") => true,
            Ok("no") => false,
            _ => panic!("invalid fixture mode"),
        };
        let cwd = root.join("work 检验");
        let home = (!hidden).then(|| root.join("home тест"));
        let args = ARGS.map(OsStr::new);
        let (pid, birth, _held) = match env::var("SWARM_PARITY_VARIANT").as_deref() {
            Ok("legacy") => {
                let pid = legacy::start(&image, &cwd, &args, hidden, home.as_deref()).unwrap();
                let (handle, created, _, _) = open_observed_process(pid).unwrap();
                (pid, filetime_ticks(created), Some(handle))
            }
            Ok("native") => {
                let child = crate::operator::start_detached_in_directory(
                    &image,
                    &cwd,
                    &args,
                    hidden,
                    home.as_deref(),
                )
                .await
                .unwrap();
                let handle = read_existing(&root, child.pid, child.birth, &image);
                (child.pid, child.birth, Some(handle))
            }
            _ => panic!("invalid fixture launcher"),
        };
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(root.join("driver.json"))
            .unwrap();
        serde_json::to_writer(
            &mut file,
            &json!({
                "pid": pid, "birth_filetime": birth, "nonce": nonce,
            }),
        )
        .unwrap();
        std::io::Write::flush(&mut file).unwrap();
        // Parent ends only this expressly test-owned Job after verified receipts.
        sleep(Duration::from_secs(25)).await;
    }

    #[tokio::test(flavor = "current_thread")]
    #[ignore = "needs a disposable Windows runner and inert child fixture"]
    async fn parent() {
        let temp = hosted();
        let image = PathBuf::from(env::var_os("SWARM_PARITY_CHILD").unwrap())
            .canonicalize()
            .unwrap();
        for variant in ["legacy", "native"] {
            for hidden in [true, false] {
                let nonce = ulid::Ulid::generate().0;
                let nonce = format!("{nonce:032x}");
                let root = temp.join(format!("swarm-p5b-parity-{nonce}"));
                fs::create_dir(&root).unwrap();
                let cwd = root.join("work 检验");
                fs::create_dir(&cwd).unwrap();
                let home = root.join("home тест");
                fs::create_dir(&home).unwrap();
                let job = Job::new_kill_on_close().unwrap();
                let mut cmd = Command::new(env::current_exe().unwrap());
                cmd.args([DRIVER, "--exact", "--ignored", "--nocapture"])
                    .env_clear()
                    .stdin(Stdio::null())
                    .kill_on_drop(true);
                for name in [
                    "SystemRoot",
                    "WINDIR",
                    "PATH",
                    "TEMP",
                    "TMP",
                    "USERPROFILE",
                    "COMSPEC",
                    "PATHEXT",
                    "GITHUB_ACTIONS",
                    "RUNNER_ENVIRONMENT",
                    "RUNNER_OS",
                    "RUNNER_TEMP",
                ] {
                    if let Some(value) = env::var_os(name) {
                        cmd.env(name, value);
                    }
                }
                cmd.env("SWARM_PARITY_ROOT", &root)
                    .env("SWARM_PARITY_CHILD", &image)
                    .env("SWARM_PARITY_NONCE", &nonce)
                    .env("SWARM_PARITY_VARIANT", variant)
                    .env("SWARM_PARITY_HIDDEN", if hidden { "yes" } else { "no" })
                    .env("SWARM_PARITY_KEEP", KEEP)
                    .env("eLiOt_PARITY_POISON", "synthetic-filtered")
                    .env("ELIOT_HOME", "synthetic-wrong-home");

                let mut driver =
                    crate::platform::custody::spawn_windows_job_child(&mut cmd, &job, |_| Ok(()))
                        .expect("cannot establish owned Job before launching fixture driver");
                let driver_pid = driver.id().unwrap();
                let membership = job.membership().unwrap();
                assert!(
                    membership
                        .contains(&LocalPeer {
                            pid: driver_pid,
                            process: None
                        })
                        .unwrap()
                );

                let child_receipt =
                    receipt(&root.join(format!("{nonce}.json")), Duration::from_secs(20)).await;
                let driver_receipt =
                    receipt(&root.join("driver.json"), Duration::from_secs(4)).await;
                assert_eq!(child_receipt["nonce"], nonce);
                assert_eq!(driver_receipt["nonce"], nonce);
                let pid = child_receipt["pid"].as_u64().unwrap().try_into().unwrap();
                let birth = child_receipt["birth_filetime"].as_u64().unwrap();
                assert_eq!(child_receipt["pid"], driver_receipt["pid"]);
                assert_eq!(
                    child_receipt["birth_filetime"],
                    driver_receipt["birth_filetime"]
                );
                let handle = read_existing(&root, pid, birth, &image);
                assert!(
                    !membership
                        .contains(&LocalPeer { pid, process: None })
                        .unwrap()
                );
                assert!(driver.try_wait().unwrap().is_none());
                assert_eq!(child_receipt["argv"], json!(ARGS));
                assert!(eliot_client::identity_data_dirs_equal(
                    Path::new(child_receipt["cwd"].as_str().unwrap()),
                    &cwd
                ));
                assert_eq!(child_receipt["kept"], KEEP);
                assert!(child_receipt["filtered"].is_null());
                if hidden {
                    assert!(child_receipt["home"].is_null());
                } else {
                    assert!(eliot_client::identity_data_dirs_equal(
                        Path::new(child_receipt["home"].as_str().unwrap()),
                        &home
                    ));
                }
                assert_eq!(child_receipt["use_show_window"], true);
                assert_eq!(child_receipt["show_window"], if hidden { 0 } else { 7 });

                drop(job);
                timeout(Duration::from_secs(5), driver.wait())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(matches!(
                    observed_process_state(&handle).unwrap(),
                    ProcessState::Running
                ));
                timeout(Duration::from_secs(20), async {
                    while matches!(
                        observed_process_state(&handle).unwrap(),
                        ProcessState::Running
                    ) {
                        sleep(Duration::from_millis(25)).await;
                    }
                })
                .await
                .expect("inert child did not self-exit; not qualified");
                assert!(matches!(
                    observed_process_state(&handle).unwrap(),
                    ProcessState::Exited
                ));
                drop(handle);
                fs::remove_file(root.join(format!("{nonce}.json"))).unwrap();
                fs::remove_file(root.join("driver.json")).unwrap();
                fs::remove_dir(&cwd).unwrap();
                fs::remove_dir(&home).unwrap();
                fs::remove_dir(&root).unwrap();
                println!(
                    "P5b parity {variant}/hidden={hidden}: exact argv/cwd/env/show/birth and private Job survival verified"
                );
            }
        }
    }
}
