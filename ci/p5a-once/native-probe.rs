// Disposable overlay: append to the exact Windows scheduler.rs in an isolated checkout.
#[cfg(test)]
mod p5a_hosted_acceptance {
    use super::*;

    const TEST_MARKER: &str = "Swarm P5a hosted acceptance fixture; not owned by production: ";
    const ARGS_A: &str = "/d /q /c exit /b 0";
    const ARGS_B: &str = "/D /q /c exit /b 0";

    fn equal_env(key: &str, expected: &str) {
        assert_eq!(std::env::var(key).as_deref(), Ok(expected), "{key}");
    }

    fn read_env(key: &str) -> String {
        std::env::var(key).unwrap_or_else(|_| panic!("missing {key}"))
    }

    fn ok<T>(result: Result<T, Failure>) -> T {
        result.unwrap_or_else(|error| panic!("{}", error.message))
    }

    fn digest(xml: &BSTR) -> String {
        Sha256::digest(
            xml.iter()
                .flat_map(|word| word.to_le_bytes())
                .collect::<Vec<_>>(),
        )
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
    }

    #[test]
    #[ignore = "One explicitly approved operation per fresh GitHub-hosted Windows subprocess"]
    fn p5a_probe() {
        equal_env("GITHUB_ACTIONS", "true");
        equal_env("RUNNER_OS", "Windows");
        equal_env("RUNNER_ENVIRONMENT", "github-hosted");

        let nonce = read_env("P5A_NONCE");
        assert!(nonce.len() == 32 && nonce.bytes().all(|b| b.is_ascii_hexdigit()));
        let root_kind = read_env("P5A_ROOT_KIND");
        assert!(matches!(root_kind.as_str(), "owned" | "wrong"));
        let temp = PathBuf::from(read_env("RUNNER_TEMP"))
            .canonicalize()
            .unwrap();
        let expected_root = temp.join(format!("swarm-p5a-{nonce}")).join(&root_kind);
        let root = expected_root.canonicalize().unwrap();
        assert!(root == expected_root && root.is_dir());

        let sid = eliot_client::platform::windows::current_user_sid_string().unwrap();
        assert!(
            sid.starts_with("S-1-5-21-")
                && sid
                    .strip_prefix("S-1-5-21-")
                    .is_some_and(|rest| rest.split('-').count() == 4
                        && rest.split('-').all(|part| {
                            !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit())
                        })),
            "only a concrete Windows user SID may participate"
        );

        let exe = PathBuf::from(read_env("SystemRoot"))
            .join("System32")
            .join("cmd.exe")
            .canonicalize()
            .unwrap();
        assert!(exe.is_file());
        let phase = read_env("P5A_PHASE");
        let args = if matches!(phase.as_str(), "install-b" | "read-b") {
            ARGS_B
        } else {
            ARGS_A
        };
        let marker_case = matches!(phase.as_str(), "seed-wrong" | "read-wrong" | "remove-wrong");
        let production = match phase.as_str() {
            "dry-install" => Some((Some((exe.clone(), args.to_owned())), true)),
            "dry-uninstall" => Some((None, true)),
            "install-a" | "install-b" => Some((Some((exe.clone(), args.to_owned())), false)),
            "uninstall" => Some((None, false)),
            "absent" | "read-a" | "read-b" | "seed-wrong" | "read-wrong" | "remove-wrong" => None,
            _ => panic!("unsupported probe phase"),
        };

        if let Some((action, dry)) = production {
            // `run` opens one fresh COM apartment on its own worker.
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let value = match rt.block_on(run(root, action, dry)) {
                Ok(value) => value,
                Err(error)
                    if root_kind == "wrong"
                        && matches!(
                            error.message.as_str(),
                            "the deterministic task name is occupied by a different task; it was not changed"
                                | "the task identity or principal differs; use Task Scheduler to review it"
                        ) =>
                {
                    json!({"state":"ownership_refused"})
                }
                Err(error) => panic!("{}", error.message),
            };
            println!("\nP5A {value}");
            return;
        }

        assert!(!marker_case || root_kind == "wrong");
        let mut identity = ok(Identity::new(&root, &sid));
        if marker_case {
            identity.description = BSTR::from(format!("{TEST_MARKER}{nonce}"));
        }
        let scheduler = ok(Scheduler::connect());
        let action = TaskAction {
            executable: BSTR::from_wide(&exe.as_os_str().encode_wide().collect::<Vec<_>>()),
            arguments: BSTR::from(args),
        };
        let restart = Restart::daemon();

        // SAFETY: one local COM apartment holds the service, folder, and
        // every output; exact task names are derived from the fixture root.
        unsafe {
            let folder = scheduler.service.GetFolder(&BSTR::from("\\")).unwrap();
            let existing = task(&folder, &identity.name).unwrap();
            if phase == "absent" {
                assert!(existing.is_none(), "fixture name not absent; refusing");
                println!(
                    "\nP5A {}",
                    json!({"state":"absent","task":identity.name.display().to_string()})
                );
                return;
            }
            if phase == "seed-wrong" {
                assert!(existing.is_none(), "collision fixture name not absent");
                let def = definition(&scheduler.service, &identity, &action, &restart).unwrap();
                let user = UserVariant::new(&identity.sid);
                let empty = VARIANT::default();
                // One inert fixture registration only; TASK_CREATE never overwrites.
                folder
                    .RegisterTaskDefinition(
                        &identity.name,
                        &def,
                        TASK_CREATE.0,
                        &user.0,
                        &empty,
                        TASK_LOGON_INTERACTIVE_TOKEN,
                        &empty,
                    )
                    .unwrap();
            }
            let registered = task(&folder, &identity.name).unwrap().expect("task absent");
            let def = owned_definition(&registered, &identity)
                .unwrap()
                .expect("task ownership/fixture marker differs");
            assert!(
                expected(
                    registered.Enabled().unwrap(),
                    &def,
                    &identity,
                    &action,
                    &restart
                )
                .unwrap()
            );
            let fingerprint = digest(&read(|out| def.XmlText(out)).unwrap());
            if phase == "remove-wrong" {
                assert_eq!(
                    read_env("P5A_WRONG_XML"),
                    fingerprint,
                    "wrong fixture changed; no delete"
                );
                folder.DeleteTask(&identity.name, 0).unwrap();
                assert!(task(&folder, &identity.name).unwrap().is_none());
            }
            let state = if phase == "remove-wrong" {
                "removed"
            } else {
                "present"
            };
            println!(
                "\nP5A {}",
                json!({"state":state,"task":identity.name.display().to_string(),
                "xml_sha256":fingerprint})
            );
        }
    }
}
