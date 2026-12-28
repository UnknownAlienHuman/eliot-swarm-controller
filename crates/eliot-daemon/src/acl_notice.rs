use crate::{bus::Bus, platform::ForeignDataDirAce};
use eliot_core::{SecretPolicy, api::NotifyDefinitionArgs, workspace_path_key};
use eliot_plugin::sync::LockExt;
use std::{collections::HashSet, path::Path, sync::Mutex as SyncMutex};

#[derive(Hash, Eq, PartialEq)]
struct GrantKey {
    path: String,
    sid: Option<String>,
    rights: Option<u32>,
}

/// Shared by startup, periodic checks, and managed workspace/plugin creation.
#[derive(Default)]
pub(crate) struct AclNotices {
    seen: SyncMutex<HashSet<GrantKey>>,
}

impl AclNotices {
    /// Report each distinct removal once per daemon run. Returns whether the
    /// observation included a grant already reported by an earlier repair.
    /// Repeats are logged but never notified again.
    pub(crate) async fn report(
        &self,
        store: &crate::rpc_latency::StoreLock,
        bus: &Bus,
        policy: &SecretPolicy,
        data_root: &Path,
        removed: Vec<ForeignDataDirAce>,
    ) -> bool {
        if removed.is_empty() {
            return false;
        }
        let (fresh, repeated) = {
            let mut seen = self.seen.lock_recover();
            let mut batch = HashSet::new();
            let mut fresh = Vec::new();
            let mut repeated = Vec::new();
            for ace in removed {
                let key = GrantKey {
                    path: workspace_path_key(&ace.path.to_string_lossy()).into_owned(),
                    sid: ace.sid.clone(),
                    rights: ace.rights,
                };
                if seen.contains(&key) {
                    repeated.push(ace);
                } else if batch.insert(key) {
                    fresh.push(ace);
                }
            }
            seen.extend(batch);
            (fresh, repeated)
        };
        for ace in &repeated {
            log_removal(policy, ace, true);
        }
        if fresh.is_empty() {
            return !repeated.is_empty();
        }
        let notices: Vec<_> = fresh
            .iter()
            .map(|ace| removal_notice(policy, data_root, ace))
            .collect();
        let mut store = store.admission().await;
        for notice in notices {
            match store.commit_acl_repair_notice(&notice, crate::common::now_ms()) {
                Ok(event) => bus.publish(&[event]),
                Err(error) => {
                    drop(store);
                    crate::logging::record(policy, "daemon.acl_notice_failed", &[], Some(&error));
                    break;
                }
            }
        }
        !repeated.is_empty()
    }
}

/// Usual cause of a foreign access entry on a daemon-owned directory.
const ACL_REPAIR_CAUSE: &str = "Usual cause: a Muse profile without permissions=\"danger-full-access\" starts the Windows sandbox of Muse, which adds its group.";
/// What the Owner does so the entry stops returning.
const ACL_REPAIR_ACTION: &str = "Owner action: set permissions = \"danger-full-access\" in the Muse profile so its Windows sandbox stops adding its group; otherwise the entry returns and is repaired again.";
/// `INHERITED_ACE`: the entry came from the parent directory, not this one.
const INHERITED_ACE_FLAG: u8 = 0x10;

fn describe_removal(ace: &ForeignDataDirAce, recurring: bool) -> (String, String, String) {
    let sid = ace.sid.as_deref().unwrap_or("unknown").to_owned();
    let rights = ace
        .rights
        .map_or_else(|| "unknown".to_owned(), |rights| format!("0x{rights:08X}"));
    let path = ace.path.to_string_lossy().into_owned();
    let inherited = ace.flags & INHERITED_ACE_FLAG != 0;
    let operation = format!(
        "{} {}ACL entry with rights {rights}, type 0x{:02X}, flags 0x{:02X}",
        if recurring {
            "Recurring grant, removed"
        } else {
            "Removed"
        },
        if inherited { "inherited " } else { "" },
        ace.ace_type,
        ace.flags
    );
    (sid, path, operation)
}

/// Which directory the entry was found on: the data directory itself or one
/// that inherits from it, such as the chats directory.
fn directory_role(data_root: &Path, ace: &ForeignDataDirAce) -> &'static str {
    if workspace_path_key(&data_root.to_string_lossy())
        == workspace_path_key(&ace.path.to_string_lossy())
    {
        "the daemon data directory itself"
    } else if ace.flags & INHERITED_ACE_FLAG != 0 {
        "a daemon-owned directory inheriting from its parent"
    } else {
        "a daemon-owned directory"
    }
}

fn log_removal(policy: &SecretPolicy, ace: &ForeignDataDirAce, recurring: bool) {
    let (sid, path, operation) = describe_removal(ace, recurring);
    crate::logging::record(
        policy,
        "daemon.data_dir_acl_repaired",
        &[
            ("principal", &sid),
            ("path", &path),
            ("operation", &operation),
        ],
        None,
    );
}

fn removal_notice(
    policy: &SecretPolicy,
    data_root: &Path,
    ace: &ForeignDataDirAce,
) -> NotifyDefinitionArgs {
    log_removal(policy, ace, false);
    let (sid, path, operation) = describe_removal(ace, false);
    let role = directory_role(data_root, ace);
    NotifyDefinitionArgs {
        title: Some("Daemon-owned directory ACL repaired".to_owned()),
        message: policy.redact_text(&format!(
            "{operation} for SID {sid} on {role} {path:?}. {ACL_REPAIR_CAUSE} {ACL_REPAIR_ACTION}"
        )),
    }
}
