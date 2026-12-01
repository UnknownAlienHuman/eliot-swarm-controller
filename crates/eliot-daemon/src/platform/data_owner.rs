//! Which owner a Windows private data object may have.
//!
//! Pure SID-string logic, so it is tested on every host; the Windows module
//! reads the owner and the current token and only asks this module.

/// Well-known SID of the local `BUILTIN\Administrators` group.
pub(crate) const ADMINISTRATORS_SID: &str = "S-1-5-32-544";
/// `SE_GROUP_ENABLED` from winnt.h: the group is active (elevated token).
const SE_GROUP_ENABLED: u32 = 0x0000_0004;
/// `SE_GROUP_USE_FOR_DENY_ONLY` from winnt.h: the UAC-filtered token of an
/// administrator keeps the group for deny checks only.
const SE_GROUP_USE_FOR_DENY_ONLY: u32 = 0x0000_0010;

/// The current user owns the object, or `Administrators` owns it and the
/// current user is a member. An elevated shell gives new objects to
/// `Administrators`, and a member can take any object back anyway, so that
/// owner grants nobody more than the user already has.
pub(crate) fn owner_accepted(owner: Option<&str>, user: &str, user_is_admin: bool) -> bool {
    owner.is_some_and(|owner| owner == user || (user_is_admin && owner == ADMINISTRATORS_SID))
}

/// Membership from the token's groups. A standard user has no
/// `Administrators` entry at all; an administrator has it enabled when
/// elevated and deny-only when not, and both mean the same account.
pub(crate) fn token_groups_include_administrators<'a>(
    groups: impl IntoIterator<Item = (&'a str, u32)>,
) -> bool {
    groups.into_iter().any(|(sid, attributes)| {
        sid == ADMINISTRATORS_SID
            && attributes & (SE_GROUP_ENABLED | SE_GROUP_USE_FOR_DENY_ONLY) != 0
    })
}

/// Why the owner is refused and the one command that fixes it, run in an
/// administrator terminal. `icacls` takes `*SID` for the current user.
pub(crate) fn foreign_owner_message(
    object: &str,
    path: &str,
    owner: &str,
    user: &str,
    directory: bool,
) -> String {
    let reason = if owner == ADMINISTRATORS_SID {
        format!(
            "{object} {path} is owned by Administrators ({owner}), and the current user (SID {user}) is not a member"
        )
    } else {
        format!(
            "{object} {path} has owner SID {owner}, expected the current user (SID {user}) or Administrators ({ADMINISTRATORS_SID}) for a member"
        )
    };
    let recurse = if directory { " /T /C" } else { "" };
    format!(
        "{reason}. To give it to the current user, run in an administrator terminal: icacls \"{path}\" /setowner *{user}{recurse}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const USER: &str = "S-1-5-21-1-2-3-1001";
    const OTHER: &str = "S-1-5-21-1-2-3-1002";

    #[test]
    fn current_user_is_always_accepted() {
        assert!(owner_accepted(Some(USER), USER, false));
        assert!(owner_accepted(Some(USER), USER, true));
    }

    #[test]
    fn administrators_accepted_only_for_a_member() {
        assert!(owner_accepted(Some(ADMINISTRATORS_SID), USER, true));
        assert!(!owner_accepted(Some(ADMINISTRATORS_SID), USER, false));
    }

    #[test]
    fn other_owners_are_refused() {
        assert!(!owner_accepted(Some(OTHER), USER, true));
        assert!(!owner_accepted(Some("S-1-5-18"), USER, true));
        assert!(!owner_accepted(Some("S-1-1-0"), USER, true));
        assert!(!owner_accepted(None, USER, true));
    }

    #[test]
    fn membership_counts_enabled_and_deny_only() {
        let users = ("S-1-5-32-545", SE_GROUP_ENABLED);
        assert!(token_groups_include_administrators([
            users,
            (ADMINISTRATORS_SID, SE_GROUP_ENABLED)
        ]));
        assert!(token_groups_include_administrators([
            users,
            (ADMINISTRATORS_SID, SE_GROUP_USE_FOR_DENY_ONLY)
        ]));
        assert!(!token_groups_include_administrators([users]));
        assert!(!token_groups_include_administrators([(
            ADMINISTRATORS_SID,
            0
        )]));
    }

    #[test]
    fn message_names_the_fix_with_the_real_path() {
        let path = r"C:\Users\me\AppData\Local\Eliot";
        let message = foreign_owner_message("data directory", path, ADMINISTRATORS_SID, USER, true);
        assert!(message.contains("is not a member"));
        assert!(message.ends_with(&format!("icacls \"{path}\" /setowner *{USER} /T /C")));
        let file = foreign_owner_message("private data file", path, OTHER, USER, false);
        assert!(file.contains(OTHER));
        assert!(file.ends_with(&format!("/setowner *{USER}")));
    }
}
