//! Remote GitHub Copilot coding-agent Task capability declaration.

use eliot_core::api::harness::ProfileCapabilities;
use eliot_core::api::native_profile::NativeSubagentsPolicy;
use eliot_core::api::{HarnessCapabilities, TaskRouteCapability};

/// This adapter is eligible only for explicit remote Task execution. It does
/// not advertise local Agent launch, resume, or native profile behavior.
pub fn declaration() -> HarnessCapabilities {
    HarnessCapabilities {
        task_route_minimum: Some([2026, 3, 10]),
        task_route_capabilities: &TaskRouteCapability::REQUIRED,
        profile: ProfileCapabilities {
            native_subagents_policy: Some(NativeSubagentsPolicy::deny_by_default()),
            ..ProfileCapabilities::default()
        },
        documentation_section: Some("docs/swarm/implementation/plugins/cloud-agents.md"),
        ..HarnessCapabilities::default()
    }
}
