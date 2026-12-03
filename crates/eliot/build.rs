#[path = "../../build/git_identity.rs"]
mod git_identity;
#[path = "../../build/windows_resources.rs"]
mod windows_resources;

fn main() {
    git_identity::emit();
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows")
        && std::env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc")
    {
        // Debug Clap command builders nest on the main thread before Tokio starts.
        // The root and Task builders together exceed the 1 MiB linker default.
        println!("cargo:rustc-link-arg-bin=swarm=/STACK:2097152");
    }
    windows_resources::embed("swarm", "Eliot Swarm Controller (service)");
}
