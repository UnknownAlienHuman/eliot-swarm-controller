//! Clap argument definitions for the `swarm` CLI, kept apart from dispatch.
use super::support::{DEFAULT_WAIT_SECONDS, PAGE_SIZE};
use clap::{Args, Parser, Subcommand, ValueEnum};
use std::{ffi::OsString, path::PathBuf};

#[derive(Args)]
pub(crate) struct GenerationArgs {
    #[arg(long, value_name = "GENERATION", value_parser = clap::value_parser!(i64).range(0..))]
    pub(crate) generation: Option<i64>,
}

#[derive(Args)]
pub(crate) struct ReadGenerationArgs {
    #[arg(long, value_name = "GENERATION", value_parser = clap::value_parser!(i64).range(0..))]
    pub(crate) generation: Option<i64>,
}

#[derive(Args)]
pub(crate) struct PageArgs {
    #[arg(long, default_value_t = PAGE_SIZE)]
    pub(crate) limit: usize,
}

#[derive(Args)]
pub(crate) struct OptionalAgent {
    #[arg(value_name = "AGENT", conflicts_with = "legacy_agent")]
    pub(crate) agent: Option<String>,
    #[arg(
        long = "agent",
        hide = true,
        value_name = "AGENT",
        conflicts_with = "agent"
    )]
    pub(crate) legacy_agent: Option<String>,
}

#[derive(Parser)]
#[command(
    name = "swarm",
    version = env!("ELIOT_BUILD_VERSION"),
    about = "Local controller for coding-agent sessions",
    after_help = "Example:\n  swarm send agent-1 \"Please review the latest change\"\n\nExit codes:\n  0  Success or accepted\n  1  Definite failure or missing result\n  2  Invalid input\n  3  Rejected before effect\n  4  Unknown outcome or invalid response\n  5  Wait expired\n  6  Still pending\n  7  Interrupted or cancelled"
)]
pub(crate) struct Cli {
    #[arg(long, hide = true, exclusive = true)]
    pub(crate) operator_release_info: bool,
    #[arg(long, hide = true, exclusive = true)]
    pub(crate) operator_check_store: Option<PathBuf>,

    /// Private Eliot data directory (defaults to ELIOT_HOME or the platform data location).
    #[arg(long, global = true, value_name = "PATH")]
    pub(crate) data_dir: Option<PathBuf>,

    /// Print the command's machine-readable response as compact JSON.
    #[arg(long, global = true)]
    pub(crate) json: bool,

    /// Control color in human-readable terminal output.
    #[arg(long, global = true, value_enum, default_value_t = ColorChoice::Auto)]
    pub(crate) color: ColorChoice,

    /// Disable interactive prompts.
    #[arg(long = "no-input", global = true)]
    pub(crate) _no_input: bool,

    /// External ULID for a durable mutation. Eliot prints generated IDs before sending.
    #[arg(long, alias = "mutation-id", global = true, value_name = "ULID")]
    pub(crate) id: Option<String>,

    #[command(subcommand)]
    pub(crate) command: Option<CliCommand>,
}

// Keep payloads in typed Args: clap builds each payload in its own generated
// function instead of accumulating every argument builder in this enum's frame.
#[derive(Subcommand)]
pub(crate) enum CliCommand {
    /// Generate shell completion scripts without connecting to the daemon.
    Completion { shell: clap_complete::Shell },
    /// Plan or apply cleanup for retained Agent artifacts and stale projects.
    Cleanup(CleanupArgs),
    /// Register an artifact directory owned by this Agent generation.
    Artifact(ArtifactArgs),
    /// Read or save unified daemon settings with revision checking.
    Settings(SettingsArgs),
    /// Read or edit the accepted extension configuration.
    Config(DefinitionsArgs),
    /// Run an explicitly configured owner extension in the foreground.
    Extension(ExtensionArgs),
    /// Read, edit or qualify an accepted route.
    Routes(RoutesArgs),
    /// Read or edit the accepted workflow definition.
    Workflow(DefinitionsArgs),
    /// Read or edit accepted scheduled and event-triggered actions.
    Triggers(TriggersArgs),
    /// Start, stop or update the local daemon, or manage logon startup.
    Daemon(DaemonArgs),
    /// Request an Owner-mediated native harness login.
    Auth(AuthArgs),
    #[command(hide = true)]
    NativeAuthHelper {
        #[arg(long, required = true)]
        stdio: bool,
    },
    #[command(hide = true)]
    DesktopRecoveryHelper {
        #[arg(long, required = true)]
        stdio: bool,
    },
    /// Create or tear down an isolated live-proof stand.
    Stand(StandArgs),
    /// Read daemon state without starting a daemon.
    Status,
    /// Read Swarm autonomy counts for the last 24 hours (owner only).
    Autonomy(AutonomyArgs),
    /// Run the bounded retention maintenance pass now (owner only).
    Maintenance(MaintenanceArgs),
    /// Compact the private Store offline (owner only; daemon must be stopped).
    Store(StoreArgs),
    /// Serve one generic { method, params } MCP tool over stdio (default) or loopback StreamableHTTP.
    #[command(name = "mcp")]
    Mcp(McpArgs),
    /// Inspect provider holds or clear one with owner corrective evidence.
    Provider(ProviderArgs),
    /// Read owner-registered project authority.
    Project(ProjectArgs),
    /// Set, read or drive one Agent's Eliot-mode Goal.
    Goal(GoalArgs),
    /// Discover one page of native sessions through an explicit profile.
    Discover(DiscoverArgs),
    /// List installed harness executables with versions. Starts no model
    /// turn and performs no inference.
    Harnesses,
    /// Report harness self-checks and missing profile executables. Read-only;
    /// starts no model turn and performs no inference.
    Doctor,
    /// Read heavy child-process episodes with per-Agent totals over a window.
    Heavy(HeavyArgs),
    /// Read a harness native model catalogue through its own read-only
    /// method. Starts no model turn and performs no inference.
    Models(ModelsArgs),
    /// Read provider-supported account quota with timestamp, scope,
    /// status and details when supported. Starts no model turn and performs
    /// no inference.
    Quota(QuotaArgs),
    /// Replay a retained observer attach by its original ID. Use discover for inventory.
    Attach(AttachArgs),
    /// Start an Agent using the named profile.
    Launch(LaunchArgs),
    /// Read one queued launch intent or list pending launches and assignment waits.
    LaunchQueue(LaunchQueueArgs),
    /// Send text to an existing Agent.
    Send(SendArgs),
    /// Resume a retained native session, optionally with new input.
    Resume(ResumeArgs),
    /// Steer the exact active turn.
    Steer(SteerArgs),
    /// Add context at the soonest available point or at a specified point.
    Inject(InjectCliArgs),
    /// Interrupt the controlled session or bind to a specific turn. `abort` is an alias.
    #[command(alias = "abort")]
    Interrupt(InterruptArgs),
    /// Compact an Agent's context at an idle boundary.
    Compact(CompactArgs),
    /// Approve a pending native request.
    Approve(ApproveArgs),
    /// Deny a pending native request.
    Deny(DenyArgs),
    /// Answer a pending native question from a bounded JSON file.
    Answer(AnswerArgs),
    /// List compact Agent summaries in your scope.
    Ls(LsArgs),
    /// List compact Agent summaries with cached observations in your scope.
    Top(TopArgs),
    /// Show one Agent.
    Show(ShowArgs),
    /// Read one page of an Agent's process records.
    Processes(ProcessesArgs),
    /// Read an Agent's ephemeral process statistics.
    Stats(StatsArgs),
    /// Read bounded usage totals with explicit coverage for one Agent, project or tree.
    Usage(UsageArgs),
    /// Run local Git operations through the daemon.
    Git(GitArgs),
    /// Read Git task records bound to an Agent generation.
    Binding(BindingArgs),
    /// Create, edit or read durable Task definitions.
    Task(TaskArgs),
    /// Read the current Git snapshot for an Agent's workspace.
    GitStatus(GitStatusArgs),
    /// Digest an Agent's patch for review: files, packages, new
    /// dependencies, public interface, checker changes and suppressions.
    PatchDigest(GitStatusArgs),
    /// Read one bounded workspace patch.
    Diff(DiffArgs),
    /// Read one page of edits attributed to an Agent by native file-change hints.
    Edits(EditsArgs),
    /// Follow new committed events; use --after to replay retained history.
    Watch(WatchArgs),
    /// Read an Agent's retained turn results.
    Result(ResultArgs),
    /// Read a retained observer subject. Use result for committed turns.
    History(HistoryArgs),
    /// Logically detach a retired observer binding from an Agent generation.
    Detach(DetachArgs),
    /// Stop an Agent.
    Stop(StopArgs),
    /// Hide an idle or ended (stopped, failed or lost) Agent tree.
    Archive(ShowArgs),
    /// Restore an archived Agent tree.
    Unarchive(ShowArgs),
    /// Delete stopped or failed Agent tree records after custody drains, preserving files.
    Delete(ShowArgs),
    /// Set a live Agent's model or effort, or a Task Attempt's effort, for its next turn.
    Configure(ConfigureArgs),
    /// Manage an Agent's retained worktree.
    Worktree(WorktreeArgs),
    /// Inspect a command.
    Cmd(CmdArgs),
    /// Resolve an unknown turn with an exact owner assertion.
    Turn(TurnArgs),
    /// Explain why and where a command, Agent or turn failed (owner only).
    Why(WhyArgs),
    /// Read committed events from the retained history, or after --since SEQ.
    Events(EventsArgs),
    /// Wait for a frozen set of child commands/turns with all/any semantics.
    Wait(WaitArgs),
    /// Schedule one input to yourself when a completion file exists, then end the turn (Agent only).
    Wake(WakeArgs),
    /// Register a durable completion digest delivering one coalesced parent mailbox result.
    Digest(DigestArgs),
    /// Move one Agent subtree, or all children, to another manager (Owner only).
    Reparent(ReparentArgs),
    /// Transfer task inputs, claims, paused Goal and children to an existing Agent.
    Handoff(HandoffArgs),
    /// Launch a new session and hand off task inputs, claims, Goal and children.
    ///
    /// Who: Owner, or a manager Agent for another worker in its controlled scope.
    /// Accepts: an existing source Agent at its exact --generation, with transferable
    /// queued SENDs (positional COMMANDS, at most 64, plus --task-command): plain
    /// Accepted/Queued SENDs with no turn, including provider-held and stopped-source
    /// inputs that never took effect; further transferable SENDs are picked up
    /// automatically. An exact-ID retry by the same caller reads back the current
    /// retained result and never starts another launch.
    /// Refuses: stale generation; a busy source: not idle, a pending request, or a
    /// dispatched/unknown command or running/unknown turn that may still affect the
    /// live source (queued SENDs transfer instead of blocking; stop the source and
    /// retry); an ended source still writing; a switch already in progress or a source
    /// that already handed off; a move to a different checkout (outside assignments)
    /// unless the source worktree is fully verified clean; a checkout owned elsewhere
    /// or with a competing live writer; a containing managed workspace that is not
    /// ready or was removed; a missing or changed target project, or a workspace
    /// outside it; a reused switch id bound to another call; manager scope, profile or
    /// override violations; drain; and, for manager-requested switches only, an
    /// exhausted task-continuation budget or an unresolved previous reservation.
    Switch(SwitchArgs),
    /// Group chats into projects, move placement, or tag chats and Agents (Owner only).
    Chat(ChatArgs),
    /// Send, read or acknowledge addressed Agent mail.
    Msg(MsgArgs),
    /// Read or decide Owner inbox items, or read Agent mail.
    #[command(args_conflicts_with_subcommands = true)]
    Inbox(OwnerInboxArgs),
    /// Read or compare-and-swap shared variables.
    Var(VarArgs),
    /// Show current workers and their file areas.
    Who(WhoArgs),
    /// Read your authenticated identity and allowed scopes.
    Identity,
    /// Set, list or release advisory work claims.
    Claim(ClaimArgs),
    /// Internal plugin entry point used by the daemon.
    #[command(hide = true)]
    Plugin(PluginArgs),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub(crate) enum ColorChoice {
    #[default]
    Auto,
    Always,
    Never,
}

#[derive(Args)]
pub(crate) struct AutonomyArgs {
    /// Start of the window (RFC 3339, Unix milliseconds, or a duration ago such as 48h).
    #[arg(long, value_name = "TIME")]
    pub(crate) since: Option<String>,
}

#[derive(Args)]
pub(crate) struct AuthArgs {
    #[command(subcommand)]
    pub(crate) command: AuthCommand,
}

#[derive(Subcommand)]
pub(crate) enum AuthCommand {
    /// Queue or reopen the Owner login action for one harness.
    Login {
        #[arg(long, value_name = "HARNESS")]
        harness: String,
    },
}

#[derive(Args)]
pub(crate) struct CleanupArgs {
    #[command(subcommand)]
    pub(crate) command: CleanupCommand,
}
#[derive(Subcommand)]
pub(crate) enum CleanupCommand {
    Plan {
        #[arg(long, value_parser=["self_tree","project","all"])]
        scope: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        older_than: Option<i64>,
        /// Read stopped worktree cache holds and measured bytes. Owner only.
        #[arg(long)]
        stopped_worktree_holds: bool,
        /// Plan retirement of stopped worktrees older than this exclusive cutoff. Owner only.
        #[arg(long, value_name = "UNIX_MS")]
        stopped_older_than: Option<i64>,
        /// Verify and record the retired legacy OpenCode store of this archived Agent. Owner only.
        #[arg(long, value_name = "AGENT")]
        retire_native_store: Option<String>,
        /// Continue a truncated listing with the opaque token from the
        /// previous plan response. Legacy JSON text and continuation
        /// objects are accepted; the emitted token is PowerShell-safe.
        #[arg(
            long = "after",
            alias = "continuation",
            help = "Opaque token from the previous cleanup plan (PowerShell-safe)"
        )]
        after: Option<String>,
    },
    ApplyAll {
        #[arg(long, value_parser=["all","project"])]
        scope: Option<String>,
        #[arg(long)]
        project: Option<String>,
        /// Exclusive Unix-millisecond creation cutoff, as in `cleanup plan`.
        #[arg(long, value_name = "UNIX_MS")]
        older_than: Option<i64>,
    },
    Apply {
        plan_id: String,
        /// Apply only this safe candidate ID. Repeat to select multiple.
        #[arg(long = "artifact")]
        artifacts: Vec<String>,
        /// After a local branch is removed, delete it from its upstream
        /// remote as well. Owner-only; never automatic.
        #[arg(long)]
        delete_remote: bool,
    },
    Status {
        /// Mutation/job ID printed by `cleanup apply` or `cleanup apply-all`.
        id: String,
    },
}
#[derive(Args)]
pub(crate) struct ArtifactArgs {
    #[command(subcommand)]
    pub(crate) command: ArtifactCommand,
}
#[derive(Subcommand)]
pub(crate) enum ArtifactCommand {
    /// Re-read an unknown artifact as Owner without performing cleanup.
    Reconcile {
        artifact: String,
        /// Relinquish custody with this reason, without asserting removal.
        #[arg(long, value_name = "REASON")]
        release_custody: Option<String>,
    },
    Register {
        path: String,
        #[arg(long,value_parser=["build","data_dir","temp","other"])]
        kind: String,
        #[arg(long)]
        purpose: String,
        /// Optional time-to-live duration (e.g. 30m, 24h, 7d).
        #[arg(long, value_name = "DURATION")]
        ttl: Option<String>,
    },
}

#[derive(Args)]
pub(crate) struct ClaudeCmdArgs {
    #[arg(value_name = "PROFILE")]
    pub(crate) profile: String,
    #[arg(
        long,
        value_name = "PATH",
        conflicts_with = "latest",
        required_unless_present = "latest"
    )]
    pub(crate) cmd: Option<String>,
    #[arg(long, conflicts_with = "cmd")]
    pub(crate) latest: bool,
}

#[derive(Args)]
pub(crate) struct SettingsArgs {
    #[command(subcommand)]
    pub(crate) command: SettingsCommand,
}

#[derive(Args)]
pub(crate) struct DefinitionsArgs {
    #[command(subcommand)]
    pub(crate) command: DefinitionsCommand,
}

#[derive(Args)]
pub(crate) struct ExtensionArgs {
    #[command(subcommand)]
    pub(crate) command: ExtensionCommand,
}

#[derive(Subcommand)]
pub(crate) enum ExtensionCommand {
    /// Start NAME and pass any arguments after -- to it.
    Run {
        #[arg(value_name = "NAME")]
        name: String,
        #[arg(last = true, value_name = "ARGS")]
        args: Vec<OsString>,
    },
}

#[derive(Args)]
pub(crate) struct TriggersArgs {
    #[command(subcommand)]
    pub(crate) command: TriggersCommand,
}

#[derive(Subcommand)]
pub(crate) enum TriggersCommand {
    /// Read the accepted trigger definition and firing checkpoints.
    Get,
    /// Replace the trigger definition from a bounded TOML file or inline TOML.
    Edit {
        #[arg(
            value_name = "FILE",
            required_unless_present = "inline",
            conflicts_with = "inline"
        )]
        file: Option<PathBuf>,
        #[arg(
            long,
            value_name = "TOML",
            required_unless_present = "file",
            conflicts_with = "file"
        )]
        inline: Option<String>,
        #[arg(long, value_name = "REVISION", required = true)]
        expected_rev: i64,
    },
    /// Manually admit the newest supported folder brief for a folder trigger.
    FolderIntake {
        #[arg(value_name = "TRIGGER")]
        trigger: String,
        #[arg(long, value_name = "REVISION", required = true)]
        expected_rev: i64,
        #[arg(long, value_name = "BRIEF")]
        include: Option<String>,
    },
}

#[derive(Args)]
pub(crate) struct RoutesArgs {
    #[command(subcommand)]
    pub(crate) command: RoutesCommand,
}

#[derive(Subcommand)]
pub(crate) enum RoutesCommand {
    #[command(flatten)]
    Definition(DefinitionsCommand),
    /// Read qualification and refusal reasons for accepted routes.
    Qualification,
    /// Check an accepted route's launch prerequisites.
    Qualify { route_id: String },
}

#[derive(Subcommand)]
pub(crate) enum DefinitionsCommand {
    /// Read the accepted definition and revision.
    Get,
    /// Replace the definition from a bounded TOML file.
    Edit {
        #[arg(value_name = "FILE")]
        file: PathBuf,
        #[arg(long, value_name = "REVISION")]
        expected_rev: i64,
    },
}

#[derive(Subcommand)]
pub(crate) enum SettingsCommand {
    /// Read settings sections and bounded author history.
    Read,
    /// Save a JSON settings.save request read from FILE (128 KiB maximum).
    Save {
        #[arg(value_name = "FILE")]
        file: PathBuf,
        /// Validate without writing settings or history.
        #[arg(long)]
        dry_run: bool,
    },
    /// Replace one missing Claude executable path or restore automatic selection.
    ClaudeCmd(ClaudeCmdArgs),
}

#[derive(Args)]
pub(crate) struct McpArgs {
    /// Serve the supervised Access-protected StreamableHTTP origin on 127.0.0.1.
    #[arg(long)]
    pub(crate) http: bool,
    /// Require a complete inherited Agent identity for stdio calls; never use Owner or Run.
    #[arg(long)]
    pub(crate) require_agent: bool,
    /// Require a complete inherited Task Attempt identity for stdio calls; never use Owner or Run.
    #[arg(long)]
    pub(crate) require_attempt: bool,
    /// Loopback port for --http; 0 selects an ephemeral port (actual address is printed in the ready frame).
    #[arg(long, default_value_t = 0)]
    pub(crate) port: u16,
    /// Managed-child lifecycle: also exit cleanly when stdin reaches EOF.
    #[arg(long, hide = true)]
    pub(crate) managed_child: bool,
}

#[derive(Args)]
pub(crate) struct ProviderArgs {
    #[command(subcommand)]
    pub(crate) command: ProviderCommand,
}

#[derive(Args)]
pub(crate) struct ProjectArgs {
    #[command(subcommand)]
    pub(crate) command: ProjectCommand,
}

#[derive(Args)]
pub(crate) struct GoalArgs {
    #[command(subcommand)]
    pub(crate) command: GoalCommand,
}

#[derive(Args)]
pub(crate) struct DiscoverArgs {
    #[arg(long, value_name = "PROFILE")]
    pub(crate) profile: String,
    #[arg(long, value_name = "HARNESS")]
    pub(crate) harness: Option<String>,
    #[arg(long, value_name = "SCOPE")]
    pub(crate) scope: Option<String>,
    #[arg(long = "after", alias = "cursor", value_name = "CURSOR")]
    pub(crate) after: Option<String>,
    #[arg(long)]
    pub(crate) archived: bool,
    /// Recheck this session on the selected inventory page for Task adoption.
    #[arg(long, value_name = "NATIVE_REF", requires_all = ["scope", "project", "route"])]
    pub(crate) check_adoption: Option<String>,
    /// Registered Project for the read-only adoption preflight.
    #[arg(long, value_name = "PROJECT", requires = "check_adoption")]
    pub(crate) project: Option<String>,
    /// Accepted Task route for the read-only adoption preflight.
    #[arg(long, value_name = "ROUTE", requires = "check_adoption")]
    pub(crate) route: Option<String>,
    #[command(flatten)]
    pub(crate) page: PageArgs,
}

#[derive(Args)]
pub(crate) struct ModelsArgs {
    /// Harness code: codex|claude|muse|opencode|antigravity. Omitted lists
    /// every harness through the unified catalogue.
    #[arg(long, value_name = "HARNESS")]
    pub(crate) harness: Option<String>,
    /// Optional named profile selecting the native route/account. Omitted
    /// means ad-hoc daemon defaults for the harness. Only with --harness.
    #[arg(long, value_name = "PROFILE")]
    pub(crate) profile: Option<String>,
    /// Read a live Agent's catalogue. Only with --harness.
    #[arg(value_name = "AGENT", requires = "harness", conflicts_with = "profile")]
    pub(crate) agent: Option<String>,
    /// Existing workspace for an OpenCode catalogue preview.
    #[arg(
        long,
        value_name = "DIR",
        requires = "harness",
        conflicts_with = "agent"
    )]
    pub(crate) workspace: Option<String>,
    /// Case-insensitive filter over model id, display name, provider and
    /// harness. Only without --harness (unified catalogue).
    #[arg(long, value_name = "QUERY")]
    pub(crate) query: Option<String>,
    /// Continue after the last `harness:id` cursor. Only without --harness.
    #[arg(long, value_name = "CURSOR")]
    pub(crate) after: Option<String>,
    /// Catalogue page size. Only without --harness.
    #[arg(long, value_name = "LIMIT")]
    pub(crate) limit: Option<usize>,
}

#[derive(Args)]
pub(crate) struct QuotaArgs {
    /// Harness code: codex|claude|muse|opencode|antigravity.
    #[arg(long, value_name = "HARNESS")]
    pub(crate) harness: String,
    /// Optional named profile selecting the native route/account. Omitted
    /// means ad-hoc daemon defaults for the harness.
    #[arg(long, value_name = "PROFILE")]
    pub(crate) profile: Option<String>,
}

#[derive(Args)]
pub(crate) struct AttachArgs {
    #[arg(long, value_name = "PROFILE")]
    pub(crate) profile: String,
    #[arg(long, value_name = "HARNESS")]
    pub(crate) harness: String,
    /// Canonical native scope from `discover` (`native_scope`), not a
    /// subject source label. A scope outside the proven store is refused.
    #[arg(long, value_name = "SCOPE")]
    pub(crate) scope: String,
    #[arg(long = "ref", value_name = "REF")]
    pub(crate) native_ref: String,
    #[arg(long, value_name = "LABEL")]
    pub(crate) project: Option<String>,
}

#[derive(Args)]
pub(crate) struct LaunchArgs {
    /// Named profile. Omit profile/harness to use the configured default.
    /// Use --harness for an Owner ad-hoc launch. An Agent child reuses its parent's
    /// frozen profile; the Owner may supply one.
    #[arg(long, value_name = "PROFILE", conflicts_with = "harness")]
    pub(crate) profile: Option<String>,
    /// Select an ordered routing policy when --profile is omitted. Omitted
    /// role is the default role; the CLI preserves omission for replay identity.
    #[arg(long, value_name = "ROLE", conflicts_with_all = ["profile", "harness"])]
    pub(crate) role: Option<String>,
    /// Ad-hoc Owner launch harness (codex|claude|muse|opencode|antigravity).
    /// The daemon freezes a profile-equivalent snapshot from built-in
    /// per-harness defaults plus --model/--effort/--auth. Owner-only.
    #[arg(long, value_name = "HARNESS")]
    pub(crate) harness: Option<String>,
    /// Ad-hoc model ID, or an exact model from the named profile's harness catalogue.
    /// Agent callers can explicitly select only a model in the profile's launch_models.
    /// Model selection is rejected for role and default-role launches.
    #[arg(long, value_name = "MODEL")]
    pub(crate) model: Option<String>,
    /// Reasoning effort for an ad-hoc harness or a named profile. Omitted uses the
    /// saved profile effort or the harness default. Role/default launches reject it.
    /// Codex, Muse and Claude (closed low|medium|high|xhigh|max) map effort,
    /// as does OpenCode (installed per-model variant ids); other harnesses
    /// reject it.
    #[arg(long, value_name = "EFFORT")]
    pub(crate) effort: Option<String>,
    /// Optional OpenCode integration label, like the profile's auth_integration.
    /// OpenCode resolves credentials through its native configuration. Requires --harness.
    #[arg(long, value_name = "INTEGRATION")]
    pub(crate) auth: Option<String>,
    /// Ad-hoc access level: ask routes approvals to the Owner, auto uses the
    /// harness safe automatic posture, full selects full-access. Requires
    /// --harness.
    #[arg(long, value_name = "LEVEL", value_parser = ["ask", "auto", "full"])]
    pub(crate) access: Option<String>,
    /// Explicit native executable path, overriding discovery. Claude accepts
    /// `latest` to follow updates; another value pins one executable. Requires --harness.
    #[arg(long, value_name = "PATH")]
    pub(crate) cmd: Option<String>,
    #[arg(long, value_name = "PATH")]
    pub(crate) workspace: Option<PathBuf>,
    #[arg(long, conflicts_with_all=["workspace","worktree","parent"])]
    pub(crate) chat: bool,
    /// Prepare a managed worktree on a new branch. A value names the branch
    /// explicitly; a bare `--worktree` uses `swarm/<Task ID>-g1` for a managed
    /// Goal launch and `<project>/<agent>/work` for an ordinary Agent launch
    /// (use `--` before the prompt so the prompt is not consumed as the value).
    #[arg(long, value_name = "BRANCH", num_args(0..=1), default_missing_value = "")]
    pub(crate) worktree: Option<String>,
    #[arg(long, value_name = "REF", requires = "worktree")]
    pub(crate) base: Option<String>,
    /// Launch as a child of this Agent; the child inherits its project
    /// and, for an Agent principal, its parent's frozen profile.
    #[arg(long, value_name = "AGENT")]
    pub(crate) parent: Option<String>,
    /// Optional initial prompt. For an Agent launch, `--wait` requires a
    /// successful turn outcome. Managed Git Goal launches return a Task receipt.
    #[arg(value_name = "PROMPT", conflicts_with = "text_file")]
    pub(crate) prompt: Option<String>,
    /// Read the prompt from a UTF-8 file, or `-` for stdin.
    #[arg(long = "text-file", value_name = "PATH", conflicts_with = "prompt")]
    pub(crate) text_file: Option<PathBuf>,
    /// A file the Agent must read, relative to the workspace (repeatable,
    /// up to 16). The daemon delivers its content with path, digest and
    /// completeness in the first input.
    #[arg(long = "source", value_name = "PATH")]
    pub(crate) sources: Vec<String>,
    /// Skip the registered project's launch policy and record the reason.
    #[arg(long, value_name = "REASON")]
    pub(crate) no_policy: Option<String>,
    /// Explicit Goal fields, merged over project policy defaults.
    #[arg(long, value_name = "JSON_OBJECT")]
    pub(crate) goal_json: Option<String>,
    /// Enqueue durable launch intent and return its receipt immediately.
    #[arg(long, conflicts_with = "wait")]
    pub(crate) queue: bool,
    /// Explicitly mark a direct Owner launch outside fair arbitration.
    #[arg(long, conflicts_with = "queue")]
    pub(crate) owner_override: bool,
    #[arg(long)]
    pub(crate) wait: bool,
    #[arg(long, default_value_t = DEFAULT_WAIT_SECONDS, value_name = "SECONDS")]
    pub(crate) timeout_seconds: u64,
}

#[derive(Args)]
pub(crate) struct LaunchQueueArgs {
    /// Exact launch intent ULID. Omit to list pending work.
    #[arg(value_name = "INTENT", conflicts_with_all = ["project", "after"])]
    pub(crate) intent: Option<String>,
    #[arg(long)]
    pub(crate) project: Option<String>,
    #[arg(long)]
    pub(crate) after: Option<String>,
}

#[derive(Args)]
pub(crate) struct SendArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    /// Message text; use `--` before text beginning with a hyphen.
    #[arg(value_name = "TEXT", required_unless_present = "text_file")]
    pub(crate) text: Option<String>,
    /// Read message text from a UTF-8 file, or `-` for stdin.
    #[arg(long = "text-file", value_name = "PATH", conflicts_with = "text")]
    pub(crate) text_file: Option<PathBuf>,
    /// A file the Agent must read, relative to its workspace (repeatable,
    /// up to 16), delivered with path, digest and completeness.
    #[arg(long = "source", value_name = "PATH")]
    pub(crate) sources: Vec<String>,
    /// Wait for a positively observed outcome of this input; timeout or
    /// interruption does not cancel the admitted work.
    #[arg(long)]
    pub(crate) wait: bool,
    /// Wait this many seconds for the exact input outcome.
    #[arg(long, conflicts_with = "timeout_seconds", value_name = "SECONDS")]
    pub(crate) wait_seconds: Option<u64>,
    /// Explicitly claim one eligible provider-hold probe for this send.
    #[arg(long)]
    pub(crate) probe: bool,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
    #[arg(long, default_value_t = DEFAULT_WAIT_SECONDS, value_name = "SECONDS")]
    pub(crate) timeout_seconds: u64,
}

#[derive(Args)]
pub(crate) struct ResumeArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    /// Optional prompt; `--wait` with a prompt requires a positively observed
    /// successful turn outcome. Process exit alone is not success.
    #[arg(value_name = "PROMPT", conflicts_with = "text_file")]
    pub(crate) prompt: Option<String>,
    /// Read prompt text from a UTF-8 file, or `-` for stdin.
    #[arg(long = "text-file", value_name = "PATH", conflicts_with = "prompt")]
    pub(crate) text_file: Option<PathBuf>,
    #[arg(long)]
    pub(crate) wait: bool,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
    #[arg(long, default_value_t = DEFAULT_WAIT_SECONDS, value_name = "SECONDS")]
    pub(crate) timeout_seconds: u64,
}

#[derive(Args)]
pub(crate) struct SteerArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[arg(value_name = "TEXT", required_unless_present = "text_file")]
    pub(crate) text: Option<String>,
    #[arg(long = "text-file", value_name = "PATH", conflicts_with = "text")]
    pub(crate) text_file: Option<PathBuf>,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
    #[arg(long, value_name = "TURN")]
    pub(crate) turn: Option<String>,
}

#[derive(Args)]
pub(crate) struct InjectCliArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[arg(value_name = "TEXT", required_unless_present = "text_file")]
    pub(crate) text: Option<String>,
    #[arg(long = "text-file", value_name = "PATH", conflicts_with = "text")]
    pub(crate) text_file: Option<PathBuf>,
    #[arg(long, alias = "at", value_parser = ["soonest", "next_input", "turn_safe_point", "active_turn"], default_value = "next_input")]
    pub(crate) point: String,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
    #[arg(long, value_name = "TURN")]
    pub(crate) turn: Option<String>,
    #[arg(long, value_name = "MS")]
    pub(crate) expires_at_ms: Option<i64>,
    #[arg(long)]
    pub(crate) wait: bool,
}

#[derive(Args)]
pub(crate) struct InterruptArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
    #[arg(long, value_name = "TURN")]
    pub(crate) turn: Option<String>,
}

#[derive(Args)]
pub(crate) struct CompactArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
    /// Wait this many seconds for the compaction command to settle.
    #[arg(long, value_name = "SECONDS")]
    pub(crate) wait_seconds: Option<u64>,
}

#[derive(Args)]
pub(crate) struct ApproveArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
    #[arg(long, value_name = "REQUEST")]
    pub(crate) request: Option<String>,
    #[arg(long, value_name = "CHOICE_ID")]
    pub(crate) choice: Option<String>,
    #[arg(long, value_name = "FEEDBACK")]
    pub(crate) feedback: Option<String>,
}

#[derive(Args)]
pub(crate) struct DenyArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
    #[arg(long, value_name = "REQUEST")]
    pub(crate) request: Option<String>,
    #[arg(long, value_name = "CHOICE_ID")]
    pub(crate) choice: Option<String>,
    #[arg(long, value_name = "FEEDBACK")]
    pub(crate) feedback: Option<String>,
}

#[derive(Args)]
pub(crate) struct AnswerArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[arg(long, value_name = "PATH")]
    pub(crate) answers_file: PathBuf,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
    #[arg(long, value_name = "REQUEST")]
    pub(crate) request: Option<String>,
}

#[derive(Args)]
pub(crate) struct ListFilterArgs {
    #[arg(long, default_value="exclude", value_parser=["exclude","only","include"])]
    pub(crate) archived: String,
    /// List order: `recent` (newest activity first) or `id` (stable
    /// Agent-ID order). Omitted means `recent` for humans, `id` for `--json`
    /// and for an `id`-form `--after aN` cursor.
    #[arg(long, value_parser=["recent","id"])]
    pub(crate) order: Option<String>,
    /// Exact Agent state: unknown, created, starting, idle, busy, waiting,
    /// stopped, failed or lost.
    #[arg(long, value_name = "STATE")]
    pub(crate) state: Option<String>,
    /// Exact project label.
    #[arg(long, value_name = "PROJECT")]
    pub(crate) project: Option<String>,
    /// Exact harness name.
    #[arg(long, value_name = "HARNESS")]
    pub(crate) harness: Option<String>,
    /// Direct-parent Agent ID.
    #[arg(long, value_name = "AGENT")]
    pub(crate) parent: Option<String>,
    /// Subtree-root Agent ID.
    #[arg(long, value_name = "AGENT")]
    pub(crate) root: Option<String>,
}

#[derive(Args)]
pub(crate) struct LsArgs {
    #[arg(long, value_name = "AGENT")]
    pub(crate) after: Option<String>,
    #[command(flatten)]
    pub(crate) page: PageArgs,
    #[command(flatten)]
    pub(crate) filter: ListFilterArgs,
}

#[derive(Args)]
pub(crate) struct TopArgs {
    #[arg(long, value_name = "AGENT")]
    pub(crate) after: Option<String>,
    #[command(flatten)]
    pub(crate) page: PageArgs,
    #[command(flatten)]
    pub(crate) filter: ListFilterArgs,
}

#[derive(Args)]
pub(crate) struct ShowArgs {
    pub(crate) agent: String,
}

#[derive(Args)]
pub(crate) struct ProcessesArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: ReadGenerationArgs,
    #[arg(long, default_value = "agent", value_name = "SCOPE")]
    pub(crate) scope: String,
    #[arg(long, value_name = "CURSOR")]
    pub(crate) after: Option<String>,
    #[command(flatten)]
    pub(crate) page: PageArgs,
}

#[derive(Args)]
pub(crate) struct StatsArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: ReadGenerationArgs,
}

#[derive(Args)]
pub(crate) struct HeavyArgs {
    #[command(flatten)]
    pub(crate) agent: OptionalAgent,
    #[command(flatten)]
    pub(crate) generation: ReadGenerationArgs,
    /// Window in seconds; defaults to 3600.
    #[arg(long, value_name = "SECS")]
    pub(crate) window_secs: Option<u64>,
}

#[derive(Args)]
pub(crate) struct UsageArgs {
    #[arg(
        value_name = "AGENT",
        conflicts_with = "agent",
        conflicts_with = "project",
        conflicts_with = "root"
    )]
    pub(crate) agent_positional: Option<String>,
    #[arg(
        long,
        hide = true,
        value_name = "AGENT",
        conflicts_with = "agent_positional",
        conflicts_with = "project",
        conflicts_with = "root"
    )]
    pub(crate) agent: Option<String>,
    #[command(flatten)]
    pub(crate) generation: ReadGenerationArgs,
    /// Show retained Task Attempt usage.
    #[arg(
        long,
        value_name = "TASK",
        conflicts_with_all = ["agent_positional", "agent", "generation", "project", "root"]
    )]
    pub(crate) task: Option<String>,
    #[arg(long, value_name = "PROJECT", conflicts_with_all = ["root", "task"])]
    pub(crate) project: Option<String>,
    /// Subtree-root Agent ID; covers the root and its descendants.
    #[arg(long, value_name = "AGENT", conflicts_with = "task")]
    pub(crate) root: Option<String>,
}

#[derive(Args)]
pub(crate) struct GitArgs {
    #[command(subcommand)]
    pub(crate) command: GitCommand,
}

#[derive(Args)]
pub(crate) struct BindingArgs {
    #[command(subcommand)]
    pub(crate) command: BindingCommand,
}

#[derive(Args)]
pub(crate) struct TaskArgs {
    #[command(subcommand)]
    pub(crate) command: TaskCommand,
}

#[derive(Args)]
pub(crate) struct TaskDoneArgs {
    /// Revision of the Task definition used for this executor result.
    #[arg(long)]
    pub(crate) rev: Option<i64>,
    /// Declare that the task requires no code changes.
    #[arg(long)]
    pub(crate) no_change: bool,
    /// Optional completion text.
    #[arg(value_name = "TEXT", conflicts_with = "text_file")]
    pub(crate) text: Option<String>,
    /// Read completion text from FILE. Use - to read stdin.
    #[arg(long = "text-file", value_name = "PATH", conflicts_with = "text")]
    pub(crate) text_file: Option<PathBuf>,
}

#[derive(Args)]
pub(crate) struct TaskFactArgs {
    /// Revision of the Task definition used for this executor result.
    #[arg(long)]
    pub(crate) rev: Option<i64>,
    /// Fact text.
    #[arg(
        value_name = "TEXT",
        required_unless_present = "text_file",
        conflicts_with = "text_file"
    )]
    pub(crate) text: Option<String>,
    /// Read fact text from FILE. Use - to read stdin.
    #[arg(
        long = "text-file",
        value_name = "PATH",
        required_unless_present = "text",
        conflicts_with = "text"
    )]
    pub(crate) text_file: Option<PathBuf>,
}

#[derive(Subcommand)]
pub(crate) enum TaskCommand {
    /// Record successful completion for the authenticated Task Attempt.
    Done(TaskDoneArgs),
    /// Record a note for the authenticated Task Attempt.
    Note(TaskFactArgs),
    /// Record a blocking reason for the authenticated Task Attempt.
    Blocked(TaskFactArgs),
    /// Create a Task under a registered Project from a complete JSON definition.
    Create {
        /// Registered Project ID that owns the Task.
        #[arg(long)]
        project: String,
        /// Read the JSON definition from FILE. Use - to read stdin.
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with = "definition_json",
            required_unless_present = "definition_json"
        )]
        definition: Option<PathBuf>,
        /// Complete TaskDefinition JSON, bounded to the standard CLI input limit.
        #[arg(
            long,
            conflicts_with = "definition",
            required_unless_present = "definition"
        )]
        definition_json: Option<String>,
    },
    /// Admit a released Muse session using a JSON request with a retained adoption ID.
    Adopt {
        /// Read the complete request from FILE. Use - to read stdin.
        #[arg(value_name = "FILE")]
        request: PathBuf,
    },
    /// Start a manager Attempt to plan an aggregate Task.
    ManagerStart {
        #[arg(long)]
        task_id: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        expected_rev: i64,
    },
    /// Edit fields or replace the complete definition of a ready, claimed, running, or held Task. Applies as rev+1, except while integration is open or (with gate.dependency=owner) the edit changes dependencies: accepted as pending at the current revision. A running Attempt keeps its Attempt ID, is authorized for each applied revision, and once its prior native turn settles receives the current applied definition as a revision input (runtimes without live-edit support need stop/resume). A revision mismatch is rejected with stale_revision and makes no change, unless another edit is already pending (edit_pending).
    Edit {
        #[arg(long)]
        task_id: String,
        /// Expected Task revision. Required for --definition/--definition-json; field edits default to the revision just read. A mismatch fails with stale_revision and makes no change, unless another edit is already pending (edit_pending).
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        expected_rev: Option<i64>,
        /// Replace the complete TaskDefinition from FILE (use - for stdin) at --expected-rev, keeping its mode; a ready Task with no Project may bind a registered one. Applies as rev+1, except while integration is open or (with gate.dependency=owner) the edit changes dependencies: accepted as pending at the current revision. A running Attempt is authorized for each applied revision and, once its prior native turn settles, receives the current applied definition as a revision input (runtimes without live-edit support need stop/resume). A mismatch is rejected with stale_revision and makes no change, unless another edit is already pending (edit_pending).
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with_all = ["definition_json", "task_edit_fields"],
            requires = "expected_rev"
        )]
        definition: Option<PathBuf>,
        /// Replace the complete TaskDefinition from inline JSON at --expected-rev, keeping its mode; a ready Task with no Project may bind a registered one. Bounded to the standard CLI input limit. Applies as rev+1, except while integration is open or (with gate.dependency=owner) the edit changes dependencies: accepted as pending at the current revision. A running Attempt is authorized for each applied revision and, once its prior native turn settles, receives the current applied definition as a revision input (runtimes without live-edit support need stop/resume). A mismatch is rejected with stale_revision and makes no change, unless another edit is already pending (edit_pending).
        #[arg(long, conflicts_with = "task_edit_fields", requires = "expected_rev")]
        definition_json: Option<String>,
        #[command(flatten)]
        fields: TaskFieldEdits,
    },
    /// Cancel a Task at the expected revision.
    Cancel {
        #[arg(long)]
        task_id: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        expected_rev: i64,
        #[arg(long)]
        reason: String,
    },
    /// Pause a Task at the expected revision.
    Stop {
        #[arg(long)]
        task_id: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        expected_rev: i64,
        #[arg(long)]
        reason: String,
    },
    /// Remove the owner pause from a Task at the expected revision.
    Resume {
        #[arg(long)]
        task_id: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        expected_rev: i64,
    },
    /// Deliver text to the current Task Attempt turn.
    Steer {
        #[arg(value_name = "TASK_ID")]
        task_id: String,
        #[arg(value_name = "TEXT")]
        text: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        expected_rev: i64,
        #[arg(long = "gen", value_parser = clap::value_parser!(i64).range(0..))]
        generation: i64,
        #[arg(long)]
        attempt_id: String,
    },
    /// Interrupt the current Task Attempt turn.
    Interrupt {
        #[arg(value_name = "TASK_ID")]
        task_id: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        expected_rev: i64,
        #[arg(long = "gen", value_parser = clap::value_parser!(i64).range(0..))]
        generation: i64,
        #[arg(long)]
        attempt_id: String,
    },
    /// Read a retained Task turn-control operation.
    TurnControl {
        #[arg(value_name = "TASK_ID")]
        task_id: String,
        #[arg(value_name = "OP_ID")]
        op_id: String,
    },
    /// Retry an infrastructure-held Task after repairing the cause.
    InfraFixed {
        #[arg(long)]
        task_id: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        expected_rev: i64,
    },
    /// Read the current Owner gate for one Task.
    Gate {
        #[arg(long)]
        task_id: String,
        /// Select the cleanup Gate for this Task Workspace (Attempt id).
        #[arg(long)]
        workspace_id: Option<String>,
    },
    /// Decide the current Owner gate at the expected Task revision.
    GateDecide {
        #[arg(long)]
        task_id: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        expected_rev: i64,
        #[arg(long)]
        gate_id: String,
        /// Reject the gate with this required reason; omit to approve.
        #[arg(long)]
        reject: Option<String>,
    },
    /// List durable Tasks after an opaque cursor.
    List {
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        after: Option<String>,
    },
    /// Read one Task section, or `detail` for retained Attempt, turn and Stop WIP receipts.
    Get {
        #[arg(long)]
        task_id: String,
        #[arg(long, default_value = "task.md")]
        section: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        rev: Option<i64>,
        #[arg(long)]
        content_digest: Option<String>,
        #[arg(long)]
        offset: Option<usize>,
    },
}

#[derive(clap::Args, Debug, Default, serde::Deserialize)]
#[group(id = "task_edit_fields", multiple = true)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct TaskFieldEdits {
    /// Replace the Goal. Applies as rev+1, except while integration is open: accepted as pending at the current revision. A running Attempt is authorized for each applied revision and, once its prior native turn settles, receives the current applied definition as a revision input (runtimes without live-edit support need stop/resume). A mismatch is rejected with stale_revision and makes no change, unless another edit is already pending (edit_pending).
    #[arg(long)]
    pub(crate) goal: Option<String>,
    /// Append a criterion as `id: text` (IDs must be unique). Repeat to add several. Applies as rev+1, except while integration is open: accepted as pending at the current revision. A running Attempt is authorized for each applied revision and, once its prior native turn settles, receives the current applied definition as a revision input (runtimes without live-edit support need stop/resume). A mismatch is rejected with stale_revision and makes no change, unless another edit is already pending (edit_pending).
    #[arg(long, value_name = "CRITERION")]
    pub(crate) add_criterion: Vec<String>,
    /// Replace the scope with these project-relative globs. Repeat for multiple globs. Applies as rev+1, except while integration is open: accepted as pending at the current revision. A running Attempt is authorized for each applied revision and, once its prior native turn settles, receives the current applied definition as a revision input (runtimes without live-edit support need stop/resume). A mismatch is rejected with stale_revision and makes no change, unless another edit is already pending (edit_pending).
    #[arg(long, value_name = "GLOB")]
    pub(crate) scope: Option<Vec<String>>,
    /// Replace the constraints with these values. Repeat for multiple constraints. Applies as rev+1, except while integration is open: accepted as pending at the current revision. A running Attempt is authorized for each applied revision and, once its prior native turn settles, receives the current applied definition as a revision input (runtimes without live-edit support need stop/resume). A mismatch is rejected with stale_revision and makes no change, unless another edit is already pending (edit_pending).
    #[arg(long, value_name = "TEXT")]
    pub(crate) constraint: Option<Vec<String>>,
}

#[derive(Subcommand)]
pub(crate) enum BindingCommand {
    /// Page retained task bindings for one Agent generation.
    List {
        #[arg(long)]
        agent: String,
        #[arg(long)]
        generation: i64,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Read a UTF-8 page of one retained task section.
    Get {
        #[arg(long)]
        agent: String,
        #[arg(long)]
        generation: i64,
        #[arg(long)]
        task_command: String,
        #[arg(long, default_value = "task.md")]
        section: String,
        #[arg(long)]
        revision: Option<String>,
        #[arg(long)]
        content_digest: Option<String>,
        #[arg(long)]
        offset: Option<usize>,
    },
}

#[derive(Subcommand)]
pub(crate) enum GitCommand {
    /// Merge local branches in a private checkout and run the project check.
    Integrate(GitIntegrateArgs),
}

#[derive(Args)]
pub(crate) struct GitIntegrateArgs {
    /// Owner-registered project.
    #[arg(long, value_name = "PROJECT")]
    pub(crate) project: String,
    /// Local base branch.
    #[arg(long, value_name = "BRANCH")]
    pub(crate) base: String,
    /// Optional local branch to fast-forward after a passing check.
    #[arg(long, value_name = "BRANCH")]
    pub(crate) fast_forward_to: Option<String>,
    /// Deadline for the daemon operation.
    #[arg(long, value_name = "DURATION")]
    pub(crate) timeout: Option<String>,
    /// Wait for the retained integration result.
    #[arg(long)]
    pub(crate) wait: bool,
    /// How long to wait for the result without cancelling the command.
    #[arg(long, default_value_t = DEFAULT_WAIT_SECONDS)]
    pub(crate) timeout_seconds: u64,
    /// Local branches to merge in the listed order.
    #[arg(required = true, value_name = "BRANCH")]
    pub(crate) branches: Vec<String>,
}

#[derive(Args)]
pub(crate) struct GitStatusArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: ReadGenerationArgs,
}

#[derive(Args)]
pub(crate) struct DiffArgs {
    #[command(flatten)]
    pub(crate) target: GitStatusArgs,
    #[arg(long, default_value = "uncommitted", value_parser = ["uncommitted", "branch", "last-turn"])]
    pub(crate) source: String,
    #[arg(long, value_name = "PATH")]
    pub(crate) path: Option<String>,
}

#[derive(Args)]
pub(crate) struct EditsArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: ReadGenerationArgs,
    #[arg(long, value_name = "PATH")]
    pub(crate) after: Option<String>,
    #[command(flatten)]
    pub(crate) page: PageArgs,
}

#[derive(Args)]
pub(crate) struct WatchArgs {
    pub(crate) agent: Option<String>,
    /// Exclusive replay cursor. Omitted: start at the current journal tip.
    #[arg(long, value_name = "SEQ")]
    pub(crate) after: Option<i64>,
}

#[derive(Args)]
pub(crate) struct ResultArgs {
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
    #[arg(long, value_name = "TURN")]
    pub(crate) turn_id: Option<String>,
    /// Read older turns starting before the previous response's `next` cursor.
    #[arg(long, value_name = "CURSOR_JSON", conflicts_with_all = ["turn_id", "wait"])]
    pub(crate) before: Option<String>,
    #[command(flatten)]
    pub(crate) page: PageArgs,
    /// Include current Agent metadata; by default result output contains turns only.
    #[arg(long)]
    pub(crate) metadata: bool,
    /// Wait for the exact retained turn, or the newest turn selected by the initial read.
    #[arg(long)]
    pub(crate) wait: bool,
    #[arg(long, default_value_t = DEFAULT_WAIT_SECONDS, requires = "wait", value_name = "SECONDS")]
    pub(crate) timeout_seconds: u64,
}

#[derive(Args)]
pub(crate) struct HistoryArgs {
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: ReadGenerationArgs,
    #[arg(long, default_value = "native", value_name = "SOURCE", value_parser = ["native", "rollout"])]
    pub(crate) source: String,
    #[arg(long, value_name = "VIEW", value_parser = ["subject", "turns", "items"])]
    pub(crate) view: String,
    #[arg(long, value_name = "TURN")]
    pub(crate) turn_id: Option<String>,
    #[arg(long = "after", alias = "cursor", value_name = "CURSOR")]
    pub(crate) after: Option<String>,
    #[command(flatten)]
    pub(crate) page: PageArgs,
}

#[derive(Args)]
pub(crate) struct DetachArgs {
    pub(crate) agent: String,
    #[arg(long, value_name = "GENERATION", value_parser = clap::value_parser!(i64).range(1..))]
    pub(crate) generation: Option<i64>,
}

#[derive(Args)]
pub(crate) struct StopArgs {
    pub(crate) agent: String,
    #[arg(long)]
    pub(crate) force: bool,
    /// Stop the Agent's whole subtree instead of just the Agent.
    #[arg(long, conflicts_with = "generation")]
    pub(crate) tree: bool,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
}

#[derive(Args)]
pub(crate) struct ConfigureArgs {
    #[arg(value_name = "AGENT_OR_TASK")]
    pub(crate) agent: String,
    /// Model id for the next turn (exact vendor id; catalog failures
    /// never select another model).
    #[arg(long, value_name = "MODEL")]
    pub(crate) model: Option<String>,
    /// Reasoning effort for the next turn.
    #[arg(long, value_name = "EFFORT")]
    pub(crate) effort: Option<String>,
    /// Configure the exact Task Attempt identified by this ID.
    #[arg(long, requires_all = ["rev", "generation"], conflicts_with = "model")]
    pub(crate) attempt: Option<String>,
    /// Authorized Task revision for --attempt.
    #[arg(long, requires = "attempt")]
    pub(crate) rev: Option<i64>,
    #[command(flatten)]
    pub(crate) generation: GenerationArgs,
}

#[derive(Args)]
pub(crate) struct WorktreeArgs {
    #[command(subcommand)]
    pub(crate) command: WorktreeCommand,
}

#[derive(Args)]
pub(crate) struct CmdArgs {
    #[command(subcommand)]
    pub(crate) command: CmdCommand,
}

#[derive(Args)]
pub(crate) struct TurnArgs {
    #[command(subcommand)]
    pub(crate) command: TurnCommand,
}

#[derive(Args)]
pub(crate) struct WhyArgs {
    /// Command id, Agent id, or Agent id with turn id as agent:turn.
    pub(crate) target: String,
}

#[derive(Args)]
pub(crate) struct EventsArgs {
    /// Exclusive sequence cursor. Omit to begin at the retained history floor.
    #[arg(long = "after", alias = "since", value_name = "SEQ")]
    pub(crate) after: Option<i64>,
    #[command(flatten)]
    pub(crate) page: PageArgs,
}

#[derive(Args)]
pub(crate) struct ReparentArgs {
    #[arg(
        value_name = "AGENT",
        required_unless_present = "children_of",
        conflicts_with = "children_of"
    )]
    pub(crate) agent: Option<String>,
    #[arg(long, value_name = "MANAGER")]
    pub(crate) children_of: Option<String>,
    #[arg(long, value_name = "MANAGER")]
    pub(crate) parent: String,
    /// Exact source generation (required for safe same-ID retries).
    #[arg(long, value_parser = clap::value_parser!(i64).range(0..))]
    pub(crate) generation: i64,
    #[arg(long, value_parser = clap::value_parser!(i64).range(0..))]
    pub(crate) parent_generation: i64,
}

#[derive(Args)]
pub(crate) struct SwitchArgs {
    pub(crate) from: String,
    #[arg(long, value_parser=clap::value_parser!(i64).range(1..))]
    pub(crate) generation: i64,
    /// Command stating the task. Omitted, Swarm finds it in the Store and Git.
    #[arg(long)]
    pub(crate) task_command: Option<String>,
    /// Ordered undispatched plain SENDs, at most 64.
    pub(crate) commands: Vec<String>,
    #[arg(long, conflicts_with_all = ["harness", "role"])]
    pub(crate) profile: Option<String>,
    /// Let routing choose B from this role's candidates.
    #[arg(long, conflicts_with = "harness")]
    pub(crate) role: Option<String>,
    #[arg(long)]
    pub(crate) harness: Option<String>,
    /// Model for the named profile or ad-hoc harness.
    #[arg(long, conflicts_with = "role")]
    pub(crate) model: Option<String>,
    /// Reasoning effort for the named profile or ad-hoc harness.
    #[arg(long, conflicts_with = "role")]
    pub(crate) effort: Option<String>,
    #[arg(long, requires = "harness")]
    pub(crate) auth: Option<String>,
    #[arg(long, requires = "harness")]
    pub(crate) cmd: Option<String>,
    #[arg(long, requires = "harness", value_parser = ["ask", "auto", "full"])]
    pub(crate) access: Option<String>,
    /// Continue a projectless chat in this registered project. An active
    /// assignment receives the successor as a worker in a prepared worktree.
    #[arg(long, value_name = "PROJECT")]
    pub(crate) project: Option<String>,
    /// Omitted uses A's retained workspace; normal launch workspace checks apply.
    #[arg(long)]
    pub(crate) workspace: Option<String>,
    #[arg(long)]
    pub(crate) worktree: Option<String>,
    #[arg(long, requires = "worktree")]
    pub(crate) base: Option<String>,
    /// Return the admission receipt immediately.
    #[arg(long)]
    pub(crate) no_wait: bool,
    #[arg(long, default_value_t = 120, value_name = "SECONDS")]
    pub(crate) timeout_seconds: u64,
}

#[derive(Args)]
pub(crate) struct HandoffArgs {
    pub(crate) from: String,
    #[arg(long)]
    pub(crate) to: String,
    #[arg(long, value_parser=clap::value_parser!(i64).range(1..))]
    pub(crate) generation: i64,
    #[arg(long, value_parser=clap::value_parser!(i64).range(1..))]
    pub(crate) to_generation: i64,
    #[arg(long)]
    pub(crate) task_command: String,
    /// Ordered accepted/queued SEND command ids, at most 64.
    pub(crate) commands: Vec<String>,
    /// Return after the transfer commits, while the brief may still be queued.
    #[arg(long)]
    pub(crate) no_wait: bool,
    #[arg(long, default_value_t = DEFAULT_WAIT_SECONDS, value_name = "SECONDS")]
    pub(crate) timeout_seconds: u64,
}

#[derive(Args)]
pub(crate) struct ChatArgs {
    #[command(subcommand)]
    pub(crate) command: ChatCommand,
}

#[derive(Subcommand)]
pub(crate) enum ChatCommand {
    /// Read the grouped work projection: teams by project assignment,
    /// manager, repository/worktree and ancestry, with event-watermark readback.
    Organization(ChatOrganizationArgs),
    /// Place chats under a retained project. Placement only: execution
    /// scope, workspace and history are untouched.
    Attach(ChatAttachArgs),
    /// Return chats to the no-project bucket. Placement only.
    Detach(ChatDetachArgs),
    /// Replace the tag groups of Agents or chats.
    Tag(ChatTagArgs),
    /// Replace one Agent's tags by applying literal rules to a retained turn.
    Group(ChatGroupArgs),
}

#[derive(Args)]
pub(crate) struct ChatOrganizationArgs {
    /// Read back one registered project only; omitted reads every group.
    #[arg(long, value_name = "PROJECT")]
    pub(crate) project: Option<String>,
    /// Group cursor: the next_after of the previous page.
    #[arg(long, value_name = "PROJECT")]
    pub(crate) after: Option<String>,
    /// Include archived rows (default hides them).
    #[arg(long)]
    pub(crate) archived: bool,
}

#[derive(Args)]
pub(crate) struct ChatAttachArgs {
    /// Chats to place, at most 16 per call.
    #[arg(value_name = "CHAT")]
    pub(crate) agents: Vec<String>,
    /// Retained project receiving the placement.
    #[arg(long, value_name = "PROJECT")]
    pub(crate) project: String,
}

#[derive(Args)]
pub(crate) struct ChatDetachArgs {
    /// Chats to detach, at most 16 per call.
    #[arg(value_name = "CHAT")]
    pub(crate) agents: Vec<String>,
}

#[derive(Args)]
pub(crate) struct ChatTagArgs {
    /// Agents or chats to tag, at most 16 per call.
    #[arg(value_name = "AGENT")]
    pub(crate) agents: Vec<String>,
    /// Replacement tags, at most 16; omitted clears every tag.
    #[arg(long, value_name = "TAG")]
    pub(crate) tag: Vec<String>,
    /// Observed link revisions in Agent order (0 before the first write).
    #[arg(long, value_name = "REV")]
    pub(crate) revision: Vec<i64>,
}

#[derive(Args)]
pub(crate) struct ChatGroupArgs {
    pub(crate) agent: String,
    #[arg(long)]
    pub(crate) generation: i64,
    #[arg(long)]
    pub(crate) turn_id: String,
    /// Observed link revision (0 before the first write).
    #[arg(long)]
    pub(crate) revision: i64,
    /// Match a case-sensitive substring and set its tag. Repeat up to 16 times.
    #[arg(long, required = true, value_name = "TAG=LITERAL", value_parser = parse_content_group_rule)]
    pub(crate) rule: Vec<eliot_core::api::ContentGroupRule>,
    /// Allow replacing existing manual tags.
    #[arg(long)]
    pub(crate) replace_manual_tags: bool,
}

fn parse_content_group_rule(value: &str) -> Result<eliot_core::api::ContentGroupRule, String> {
    let (tag, contains) = value
        .split_once('=')
        .ok_or_else(|| "grouping rule requires TAG=LITERAL".to_owned())?;
    Ok(eliot_core::api::ContentGroupRule {
        tag: tag.to_owned(),
        contains: contains.to_owned(),
    })
}

#[derive(Args)]
pub(crate) struct WaitArgs {
    /// Complete when every entry is terminal.
    #[arg(long, conflicts_with = "any")]
    pub(crate) all: bool,
    /// Complete when any entry is terminal.
    #[arg(long, conflicts_with = "all")]
    pub(crate) any: bool,
    /// Wait for this set of commands or turns (at most 30 seconds with --mail).
    #[arg(long, default_value_t = DEFAULT_WAIT_SECONDS, value_name = "SECONDS")]
    pub(crate) timeout_seconds: u64,
    /// Command ids, or `agent/generation/turn_id` for exact turn bindings.
    #[arg(value_name = "ID")]
    pub(crate) ids: Vec<String>,
    /// Explicit command ids, preserved verbatim. Use for ids containing `/`
    /// (such as linked `<id>/send` and nested derived ids), which a
    /// positional would reject or misread as a turn.
    #[arg(long, value_name = "COMMAND")]
    pub(crate) command: Vec<String>,
    /// Explicit exact turn bindings, `agent/generation/turn_id`.
    #[arg(long, value_name = "TURN")]
    pub(crate) turn: Vec<String>,
    /// End the wait when the calling Agent receives new mail.
    #[arg(long)]
    pub(crate) mail: bool,
}

#[derive(Args)]
pub(crate) struct WakeArgs {
    /// Regular file relative to this Agent's managed worktree.
    #[arg(long, value_name = "PATH")]
    pub(crate) file: String,
    /// Expire if the work has not finished within this many seconds.
    #[arg(long, default_value_t = eliot_core::api::DEFAULT_AGENT_WAKE_TIMEOUT_SECS)]
    pub(crate) timeout_seconds: u64,
}

#[derive(Args)]
pub(crate) struct DigestArgs {
    /// Complete when every entry is terminal.
    #[arg(long, conflicts_with = "any")]
    pub(crate) all: bool,
    /// Complete when any entry is terminal.
    #[arg(long, conflicts_with = "all")]
    pub(crate) any: bool,
    /// Parent Agent mailbox for the one coalesced result.
    #[arg(long, value_name = "AGENT")]
    pub(crate) to: String,
    /// Command ids, or `agent/generation/turn_id` for exact turn bindings.
    #[arg(value_name = "ID")]
    pub(crate) ids: Vec<String>,
    /// Explicit command ids, preserved verbatim. Use for ids containing `/`
    /// (such as linked `<id>/send` and nested derived ids), which a
    /// positional would reject or misread as a turn.
    #[arg(long, value_name = "COMMAND")]
    pub(crate) command: Vec<String>,
    /// Explicit exact turn bindings, `agent/generation/turn_id`.
    #[arg(long, value_name = "TURN")]
    pub(crate) turn: Vec<String>,
}

#[derive(Args)]
pub(crate) struct MsgArgs {
    #[command(subcommand)]
    pub(crate) command: MsgCommand,
}

#[derive(Args)]
pub(crate) struct InboxArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: Option<String>,
    #[arg(long)]
    pub(crate) limit: Option<usize>,
    #[arg(long, value_name = "DELIVERY")]
    pub(crate) after: Option<String>,
    /// Narrow the page to one thread label.
    #[arg(long, value_name = "LABEL")]
    pub(crate) thread: Option<String>,
    /// Narrow the page to one exact `reply_to_delivery` reference.
    #[arg(long, value_name = "DELIVERY")]
    pub(crate) reply_to: Option<String>,
    /// Wait up to SECS for the first delivery. With 0, read once and exit
    /// 5 if the inbox is empty. Positive waits use one absolute deadline
    /// with server polls of up to 30 seconds each.
    #[arg(long, value_name = "SECS")]
    pub(crate) wait: Option<u64>,
}

#[derive(Args)]
pub(crate) struct OwnerInboxArgs {
    #[command(flatten)]
    pub(crate) page: InboxArgs,
    /// Show only visible Owner decisions waiting more than 24 hours.
    #[arg(long)]
    pub(crate) aged: bool,
    #[command(subcommand)]
    pub(crate) command: Option<OwnerInboxCommand>,
}

#[derive(Subcommand)]
pub(crate) enum OwnerInboxCommand {
    /// Execute a choice using the item reference printed by the inbox.
    Decide {
        item: String,
        choice: String,
        #[arg(long = "arg", value_name = "KEY=VALUE")]
        args: Vec<String>,
    },
    /// Hide this revision until its subject changes.
    Snooze { item: String },
    /// Apply recommended actions for all current items of a kind or explicit reviewed refs.
    Apply {
        #[arg(long, value_name = "KIND")]
        kind: Option<String>,
        #[arg(long = "item", value_name = "KIND/SUBJECT@REVISION")]
        items: Vec<String>,
        /// Confirm a kind-wide apply that includes Stop recommendations.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Args)]
pub(crate) struct VarArgs {
    #[command(subcommand)]
    pub(crate) command: VarCommand,
}

#[derive(Args)]
pub(crate) struct WhoArgs {
    #[arg(long, value_name = "PROJECT")]
    pub(crate) project: Option<String>,
    /// Include bounded recent Git history per worker.
    #[arg(long)]
    pub(crate) history: bool,
}

#[derive(Args)]
pub(crate) struct ClaimArgs {
    #[command(subcommand)]
    pub(crate) command: ClaimCommand,
}

#[derive(Args)]
pub(crate) struct PluginArgs {
    /// Read the owning daemon's per-spawn crash-report nonce as the first
    /// stdin line before any RPC.
    #[arg(long, hide = true)]
    pub(crate) crash_nonce_stdin: bool,
    #[arg(long, hide = true, global = true)]
    pub(crate) detached_runtime: bool,
    #[command(subcommand)]
    pub(crate) command: PluginCommand,
}

#[derive(Args)]
pub(crate) struct DaemonArgs {
    #[cfg(target_os = "linux")]
    #[arg(long, hide = true, conflicts_with = "foreground")]
    pub(crate) container_supervisor: bool,
    /// Run the daemon in this process instead of detaching it.
    #[arg(long)]
    pub(crate) foreground: bool,
    #[arg(long, hide = true, requires = "foreground")]
    pub(crate) upgrade_attempt: Option<String>,
    /// Stop active turns through normal custody when the update wait expires.
    #[arg(long, global = true)]
    pub(crate) interrupt_on_deadline: bool,
    #[command(subcommand)]
    pub(crate) action: Option<DaemonAction>,
}

#[derive(Subcommand)]
pub(crate) enum DaemonAction {
    #[cfg(windows)]
    #[command(hide = true)]
    RunScheduledDaemon,
    #[cfg(target_os = "linux")]
    #[command(hide = true)]
    ReportRestartFailure,
    /// Shut down the running daemon.
    Stop(ShutdownArgs),
    /// Install current-user daemon autostart.
    Install {
        /// Show the exact registration plan without changing OS state.
        #[arg(long)]
        dry_run: bool,
    },
    /// Remove this data directory's verified current-user autostart.
    Uninstall {
        /// Show the exact removal plan without changing OS state.
        #[arg(long)]
        dry_run: bool,
    },
    /// Drain admitted work and start a new daemon release.
    Update {
        /// Release directory or path to the replacement Swarm executable.
        #[arg(required_unless_present_any = ["cancel", "health_decision"], conflicts_with_all = ["cancel", "health_decision"])]
        release: Option<PathBuf>,
        /// Reopen admission for the named update drain if it has not sealed.
        #[arg(long, value_name = "PREPARE_ID", conflicts_with = "wait_seconds")]
        cancel: Option<String>,
        /// Read a retained startup health decision by preparation id.
        #[arg(long, value_name = "PREPARE_ID", conflicts_with_all = ["cancel", "wait_seconds"])]
        health_decision: Option<String>,
        /// Maximum seconds to let already-admitted work finish.
        #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..=eliot_core::api::MAX_UPDATE_DRAIN_SECS))]
        wait_seconds: u64,
    },
}

#[derive(Args)]
pub(crate) struct StandArgs {
    #[command(subcommand)]
    pub(crate) action: StandAction,
}

#[derive(Subcommand)]
pub(crate) enum StandAction {
    /// Initialize a fresh private daemon and scratch Git repository.
    Up {
        /// Fresh directory to create for the stand.
        #[arg(long)]
        root: Option<PathBuf>,
        /// Settings file from which the named profiles are copied.
        #[arg(long, value_name = "FILE", requires = "profile")]
        settings: Option<PathBuf>,
        /// Copy one or more named profiles from the settings file. A single existing path
        /// without --settings retains the legacy profiles-only TOML file form.
        #[arg(long, value_name = "NAME")]
        profile: Vec<String>,
        /// Create an offline, read-only copy of this data directory; no daemon is started.
        #[arg(
            long,
            value_name = "DATA_DIR",
            conflicts_with_all = ["settings", "profile", "binary"]
        )]
        read_only_copy: Option<PathBuf>,
        /// Swarm executable to run. Defaults to the current binary.
        #[arg(long)]
        binary: Option<PathBuf>,
        /// Stand time-to-live duration (default 24h, max 30d).
        #[arg(long, value_name = "DURATION")]
        ttl: Option<String>,
    },
    /// Drain the private daemon and delete this stand's files.
    Down {
        /// Stand directory printed by stand up.
        path: PathBuf,
    },
    /// List registered stands with expiry and liveness status.
    List,
    /// Tear down expired registered stands.
    Prune,
}

#[derive(Args)]
pub(crate) struct MaintenanceArgs {
    #[command(subcommand)]
    pub(crate) command: MaintenanceCommand,
}

#[derive(Subcommand)]
pub(crate) enum MaintenanceCommand {
    /// Run one bounded retention pass now and report pruned counts.
    Run,
    /// Compact an existing Store offline and enable incremental vacuum.
    Compact,
}

#[derive(Args)]
pub(crate) struct StoreArgs {
    #[command(subcommand)]
    pub(crate) command: StoreCommand,
}

#[derive(Subcommand)]
pub(crate) enum StoreCommand {
    /// Rebuild the Store and enable incremental vacuum after a disk-space preflight.
    Compact,
    /// Estimate retention effects from a read-only Store snapshot.
    RetentionPreview(RetentionPreviewArgs),
}

#[derive(Args)]
pub(crate) struct RetentionPreviewArgs {
    #[arg(long, conflicts_with = "events_seconds", value_parser = clap::value_parser!(i64).range(1..))]
    pub(crate) events_days: Option<i64>,
    #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
    pub(crate) events_seconds: Option<i64>,
    #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
    pub(crate) processes_seconds: Option<i64>,
    #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
    pub(crate) commands_days: Option<i64>,
    #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
    pub(crate) mail_days: Option<i64>,
}

#[derive(Args)]
pub(crate) struct ShutdownArgs {
    #[arg(long, conflicts_with = "force")]
    pub(crate) drain: bool,
    #[arg(long, conflicts_with = "drain")]
    pub(crate) force: bool,
}

#[derive(Subcommand)]
pub(crate) enum CmdCommand {
    Show(CmdShowArgs),
    /// Read one bounded page of a retained command expansion.
    Children(CmdChildrenArgs),
    /// Resolve an unknown command to its owner-asserted terminal state.
    Resolve(CmdResolveArgs),
    /// Assert that an exact Failed Agent generation's entire process family exited.
    ResolveCustody {
        agent: String,
        #[arg(long)]
        generation: i64,
        #[arg(long)]
        reason: String,
    },
    /// Preview or settle historical stops, linked Owner interrupt fallbacks and exact native reply receipts.
    SettleStopped(CmdSettleStoppedArgs),
    /// Withdraw one undispatched SEND with no native effect.
    ///
    /// Who: Owner, or the manager Agent that issued the SEND in its controlled scope.
    /// Accepts (Owner): only handoff SEND children (parent swarm.handoff). Accepts
    /// (manager): own handoff SEND children, own ordinary SENDs and own selector SEND
    /// children. The target must be verb send in Accepted/Queued state, undispatched,
    /// with no turn. An exact-ID retry by the same caller replays the stored result.
    /// Refuses: Owner calls on ordinary SENDs and launch/resume inputs (supports only
    /// handoff SEND children); already dispatched or settled inputs; missing inputs;
    /// a reused cancel id bound to another call. Agent callers are additionally
    /// refused for launch/resume inputs, for inputs they did not issue, for targets
    /// outside their controlled scope (including observer Agents), and for retired
    /// targets.
    Cancel(CmdShowArgs),
}

#[derive(Args)]
pub(crate) struct CmdShowArgs {
    #[arg(value_name = "COMMAND_ID", value_parser = command_id)]
    pub(crate) command_id: String,
}

#[derive(Args)]
pub(crate) struct CmdChildrenArgs {
    #[arg(value_name = "COMMAND_ID", value_parser = command_id)]
    pub(crate) command_id: String,
    #[arg(long, value_name = "COMMAND_ID", value_parser = command_id)]
    pub(crate) after: Option<String>,
    #[command(flatten)]
    pub(crate) page: PageArgs,
}

#[derive(Args)]
pub(crate) struct CmdResolveArgs {
    #[arg(value_name = "COMMAND_ID", value_parser = command_id)]
    pub(crate) command_id: String,
    /// Assert a completed effect, definite failure, or pre-delivery refusal.
    #[arg(
        long,
        value_name = "STATUS",
        value_parser = ["completed", "failed", "rejected"],
        required_unless_present = "legacy_as",
        conflicts_with = "legacy_as"
    )]
    pub(crate) status: Option<String>,
    #[arg(
        long = "as",
        hide = true,
        value_name = "STATUS",
        value_parser = ["applied", "failed"],
        conflicts_with = "status"
    )]
    pub(crate) legacy_as: Option<String>,
    #[arg(long, value_name = "TEXT")]
    pub(crate) reason: String,
}

#[derive(Args)]
pub(crate) struct CmdSettleStoppedArgs {
    /// Apply the exact page identified by a preview's review digest.
    #[arg(long, value_name = "SHA256")]
    pub(crate) apply: Option<String>,
    /// Resume after the previous page's next command ID.
    #[arg(long, value_name = "COMMAND_ID", value_parser = command_id)]
    pub(crate) after: Option<String>,
}

fn command_id(value: &str) -> Result<String, String> {
    eliot_core::validate_command_id(value).map_err(|error| *error.message)?;
    Ok(value.to_owned())
}

#[derive(Subcommand)]
pub(crate) enum TurnCommand {
    /// Resolve an unknown turn to its owner-asserted terminal status.
    Resolve(TurnResolveArgs),
}

#[derive(Args)]
pub(crate) struct TurnResolveArgs {
    pub(crate) agent: String,
    #[arg(long, value_name = "GENERATION", value_parser = clap::value_parser!(i64).range(0..))]
    pub(crate) generation: i64,
    #[arg(long, value_name = "TURN")]
    pub(crate) turn_id: String,
    #[arg(long, value_parser = ["completed", "failed", "interrupted"])]
    pub(crate) status: String,
    #[arg(long, value_name = "TEXT")]
    pub(crate) reason: String,
}

#[derive(Subcommand)]
pub(crate) enum MsgCommand {
    /// Read one page of unread mail for the current Agent mailbox.
    Inbox(InboxArgs),
    /// Queue one message to the named recipients.
    Send(MsgSendArgs),
    /// Read one exact delivery without marking it.
    Show(MsgShowArgs),
    /// Acknowledge exact delivery ids.
    Ack(MsgAckArgs),
}

#[derive(Args)]
pub(crate) struct MsgSendArgs {
    #[arg(long, value_name = "AGENT")]
    pub(crate) to: Vec<String>,
    #[arg(value_name = "TEXT", required_unless_present = "text_file")]
    pub(crate) text: Option<String>,
    #[arg(long = "text-file", value_name = "PATH", conflicts_with = "text")]
    pub(crate) text_file: Option<PathBuf>,
    #[arg(long, value_name = "LABEL")]
    pub(crate) thread: Option<String>,
    #[arg(long, value_name = "DELIVERY")]
    pub(crate) reply_to: Option<String>,
    #[arg(long, value_parser = ["queue", "send", "steer", "inject"], default_value = "queue")]
    pub(crate) mode: String,
    /// Deliver with an ordinary recipient turn without waking it.
    #[arg(long)]
    pub(crate) no_wake: bool,
}

#[derive(Args)]
pub(crate) struct MsgShowArgs {
    #[arg(value_name = "DELIVERY")]
    pub(crate) delivery: String,
    #[command(flatten)]
    pub(crate) agent: OptionalAgent,
}

#[derive(Args)]
pub(crate) struct MsgAckArgs {
    #[command(flatten)]
    pub(crate) agent: OptionalAgent,
    #[arg(long, value_name = "DELIVERY")]
    pub(crate) delivery: Vec<String>,
}

#[derive(Subcommand)]
pub(crate) enum VarCommand {
    /// Write one variable, optionally guarded by its expected version.
    Set(VarSetArgs),
    /// Read one variable value with its version and writer.
    Get(VarGetArgs),
    /// Page variable keys and their versions within a readable scope.
    List(VarListArgs),
}

#[derive(Args)]
pub(crate) struct VarListArgs {
    #[arg(long, value_name = "SCOPE")]
    pub(crate) scope: Option<String>,
    #[arg(long, value_name = "N")]
    pub(crate) limit: Option<usize>,
    /// JSON cursor returned as next by the preceding page.
    #[arg(long, value_name = "JSON")]
    pub(crate) cursor: Option<String>,
}

#[derive(Args)]
pub(crate) struct VarSetArgs {
    #[arg(value_name = "KEY")]
    pub(crate) key: String,
    /// Value supplied directly on the command line.
    #[arg(
        value_name = "VALUE",
        allow_hyphen_values = true,
        required_unless_present = "value_file",
        conflicts_with = "value_file"
    )]
    pub(crate) value: Option<String>,
    /// Read the value from a UTF-8 file instead of the inline VALUE.
    #[arg(long, value_name = "PATH")]
    pub(crate) value_file: Option<PathBuf>,
    #[arg(long, value_name = "SCOPE")]
    pub(crate) scope: Option<String>,
    /// Parse the value (inline or from --value-file) as JSON instead of storing it as a string.
    #[arg(long)]
    pub(crate) as_json: bool,
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(i64).range(0..))]
    pub(crate) expect_version: Option<i64>,
    #[arg(long, value_name = "TEXT")]
    pub(crate) note: Option<String>,
}

#[derive(Args)]
pub(crate) struct VarGetArgs {
    #[arg(value_name = "KEY")]
    pub(crate) key: String,
    #[arg(long, value_name = "SCOPE")]
    pub(crate) scope: Option<String>,
    /// Wait until the version differs from this baseline (absent rows read
    /// as version 0) instead of reading once.
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(i64).range(0..))]
    pub(crate) after_version: Option<i64>,
    /// Wait up to SECS for the version change (0 reads once; extreme values
    /// are rejected). Each wait RPC long-polls the server for up to 30
    /// seconds under one checked absolute deadline. A positive wait requires
    /// --after-version.
    #[arg(long, value_name = "SECS")]
    pub(crate) wait: Option<u64>,
}

#[derive(Subcommand)]
pub(crate) enum ClaimCommand {
    /// Claim a project-relative glob for an Agent generation.
    Set(ClaimSetArgs),
    /// List live claims in scope.
    List(ClaimListArgs),
    /// Release one live claim.
    Release(ClaimReleaseArgs),
}

#[derive(Args)]
pub(crate) struct ClaimSetArgs {
    #[arg(value_name = "GLOB")]
    pub(crate) glob: String,
    #[command(flatten)]
    pub(crate) agent: OptionalAgent,
    #[arg(long, value_name = "TEXT")]
    pub(crate) note: Option<String>,
    /// Claim lifetime in seconds (1 to 86400, default 3600).
    #[arg(long, value_name = "SECS")]
    pub(crate) ttl_secs: Option<u64>,
}

#[derive(Args)]
pub(crate) struct ClaimListArgs {
    #[arg(long, value_name = "PROJECT")]
    pub(crate) project: Option<String>,
    #[command(flatten)]
    pub(crate) agent: OptionalAgent,
}

#[derive(Args)]
pub(crate) struct ClaimReleaseArgs {
    #[arg(value_name = "GLOB")]
    pub(crate) glob: String,
    #[command(flatten)]
    pub(crate) agent: OptionalAgent,
}

#[derive(Subcommand)]
pub(crate) enum ProviderCommand {
    /// Read one bounded page of durable provider holds.
    Holds(ProviderHoldsArgs),
    /// Clear a provider hold with exact owner corrective evidence.
    ClearHold(ProviderClearHoldArgs),
}

#[derive(Args)]
pub(crate) struct ProviderHoldsArgs {
    #[arg(long, value_name = "SCOPE")]
    pub(crate) after: Option<String>,
    #[arg(long)]
    pub(crate) limit: Option<usize>,
}

#[derive(Args)]
pub(crate) struct ProviderClearHoldArgs {
    #[arg(value_name = "SCOPE")]
    pub(crate) scope: String,
    #[arg(
        long,
        value_name = "EVIDENCE",
        value_parser = ["credentials_updated", "configuration_updated", "owner_verified"]
    )]
    pub(crate) corrective_evidence: String,
    #[arg(long, value_name = "ID")]
    pub(crate) expected_probe_command: Option<String>,
}

#[derive(Subcommand)]
pub(crate) enum GoalCommand {
    /// Read the durable retirement gate for the legacy Agent Goal driver.
    RetirementStatus,
    /// Replay an accepted legacy Agent Goal set. Use `task create` for new managed work.
    Set(Box<GoalSetArgs>),
    /// Show the Goal definition, counters, budgets and limits.
    Show(GoalShowArgs),
    /// Replay an exact retained pause receipt; fresh Agent Goal mutations are retired.
    Pause(GoalPauseArgs),
    /// Replay an exact retained clear receipt; fresh Agent Goal mutations are retired.
    Clear(GoalClearArgs),
    /// Replay an exact retained resume receipt; fresh Agent Goal mutations are retired.
    Resume(GoalResumeArgs),
    /// Replay an exact retained round receipt; fresh Agent Goal mutations are retired.
    Round(GoalRoundArgs),
}

#[derive(Args)]
#[command(group(
    clap::ArgGroup::new("goal_text")
        .required(true)
        .multiple(false)
        .args(["text", "positional_text", "text_file"])
))]
pub(crate) struct GoalSetArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[arg(long, value_parser = ["eliot", "native"], default_value = "eliot")]
    pub(crate) mode: String,
    #[arg(long, value_name = "TEXT", group = "goal_text")]
    pub(crate) text: Option<String>,
    #[arg(value_name = "TEXT", group = "goal_text")]
    pub(crate) positional_text: Option<String>,
    #[arg(long = "text-file", value_name = "PATH", group = "goal_text")]
    pub(crate) text_file: Option<PathBuf>,
    /// Explicit check argv; pass last since it consumes the remaining arguments.
    #[arg(long, num_args = 1.., allow_hyphen_values = true, value_name = "ARG")]
    pub(crate) check: Vec<String>,
    #[arg(long, value_name = "PATH")]
    pub(crate) check_cwd: Option<String>,
    #[arg(long, value_name = "MS")]
    pub(crate) check_timeout_ms: Option<i64>,
    /// Owner approval for one 10-minute retry after owned process closure is proven.
    #[arg(long)]
    pub(crate) check_timeout_retry_safe: bool,
    #[arg(long, value_name = "N")]
    pub(crate) max_turns: Option<i64>,
    #[arg(long, value_name = "N")]
    pub(crate) max_rounds: Option<i64>,
    #[arg(long, value_name = "N")]
    pub(crate) max_without_progress: Option<i64>,
    /// Cadence in milliseconds; a cadenced Goal rounds on anchored
    /// time slots instead of idle events.
    #[arg(long, value_name = "MS")]
    pub(crate) cadence_ms: Option<i64>,
    /// Path glob the Goal's work may change (repeatable); any other change
    /// blocks the Goal.
    #[arg(long = "scope", value_name = "GLOB")]
    pub(crate) scope: Vec<String>,
    /// Check input glob (repeatable); a passing check after one changed
    /// blocks the Goal for review instead of completing it.
    #[arg(long = "check-input", value_name = "GLOB")]
    pub(crate) check_inputs: Vec<String>,
    /// Money budget over native session cost since the baseline snapshot, for
    /// example 0.25; needs --cost-unit.
    #[arg(long, value_name = "AMOUNT", requires = "cost_unit")]
    pub(crate) max_cost: Option<String>,
    /// The native cost unit of --max-cost, verbatim (Claude reports
    /// usd_estimate).
    #[arg(long, value_name = "UNIT", requires = "max_cost")]
    pub(crate) cost_unit: Option<String>,
    /// Model for the Goal's one escalation, applied when the same failure
    /// repeats after the diagnosis step; needs --escalate-reason.
    #[arg(long, value_name = "MODEL", requires = "escalate_reason")]
    pub(crate) escalate_model: Option<String>,
    /// Effort for the Goal's one escalation; needs --escalate-reason.
    #[arg(long, value_name = "EFFORT", requires = "escalate_reason")]
    pub(crate) escalate_effort: Option<String>,
    /// The Owner's reason for the escalation, shown to the Agent.
    #[arg(long, value_name = "TEXT")]
    pub(crate) escalate_reason: Option<String>,
}

#[derive(Args)]
pub(crate) struct GoalShowArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[arg(long, value_parser = ["eliot", "native"], default_value = "eliot")]
    pub(crate) mode: String,
}

#[derive(Args)]
pub(crate) struct GoalPauseArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[arg(long, value_parser = ["eliot", "native"], default_value = "eliot")]
    pub(crate) mode: String,
    #[arg(long, value_name = "REASON")]
    pub(crate) reason: Option<String>,
}

#[derive(Args)]
pub(crate) struct GoalClearArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[arg(long, value_parser = ["eliot", "native"], default_value = "eliot")]
    pub(crate) mode: String,
}

#[derive(Args)]
pub(crate) struct GoalResumeArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[arg(long, value_parser = ["eliot", "native"], default_value = "eliot")]
    pub(crate) mode: String,
}

#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
pub(crate) struct GoalRoundArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: Option<String>,
    #[arg(long, value_parser = ["eliot", "native"], default_value = "eliot")]
    pub(crate) mode: String,
    #[arg(long, value_name = "SEQ", value_parser = clap::value_parser!(i64).range(0..))]
    pub(crate) idle_seq: Option<i64>,
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(i64).range(1..))]
    pub(crate) slot: Option<i64>,
    #[command(subcommand)]
    pub(crate) action: Option<GoalRoundAction>,
}

#[derive(Subcommand)]
pub(crate) enum GoalRoundAction {
    /// Replay an exact retained custody-close receipt; fresh Agent Goal mutations are retired.
    Close(GoalRoundCloseArgs),
}

#[derive(Args)]
pub(crate) struct GoalRoundCloseArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[arg(long, value_name = "KEY")]
    pub(crate) round: String,
    #[arg(long, value_name = "N")]
    pub(crate) generation: Option<i64>,
    #[arg(long, value_name = "N")]
    pub(crate) revision: Option<i64>,
}

#[derive(Subcommand)]
pub(crate) enum ProjectCommand {
    /// List owner-registered projects and their authority bounds.
    List,
    /// Show one owner-registered project readback.
    Show(ProjectShowArgs),
    /// Read one project team or every team with fleet totals.
    Overview {
        /// Registered project id; omitted means every visible project.
        #[arg(long)]
        project: Option<String>,
        /// Continue after the project cursor returned by a prior overview.
        #[arg(long, visible_alias = "cursor")]
        after: Option<String>,
    },
    /// Read or change current project manager assignments.
    Assignment(ProjectAssignmentArgs),
    /// Queue soonest context for every visible working Agent in a project.
    Broadcast {
        project: String,
        #[arg(value_name = "TEXT", required_unless_present = "text_file")]
        text: Option<String>,
        #[arg(long = "text-file", value_name = "PATH", conflicts_with = "text")]
        text_file: Option<PathBuf>,
    },
    /// Change unused manager capacity or priority within the Owner grant.
    Budget {
        project: String,
        #[arg(long)]
        revision: i64,
        #[arg(long)]
        max_live: Option<u64>,
        #[arg(long)]
        priority: Option<u8>,
        /// Pause new admissions in the assignment scope (queued intents
        /// included); running children keep running.
        #[arg(long, conflicts_with = "resume")]
        pause: bool,
        /// Lift the pause.
        #[arg(long)]
        resume: bool,
    },
    /// Transfer an assignment to another manager.
    Transfer(ProjectTransferArgs),
}

#[derive(Args)]
pub(crate) struct ProjectTransferArgs {
    pub(crate) project: String,
    #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
    pub(crate) revision: i64,
    #[command(subcommand)]
    pub(crate) command: ProjectTransferCommand,
}

#[derive(Subcommand)]
pub(crate) enum ProjectTransferCommand {
    /// Fence the current manager and report drain blockers.
    Begin {
        /// Saved continuation context. Authorizes provisioning after verified stop.
        #[arg(long)]
        saved_context: Option<String>,
    },
    /// Find an eligible idle manager or provision a replacement under policy.
    Launch {
        intent: String,
        #[arg(long)]
        profile: String,
    },
    /// Atomically move the assignment to the exact destination generation.
    Commit {
        intent: String,
        #[arg(
            required_unless_present = "remote",
            requires = "generation",
            conflicts_with = "remote"
        )]
        destination: Option<String>,
        #[arg(long, requires = "destination", value_parser = clap::value_parser!(i64).range(1..))]
        generation: Option<i64>,
        #[arg(long, requires = "grant_revision", conflicts_with = "destination")]
        remote: Option<String>,
        #[arg(long, requires = "remote", value_parser = clap::value_parser!(i64).range(1..))]
        grant_revision: Option<i64>,
        /// Retained source task SEND for the continuation brief.
        #[arg(long)]
        task_command: Option<String>,
        /// Source SEND cancelled by stop or refused by the transfer fence before dispatch. Repeat in order.
        #[arg(long = "command", value_name = "SEND")]
        commands: Vec<String>,
    },
    /// Cancel the intent and lift the source drain fence.
    Cancel { intent: String },
}

#[derive(Args)]
pub(crate) struct ProjectAssignmentArgs {
    #[command(subcommand)]
    pub(crate) command: ProjectAssignmentCommand,
}

#[derive(Subcommand)]
pub(crate) enum ProjectAssignmentCommand {
    /// Read a project's current assignment.
    Get { project: String },
    /// Read turn usage for an assignment epoch, or the project's unattributed turns.
    Usage {
        project: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        epoch: Option<i64>,
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        after: Option<i64>,
    },
    /// Claim as the current Agent, or explicitly name a manager at a revision.
    Claim {
        project: String,
        #[arg(value_name = "AGENT", requires_all = ["generation", "revision"])]
        agent: Option<String>,
        /// Current assignment revision, from project assignment get.
        #[arg(long, value_parser = clap::value_parser!(i64).range(0..))]
        revision: Option<i64>,
        #[arg(long, requires = "agent", value_parser = clap::value_parser!(i64).range(1..))]
        generation: Option<i64>,
        #[arg(long, requires_all = ["grant_revision", "revision"], conflicts_with = "agent")]
        remote: Option<String>,
        #[arg(long, requires = "remote", value_parser = clap::value_parser!(i64).range(1..))]
        grant_revision: Option<i64>,
    },
    /// Reserve and launch the manager using an approved profile.
    Launch {
        project: String,
        #[arg(long)]
        profile: String,
        /// Allow this manager to manage Tasks in the assigned Project.
        #[arg(long)]
        task_authority: bool,
        /// Adopt an existing checkout of the project repository as the manager
        /// workspace instead of preparing a fresh managed worktree.
        #[arg(long)]
        adopt_worktree: Option<String>,
        /// Skip the registered project's launch policy and record the reason.
        #[arg(long, value_name = "REASON")]
        no_policy: Option<String>,
        /// Explicit Goal fields, merged over project policy defaults.
        #[arg(long, value_name = "JSON_OBJECT")]
        goal_json: Option<String>,
    },
    /// Release an assignment using its current epoch.
    Release {
        project: String,
        #[arg(long, value_parser = clap::value_parser!(i64).range(0..))]
        epoch: i64,
    },
}

#[derive(Args)]
pub(crate) struct ProjectShowArgs {
    pub(crate) id: String,
}

#[derive(Subcommand)]
pub(crate) enum WorktreeCommand {
    /// Remove a terminal Agent's clean worktree while retaining its branch.
    Remove(WorktreeRemoveArgs),
}

#[derive(Args)]
pub(crate) struct WorktreeRemoveArgs {
    #[arg(value_name = "AGENT")]
    pub(crate) agent: String,
    #[command(flatten)]
    pub(crate) generation: ReadGenerationArgs,
}

#[derive(Subcommand)]
pub(crate) enum PluginCommand {
    /// Internal Codex plugin entry point (hidden until L2.2 caller).
    #[command(hide = true)]
    Codex,
    /// Internal Muse plugin entry point (hidden).
    #[command(hide = true)]
    Muse,
    /// Internal Claude plugin entry point (hidden).
    #[command(hide = true)]
    Claude,
    /// Internal OpenCode plugin entry point (hidden).
    #[command(hide = true)]
    Opencode,
    /// Internal Antigravity plugin entry point (hidden).
    #[command(hide = true)]
    Antigravity,
    /// Internal GitHub Copilot qualification plugin entry point (hidden).
    #[command(hide = true)]
    Copilot,
    /// Internal Antigravity command-hook entry point (hidden).
    #[command(name = "antigravity-hook", hide = true)]
    AntigravityHook,
    /// Internal Codex Task Stop command-hook entry point (hidden).
    #[command(name = "codex-stop-hook", hide = true)]
    CodexStopHook,
}
