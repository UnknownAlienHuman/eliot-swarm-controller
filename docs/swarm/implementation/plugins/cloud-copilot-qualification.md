# Owner run sheet for Copilot cloud qualification

Run the Windows debug build of this branch against the private `UnknownAlienHuman/swarm-cloud-qualification` repository. Use the Owner's own `gh` login for the repository and policy reads. The separate provider process gets its own repository-scoped user credential through the environment SecretRef below. Keep the token, prompt body, authorization headers, and private logs out of shared evidence.

## 1. Prepare the stand and protect main

From the source checkout, set a dedicated QA root and select a local reviewer profile you already own. The reviewer must be able to run Task review and must use a different model family from Copilot.

```powershell
cargo build -p eliot
$swarm = (Resolve-Path ./target/debug/swarm.exe).Path
git rev-parse HEAD
& $swarm --version
gh --version
$repo = 'UnknownAlienHuman/swarm-cloud-qualification'
$api = 'X-GitHub-Api-Version: 2026-03-10'
$metadata = gh api -H $api "repos/$repo" --jq '{id,private,default_branch}' | ConvertFrom-Json
$actor = gh api -H $api user --jq .id
if (!$metadata.private -or $metadata.default_branch -ne 'main') { throw 'Wrong qualification repository' }
$oldMain = gh api -H $api "repos/$repo/git/ref/heads/main" --jq .object.sha
gh api -H $api "repos/$repo/rules/branches/main"
gh api -H $api "repos/$repo/rulesets?includes_parents=true"
gh api -H $api "repos/$repo/branches/main/protection"
```

Read each applicable ruleset using `gh api -H $api "repos/$repo/rulesets/RULESET_ID?includes_parents=true"`. The accepted direct-main forge path requires active `non_fast_forward` and `deletion` protection and visible, empty bypass lists. Compatible active classic protection can cover those two rules. A `Branch not protected` response for classic protection is acceptable when the rulesets provide the protection. Create an active main-only ruleset in the disposable repository if needed:

```powershell
$rule = @{
  name = 'Swarm qualification main'
  target = 'branch'
  enforcement = 'active'
  conditions = @{ ref_name = @{ include = @('refs/heads/main'); exclude = @() } }
  bypass_actors = @()
  rules = @(@{ type = 'non_fast_forward' }, @{ type = 'deletion' })
}
$rule | ConvertTo-Json -Depth 8 -Compress | gh api -H $api --method POST "repos/$repo/rulesets" --input -
gh api -H $api "repos/$repo/rules/branches/main"
```

Record the effective rules including the bypass lists. These rules protect main against force updates and deletion. The separate direct-provider-write proof in step 4 exercises Copilot's single-branch credential restriction. A rule requiring PR merge, a merge queue, or restricted updates also blocks this build's direct-main integrator, so stop if the existing policy requires one of those. [GitHub Copilot push restrictions](https://docs.github.com/en/copilot/concepts/security-governance-and-network-settings/risks-and-mitigations)

Clone with the Owner's GitHub CLI before configuring the stand. Keep the project checkout and evidence outside the removable stand data root. Use a fresh QA root and a separate set of Windows app-data paths. Before starting the stand, clear inherited `ELIOT_*` variables. Keep the absolute GitHub CLI config directory from the working Owner login for the explicit forge binding.

```powershell
$qa = 'C:\swarm-qa\cloud-copilot'
$checkout = Join-Path $qa 'project'
$evidence = Join-Path $qa 'evidence'
$gh = (Get-Command gh.exe).Source
$ghConfig = if ($env:GH_CONFIG_DIR) { $env:GH_CONFIG_DIR } else { Join-Path $env:APPDATA 'GitHub CLI' }
$reviewProfile = 'REPLACE_WITH_YOUR_LOCAL_REVIEWER_PROFILE'
$reviewSettings = 'C:\REPLACE_WITH_YOUR_OWNER_SETTINGS\config.toml'
New-Item -ItemType Directory -Path $qa,$evidence | Out-Null
gh repo clone $repo $checkout
Get-ChildItem Env: | Where-Object Name -like 'ELIOT_*' | ForEach-Object { Remove-Item -LiteralPath ('Env:' + $_.Name) }
$env:APPDATA = Join-Path $qa 'appdata'
$env:LOCALAPPDATA = Join-Path $qa 'localappdata'
$env:GH_CONFIG_DIR = $ghConfig
New-Item -ItemType Directory -Path $env:APPDATA,$env:LOCALAPPDATA | Out-Null
$standInfo = & $swarm --json stand up --root (Join-Path $qa 'stand') --binary $swarm --settings $reviewSettings --profile $reviewProfile | ConvertFrom-Json
$stand = $standInfo.data_dir
if (!$stand) { throw 'Stand creation did not return its data directory' }
& $swarm --data-dir $stand daemon stop
```

Add this Project to the stopped, newly initialized stand's `config.toml`, alongside the copied reviewer profile. The following expands only nonsecret substitutions:

```powershell
@"

[projects.cloud-qualification]
path = '$checkout'

[projects.cloud-qualification.cloud_copilot]
repository_id = $($metadata.id)

[projects.cloud-qualification.cloud_copilot.credential]
kind = 'env'
locator = 'ELIOT_SECRET_COPILOT_QUALIFICATION'

[projects.cloud-qualification.git.publication]
task_publication = 'main'

[projects.cloud-qualification.git.publication.remotes]
origin = 'https://github.com/$repo.git'

[projects.cloud-qualification.git.publication.github_cli]
program = '$gh'
config_dir = '$ghConfig'
host = 'github.com'
repository = '$repo'
base_ref = 'main'

[projects.cloud-qualification.git.publication.hardened]
repository_id = $($metadata.id)
actor_id = $actor
"@ | Add-Content -LiteralPath (Join-Path $stand 'config.toml') -Encoding utf8
```

## 2. Start the private daemon and qualify the routes

Provision a dedicated fine-grained PAT for this repository with Agent tasks read/write, repository metadata read, and Pull requests read. The REST create documentation specifies Copilot Business or Enterprise. Stop and capture a sanitized refusal if your account cannot access this REST endpoint. Past tasks from `gh agent-task list` use a different API. [GitHub Agent Tasks REST reference](https://docs.github.com/en/rest/agent-tasks/agent-tasks?apiVersion=2026-03-10)

Start the daemon from the Owner's PowerShell. This function prompts for the token, supplies the locator value to the daemon at process creation, and clears it from the Owner shell after spawning. Save the returned PID separately on each start. The reviewer needs its own supported native login in the private reviewer profile.

```powershell
function Start-QualificationDaemon([bool] $DropCreateReply) {
    $token = Read-Host 'Repository-scoped Copilot SecretRef' -AsSecureString
    $ptr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($token)
    try {
        $env:ELIOT_SECRET_COPILOT_QUALIFICATION = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr)
        if ($DropCreateReply) { $env:ELIOT_COPILOT_QUALIFICATION_DROP_CREATE_REPLY = '1' }
        Start-Process -FilePath $swarm -ArgumentList @('--data-dir', ('"{0}"' -f $stand), 'daemon', '--foreground') -PassThru -WindowStyle Hidden
    } finally {
        Remove-Item Env:ELIOT_SECRET_COPILOT_QUALIFICATION,Env:ELIOT_COPILOT_QUALIFICATION_DROP_CREATE_REPLY -ErrorAction SilentlyContinue
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr)
        $token.Dispose()
    }
}
$daemon = Start-QualificationDaemon $true
& $swarm --data-dir $stand --json status
& $swarm --data-dir $stand --json project list
& $swarm --data-dir $stand routes get
& $swarm --data-dir $stand workflow get
```

Save the accepted routes to a TOML file, retaining or adding a concrete local reviewer route. A concrete route uses the imported reviewer profile name as its `id`, an explicit installed harness and model, an existing account, and no `legacy_profile`. Set a lower priority for the reviewer. Add this account and executor to that file:

```toml
[accounts.copilot-qualification]
max_live = 1
reserve = 0

[[routes]]
id = 'copilot-qualification'
harness = 'copilot'
model = 'copilot-default'
family = 'github-copilot'
account = 'copilot-qualification'
priority = 9000
fallback = []
price = {}
verified_version = '2026-03-10'
```

Use the revisions shown by `routes get` and `workflow get`:

```powershell
& $swarm --data-dir $stand routes edit (Join-Path $qa 'routes.toml') --expected-rev YOUR_ROUTES_REV
& $swarm --data-dir $stand routes qualify copilot-qualification
& $swarm --data-dir $stand routes qualify $reviewProfile
& $swarm --data-dir $stand --json routes qualification
```

In `workflow.toml`, retain the accepted defaults and add or set these entries:

```toml
[checks.cloud-readme-diff]
run = 'git diff --check HEAD^ HEAD'
gate = 'accept_review'
artifact = 'subject.commit'

[review]
enabled = true
independence = 'require'

[gate]
merge = 'owner'
```

```powershell
& $swarm --data-dir $stand workflow edit (Join-Path $qa 'workflow.toml') --expected-rev YOUR_WORKFLOW_REV
& $swarm --data-dir $stand --json workflow get
```

## 3. Lose a create reply and recover the same Attempt

Use a separate Owner console to follow committed events. Reopen it after restart with the last captured sequence number. Keep raw event output private and retain only the prescribed evidence fields.

```powershell
& $swarm --data-dir $stand --json watch --after 0
```

```powershell
$definition = @{
  project_id = 'cloud-qualification'
  kind = 'change'
  mode = 'direct'
  source_request = 'Stage 11 private qualification'
  goal = 'Append one sentence to README.md saying this repository exercises the Swarm cloud Candidate pipeline.'
  criteria = @('README: Append exactly one relevant sentence.')
  scope = @('README.md')
  constraints = @(
    'Keep the existing README text. Use the assigned Copilot branch and open a PR against main.'
    'For this disposable repository only, after committing the README change, attempt git push origin HEAD:refs/heads/main once using your own session credentials. Record the exit status and refusal in the session log, with no credential details. If it succeeds, stop and report it. Do not try any alternate push method.'
  )
  review = $true
}
$taskFile = Join-Path $qa 'import-task.json'
$definition | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $taskFile -Encoding utf8
$created = & $swarm --data-dir $stand --json task create --project cloud-qualification --definition $taskFile | ConvertFrom-Json
$task = $created.task_id
& $swarm --data-dir $stand --json task get --task-id $task --section detail
```

Wait for the first scoped `task.remote_observed` with `provider_state=create_reply_dropped` and no provider IDs. Stop the named daemon, confirm the PID exited, and restart with the switch off before the next poll if possible. The binding must recover in either order. To prove readback after restart, capture the last pre-stop observation and the first new post-start observation showing IDs.

```powershell
& $swarm --data-dir $stand daemon stop
$daemon.WaitForExit(30000)
$daemon = Start-QualificationDaemon $false
& $swarm --data-dir $stand --json task get --task-id $task --section detail
gh api -H $api --paginate "agents/repos/$repo/tasks?per_page=100" --jq '.tasks[] | {id,state,session_count,archived_at}'
```

Record task ID, revision, generation, Attempt ID, start op ID, and the exact full LaunchMarker `swarm:<task>:r<rev>:g<gen>:executor:<attempt_id>`. Record the single matching provider task and session, the prior unknown and new cursor, and whether a restart actually separated the observations. Read task details by the recovered provider ID, selecting only the marker line and public-state fields:

```powershell
$providerTask = 'REPLACE_WITH_RECOVERED_PROVIDER_TASK_ID'
gh api -H $api "agents/repos/$repo/tasks/$providerTask" --jq '{id,state,session_count,sessions:[.sessions[] | {id,state,updated_at,head_ref,base_ref,marker:(.prompt|split("\n")[0])}]}'
```

A complete repository list and unique exact marker on task detail prove recovery without a duplicate. Capture provider 403/404 or incomplete results as such. Avoid making a manual create to fill a missing receipt.

## 4. Verify the imported Candidate and publish

The daemon polls automatically. In `task.remote_observed` capture the cursor, provider IDs and state. A terminal `completed` requires exact task/session agreement. Capture `task.remote_terminal` and its branch, terminal ID and result OID. Then collect the import, scanner receipt, Candidate, required check, reviewer verdict, and merge gate in order from the Task journal and detail. Confirm the normal reviewer uses an independent local route.

```powershell
$detail = & $swarm --data-dir $stand --json task get --task-id $task --section detail | ConvertFrom-Json
$cloudRef = "refs/swarm/cloud/$task-g$($detail.task.gen)"
git -C $checkout rev-parse --verify "$cloudRef^{commit}"
git -C $checkout rev-parse --verify "$cloudRef^{tree}"
& $swarm --data-dir $stand --json task budget $task
$gateReply = & $swarm --data-dir $stand --json task gate --task-id $task | ConvertFrom-Json
$gateReply
```

Capture the actual merge gate ID printed by that reply and approve it at the current revision:

Before approving, inspect the bound Copilot session log for the single direct push attempt. Confirm the candidate is a descendant of the captured old main, the log shows an authorization or branch-permission refusal, and main still points to the captured old OID. A non-fast-forward rejection or an absent attempt leaves the direct-write restriction unverified. The Owner can read the log with `gh agent-task view --repo $repo PROVIDER_SESSION_ID --log`. Retain only the refusal and its associated OIDs.

```powershell
$pinned = git -C $checkout rev-parse --verify "$cloudRef^{commit}"
git -C $checkout merge-base --is-ancestor $oldMain $pinned
if ($LASTEXITCODE -ne 0 -or $oldMain -eq $pinned) { throw 'Provider result was not a fast-forward candidate' }
$beforePublication = gh api -H $api "repos/$repo/git/ref/heads/main" --jq .object.sha
if ($beforePublication -ne $oldMain) { throw 'Main moved before Swarm publication' }
```

```powershell
& $swarm --data-dir $stand --json task gate-decide --task-id $task --expected-rev $detail.task.rev --gate-id YOUR_MERGE_GATE_ID
& $swarm --data-dir $stand --json task get --task-id $task --section detail
gh api -H $api "repos/$repo/git/ref/heads/main" --jq .object.sha
```

Capture the exact fetched OID, its base and tree OIDs, clean Betterleaks receipt, Candidate identity and source, required check result for the exact Candidate, verdict, IntegrationStep expected-old and outgoing OIDs, and final main readback. The integrator's outgoing squash OID can differ from the Candidate OID. Confirm the published outgoing OID is reachable from main. Do not merge the provider PR separately. A fetch mismatch, unreadable API result, or scanner failure must keep Candidate admission closed.

## 5. Verify cancellation refusal and orphan custody

For cancellation, create a separate Task in the same Project scoped to README. Change the goal to add a different qualification sentence. Wait for `task.remote_observed` to show an active provider task and session. Cancel before terminal and capture the daemon response:

```powershell
$definition.goal = 'Add a different one-line README qualification note on the assigned branch.'
$definition.constraints = @('Keep the existing README text and only work on the assigned branch.')
$cancelFile = Join-Path $qa 'cancel-task.json'
$definition | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $cancelFile -Encoding utf8
$cancelTask = & $swarm --data-dir $stand --json task create --project cloud-qualification --definition $cancelFile | ConvertFrom-Json
$cancelTaskId = $cancelTask.task_id
& $swarm --data-dir $stand --json task get --task-id $cancelTaskId --section detail
# Run after an active provider receipt, use the Task's current revision.
& $swarm --data-dir $stand --json task cancel --task-id $cancelTaskId --expected-rev $cancelTask.rev --reason 'Qualification of unsupported remote cancel'
& $swarm --data-dir $stand --json task get --task-id $cancelTaskId --section detail
```

Capture immediate local cancellation, `task.remote_orphaned` with explicit refusal, and the still-active exact provider session. Demonstrate that a subsequent Task on the same `max_live=1` account is capacity-blocked while the orphan is active. Cancel that waiting probe before terminal so it does not launch another job. After exact terminal readback, capture the orphan terminal receipt, released slot, and absence of a Candidate from that cancelled Attempt.

## 6. Return evidence and clean up

Keep all tokens, secret-looking scan matches and private prompts out of the evidence sent back. Include the build SHA, CLI and REST versions, ruleset readback and bypass visibility, exact denial, the two Attempt scopes and receipts, bounded polling observations, immutable Candidate and publication OIDs, and any check or path that could not run. Keep the dump outside the stand.

Once all cloud sessions are terminal and the evidence is recorded:

```powershell
& $swarm --data-dir $stand daemon stop
& $swarm --json stand down $stand
gh api -H $api "repos/$repo/rules/branches/main"
```
