# Owner run sheet for Copilot qualification on the production repository

Use the registered production Project for `UnknownAlienHuman/eliot-swarm-controller`. Run the qualification from a private Swarm stand with a local checkout of that same GitHub repository. The stand uses the registered Project ID and the existing approved production Git publication policy. It keeps its Store, daemon and worktrees separate from the running production daemon. The run uses the Owner's GitHub CLI login for readback and a separate repository-scoped user credential for the Copilot provider process.

Copilot creates a new `copilot/*` branch and opens its PR against `main`. Swarm imports the resulting commit as a Candidate. The configured checks, independent review and ordinary integrator govern publication to production `main`. Keep the Copilot PR out of the manual merge path.

## 1. Verify the registered Project and repository policy

Run the readbacks from the Owner's PowerShell 7 console. Use the running production daemon only to identify the existing Project and its approved configuration.

```powershell
$repo = 'UnknownAlienHuman/eliot-swarm-controller'
$api = 'X-GitHub-Api-Version: 2026-03-10'
$productionSwarm = Read-Host 'Absolute path to the installed production swarm.exe'
$productionData = Read-Host 'Production daemon data directory'
& $productionSwarm --data-dir $productionData --json project list
$projectId = Read-Host 'Registered production Project ID for this repository'
$project = & $productionSwarm --data-dir $productionData --json project show $projectId | ConvertFrom-Json
$publication = $project.git.publication
$origin = $publication.remotes.origin
$metadata = gh api -H $api "repos/$repo" --jq '{id,full_name,private,default_branch}' | ConvertFrom-Json
if ($project.id -ne $projectId -or $metadata.full_name -ine $repo -or $metadata.default_branch -ne 'main') {
    throw 'The registered Project or repository identity does not match'
}
if ($origin -ine "https://github.com/$repo.git" -or
    $publication.github_cli.repository -ine $repo -or $publication.github_cli.base_ref -ne 'main' -or
    $publication.hardened.repository_id -ne $metadata.id -or
    ($publication.task_publication -and $publication.task_publication -ne 'main')) {
    throw 'The production Swarm publication binding does not match this qualification'
}
if (!$metadata.private) { throw 'This build requires a private Copilot repository' }
gh --version
gh api -H $api "repos/$repo/git/ref/heads/main" --jq .object.sha
gh api -H $api "repos/$repo/rules/branches/main"
gh api -H $api --paginate "repos/$repo/rulesets?includes_parents=true"
gh api -H $api "repos/$repo/branches/main/protection"
```

Record the applicable ruleset details and bypass actors with `gh api -H $api "repos/$repo/rulesets/RULESET_ID?includes_parents=true"`. This build's hardened integrator requires effective no-force-update and no-delete protection and visible, empty bypass lists on applicable rulesets. Compatible classic protection can supply those two protections. A production rule requiring a PR merge, a merge queue or restricted updates blocks this build's direct-main integrator. Record a refusal if the current policy fails qualification. The qualification uses the production policy as approved.

For the provider-write boundary, retain GitHub's new-task branch restriction and repository rule readbacks together with the live evidence that this task opened a same-repository PR from its assigned `copilot/*` branch. This create path sets `base_ref=main` and supplies no existing head branch. Record the observed PR head and base, provider session identity, and final update attribution from the Swarm IntegrationStep. The hosted credential restriction is documented by GitHub. Do not issue a production push probe. [GitHub Copilot push restrictions](https://docs.github.com/en/copilot/concepts/security-governance-and-network-settings/risks-and-mitigations#copilot-cloud-agent-can-push-code-changes-to-your-repository)

Check history size before deliberately losing a reply. The adapter reads up to three pages of 25 tasks for each archive status and has a 90-second total readback bound. Page 3 must contain at most 23 unarchived rows before the new create and at most 24 archived rows. A saturated, unavailable or ambiguous search leaves create unknown.

```powershell
foreach ($archived in @('false', 'true')) {
    gh api -H $api "agents/repos/$repo/tasks?per_page=25&page=3&is_archived=$archived&sort=created_at&direction=asc" --jq '.tasks | length'
}
```

## 2. Prepare the private stand for the registered Project

Build the Windows debug binary from the qualification branch and record the exact build commit. Select an existing local reviewer profile that supports Task review and uses a different model family from Copilot.

```powershell
cargo build --locked -p eliot
$swarm = (Resolve-Path ./target/debug/swarm.exe).Path
git rev-parse HEAD
& $swarm --version
$qa = 'C:\swarm-qa\copilot-production'
$checkout = Join-Path $qa 'checkout'
$evidence = Join-Path $qa 'evidence'
$reviewProfile = Read-Host 'Approved local reviewer profile'
$reviewSettings = Read-Host 'Absolute path to the Owner settings containing that profile'
$ghConfig = if ($env:GH_CONFIG_DIR) { $env:GH_CONFIG_DIR } else { Join-Path $env:APPDATA 'GitHub CLI' }
New-Item -ItemType Directory -Path $qa,$evidence | Out-Null
gh repo clone $repo $checkout
git -C $checkout remote set-url origin $origin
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

In the stopped stand's `config.toml`, copy the Owner-approved Project entry under the exact registered `$projectId`, including its Project policy and existing `git` tables. Set its local `path` to `$checkout`. Keep the exact production HTTPS origin, GitHub CLI program and config directory, base ref, hardened repository ID and publishing actor. Preserve the normal production verification workflow in the stand by using its accepted TOML from `workflow get`. The Project already exists in production. Only its stand-local definition and route settings are edited here.

Add the stand-only Copilot credential reference under the copied Project entry. Replace the quoted key and the numeric placeholder with the recorded Project ID and GitHub repository ID.

```toml
[projects."PRODUCTION_PROJECT_ID".cloud_copilot]
repository_id = REPOSITORY_ID

[projects."PRODUCTION_PROJECT_ID".cloud_copilot.credential]
kind = 'env'
locator = 'ELIOT_SECRET_COPILOT_QUALIFICATION'
```

If the copied Project has an explicit profile allowlist, its stand-local list must admit both the Copilot route ID and the reviewer profile. The config validator requires any listed names to exist in the stand's named profiles. Configure this in the private stand before the first claim and verify the resulting Project and route binding. Keep the production allowlist untouched.

## 3. Start the qualification daemon and qualify the routes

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

$standProject = & $swarm --data-dir $stand --json project show $projectId | ConvertFrom-Json
if (($standProject.git | ConvertTo-Json -Depth 12 -Compress) -ne ($project.git | ConvertTo-Json -Depth 12 -Compress)) {
    throw 'The stand publication and Git policy differ from the registered Project'
}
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

Read the production workflow revision and copy its accepted TOML to the stand using the stand's own expected revision. Keep all production checks and review rules. If the copied workflow uses an Owner merge gate, approve it only after confirming the qualification Candidate as described below.

```powershell
& $productionSwarm --data-dir $productionData workflow get | Set-Content -LiteralPath (Join-Path $qa 'workflow.toml') -Encoding utf8
& $swarm --data-dir $stand workflow get
& $swarm --data-dir $stand workflow edit (Join-Path $qa 'workflow.toml') --expected-rev YOUR_STAND_WORKFLOW_REV
& $swarm --data-dir $stand --json workflow get
```

## 4. Lose a create reply and recover the same Attempt

Use a separate Owner console to follow committed events. Reopen it after restart with the last captured sequence number. Keep raw event output private and retain only the prescribed evidence fields.

```powershell
& $swarm --data-dir $stand --json watch --after 0
```

Record the provider task IDs before the first create so the Owner can independently check all tasks added during this run.

```powershell
function Get-QualificationProviderTaskIds {
    foreach ($archived in @('false', 'true')) {
        $ids = gh api -H $api --paginate "agents/repos/$repo/tasks?per_page=25&is_archived=$archived" --jq '.tasks[].id'
        if ($LASTEXITCODE -ne 0) { throw 'Could not list the provider tasks' }
        $ids
    }
}
$providerTasksBefore = @(Get-QualificationProviderTaskIds | Sort-Object -Unique -CaseSensitive)
```

```powershell
$definition = @{
  project_id = $projectId
  kind = 'change'
  mode = 'direct'
  source_request = 'Stage 11 qualification on the registered production Project'
  goal = 'Under Data and credentials in README.md, document that a Copilot Task uses the repository-scoped SecretRef selected for its Project and that its pinned commit follows the normal Swarm checks, review and integrator path.'
  criteria = @('README: Add one short paragraph explaining the credential selection and Candidate path. Keep the existing text and every other file unchanged.')
  scope = @('README.md')
  constraints = @(
    'Keep the existing README text. Use the assigned Copilot branch and open a PR against main.'
    'Keep the result on the newly assigned copilot branch. Use the provider PR as the result for Swarm to import.'
  )
  review = $true
}
$taskFile = Join-Path $qa 'import-task.json'
$definition | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $taskFile -Encoding utf8
$created = & $swarm --data-dir $stand --json task create --project $projectId --definition $taskFile | ConvertFrom-Json
$task = $created.task_id
& $swarm --data-dir $stand --json task get --task-id $task --section detail
```

Wait for the first scoped `task.remote_observed` with `provider_state=create_reply_dropped` and no provider IDs. Stop the named daemon, confirm the PID exited, and restart with the switch off before the next poll if possible. The binding must recover in either order. To prove readback after restart, capture the last pre-stop observation and the first new post-start observation showing IDs.

```powershell
& $swarm --data-dir $stand daemon stop
if ($LASTEXITCODE -ne 0 -or !$daemon.WaitForExit(30000)) { throw 'The original stand daemon did not exit' }
$daemon = Start-QualificationDaemon $false
& $swarm --data-dir $stand --json task get --task-id $task --section detail
```

Record task ID, revision, generation, Attempt ID, start op ID, and the exact full LaunchMarker `swarm:<task>:r<rev>:g<gen>:executor:<attempt_id>`. Record the prior unknown and new cursor and whether a restart actually separated the observations. Check the first prompt line of every new provider session and compare the one exact match to the recovered binding.

```powershell
$marker = Read-Host 'Full LaunchMarker from the original start'
$providerTask = Read-Host 'Recovered provider task ID'
$providerSession = Read-Host 'Recovered provider session ID'
$providerTasksAfter = @(Get-QualificationProviderTaskIds | Sort-Object -Unique -CaseSensitive)
$matchesForMarker = @(foreach ($id in $providerTasksAfter) {
    if ($providerTasksBefore -ccontains $id) { continue }
    $receiptJson = gh api -H $api "agents/repos/$repo/tasks/$id" --jq '{id,state,session_count,sessions:[.sessions[] | {id,state,updated_at,head_ref,base_ref,marker:(.prompt|split("\n")[0]|rtrimstr("\r"))}]}'
    if ($LASTEXITCODE -ne 0) { throw 'Could not read an added provider task' }
    $receipt = $receiptJson | ConvertFrom-Json
    if (@($receipt.sessions).Count -ne $receipt.session_count) { throw 'Provider session readback is incomplete' }
    foreach ($session in $receipt.sessions) {
        if ($session.marker -ceq $marker) {
            [pscustomobject]@{ task_id = $receipt.id; state = $receipt.state; session = $session }
        }
    }
})
if ($matchesForMarker.Count -ne 1 -or $matchesForMarker[0].task_id -cne $providerTask -or
    $matchesForMarker[0].session.id -cne $providerSession) {
    throw 'The exact LaunchMarker did not identify one session with the recovered binding'
}
$matchesForMarker | ConvertTo-Json -Depth 5
```

Capture the single committed start intent and its matching provider receipt. Record provider 403/404 or incomplete results as such. A missing receipt requires readback of the original start.

## 5. Verify the imported Candidate and publish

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

Read the provider PR after the terminal receipt identifies it. Capture the actual head and base repositories and refs, and match the head SHA to the pinned cloud ref.

```powershell
$providerPr = Read-Host 'Provider PR number for the terminal Task Attempt'
gh api -H $api "repos/$repo/pulls/$providerPr" --jq '{number,state,merged,head:{ref:.head.ref,sha:.head.sha,repository:.head.repo.full_name},base:{ref:.base.ref,repository:.base.repo.full_name}}'
```

If the normal production workflow requires Owner approval, approve only the printed merge Gate for this Candidate at its current revision. For an automatic Gate, capture the admission receipt and let the integrator publish under the copied production policy.

```powershell
$mergeGate = Read-Host 'Current merge Gate ID for the verified Candidate'
$current = & $swarm --data-dir $stand --json task get --task-id $task --section detail | ConvertFrom-Json
& $swarm --data-dir $stand --json task gate-decide --task-id $task --expected-rev $current.task.rev --gate-id $mergeGate
& $swarm --data-dir $stand --json task get --task-id $task --section detail
gh api -H $api "repos/$repo/git/ref/heads/main" --jq .object.sha
```

Capture the exact fetched OID, its base and tree OIDs, clean Betterleaks receipt, Candidate identity and source, required check result for the exact Candidate, verdict, IntegrationStep expected-old and outgoing OIDs, and final main readback. The integrator's outgoing squash OID can differ from the Candidate OID. Confirm the published outgoing OID is reachable from main. Do not merge the provider PR separately. A fetch mismatch, unreadable API result, or scanner failure must keep Candidate admission closed.

```powershell
$outgoing = Read-Host 'Published outgoing OID from the Swarm IntegrationStep'
git -C $checkout fetch origin main
if ($LASTEXITCODE -ne 0) { throw 'Could not read production main into the stand checkout' }
git -C $checkout merge-base --is-ancestor $outgoing FETCH_HEAD
if ($LASTEXITCODE -ne 0) { throw 'The integrator OID is not reachable from production main' }
```

## 6. Verify cancellation refusal and orphan custody

For cancellation, create a separate Task in the same Project scoped to README. Use an inspection goal without a tracked-file edit so an early completion contributes no second production Candidate. Wait for `task.remote_observed` to show an active provider task and session. Cancel before terminal and capture the daemon response:

```powershell
$definition.goal = 'Inspect the README and propose one documentation improvement in your session log.'
$definition.criteria = @('Inspection: Record an observation in the session log and leave the tracked files unchanged.')
$definition.constraints = @('Use only the assigned copilot branch. Leave the Git tree unchanged.')
$cancelFile = Join-Path $qa 'cancel-task.json'
$definition | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $cancelFile -Encoding utf8
$cancelTask = & $swarm --data-dir $stand --json task create --project $projectId --definition $cancelFile | ConvertFrom-Json
$cancelTaskId = $cancelTask.task_id
& $swarm --data-dir $stand --json task get --task-id $cancelTaskId --section detail
```

Run the cancellation after the active provider receipt arrives.

```powershell
$current = & $swarm --data-dir $stand --json task get --task-id $cancelTaskId --section detail | ConvertFrom-Json
& $swarm --data-dir $stand --json task cancel --task-id $cancelTaskId --expected-rev $current.task.rev --reason 'Qualification of unsupported remote cancel'
& $swarm --data-dir $stand --json task get --task-id $cancelTaskId --section detail
```

Capture immediate local cancellation, `task.remote_orphaned` with explicit refusal, and the still-active exact provider session. Capture the reserved account slot from the original Attempt and the stand's account capacity view while the orphan remains active. After exact terminal readback, capture the orphan terminal receipt, released slot, and absence of a Candidate from that cancelled Attempt.

## 7. Return evidence and clean up

Keep all tokens, secret-looking scan matches and private prompts out of the evidence sent back. Include the build SHA, CLI and REST versions, ruleset readback and bypass visibility, assigned Copilot branch and PR binding, the two Attempt scopes and receipts, bounded polling observations, immutable Candidate and publication OIDs, and any check or path that could not run. Keep the dump outside the stand.

Once all cloud sessions are terminal and the evidence is recorded:

```powershell
& $swarm --data-dir $stand daemon stop
& $swarm --json stand down $stand
gh api -H $api "repos/$repo/rules/branches/main"
```
