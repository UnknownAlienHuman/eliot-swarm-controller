# Private fixture only. Run in an expressly authorized, disposable GitHub-hosted Windows job.
# ProbeBinary must be the exact test executable compiled from the checked tree + probe.rs.
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string] $ProbeBinary,
    [Parameter(Mandatory)][string] $Checkout,
    [Parameter(Mandatory)][ValidatePattern('^[0-9a-f]{40}$')][string] $ExpectedTree
)
$ErrorActionPreference = 'Stop'
if ($env:GITHUB_ACTIONS -ne 'true' -or $env:RUNNER_ENVIRONMENT -ne 'github-hosted' -or
    $env:RUNNER_OS -ne 'Windows' -or -not $env:RUNNER_TEMP -or -not [Environment]::Is64BitProcess) {
    throw 'This fixture is restricted to an ephemeral GitHub-hosted Windows job.'
}
$tree = & git -C $Checkout rev-parse 'HEAD^{tree}'
if ($LASTEXITCODE -ne 0 -or $tree -cne $ExpectedTree) {
    throw 'Wrong checkout tree; no effects attempted.'
}
$binary = (Get-Item -LiteralPath $ProbeBinary).FullName
if (-not [IO.File]::Exists($binary) -or [IO.Path]::GetExtension($binary) -ne '.exe') {
    throw 'Exact probe test .exe missing.'
}
if ((Get-Service -Name Schedule -ErrorAction Stop).Status -ne 'Running') {
    throw 'Task Scheduler is unavailable; leave its service state unchanged.'
}
$nonce = [guid]::NewGuid().ToString('N')
$base = Join-Path $env:RUNNER_TEMP "swarm-p5a-$nonce"
$ownedRoot = Join-Path $base 'owned'
$wrongRoot = Join-Path $base 'wrong'
if (Test-Path -LiteralPath $base) { throw 'Temporary fixture root is not absent.' }
$null = New-Item -ItemType Directory -Path $ownedRoot, $wrongRoot
Write-Host "P5a fixture preflight: tree=$tree; process session=$([Diagnostics.Process]::GetCurrentProcess().SessionId)"

function Probe {
    param([string] $RootKind, [string] $Phase, [string] $Want, [string] $WrongXml = '')
    $start = [Diagnostics.ProcessStartInfo]::new($binary)
    $start.UseShellExecute = $false
    $start.RedirectStandardOutput = $true
    $start.RedirectStandardError = $true
    $start.ArgumentList.Add('cli::autostart::windows::scheduler::p5a_hosted_acceptance::p5a_probe')
    $start.ArgumentList.Add('--exact')
    $start.ArgumentList.Add('--ignored')
    $start.ArgumentList.Add('--nocapture')
    $start.Environment['P5A_NONCE'] = $nonce
    $start.Environment['P5A_ROOT_KIND'] = $RootKind
    $start.Environment['P5A_PHASE'] = $Phase
    $start.Environment['P5A_WRONG_XML'] = $WrongXml
    $process = [Diagnostics.Process]::Start($start)
    try {
        $out = $process.StandardOutput.ReadToEndAsync()
        $err = $process.StandardError.ReadToEndAsync()
        if (-not $process.WaitForExit(45000)) {
            try { $process.Kill() } catch { }
            throw "Probe $RootKind/$Phase exceeded 45 s. State may be unknown; NO retry."
        }
        if ($process.ExitCode -ne 0) {
            throw "Probe $RootKind/$Phase failed. No retry or unsafe cleanup. $($err.GetAwaiter().GetResult())"
        }
        $records = @($out.GetAwaiter().GetResult() -split "\r?\n" | Where-Object { $_ -cmatch '^P5A \{' })
        if ($records.Count -ne 1) { throw "No unique $RootKind/$Phase receipt; no retry." }
        $reply = $records[0].Substring(4) | ConvertFrom-Json
        if ($reply.state -cne $Want) {
            throw "Unexpected $RootKind/$Phase state '$($reply.state)' (wanted '$Want'); no retry."
        }
        Write-Host "P5a $RootKind/$Phase = $Want"
        return $reply
    } finally {
        $process.Dispose()
    }
}

# A failure aborts before any later write. Never retry an uncertain mutation.
# On failure the isolated VM is the backstop; do not report confirmed cleanup.
$owned = Probe owned absent absent
$wrong = Probe wrong absent absent
if ($owned.task -ceq $wrong.task) { throw 'Fixture task names unexpectedly coincide.' }
$dryInstall = Probe owned dry-install dry_run
$dryRemove = Probe owned dry-uninstall dry_run
if ($dryInstall.task -cne $owned.task -or $dryRemove.task -cne $owned.task -or
    $dryInstall.os_mutations -ne $false -or $dryRemove.os_mutations -ne $false -or
    $dryInstall.would -cne 'create_or_update_owned_task' -or
    $dryRemove.would -cne 'remove_owned_task_if_present' -or
    -not $dryInstall.task_xml -or $null -ne $dryRemove.task_xml) {
    throw 'Dry-run contract differs.'
}
$null = Probe owned absent absent
$null = Probe owned install-a installed
$a = Probe owned read-a present
$null = Probe owned install-a already_installed
$aRepeat = Probe owned read-a present
if ($a.xml_sha256 -cne $aRepeat.xml_sha256) { throw 'Idempotent install changed the task definition.' }
$null = Probe owned install-b updated
$b = Probe owned read-b present
if ($a.xml_sha256 -ceq $b.xml_sha256) { throw 'Update did not change the task definition.' }
$null = Probe owned install-b already_installed
$null = Probe owned uninstall removed
$null = Probe owned absent absent
$null = Probe owned uninstall not_installed

$foreign = Probe wrong seed-wrong present
$null = Probe wrong install-a ownership_refused
$afterInstall = Probe wrong read-wrong present
$null = Probe wrong uninstall ownership_refused
$afterUninstall = Probe wrong read-wrong present
if ($foreign.xml_sha256 -cne $afterInstall.xml_sha256 -or
    $foreign.xml_sha256 -cne $afterUninstall.xml_sha256) {
    throw 'Refusal did not keep the exact foreign test definition.'
}
$null = Probe wrong remove-wrong removed $foreign.xml_sha256
$null = Probe wrong absent absent
$null = Probe owned absent absent

# Nonrecursive deletion refuses any unexpected files in the exact test roots.
[IO.Directory]::Delete($ownedRoot, $false)
[IO.Directory]::Delete($wrongRoot, $false)
[IO.Directory]::Delete($base, $false)
Write-Host 'P5a hosted Scheduler fixture effects and normal cleanup verified.'
