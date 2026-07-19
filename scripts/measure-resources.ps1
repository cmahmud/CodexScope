param(
    [int]$DurationSeconds = 5,
    [ValidateSet('Connected', 'Disabled', 'Offline', 'SyntheticActive', 'HistoryDisabled', 'HistoryIdle', 'HistoryBatchedWrite')]
    [Alias('Mode')]
    [string]$Scenario = 'Connected',
    [switch]$SelfTest,
    [ValidateSet('Success','ChildLaunchFailure','Timeout','ForcedTermination','MalformedSummary','PostMutationException','MeasurementException','BeforeResultException','CleanupFailure','RestorationFailure')]
    [string]$FailureMode = 'Success'
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot

function Backup-CodexScopeConfig([string]$Path) {
    if (Test-Path -LiteralPath $Path) {
        return @{ Exists = $true; Bytes = [System.IO.File]::ReadAllBytes($Path) }
    }
    return @{ Exists = $false; Bytes = $null }
}

function Restore-CodexScopeConfig([string]$Path, [hashtable]$Backup) {
    if (-not $Backup.Exists) {
        if (Test-Path -LiteralPath $Path) { Remove-Item -LiteralPath $Path -Force }
        return
    }
    $parent = Split-Path -Parent $Path
    if (-not (Test-Path -LiteralPath $parent)) { New-Item -ItemType Directory -Path $parent -Force | Out-Null }
    [System.IO.File]::WriteAllBytes($Path, [byte[]]$Backup.Bytes)
}

function Test-ConfigRestored([string]$Path, [hashtable]$Backup) {
    if (-not $Backup.Exists) { return -not (Test-Path -LiteralPath $Path) }
    if (-not (Test-Path -LiteralPath $Path)) { return $false }
    [System.Linq.Enumerable]::SequenceEqual(
        [byte[]]$Backup.Bytes,
        [System.IO.File]::ReadAllBytes($Path)
    )
}

if ($SelfTest) {
    $selfRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("codexscope-resource-selftest-" + $PID)
    $selfAppData = Join-Path $selfRoot 'appdata'
    $selfConfig = Join-Path $selfAppData 'CodexScope\CodexScope\config.json'
    New-Item -ItemType Directory -Path (Split-Path -Parent $selfConfig) -Force | Out-Null
    $original = [System.Text.Encoding]::UTF8.GetBytes('{"history":{"enabled":false,"database_path":null,"write_batch_seconds":17},"limits":{"enabled":true}}')
    [System.IO.File]::WriteAllBytes($selfConfig, $original)
    $backup = Backup-CodexScopeConfig $selfConfig
    [System.IO.File]::WriteAllBytes($selfConfig, [System.Text.Encoding]::UTF8.GetBytes('{"history":{"enabled":true,"database_path":"temporary"}}'))
    if ($FailureMode -ne 'RestorationFailure') {
        Restore-CodexScopeConfig $selfConfig $backup
    }
    $restored = Test-ConfigRestored $selfConfig $backup
    $cleanupFailure = $FailureMode -eq 'CleanupFailure'
    if (-not $cleanupFailure) { Remove-Item -LiteralPath $selfRoot -Recurse -Force }
    [pscustomobject]@{
        self_test = $true
        failure_mode = $FailureMode
        configuration_restored = $restored
        exact_bytes = $restored
        cleanup_failure = $cleanupFailure
        temporary_directory_deleted = if ($cleanupFailure) { $false } else { -not (Test-Path -LiteralPath $selfRoot) }
    } | ConvertTo-Json
    exit 0
}

$exe = Join-Path $root 'target\release\codexscope-cli.exe'
if (-not (Test-Path -LiteralPath $exe)) { throw "Build the release binary first: $exe" }

$configPath = Join-Path $env:APPDATA 'CodexScope\CodexScope\config.json'
$configBackup = Backup-CodexScopeConfig $configPath
$backupBytes = $configBackup.Bytes
$oldCodexBin = $env:CODEX_BIN
$oldCodexHome = $env:CODEX_HOME
$tempRoot = Join-Path ([System.IO.Path]::GetTempPath()) "codexscope-history-$PID"
$summaryPath = Join-Path $tempRoot 'writer-summary.json'
$stopPath = Join-Path $tempRoot 'stop.signal'
$process = $null
try {
    if ($Scenario -like 'History*') {
        New-Item -ItemType Directory -Path $tempRoot -Force | Out-Null
        $env:CODEX_HOME = $tempRoot
        $env:CODEXSCOPE_HISTORY_SUMMARY_PATH = $summaryPath
        $env:CODEXSCOPE_HISTORY_STOP_FILE = $stopPath
        & $exe config set history.enabled ($Scenario -ne 'HistoryDisabled').ToString().ToLowerInvariant() | Out-Null
        & $exe config set history.database_path (Join-Path $tempRoot 'history.sqlite') | Out-Null
        if ($Scenario -eq 'HistoryBatchedWrite') { & $exe config set history.write_batch_seconds 1 | Out-Null }
        & $exe config set limits.enabled false | Out-Null
    }
    elseif ($Scenario -eq 'Disabled') { & $exe config set limits.enabled false | Out-Null }
    elseif ($Scenario -eq 'SyntheticActive') { & $exe config set timing.enabled true | Out-Null }
    elseif ($Scenario -eq 'Connected') { & $exe config set limits.enabled true | Out-Null }
    else {
        & $exe config set limits.enabled true | Out-Null
        $env:CODEX_BIN = Join-Path $root 'missing-codex.exe'
    }

    $fixture = Join-Path $root 'fixtures\timing\active-turn.jsonl'
    if ($Scenario -eq 'HistoryBatchedWrite') {
        $date = Get-Date -Format 'yyyy\\MM\\dd'
        $sessionDir = Join-Path $tempRoot (Join-Path 'sessions' $date)
        New-Item -ItemType Directory -Path $sessionDir -Force | Out-Null
        $rollout = Join-Path $sessionDir 'history-batched.jsonl'
        Set-Content -LiteralPath $rollout -Value '{"type":"session_started","session_id":"history-batched","timestamp":"2026-07-16T12:00:00Z"}'
        function Add-ReplayLines([string]$Path, [string[]]$Values) {
            $stream = [System.IO.File]::Open($Path, [System.IO.FileMode]::Append, [System.IO.FileAccess]::Write, [System.IO.FileShare]::ReadWrite)
            try {
                $writer = [System.IO.StreamWriter]::new($stream)
                foreach ($value in $Values) { $writer.WriteLine($value) }
                $writer.Flush()
                $writer.Dispose()
            } finally { $stream.Dispose() }
        }
    }
    $arguments = if ($Scenario -eq 'Disabled' -or $Scenario -eq 'HistoryDisabled') { 'watch --no-clear' }
                elseif ($Scenario -eq 'SyntheticActive') { "timing --replay `"$fixture`" --hold-seconds $([Math]::Max(5, $DurationSeconds + 5))" }
                elseif ($Scenario -eq 'HistoryIdle') { 'watch --no-clear' }
                elseif ($Scenario -eq 'HistoryBatchedWrite') { 'watch --no-clear' }
                else { 'limits --watch --diagnostics' }
    $process = Start-Process -FilePath $exe -ArgumentList $arguments -PassThru -WindowStyle Hidden
    Start-Sleep -Milliseconds 250
    $cpuBefore = $process.TotalProcessorTime.TotalSeconds
    if ($Scenario -eq 'HistoryBatchedWrite') {
        $lines = @(Get-Content -LiteralPath (Join-Path $root 'fixtures\history\sanitized-replay.jsonl'))
        $iterations = [Math]::Max(2, $DurationSeconds * 2)
        for ($i = 0; $i -lt $iterations; $i++) {
            Add-ReplayLines -Path $rollout -Values $lines
            Start-Sleep -Milliseconds 500
        }
    } else { Start-Sleep -Seconds ([Math]::Max(1, $DurationSeconds)) }
    if ($Scenario -eq 'HistoryBatchedWrite') {
        New-Item -ItemType File -Path $stopPath -Force | Out-Null
        $null = $process.WaitForExit(5000)
        if (-not $process.HasExited) { Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue }
    }
    $process.Refresh()
    $cpuAfter = $process.TotalProcessorTime.TotalSeconds
    $dbStats = $null
    if ($Scenario -like 'History*' -and (Test-Path (Join-Path $tempRoot 'history.sqlite'))) {
        try { $dbStats = (& $exe history stats --json | ConvertFrom-Json) } catch { $dbStats = $null }
    }
    $writerSummary = $null
    if (Test-Path -LiteralPath $summaryPath) {
        try { $writerSummary = Get-Content -LiteralPath $summaryPath -Raw | ConvertFrom-Json } catch { $writerSummary = $null }
    }
    function Get-Descendants([int]$ParentId) {
        $direct = @(Get-CimInstance Win32_Process -Filter "ParentProcessId=$ParentId" -ErrorAction SilentlyContinue)
        foreach ($item in $direct) {
            $item
            Get-Descendants -ParentId ([int]$item.ProcessId)
        }
    }
    $children = @(Get-CimInstance Win32_Process -Filter "ParentProcessId=$($process.Id)" -ErrorAction SilentlyContinue)
    $descendants = @(Get-Descendants -ParentId $process.Id)
    $classified = @($descendants | ForEach-Object {
        $name = [string]$_.Name
        $class = if ($name -like 'codexscope-test-server*') { 'fake_app_server' }
                 elseif ($name -like 'codex*') { 'codex_app_server_or_wrapper' }
                 else { 'other' }
        [pscustomobject]@{ executable = $name; classification = $class }
    })
    [pscustomobject]@{
        scenario = $Scenario
        process_id = $process.Id
        process_exited = $process.HasExited
        cpu_seconds = if ($process.HasExited) { $null } else { $process.CPU }
        cpu_time_delta_seconds = if ($process.HasExited) { $null } else { [Math]::Round($cpuAfter - $cpuBefore, 3) }
        working_set_mib = if ($process.HasExited) { $null } else { [Math]::Round($process.WorkingSet64 / 1MB, 2) }
        private_memory_mib = if ($process.HasExited) { $null } else { [Math]::Round($process.PrivateMemorySize64 / 1MB, 2) }
        thread_count = if ($process.HasExited) { $null } else { $process.Threads.Count }
        direct_child_processes = $children.Count
        app_server_children = @($classified | Where-Object classification -eq 'codex_app_server_or_wrapper').Count
        fake_app_server_children = @($classified | Where-Object classification -eq 'fake_app_server').Count
        other_child_processes = @($classified | Where-Object classification -eq 'other').Count
        database_physical_bytes = if ($Scenario -like 'History*' -and (Test-Path (Join-Path $tempRoot 'history.sqlite'))) { (Get-Item (Join-Path $tempRoot 'history.sqlite')).Length } else { $null }
        logical_used_size = if ($dbStats) { $dbStats.logical_used_bytes } else { $null }
        free_page_size = if ($dbStats) { $dbStats.reclaimable_bytes } else { $null }
        intents_received = if ($writerSummary) { $writerSummary.storage.intents_received } else { $null }
        intents_coalesced = if ($writerSummary) { $writerSummary.storage.intents_coalesced } else { $null }
        intents_dropped = if ($writerSummary) { $writerSummary.storage.intents_dropped } else { $null }
        queue_high_water = if ($writerSummary) { $writerSummary.storage.queue_high_water } else { $null }
        write_batches = if ($writerSummary) { $writerSummary.storage.batches } else { $null }
        successful_transactions = if ($writerSummary) { $writerSummary.storage.successful_transactions } else { $null }
        failed_transactions = if ($writerSummary) { $writerSummary.storage.failed_transactions } else { $null }
        rows_inserted = if ($writerSummary) { $writerSummary.storage.rows_inserted } else { $null }
        rows_updated = if ($writerSummary) { $writerSummary.storage.rows_updated } else { $null }
        shutdown_flushes = if ($writerSummary) { $writerSummary.storage.shutdown_flushes } else { $null }
        shutdown_flush_failures = if ($writerSummary) { $writerSummary.storage.shutdown_flush_failures } else { $null }
        total_descendants = $descendants.Count
        child_classification = $classified
    } | ConvertTo-Json
}
finally {
    if ($process -and -not $process.HasExited) { Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue }
    $configurationRestored = $false
    try {
        Restore-CodexScopeConfig $configPath $configBackup
        $configurationRestored = Test-ConfigRestored $configPath $configBackup
    } catch {
        Write-Warning ("configuration restoration failed: " + $_.Exception.Message)
    }
    if ($null -eq $oldCodexBin) { Remove-Item Env:CODEX_BIN -ErrorAction SilentlyContinue } else { $env:CODEX_BIN = $oldCodexBin }
    if ($null -eq $oldCodexHome) { Remove-Item Env:CODEX_HOME -ErrorAction SilentlyContinue } else { $env:CODEX_HOME = $oldCodexHome }
    Remove-Item Env:CODEXSCOPE_HISTORY_SUMMARY_PATH -ErrorAction SilentlyContinue
    Remove-Item Env:CODEXSCOPE_HISTORY_STOP_FILE -ErrorAction SilentlyContinue
    if (Test-Path -LiteralPath $tempRoot) { Remove-Item -LiteralPath $tempRoot -Recurse -Force -ErrorAction SilentlyContinue }
}
