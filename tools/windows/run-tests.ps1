<#
.SYNOPSIS
    Verifies and runs a cross-compiled Sheaf v2 Windows test bundle on local NTFS.

.DESCRIPTION
    Copies the bundle to a local NTFS directory, verifies every test executable's
    SHA-256 against manifest.json, pins TEMP/TMP to local NTFS, runs each binary
    with --test-threads=1 and a hard per-binary timeout, and emits results.json.
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$BundleDir,

    [string]$WorkRoot = (Join-Path $env:LOCALAPPDATA "sheaf-win-test"),

    [int]$TimeoutSeconds = 180,

    [string]$ResultsOut = ""
)

$ErrorActionPreference = "Stop"

if ($TimeoutSeconds -le 0) {
    throw "TimeoutSeconds must be positive (got $TimeoutSeconds)."
}

$resolvedBundle = (Resolve-Path -Path $BundleDir).ProviderPath
$manifestSource = Join-Path $resolvedBundle "manifest.json"
if (-not (Test-Path -Path $manifestSource -PathType Leaf)) {
    throw "Missing manifest.json in bundle directory: $resolvedBundle"
}

$fullWorkRoot = [System.IO.Path]::GetFullPath($WorkRoot)
if ($fullWorkRoot.StartsWith("\\")) {
    throw "Refusing UNC/network WorkRoot path '$fullWorkRoot'. A local NTFS volume is required."
}

$driveRoot = [System.IO.Path]::GetPathRoot($fullWorkRoot)
if ([string]::IsNullOrWhiteSpace($driveRoot)) {
    throw "Could not determine drive root for WorkRoot '$fullWorkRoot'."
}
$driveInfo = [System.IO.DriveInfo]::new($driveRoot)
if (-not $driveInfo.IsReady) {
    throw "Drive '$driveRoot' is not ready."
}
if ($driveInfo.DriveFormat -ne "NTFS") {
    throw "Refusing non-NTFS filesystem '$($driveInfo.DriveFormat)' at '$driveRoot'. Local NTFS is required."
}

$runId = [DateTime]::UtcNow.ToString("yyyyMMddTHHmmssZ")
$runDir = Join-Path $fullWorkRoot $runId
$localBundle = Join-Path $runDir "bundle"
$localTemp = Join-Path $runDir "tmp"
$logsDir = Join-Path $runDir "logs"

New-Item -ItemType Directory -Path $localBundle -Force | Out-Null
New-Item -ItemType Directory -Path $localTemp -Force | Out-Null
New-Item -ItemType Directory -Path $logsDir -Force | Out-Null

Write-Host "Copying test bundle from '$resolvedBundle' to local NTFS '$localBundle'..."
Copy-Item -Path (Join-Path $resolvedBundle "*") -Destination $localBundle -Recurse -Force

$localManifestPath = Join-Path $localBundle "manifest.json"
$manifest = Get-Content -Path $localManifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
if (-not $manifest.binaries -or $manifest.binaries.Count -eq 0) {
    throw "Manifest contains zero test binaries: $localManifestPath"
}

foreach ($entry in $manifest.binaries) {
    $relParts = $entry.path -split "/"
    $exePath = $localBundle
    foreach ($part in $relParts) {
        $exePath = Join-Path $exePath $part
    }
    if (-not (Test-Path -Path $exePath -PathType Leaf)) {
        throw "Missing test binary declared in manifest: $exePath"
    }
    $actualHash = (Get-FileHash -Algorithm SHA256 -Path $exePath).Hash.ToLowerInvariant()
    $expectedHash = ([string]$entry.sha256).ToLowerInvariant()
    if ($actualHash -ne $expectedHash) {
        throw "SHA-256 mismatch for '$($entry.path)': expected $expectedHash, got $actualHash"
    }
}
Write-Host "Verified SHA-256 hashes for $($manifest.binaries.Count) binaries."

$savedTemp = $env:TEMP
$savedTmp = $env:TMP
$hasSavedGoldenDir = Test-Path Env:\SHEAF_GOLDEN_DIR
$savedGoldenDir = $env:SHEAF_GOLDEN_DIR
$results = New-Object System.Collections.ArrayList
$failedCount = 0

try {
    $env:TEMP = $localTemp
    $env:TMP = $localTemp
    if ($manifest.PSObject.Properties["fixtures"] -and $manifest.fixtures -and $manifest.fixtures.sheaf_golden_dir) {
        $goldenParts = $manifest.fixtures.sheaf_golden_dir -split "/"
        $goldenPath = $localBundle
        foreach ($part in $goldenParts) {
            $goldenPath = Join-Path $goldenPath $part
        }
        if (-not (Test-Path -Path $goldenPath -PathType Container)) {
            throw "Missing golden fixture directory declared in manifest: $goldenPath"
        }
        $env:SHEAF_GOLDEN_DIR = $goldenPath
    }

    foreach ($entry in $manifest.binaries) {
        $relParts = $entry.path -split "/"
        $exePath = $localBundle
        foreach ($part in $relParts) {
            $exePath = Join-Path $exePath $part
        }
        $exeName = [System.IO.Path]::GetFileNameWithoutExtension($exePath)
        $stdoutLog = Join-Path $logsDir "$exeName.stdout.log"
        $stderrLog = Join-Path $logsDir "$exeName.stderr.log"

        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        $proc = Start-Process `
            -FilePath $exePath `
            -ArgumentList "--test-threads=1" `
            -WorkingDirectory $localTemp `
            -NoNewWindow `
            -PassThru `
            -RedirectStandardOutput $stdoutLog `
            -RedirectStandardError $stderrLog

        # Touch .Handle before WaitForExit so PowerShell 5.1 populates ExitCode reliably.
        $null = $proc.Handle
        $finished = $proc.WaitForExit($TimeoutSeconds * 1000)
        $timedOut = -not $finished
        if ($timedOut) {
            try {
                $proc.Kill()
            } catch {
            }
            $proc.WaitForExit()
        }
        $sw.Stop()

        $exitCode = if ($timedOut) { -1 } else { [int]$proc.ExitCode }
        $passed = (-not $timedOut) -and ($exitCode -eq 0)
        if (-not $passed) {
            $failedCount += 1
        }

        $statusTag = if ($passed) { "PASS" } elseif ($timedOut) { "TIMEOUT" } else { "FAIL($exitCode)" }
        Write-Host ("[{0}] {1} ({2}) - {3:N2}s" -f $statusTag, $exeName, $entry.crate, $sw.Elapsed.TotalSeconds)

        if (-not $passed) {
            if (Test-Path -Path $stdoutLog) {
                Write-Host "--- $exeName stdout ---"
                Get-Content -Path $stdoutLog | ForEach-Object { Write-Host $_ }
            }
            if (Test-Path -Path $stderrLog) {
                Write-Host "--- $exeName stderr ---"
                Get-Content -Path $stderrLog | ForEach-Object { Write-Host $_ }
            }
        }

        [void]$results.Add([pscustomobject]@{
            crate = $entry.crate
            target = $entry.target
            path = $entry.path
            passed = $passed
            timed_out = $timedOut
            exit_code = $exitCode
            duration_seconds = [Math]::Round($sw.Elapsed.TotalSeconds, 3)
            stdout_log = $stdoutLog
            stderr_log = $stderrLog
        })
    }
}
finally {
    $env:TEMP = $savedTemp
    $env:TMP = $savedTmp
    if ($hasSavedGoldenDir) {
        $env:SHEAF_GOLDEN_DIR = $savedGoldenDir
    } else {
        Remove-Item Env:\SHEAF_GOLDEN_DIR -ErrorAction SilentlyContinue
    }
}

$resultsPath = Join-Path $runDir "results.json"
$summary = [pscustomobject]@{
    schema = 1
    bundle_id = $manifest.bundle_id
    work_root = $fullWorkRoot
    drive_format = $driveInfo.DriveFormat
    timeout_seconds = $TimeoutSeconds
    total = $results.Count
    failed = $failedCount
    results = $results
}
$resultsJson = ($summary | ConvertTo-Json -Depth 6) + "`n"
[System.IO.File]::WriteAllText($resultsPath, $resultsJson, [System.Text.UTF8Encoding]::new($false))

if (-not [string]::IsNullOrWhiteSpace($ResultsOut)) {
    $outParent = Split-Path -Path $ResultsOut -Parent
    if (-not [string]::IsNullOrWhiteSpace($outParent)) {
        New-Item -ItemType Directory -Path $outParent -Force | Out-Null
    }
    Copy-Item -Path $resultsPath -Destination $ResultsOut -Force
    Write-Host "Copied results to: $ResultsOut"
}

Write-Host "Results written to: $resultsPath"
if ($failedCount -gt 0) {
    Write-Error "$failedCount of $($results.Count) Windows test binaries failed or timed out."
    exit 1
}

Write-Host "All $($results.Count) Windows test binaries passed on local NTFS."
exit 0
