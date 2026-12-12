# bunqueue production-grade Windows installer (PowerShell 5.1+ and PowerShell 7+)
# Usage: irm https://bunqueue.dev/install.ps1 | iex
#        & ([scriptblock]::Create((irm https://bunqueue.dev/install.ps1))) -Version 2.9.29
[CmdletBinding()]
param(
  [string]$Version = $(if ($env:BUNQUEUE_VERSION) { $env:BUNQUEUE_VERSION } else { 'latest' }),
  [string]$InstallDir = $(if ($env:BUNQUEUE_INSTALL_DIR) { $env:BUNQUEUE_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA 'bunqueue\bin' }),
  [switch]$NoModifyPath,
  [switch]$VerifyAttestation,
  [switch]$Uninstall,
  [switch]$DryRun,
  [switch]$Force,
  [switch]$Help
)

$ErrorActionPreference = 'Stop'
$Repo = 'egeominotti/bunqueue'
$DownloadBase = if ($env:BUNQUEUE_DOWNLOAD_BASE) { $env:BUNQUEUE_DOWNLOAD_BASE.TrimEnd('/') } else { "https://github.com/$Repo" }
$UseColor = [string]::IsNullOrEmpty($env:NO_COLOR)

if ($env:BUNQUEUE_NO_MODIFY_PATH -eq '1') { $NoModifyPath = $true }
if ($env:BUNQUEUE_VERIFY_ATTESTATION -eq '1') { $VerifyAttestation = $true }

if ($Help) {
  @"
bunqueue Windows installer

Parameters:
  -Version <ver>       Install specific version (e.g. 2.9.29 or v2.9.29, default: latest)
  -InstallDir <dir>    Install directory (default: `$env:LOCALAPPDATA\bunqueue\bin)
  -NoModifyPath        Do not add InstallDir to user PATH
  -VerifyAttestation   Verify Sigstore build provenance via 'gh attestation verify'
  -Uninstall           Remove bunqueue.exe from InstallDir
  -DryRun              Print resolved target, URLs, and actions without modifying disk
  -Force               Reinstall even when already on the target version
  -Help                Show this help message
"@ | Write-Output
  exit 0
}

function Fail([string]$Message) {
  Write-Error "bunqueue install failed: $Message"
  exit 1
}

function Write-Step([string]$Label, [string]$Value) {
  $padded = $Label.PadRight(10)
  if ($UseColor) {
    Write-Host -NoNewline "  "
    Write-Host -NoNewline -ForegroundColor Green "$([char]0x2713) "
    Write-Host -NoNewline -ForegroundColor DarkGray "$padded "
    Write-Host $Value
  } else {
    Write-Output "  OK $padded $Value"
  }
}

function Write-Banner([string]$Subtitle) {
  if ($UseColor) {
    Write-Host ''
    Write-Host -ForegroundColor Magenta '  (\(\'
    Write-Host -NoNewline -ForegroundColor Magenta '  ( -.-)      '
    Write-Host -NoNewline -ForegroundColor White 'bunqueue installer  '
    Write-Host -ForegroundColor DarkGray $Subtitle
    Write-Host -NoNewline -ForegroundColor Cyan '  o_(")(")    '
    Write-Host -ForegroundColor DarkGray 'One queue. Any language.'
    Write-Host ''
  } else {
    Write-Output ''
    Write-Output '  (\(\'
    Write-Output "  ( -.-)      bunqueue installer  $Subtitle"
    Write-Output '  o_(")(")    One queue. Any language.'
    Write-Output ''
  }
}

function Write-NextSteps([bool]$PathUpdated) {
  if ($UseColor) {
    Write-Host ''
    if ($PathUpdated) {
      Write-Host -ForegroundColor DarkGray '  Open a new terminal to apply the updated user PATH.'
      Write-Host ''
    }
    Write-Host -ForegroundColor White '  Next steps:'
    Write-Host -NoNewline -ForegroundColor Cyan '    bunqueue top --demo    '
    Write-Host -ForegroundColor DarkGray 'Live terminal dashboard'
    Write-Host -NoNewline -ForegroundColor Cyan '    bunqueue start         '
    Write-Host -ForegroundColor DarkGray 'Start the queue broker'
    Write-Host -NoNewline -ForegroundColor Cyan '    bunqueue update        '
    Write-Host -ForegroundColor DarkGray 'Self-update in one command'
    Write-Host ''
  } else {
    Write-Output ''
    if ($PathUpdated) {
      Write-Output '  Open a new terminal to apply the updated user PATH.'
      Write-Output ''
    }
    Write-Output '  Next steps:'
    Write-Output '    bunqueue top --demo    Live terminal dashboard'
    Write-Output '    bunqueue start         Start the queue broker'
    Write-Output '    bunqueue update        Self-update in one command'
    Write-Output ''
  }
}

# Enforce TLS 1.2+ on Windows PowerShell 5.1
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

if ($DownloadBase -notmatch '^https://' -and $DownloadBase -notmatch '^http://(127\.0\.0\.1|localhost)(:\d+)?$') {
  Fail "Refusing insecure download base URL: $DownloadBase (HTTPS required)"
}

if ($Version -ne 'latest') {
  $clean = $Version.TrimStart('v')
  if ($clean -notmatch '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$' -or $clean -match '\.\.') {
    Fail "Invalid version: $Version"
  }
  $Version = "v$clean"
}

$arch = try {
  [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString().ToLowerInvariant()
} catch {
  $env:PROCESSOR_ARCHITECTURE.ToLowerInvariant()
}

switch ($arch) {
  'arm64' { $BinName = 'bunqueue-windows-arm64.exe'; $ArchiveName = 'bunqueue-windows-arm64.zip' }
  'x64'   { $BinName = 'bunqueue-windows-x64.exe';   $ArchiveName = 'bunqueue-windows-x64.zip' }
  'amd64' { $BinName = 'bunqueue-windows-x64.exe';   $ArchiveName = 'bunqueue-windows-x64.zip' }
  default { Fail "Unsupported Windows architecture: $arch (supported: x64, arm64)" }
}

$TargetBin = Join-Path $InstallDir 'bunqueue.exe'

if ($Uninstall) {
  if ($DryRun) {
    Write-Output "[dry-run] Would remove $TargetBin"
    exit 0
  }
  if (Test-Path $TargetBin) { Remove-Item -Force $TargetBin }
  if (Test-Path "$TargetBin.prev") { Remove-Item -Force "$TargetBin.prev" }
  if (Test-Path "$TargetBin.old") { Remove-Item -Force "$TargetBin.old" }
  Write-Step 'Removed' $TargetBin
  exit 0
}

if ($DryRun) {
  $previewTag = if ($Version -eq 'latest') { '<latest-release-tag>' } else { $Version }
  Write-Output "[dry-run] Target:    windows/$arch ($ArchiveName)"
  Write-Output "[dry-run] Archive:   $DownloadBase/releases/download/$previewTag/$ArchiveName"
  Write-Output "[dry-run] Checksums: $DownloadBase/releases/download/$previewTag/SHA256SUMS"
  Write-Output "[dry-run] Install:   $TargetBin"
  exit 0
}

function Resolve-ReleaseTag {
  if ($Version -ne 'latest') { return $Version }
  $latestUrl = "$DownloadBase/releases/latest"
  $req = [System.Net.HttpWebRequest]::Create($latestUrl)
  $req.AllowAutoRedirect = $true
  $req.UserAgent = 'bunqueue-installer'
  $resp = $req.GetResponse()
  try {
    $finalUri = $resp.ResponseUri.AbsoluteUri
  } finally {
    $resp.Close()
  }
  if ($finalUri -match '/releases/tag/(v[0-9]+\.[0-9]+\.[0-9]+[^/?#]*)') {
    return $Matches[1]
  }
  Fail "Could not resolve latest release tag from $latestUrl (pass -Version X.Y.Z)"
}

function Ensure-UserPath {
  if ($NoModifyPath) { return $false }
  $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
  $parts = if ($userPath) { $userPath.Split(';') } else { @() }
  if ($parts -notcontains $InstallDir) {
    $newPath = if ($userPath) { "$InstallDir;$userPath" } else { $InstallDir }
    [Environment]::SetEnvironmentVariable('Path', $newPath, 'User')
    Write-Step 'PATH' "added $InstallDir to user PATH"
    return $true
  }
  return $false
}

$Tag = Resolve-ReleaseTag
$PrevTag = $null
if (Test-Path $TargetBin) {
  try {
    $prevRaw = (& $TargetBin --version 2>$null) -join ' '
    if ($prevRaw -match 'v?([0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?)') {
      $PrevTag = "v$($Matches[1])"
    }
  } catch {}
}

Write-Banner "$Tag $([char]0x00B7) windows/$arch"

if ($PrevTag -and ($PrevTag -eq $Tag) -and (-not $Force)) {
  Write-Step 'Version' "Already up to date ($Tag)"
  Write-Step 'Installed' $TargetBin
  $pathChanged = Ensure-UserPath
  Write-NextSteps $pathChanged
  exit 0
}

Write-Step 'Target' "windows/$arch ($ArchiveName)"
if ($PrevTag -and ($PrevTag -ne $Tag)) {
  Write-Step 'Version' "$PrevTag -> $Tag"
} else {
  Write-Step 'Version' $Tag
}

$TempDir = Join-Path ([System.IO.Path]::GetTempPath()) ("bunqueue-install-" + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $TempDir -Force | Out-Null

try {
  $archivePath = Join-Path $TempDir $ArchiveName
  $sumsPath = Join-Path $TempDir 'SHA256SUMS'
  $sw = [System.Diagnostics.Stopwatch]::StartNew()
  Invoke-WebRequest -UseBasicParsing -TimeoutSec 60 -Uri "$DownloadBase/releases/download/$Tag/$ArchiveName" -OutFile $archivePath
  $sw.Stop()
  $sizeMb = [Math]::Round(((Get-Item $archivePath).Length / 1MB), 1)
  $secs = [Math]::Round($sw.Elapsed.TotalSeconds, 1)
  Write-Step 'Download' "$sizeMb MB in ${secs}s"
  Invoke-WebRequest -UseBasicParsing -TimeoutSec 60 -Uri "$DownloadBase/releases/download/$Tag/SHA256SUMS" -OutFile $sumsPath

  # Mandatory fail-closed SHA-256 verification
  $expected = $null
  foreach ($line in Get-Content -Path $sumsPath) {
    if ($line -match '^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$') {
      if ($Matches[2] -eq $ArchiveName) {
        $expected = $Matches[1].ToLowerInvariant()
        break
      }
    }
  }
  if (-not $expected) { Fail "Missing entry for $ArchiveName in SHA256SUMS" }
  $actual = (Get-FileHash -Path $archivePath -Algorithm SHA256).Hash.ToLowerInvariant()
  if ($actual -ne $expected) { Fail "SHA256 checksum mismatch for $ArchiveName (expected $expected, got $actual)" }
  $shortHash = $expected.Substring(0, 8) + '...' + $expected.Substring($expected.Length - 6)
  Write-Step 'Checksum' "sha256 verified ($shortHash)"

  if ($VerifyAttestation) {
    if (-not (Get-Command gh -ErrorAction SilentlyContinue)) {
      Fail '-VerifyAttestation requires GitHub CLI (gh)'
    }
    & gh attestation verify $archivePath --repo $Repo | Out-Null
    if ($LASTEXITCODE -ne 0) { Fail 'Sigstore attestation verification failed' }
    Write-Step 'Provenance' 'GitHub Sigstore attestation verified'
  }

  # Safe zip extraction with explicit zip-slip traversal check
  Add-Type -AssemblyName System.IO.Compression.FileSystem
  $extractDir = Join-Path $TempDir 'extract'
  New-Item -ItemType Directory -Path $extractDir -Force | Out-Null
  $extractFull = [System.IO.Path]::GetFullPath($extractDir)
  $zip = [System.IO.Compression.ZipFile]::OpenRead($archivePath)
  try {
    if ($zip.Entries.Count -ne 1 -or $zip.Entries[0].FullName -ne $BinName) {
      Fail "Archive must contain exactly '$BinName'"
    }
    $destFull = [System.IO.Path]::GetFullPath((Join-Path $extractFull $zip.Entries[0].FullName))
    if (-not $destFull.StartsWith($extractFull + [System.IO.Path]::DirectorySeparatorChar)) {
      Fail "Unsafe path inside zip archive: $($zip.Entries[0].FullName)"
    }
    [System.IO.Compression.ZipFileExtensions]::ExtractToFile($zip.Entries[0], $destFull, $true)
  } finally {
    $zip.Dispose()
  }

  $stagedBin = Join-Path $extractFull $BinName
  $verOut = & $stagedBin --version 2>&1
  if ($LASTEXITCODE -ne 0) { Fail 'Smoke check failed: extracted binary could not run --version' }

  New-Item -ItemType Directory -Path $InstallDir -Force | Out-Null
  $tmpTarget = "$TargetBin.tmp.$PID"
  $backup = "$TargetBin.prev"
  Copy-Item -Force $stagedBin $tmpTarget
  $hadPrev = Test-Path $TargetBin
  if ($hadPrev) { Copy-Item -Force $TargetBin $backup }
  Move-Item -Force $tmpTarget $TargetBin

  & $TargetBin --version | Out-Null
  if ($LASTEXITCODE -ne 0) {
    if ($hadPrev) { Move-Item -Force $backup $TargetBin } else { Remove-Item -Force $TargetBin -ErrorAction SilentlyContinue }
    Fail 'Post-install smoke check failed; restored previous binary'
  }
  if (Test-Path $backup) { Remove-Item -Force $backup }
  Write-Step 'Installed' "$verOut -> $TargetBin"

  $pathChanged = Ensure-UserPath
  Write-NextSteps $pathChanged
} finally {
  if (Test-Path $TempDir) { Remove-Item -Recurse -Force $TempDir -ErrorAction SilentlyContinue }
}
