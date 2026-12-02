# bunqueue production-grade Windows installer (PowerShell 5.1+ and PowerShell 7+)
# Usage: irm https://bunqueue.dev/install.ps1 | iex
#        & ([scriptblock]::Create((irm https://bunqueue.dev/install.ps1))) -Version 2.9.24
[CmdletBinding()]
param(
  [string]$Version = $(if ($env:BUNQUEUE_VERSION) { $env:BUNQUEUE_VERSION } else { 'latest' }),
  [string]$InstallDir = $(if ($env:BUNQUEUE_INSTALL_DIR) { $env:BUNQUEUE_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA 'bunqueue\bin' }),
  [switch]$NoModifyPath,
  [switch]$VerifyAttestation,
  [switch]$Uninstall,
  [switch]$DryRun,
  [switch]$Help
)

$ErrorActionPreference = 'Stop'
$Repo = 'egeominotti/bunqueue'
$DownloadBase = if ($env:BUNQUEUE_DOWNLOAD_BASE) { $env:BUNQUEUE_DOWNLOAD_BASE.TrimEnd('/') } else { "https://github.com/$Repo" }

if ($env:BUNQUEUE_NO_MODIFY_PATH -eq '1') { $NoModifyPath = $true }
if ($env:BUNQUEUE_VERIFY_ATTESTATION -eq '1') { $VerifyAttestation = $true }

if ($Help) {
  @"
bunqueue Windows installer

Parameters:
  -Version <ver>       Install specific version (e.g. 2.9.24 or v2.9.24, default: latest)
  -InstallDir <dir>    Install directory (default: `$env:LOCALAPPDATA\bunqueue\bin)
  -NoModifyPath        Do not add InstallDir to user PATH
  -VerifyAttestation   Verify Sigstore build provenance via `gh attestation verify`
  -Uninstall           Remove bunqueue.exe from InstallDir
  -DryRun              Print resolved target, URLs, and actions without modifying disk
  -Help                Show this help message
"@ | Write-Output
  exit 0
}

function Fail([string]$Message) {
  Write-Error "bunqueue install failed: $Message"
  exit 1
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
  Write-Output "OK: Removed $TargetBin"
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

$Tag = Resolve-ReleaseTag
$TempDir = Join-Path ([System.IO.Path]::GetTempPath()) ("bunqueue-install-" + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $TempDir -Force | Out-Null

try {
  $archivePath = Join-Path $TempDir $ArchiveName
  $sumsPath = Join-Path $TempDir 'SHA256SUMS'
  Write-Output "==> Installing bunqueue $Tag ($ArchiveName) -> $TargetBin"

  Invoke-WebRequest -UseBasicParsing -TimeoutSec 60 -Uri "$DownloadBase/releases/download/$Tag/$ArchiveName" -OutFile $archivePath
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
  Write-Output "OK: Verified SHA-256 checksum ($expected)"

  if ($VerifyAttestation) {
    if (-not (Get-Command gh -ErrorAction SilentlyContinue)) {
      Fail '-VerifyAttestation requires GitHub CLI (gh)'
    }
    & gh attestation verify $archivePath --repo $Repo | Out-Null
    if ($LASTEXITCODE -ne 0) { Fail 'Sigstore attestation verification failed' }
    Write-Output 'OK: Verified GitHub Sigstore build provenance'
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
  Write-Output "OK: Installed $verOut at $TargetBin"

  if (-not $NoModifyPath) {
    $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
    $parts = if ($userPath) { $userPath.Split(';') } else { @() }
    if ($parts -notcontains $InstallDir) {
      $newPath = if ($userPath) { "$InstallDir;$userPath" } else { $InstallDir }
      [Environment]::SetEnvironmentVariable('Path', $newPath, 'User')
      Write-Output "OK: Added $InstallDir to user PATH (open a new terminal to apply)"
    }
  }

  Write-Output ''
  Write-Output "Run 'bunqueue top --demo' to open the live terminal UI, or 'bunqueue start' to run a broker."
} finally {
  if (Test-Path $TempDir) { Remove-Item -Recurse -Force $TempDir -ErrorAction SilentlyContinue }
}
