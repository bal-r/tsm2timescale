<#
.SYNOPSIS
  Records a read-only file inventory (total file count, exact total bytes, WAL bytes)
  and stratified SHA-256 checksums across an InfluxDB v2 engine directory to prove
  zero-byte source mutation before and after tsm2timescale extraction.
#>
param(
    [Parameter(Mandatory = $false)]
    [string]$EngineDir = "C:\InfluxDB\engine",
    [Parameter(Mandatory = $false)]
    [string]$RetentionPolicy = "autogen",
    [Parameter(Mandatory = $false)]
    [string]$OutputJson = ""
)

$ErrorActionPreference = "Stop"
$allFiles = @(Get-ChildItem -Path $EngineDir -Recurse -File | Sort-Object FullName)
$totalBytes = ($allFiles | Measure-Object -Property Length -Sum).Sum
if ($null -eq $totalBytes) { $totalBytes = 0 }

$walDir = Join-Path $EngineDir "wal"
$walFiles = @()
if (Test-Path $walDir) {
    $walFiles = @(Get-ChildItem -Path $walDir -Recurse -File -ErrorAction SilentlyContinue)
}
$walBytes = ($walFiles | Measure-Object -Property Length -Sum).Sum
if ($null -eq $walBytes) { $walBytes = 0 }

$metaBuilder = New-Object System.Text.StringBuilder
foreach ($f in $allFiles) {
    [void]$metaBuilder.AppendLine(("{0}|{1}|{2}" -f $f.FullName, $f.Length, $f.LastWriteTimeUtc.Ticks))
}
$sha = [System.Security.Cryptography.SHA256]::Create()
$metaHashBytes = $sha.ComputeHash([System.Text.Encoding]::UTF8.GetBytes($metaBuilder.ToString()))
$metaHashHex = ([System.BitConverter]::ToString($metaHashBytes) -replace "-", "").ToLowerInvariant()

$samplePaths = New-Object System.Collections.Generic.List[string]
$dataDir = Join-Path $EngineDir "data"
if (Test-Path $dataDir) {
    $bucketDirs = @(Get-ChildItem -Path $dataDir -Directory | Where-Object { -not $_.Name.StartsWith("_") } | Sort-Object Name)
    foreach ($b in $bucketDirs) {
        $rpPath = Join-Path $b.FullName $RetentionPolicy
        if (-not (Test-Path $rpPath)) { continue }
        $tsms = @(Get-ChildItem -Path $rpPath -Recurse -Filter "*.tsm" | Sort-Object FullName)
        if ($tsms.Count -eq 0) { continue }
        if ($tsms.Count -le 6) {
            foreach ($t in $tsms) { $samplePaths.Add($t.FullName) }
        } else {
            $samplePaths.Add($tsms[0].FullName)
            $samplePaths.Add($tsms[[Math]::Floor($tsms.Count / 2)].FullName)
            $samplePaths.Add($tsms[$tsms.Count - 1].FullName)
        }
    }
}

$sampleHashes = @()
foreach ($p in ($samplePaths | Select-Object -Unique)) {
    $h = Get-FileHash -Path $p -Algorithm SHA256
    $fi = Get-Item -LiteralPath $p
    $sampleHashes += [PSCustomObject]@{
        Path             = $p
        SizeBytes        = $fi.Length
        LastWriteTimeUtc = $fi.LastWriteTimeUtc.ToString("o")
        SHA256           = $h.Hash.ToLowerInvariant()
    }
}

$result = [PSCustomObject]@{
    CapturedAtUtc           = (Get-Date).ToUniversalTime().ToString("o")
    EngineDir               = $EngineDir
    TotalFileCount          = $allFiles.Count
    TotalSizeBytes          = [int64]$totalBytes
    WalFileCount            = $walFiles.Count
    WalTotalBytes           = [int64]$walBytes
    InventoryManifestSha256 = $metaHashHex
    SampleFileHashes        = $sampleHashes
}

$json = $result | ConvertTo-Json -Depth 6
if ($OutputJson) {
    $dir = Split-Path -Parent $OutputJson
    if ($dir -and -not (Test-Path $dir)) { New-Item -ItemType Directory -Path $dir -Force | Out-Null }
    Set-Content -Path $OutputJson -Value $json -Encoding UTF8
}
Write-Output $json
