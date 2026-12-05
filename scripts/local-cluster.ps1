# Start a local 3-node raftkv cluster with durable storage under .\data (Windows).
# Press Ctrl-C to stop every node.
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)

$bin = ".\bin\raftkv-server.exe"
if (-not (Test-Path $bin)) { Write-Error "build first: go build -o bin/ ./cmd/..." }

$peers = "127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002"
$procs = @()
try {
    foreach ($i in 0..2) {
        $procs += Start-Process -FilePath $bin -PassThru -NoNewWindow -ArgumentList @(
            "--role", "kv", "--id", $i, "--peers", $peers,
            "--data-dir", "data\n$i", "--log-level", "warn")
    }
    Write-Host "3-node cluster running: $peers"
    Write-Host "  curl.exe -L -X PUT --data world http://127.0.0.1:7000/v1/keys/hello"
    Write-Host "  curl.exe -L http://127.0.0.1:7001/v1/keys/hello"
    Write-Host "Ctrl-C to stop."
    Wait-Process -Id ($procs | ForEach-Object Id)
}
finally {
    $procs | Where-Object { -not $_.HasExited } | Stop-Process -Force
}
