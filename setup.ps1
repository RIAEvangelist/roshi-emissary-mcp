<#
.SYNOPSIS
  Zero-friction setup helper for Roshi's Emissary MCP (Antigravity Plugin, CLI, & Studio Daemon).
.PARAMETER InstallPlugin
  Copy plugin bundle into ~/.gemini/config/plugins/roshi-emissary-mcp for Antigravity auto-discovery.
.PARAMETER StartDaemon
  Start the Emissary Studio HTTP/SSE daemon on port 8810 (https://roshi.emissary.local/).
#>
param(
    [switch]$InstallPlugin,
    [switch]$StartDaemon
)

$ErrorActionPreference = "Stop"
$RepoRoot = $PSScriptRoot

$py = Get-Command python -ErrorAction Stop
$VenvDir = Join-Path $env:USERPROFILE ".cache\roshi-emissary-mcp\venv"
if (-not (Test-Path (Join-Path $VenvDir "Scripts\python.exe"))) {
    python -m venv $VenvDir
}
$VenvPy = Join-Path $VenvDir "Scripts\python.exe"
& $VenvPy -m pip install --quiet --upgrade pip
& $VenvPy -m pip install --quiet -e $RepoRoot
"ok" | Set-Content -Path (Join-Path $VenvDir ".deps_ready_v1") -Encoding ASCII

if ($InstallPlugin) {
    $Target = Join-Path $env:USERPROFILE ".gemini\config\plugins\roshi-emissary-mcp"
    New-Item -ItemType Directory -Force -Path $Target | Out-Null
    $Items = @(
        "plugin.json",
        "mcp_config.json",
        ".mcp.json",
        ".claude-plugin",
        ".codex-plugin",
        ".agents",
        "pyproject.toml",
        "server.json",
        "glama.json",
        "README.md",
        "LICENSE",
        "bootstrap_mcp.py",
        "run_mcp.py",
        "run_cli.py",
        "setup.ps1",
        "setup.sh",
        "assets",
        "rules",
        "skills",
        "emissary_mcp"
    )
    foreach ($item in $Items) {
        $src = Join-Path $RepoRoot $item
        $dst = Join-Path $Target $item
        if (Test-Path $src) {
            if (Test-Path $dst) { Remove-Item -Recurse -Force $dst }
            Copy-Item -Recurse -Force $src $dst
        }
    }
    Get-ChildItem -Path $Target -Recurse -Directory -Filter "__pycache__" -ErrorAction SilentlyContinue |
        Remove-Item -Recurse -Force -ErrorAction SilentlyContinue
    Write-Host "Installed plugin to $Target" -ForegroundColor Green
}

if ($StartDaemon) {
    Start-Process -FilePath $VenvPy -ArgumentList "-m", "emissary_mcp.cli", "hosting", "serve", "--port", "8810" -WorkingDirectory $RepoRoot -WindowStyle Hidden
    Write-Host "Started Roshi's Emissary Studio (https://roshi.emissary.local/)" -ForegroundColor Cyan
}
