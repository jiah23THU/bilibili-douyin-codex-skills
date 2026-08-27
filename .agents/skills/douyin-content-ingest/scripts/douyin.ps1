[CmdletBinding()]
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [string]$Source,

    [ValidateSet('fast', 'quality')]
    [string]$Profile = 'fast',

    [ValidateSet('auto', 'cuda', 'cpu')]
    [string]$Device = 'auto',

    [switch]$Force
)

$ErrorActionPreference = 'Stop'
$ProjectRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..\..\..')).Path
$Python = Join-Path $ProjectRoot 'tools\douyin-downloader\.venv\Scripts\python.exe'
$Script = Join-Path $PSScriptRoot 'extract_douyin.py'

if (-not (Test-Path -LiteralPath $Python -PathType Leaf)) {
    throw "Douyin runtime is not installed. Run $PSScriptRoot\setup.ps1 first."
}

$Arguments = @($Script, $Source, '--profile', $Profile, '--device', $Device)
if ($Force) {
    $Arguments += '--force'
}

$env:PYTHONUTF8 = '1'
$env:PYTHONIOENCODING = 'utf-8'
& $Python @Arguments
exit $LASTEXITCODE
