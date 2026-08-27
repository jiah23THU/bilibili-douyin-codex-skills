[CmdletBinding()]
param(
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$BiliArguments
)

$ErrorActionPreference = 'Stop'
$ProjectRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..\..\..')).Path
$BiliExecutable = Join-Path $ProjectRoot 'tools\bilibili-cli\.venv\Scripts\bili.exe'

if (-not (Test-Path -LiteralPath $BiliExecutable -PathType Leaf)) {
    throw "Missing $BiliExecutable. Run setup.ps1 first."
}

$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
[Console]::InputEncoding = $Utf8NoBom
[Console]::OutputEncoding = $Utf8NoBom
$OutputEncoding = $Utf8NoBom
$env:PYTHONUTF8 = '1'
$env:PYTHONIOENCODING = 'utf-8'

& $BiliExecutable @BiliArguments
exit $LASTEXITCODE
