[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$PinnedCommit = 'ef3ad18c2b50e38e534f72aabe2b3fbb0b3fadd7'
$RepositoryUrl = 'https://github.com/jiji262/douyin-downloader.git'
$ProjectRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..\..\..')).Path
$ToolDir = Join-Path $ProjectRoot 'tools\douyin-downloader'
$VenvDir = Join-Path $ToolDir '.venv'
$VenvPython = Join-Path $VenvDir 'Scripts\python.exe'
$LockFile = Join-Path $PSScriptRoot '..\references\runtime-requirements.lock'
$ExtractScript = Join-Path $PSScriptRoot 'extract_douyin.py'
$KnowledgeScript = Join-Path $PSScriptRoot 'knowledge_ingest.py'
$LoginScript = Join-Path $PSScriptRoot 'login_douyin.py'
$ChromeScript = Join-Path $PSScriptRoot 'chrome_douyin.py'
$TestScript = Join-Path $PSScriptRoot '..\tests\test_extract_cache.py'
$KnowledgeTest = Join-Path $PSScriptRoot '..\tests\test_knowledge_ingest.py'
$LoginTest = Join-Path $PSScriptRoot '..\tests\test_login_douyin.py'
$ChromeTest = Join-Path $PSScriptRoot '..\tests\test_chrome_douyin.py'
$GitSafeDirectory = $ToolDir.Replace('\', '/')

if (-not (Test-Path -LiteralPath (Join-Path $ToolDir '.git') -PathType Container)) {
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $ToolDir) | Out-Null
    git clone --origin upstream $RepositoryUrl $ToolDir
    if ($LASTEXITCODE -ne 0) {
        throw 'Failed to clone jiji262/douyin-downloader.'
    }
    git -c "safe.directory=$GitSafeDirectory" -C $ToolDir checkout --detach $PinnedCommit
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to checkout pinned commit $PinnedCommit."
    }
}

$CurrentCommit = (git -c "safe.directory=$GitSafeDirectory" -C $ToolDir rev-parse HEAD).Trim()
if ($LASTEXITCODE -ne 0 -or $CurrentCommit -ne $PinnedCommit) {
    throw "Source commit mismatch. Expected $PinnedCommit, found $CurrentCommit. Setup will not reset user changes."
}
$TrackedChanges = git -c "safe.directory=$GitSafeDirectory" -C $ToolDir status --porcelain --untracked-files=no
if ($LASTEXITCODE -ne 0 -or $TrackedChanges) {
    throw 'The pinned Douyin backend has tracked working-tree changes. Setup will not install modified source.'
}

if (-not (Test-Path -LiteralPath $VenvPython -PathType Leaf)) {
    $BundledPython = Join-Path $env:USERPROFILE '.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe'
    if (Test-Path -LiteralPath $BundledPython -PathType Leaf) {
        $BootstrapPython = $BundledPython
    }
    else {
        $PythonCommand = Get-Command python -ErrorAction SilentlyContinue
        if (-not $PythonCommand) {
            throw 'Python 3.10+ was not found. Install Python and rerun setup.ps1.'
        }
        $BootstrapPython = $PythonCommand.Source
    }
    & $BootstrapPython -m venv $VenvDir
    if ($LASTEXITCODE -ne 0) {
        throw 'Failed to create the Douyin virtual environment.'
    }
}

& $VenvPython -m pip install --disable-pip-version-check --no-cache-dir --requirement $LockFile
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to install the pinned Douyin/ASR runtime.'
}

$env:PYTHONUTF8 = '1'
$env:PYTHONIOENCODING = 'utf-8'
& $VenvPython -c "import aiofiles, aiohttp, aiosqlite, av, ctranslate2, faster_whisper, gmssl, httpx, imageio_ffmpeg, playwright, yaml; from pathlib import Path; p=Path(imageio_ffmpeg.get_ffmpeg_exe()); assert p.is_file(), p"
if ($LASTEXITCODE -ne 0) {
    throw 'The Douyin runtime health check failed.'
}

& $VenvPython -m py_compile $ExtractScript $KnowledgeScript $LoginScript $ChromeScript
if ($LASTEXITCODE -ne 0) {
    throw 'The Douyin extraction script compile check failed.'
}

if (Test-Path -LiteralPath $TestScript -PathType Leaf) {
    & $VenvPython $TestScript
    if ($LASTEXITCODE -ne 0) {
        throw 'The Douyin offline extraction-cache regression test failed.'
    }
}
if (Test-Path -LiteralPath $KnowledgeTest -PathType Leaf) {
    & $VenvPython $KnowledgeTest
    if ($LASTEXITCODE -ne 0) {
        throw 'The Douyin knowledge finalizer regression test failed.'
    }
}
if (Test-Path -LiteralPath $LoginTest -PathType Leaf) {
    & $VenvPython $LoginTest
    if ($LASTEXITCODE -ne 0) {
        throw 'The Douyin login-helper regression test failed.'
    }
}
if (Test-Path -LiteralPath $ChromeTest -PathType Leaf) {
    & $VenvPython $ChromeTest
    if ($LASTEXITCODE -ne 0) {
        throw 'The Douyin Chrome exact-capture regression test failed.'
    }
}

Write-Host "Douyin ingest runtime ready at pinned commit $PinnedCommit."
Write-Host 'Cache/API stay the fast path. Fresh runs may reuse only byte-identical validated ASR; --rerun-asr disables it.'
Write-Host 'Exact-ID Chrome capture is available only after authenticated API results are empty; Edge is excluded.'
