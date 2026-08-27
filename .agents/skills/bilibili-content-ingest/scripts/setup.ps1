[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$PinnedCommit = 'dbe28551930df43b633baa52e9639832aeada967'
$ProjectRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..\..\..')).Path
$ToolDir = Join-Path $ProjectRoot 'tools\bilibili-cli'
$VenvPython = Join-Path $ToolDir '.venv\Scripts\python.exe'
$LockFile = Join-Path $PSScriptRoot '..\references\runtime-requirements.lock'
$RepositoryUrl = 'https://github.com/public-clis/bilibili-cli.git'
$GitSafeDirectory = $ToolDir.Replace('\\', '/')

if (-not (Test-Path -LiteralPath (Join-Path $ToolDir '.git') -PathType Container)) {
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $ToolDir) | Out-Null
    git clone --origin upstream $RepositoryUrl $ToolDir
    if ($LASTEXITCODE -ne 0) {
        throw 'Failed to clone bilibili-cli.'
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
    & $BootstrapPython -m venv (Join-Path $ToolDir '.venv')
    if ($LASTEXITCODE -ne 0) {
        throw 'Failed to create the bilibili-cli virtual environment.'
    }
}

& $VenvPython -m pip install --disable-pip-version-check --no-cache-dir --requirement $LockFile
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to install the pinned bilibili-cli dependencies.'
}

& $VenvPython -m pip install --disable-pip-version-check --no-cache-dir --no-build-isolation --no-deps $ToolDir
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to install bilibili-cli from the pinned source.'
}

$env:PYTHONUTF8 = '1'
$env:PYTHONIOENCODING = 'utf-8'
& (Join-Path $ToolDir '.venv\Scripts\bili.exe') --version
if ($LASTEXITCODE -ne 0) {
    throw 'The bilibili-cli health check failed.'
}

& $VenvPython -c "import av, ctranslate2, faster_whisper"
if ($LASTEXITCODE -ne 0) {
    throw 'The local ASR dependency health check failed.'
}

$SkillScripts = Join-Path $ProjectRoot '.agents\skills\bilibili-content-ingest\scripts'
& $VenvPython -m py_compile `
    (Join-Path $SkillScripts 'ingest_bilibili.py') `
    (Join-Path $SkillScripts 'extract_bilibili.py') `
    (Join-Path $SkillScripts 'transcribe_audio.py') `
    (Join-Path $SkillScripts 'knowledge_ingest.py')
if ($LASTEXITCODE -ne 0) {
    throw 'The fixed Bilibili workflow compile check failed.'
}

$SkillTests = Join-Path $ProjectRoot '.agents\skills\bilibili-content-ingest\tests'
& $VenvPython (Join-Path $SkillTests 'test_extract_cache.py')
if ($LASTEXITCODE -ne 0) {
    throw 'The extraction cache regression test failed.'
}
& $VenvPython (Join-Path $SkillTests 'test_knowledge_ingest.py')
if ($LASTEXITCODE -ne 0) {
    throw 'The knowledge finalizer smoke test failed.'
}
