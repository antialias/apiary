<#
.SYNOPSIS
Sets up the image host on a Windows PC with an NVIDIA card, and draws a first picture.

.DESCRIPTION
Run from an elevated PowerShell (Windows PowerShell 5.1 or PowerShell 7), from the image-host
folder of Apiary's source:

    powershell -NoProfile -ExecutionPolicy Bypass -File .\setup\setup-windows.ps1

Safe to run again: each step checks what is already there and leaves alone what matches.

  1. Prerequisites: administrator, x64 Windows, an NVIDIA card and a new enough driver, free
     disk, outbound HTTPS, tar.exe and curl.exe.
  2. Folders under -Root, with exactly the access each needs.
  3. ComfyUI's Windows portable build at a pinned version, checked by sha256.
  4. The model set's files from Hugging Face at a pinned commit, each checked by sha256 and size.
  5. The image host's source, copied from beside this script.
  6. Two tasks that start at boot as Local Service: ComfyUI and the image host, both on
     127.0.0.1 only. No firewall rule is made.
  7. Both servers started (again, when anything they run changed), and checked.
  8. The image host has hashed the model's files (its /health digests, the model's identity).
  9. One test picture: wall time, the card's peak memory and the system's peak memory.

The last line is `IMAGE-HOST-SETUP {json}` for a program to read. Exit codes: 0 drawn; 3 the
model does not fit this computer (nothing is removed); 1 anything else, said in words.

.PARAMETER Root
Where everything goes: ComfyUI, the models, the image host, their logs.

.PARAMETER ModelSet
A key of $ModelSets below.

.PARAMETER CardOtherMB
CARD_OTHER_MB for the image host: memory other programs may hold on the card before the host
counts it as in use. 0 keeps the host's default.

.PARAMETER ComfyUIArgs
More arguments for ComfyUI's command line (`--lowvram`, say).

.PARAMETER DrawTimeoutMinutes
How long the test picture may take before the script stops waiting for it.
#>
[CmdletBinding()]
param(
    [string]$Root = (Join-Path $env:ProgramData 'ApiaryImageHost'),
    [string]$ModelSet = 'qwen-image-2.1-int8',
    [int]$CardOtherMB = 0,
    [string]$ComfyUIArgs = '',
    [int]$DrawTimeoutMinutes = 30
)
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'  # Windows PowerShell's progress bar slows downloads
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

# ---------- pins ----------

# ComfyUI v0.46.0, its Windows portable build for NVIDIA (CUDA 13), by the sha256 of the
# release asset. Windows' own tar.exe unpacks the 7z.
$ComfyUI = @{
    Version   = 'v0.46.0'
    Url       = 'https://github.com/Comfy-Org/ComfyUI/releases/download/v0.46.0/ComfyUI_windows_portable_nvidia.7z'
    Sha256    = '6a5255c7ec01fdc54bdbd8e4507073cf6acda2fbeea74ae1829a50681af5fac6'
    MinDriver = '580.88'  # what CUDA 13 needs
    DiskGB    = 12        # the archive and the unpacked build together (an estimate)
}
$ComfyUIPort = 8188
$HostPort = 8190

# The model sets. Each is one model, from one Hugging Face repo at one commit; each file is
# pinned by its sha256 (the repo's LFS oid) and size, and has a role: `unet`, `clip` or `vae`,
# which ComfyUI's folder it goes in (its path's first part) and which of the image host's
# COMFYUI_UNET, COMFYUI_CLIP and COMFYUI_VAE names it. Another quantisation is one more entry.
# A different file is a different model id: the connector names a model by its files'
# digests and the workflow's.
$ModelSets = [ordered]@{
    'qwen-image-2.1-int8' = @{
        About    = 'Qwen-Image-2.1, int8 (the Comfy-Org repack)'
        Hub      = 'https://huggingface.co'
        Repo     = 'Comfy-Org/Qwen-Image-2.1'
        Revision = 'aacf31a6d48e707f352ecba714cee0680da3479b'
        Files    = @(
            @{ Role = 'unet'; Path = 'diffusion_models/qwen_image_2.1_int8_convrot.safetensors'; Size = 7256783064; Sha256 = 'cb74113cb03faecd79611b01fd7fd642f0aa60d6f0b95086abee214d75eaa57d' },
            @{ Role = 'clip'; Path = 'text_encoders/qwen3vl_8b_int8_convrot.safetensors'; Size = 9350798360; Sha256 = '8bfd0f6e12abf2d2d697ecc888e5e90b0d6741d6708f05799f53afa560452e8f' },
            @{ Role = 'vae'; Path = 'vae/qwen_image_2.1_vae_bf16.safetensors'; Size = 675509688; Sha256 = 'bb21f7473051e1ac368515dd3f2e15cd44d7a11748ee8823e1ddca3e4876b7c9' }
        )
    }
}

# The test picture: a quick quality, at the size a request gets by default. The memory it
# needs is the model's, whatever the steps.
$TestPicture = @{ prompt = 'a lighthouse on a rocky coast at dusk, oil painting'; size = '1024x1024'; quality = 'low' }

# ---------- what the script reports ----------

$Steps = 9
$Status = [ordered]@{ ok = $false; exit = $null; stage = $null; problem = $null; root = $Root; model_set = $ModelSet }

function Step([int]$n, [string]$what) {
    $Status.stage = $what
    Write-Host ''
    Write-Host ('[{0}/{1}] {2}' -f $n, $Steps, $what)
}

function Say([string]$text) { Write-Host "  $text" }

function Finish([int]$code, [string]$problem) {
    $Status.exit = $code
    $Status.ok = $code -eq 0
    $Status.problem = $problem
    if ($problem) {
        Write-Host ''
        Write-Host $problem
    }
    Write-Host ''
    Write-Host ('IMAGE-HOST-SETUP ' + ($Status | ConvertTo-Json -Compress -Depth 6))
    exit $code
}

function Fail([string]$problem) { Finish 1 "FAILED at '$($Status.stage)': $problem" }

# A native program's output as one string, and its exit code. Windows PowerShell 5.1 turns a
# native program's stderr into an error under Stop, so it runs under Continue here.
function Invoke-Native([string]$Exe, [string[]]$Arguments, $Stdin = $null) {
    $out = & {
        $ErrorActionPreference = 'Continue'
        if ($Stdin) { $Stdin | & $Exe @Arguments 2>&1 } else { & $Exe @Arguments 2>&1 }
    } | Out-String
    [pscustomobject]@{ Code = $LASTEXITCODE; Out = $out.Trim() }
}

function Get-Json([string]$Url, [int]$TimeoutSec = 10) {
    Invoke-RestMethod -Uri $Url -TimeoutSec $TimeoutSec -UseBasicParsing
}

# ---------- 1. prerequisites ----------

Step 1 'Prerequisites'
if (-not $ModelSets.Contains($ModelSet)) { Fail "no model set '$ModelSet'; the script has: $($ModelSets.Keys -join ', ')" }
$Set = $ModelSets[$ModelSet]
$me = New-Object Security.Principal.WindowsPrincipal([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $me.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    Fail 'run this from an elevated PowerShell (Run as administrator): it registers boot tasks and sets folder access'
}
$cpu = (Get-CimInstance Win32_Processor | Select-Object -First 1).Architecture
if ($cpu -ne 9) {
    Fail "ComfyUI's portable build for NVIDIA cards is for x64 Windows; this PC's processor architecture is $cpu (9 is x64, 12 is Arm64)"
}
Say "Windows $([Environment]::OSVersion.Version), x64"

$smi = Join-Path $env:SystemRoot 'System32\nvidia-smi.exe'
if (-not (Test-Path -LiteralPath $smi)) {
    $found = Get-Command nvidia-smi.exe -ErrorAction SilentlyContinue
    if (-not $found) { Fail 'nvidia-smi is not installed: this needs an NVIDIA card with its driver' }
    $smi = $found.Source
}
$r = Invoke-Native $smi @('--query-gpu=name,driver_version,memory.total,compute_cap', '--format=csv,noheader,nounits')
if ($r.Code -ne 0) { Fail "nvidia-smi failed (exit $($r.Code)): $($r.Out)" }
$cards = @($r.Out -split "`r?`n" | Where-Object { $_.Trim() })
$f = @($cards[0] -split ',' | ForEach-Object { $_.Trim() })
$Gpu = [ordered]@{ name = $f[0]; driver = $f[1]; memory_mb = [int]$f[2]; compute_cap = $f[3] }
$Status.gpu = $Gpu
Say "card: $($Gpu.name), $($Gpu.memory_mb) MB, driver $($Gpu.driver), compute capability $($Gpu.compute_cap)"
if ($cards.Count -gt 1) { Say "note: $($cards.Count) NVIDIA cards; ComfyUI draws on the first" }
if ([version]$Gpu.driver -lt [version]$ComfyUI.MinDriver) {
    Fail "ComfyUI's CUDA 13 build needs NVIDIA driver $($ComfyUI.MinDriver) or newer; this PC has $($Gpu.driver). Update the driver (nvidia.com/drivers), then run this again."
}

$os = Get-CimInstance Win32_OperatingSystem
$ramMB = [int]((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1MB)
$commitMB = [int]($os.TotalVirtualMemorySize / 1KB)
$setBytes = ($Set.Files | ForEach-Object { [long]$_.Size } | Measure-Object -Sum).Sum
$Status.ram_mb = $ramMB
$Status.commit_limit_mb = $commitMB
Say ('system memory: {0} MB of RAM; {1} MB with the page file' -f $ramMB, $commitMB)
Say ('model set: {0}, {1:N1} GB of files' -f $Set.About, ($setBytes / 1GB))
if ($ramMB -lt 32768) {
    Say 'note: under 32 GB of RAM. ComfyUI moves the parts of the model the card cannot hold into system memory, so the test picture (step 9) settles whether it fits.'
}

New-Item -ItemType Directory -Force -Path $Root | Out-Null
$drive = New-Object IO.DriveInfo([IO.Path]::GetPathRoot((Resolve-Path -LiteralPath $Root).Path))
$need = 2GB
$comfyDir = Join-Path $Root "comfyui\$($ComfyUI.Version)"
if (-not (Test-Path -LiteralPath (Join-Path $comfyDir 'apiary-installed'))) { $need += $ComfyUI.DiskGB * 1GB }
foreach ($m in $Set.Files) {
    $file = Join-Path $Root ('models\' + ($m.Path -replace '/', '\'))
    if (-not ((Test-Path -LiteralPath $file) -and (Get-Item -LiteralPath $file).Length -eq [long]$m.Size)) { $need += [long]$m.Size }
}
Say ('disk: {0:N1} GB free on {1}; this run needs about {2:N1} GB' -f ($drive.AvailableFreeSpace / 1GB), $drive.Name, ($need / 1GB))
if ($drive.AvailableFreeSpace -lt $need) {
    Fail ('not enough free disk on {0}: {1:N1} GB free, about {2:N1} GB needed. Free some, or run again with -Root on a drive with room.' -f $drive.Name, ($drive.AvailableFreeSpace / 1GB), ($need / 1GB))
}

foreach ($url in @('https://github.com', $Set.Hub)) {
    try {
        Invoke-WebRequest -Uri $url -Method Head -UseBasicParsing -TimeoutSec 20 | Out-Null
    } catch {
        if (-not $_.Exception.Response) { Fail "no HTTPS to ${url}: $($_.Exception.Message)" }
    }
    Say "HTTPS to ${url}: ok"
}
foreach ($tool in @('tar.exe', 'curl.exe')) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) { Fail "$tool is missing: it ships with Windows 10 (1803) and later" }
}

# ---------- 2. folders ----------

Step 2 'Folders and their access'
$Dirs = [ordered]@{
    ComfyUI  = Join-Path $Root 'comfyui'          # the pinned builds, read
    Models   = Join-Path $Root 'models'           # the model files, read
    Work     = Join-Path $Root 'comfyui-work'     # ComfyUI's input, output, temp, user: written
    HostSrc  = Join-Path $Root 'image-host'       # the image host's source, read
    HostData = Join-Path $Root 'image-host-data'  # its jobs and pictures: written
    Log      = Join-Path $Root 'log'              # both servers' logs: written
    Download = Join-Path $Root 'download'         # this script's downloads: administrators only
}
$System = 'S-1-5-18'; $Admins = 'S-1-5-32-544'; $LocalService = 'S-1-5-19'

# Exactly the given access, inherited by everything made inside, nothing inherited from above,
# owned by Administrators. Leaves alone a folder that already matches.
function Set-FolderAccess([string]$Path, [string[]]$Grants) {
    if (-not (Test-Path -LiteralPath $Path)) { New-Item -ItemType Directory -Path $Path | Out-Null }
    $names = @{ F = 'FullControl'; M = 'Modify, Synchronize'; RX = 'ReadAndExecute, Synchronize' }
    $want = @($Grants | ForEach-Object { $sid, $code = $_ -split '='; "${sid}:$($names[$code])" } | Sort-Object)
    $acl = Get-Acl -LiteralPath $Path
    $have = @($acl.Access | ForEach-Object {
            if ($_.AccessControlType -ne 'Allow' -or $_.IsInherited -or "$($_.InheritanceFlags)" -ne 'ContainerInherit, ObjectInherit' -or "$($_.PropagationFlags)" -ne 'None') {
                'other'
            } else {
                '{0}:{1}' -f $_.IdentityReference.Translate([Security.Principal.SecurityIdentifier]).Value, $_.FileSystemRights
            }
        } | Sort-Object)
    if ($acl.AreAccessRulesProtected -and $acl.GetOwner([Security.Principal.SecurityIdentifier]).Value -eq $Admins -and
        (($have -join '|') -eq ($want -join '|'))) { return }
    $grant = @($Grants | ForEach-Object { $sid, $code = $_ -split '='; "*${sid}:(OI)(CI)$code" })
    $r = Invoke-Native 'icacls.exe' (@($Path, '/inheritance:r', '/grant:r') + $grant + @('/Q'))
    if ($r.Code) { Fail "icacls could not set the access on ${Path}: $($r.Out)" }
    $r = Invoke-Native 'icacls.exe' @($Path, '/setowner', "*$Admins", '/Q')
    if ($r.Code) { Fail "icacls could not give $Path to Administrators: $($r.Out)" }
    Say "access set: $Path"
}
$read = @("$System=F", "$Admins=F", "$LocalService=RX")
$write = @("$System=F", "$Admins=F", "$LocalService=M")
Set-FolderAccess $Root $read
foreach ($k in 'ComfyUI', 'Models', 'HostSrc') { Set-FolderAccess $Dirs[$k] $read }
foreach ($k in 'Work', 'HostData', 'Log') { Set-FolderAccess $Dirs[$k] $write }
Set-FolderAccess $Dirs.Download @("$System=F", "$Admins=F")
# ComfyUI lists custom_nodes at its start and stops if it is missing; it makes the rest.
New-Item -ItemType Directory -Force -Path (Join-Path $Dirs.Work 'custom_nodes') | Out-Null
Say "folders under ${Root}: ok"

# ---------- 3. ComfyUI ----------

Step 3 "ComfyUI $($ComfyUI.Version), portable build"
$Python = Join-Path $comfyDir 'python_embeded\python.exe'
$changedComfy = $false
$marker = Join-Path $comfyDir 'apiary-installed'
if (Test-Path -LiteralPath $marker) {
    Say "already installed: $comfyDir"
} else {
    $archive = Join-Path $Dirs.Download (Split-Path -Leaf $ComfyUI.Url)
    $have = if (Test-Path -LiteralPath $archive) { (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant() } else { '' }
    if ($have -ne $ComfyUI.Sha256) {
        Say "downloading $($ComfyUI.Url)"
        # curl resumes what a stopped run left; a file that then fails its check is removed.
        $r = Invoke-Native 'curl.exe' @('--fail', '--location', '--silent', '--show-error', '--retry', '5', '--continue-at', '-', '--output', $archive, $ComfyUI.Url)
        if ($r.Code) { Fail "downloading ComfyUI failed (curl exit $($r.Code)): $($r.Out)" }
        $have = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($have -ne $ComfyUI.Sha256) {
            Remove-Item -LiteralPath $archive -Force
            Fail "the ComfyUI archive failed its check: sha256 $have, pinned $($ComfyUI.Sha256)"
        }
    }
    Say 'archive checked (sha256); unpacking'
    $partial = "$comfyDir.partial"
    if (Test-Path -LiteralPath $partial) { Remove-Item -LiteralPath $partial -Recurse -Force }
    New-Item -ItemType Directory -Path $partial | Out-Null
    $r = Invoke-Native 'tar.exe' @('-xf', $archive, '-C', $partial)
    if ($r.Code) { Fail "tar could not unpack ${archive}: $($r.Out)" }
    # The archive holds one folder, ComfyUI_windows_portable; the version folder is its inside.
    $top = Join-Path $partial 'ComfyUI_windows_portable'
    foreach ($file in @('python_embeded\python.exe', 'ComfyUI\main.py', 'ComfyUI\comfyui_version.py')) {
        if (-not (Test-Path -LiteralPath (Join-Path $top $file))) { Fail "the archive has no ComfyUI_windows_portable\$file" }
    }
    $said = Get-Content -LiteralPath (Join-Path $top 'ComfyUI\comfyui_version.py') -Raw
    $number = $ComfyUI.Version -replace '^v', ''
    if ($said -notmatch "__version__ = `"$([regex]::Escape($number))`"") { Fail "the archive is not ComfyUI $($ComfyUI.Version): $said" }
    Set-Content -LiteralPath (Join-Path $top 'apiary-installed') -Value $ComfyUI.Version -Encoding ASCII
    if (Test-Path -LiteralPath $comfyDir) { Remove-Item -LiteralPath $comfyDir -Recurse -Force }
    Move-Item -LiteralPath $top -Destination $comfyDir
    Remove-Item -LiteralPath $partial -Recurse -Force
    Remove-Item -LiteralPath $archive -Force
    $changedComfy = $true
    Say "installed: $comfyDir"
}

$check = @'
import sys, torch
ok = torch.cuda.is_available()
arch = "sm_%d%d" % torch.cuda.get_device_capability(0) if ok else "-"
print(torch.__version__, "CUDA", torch.version.cuda, torch.cuda.get_device_name(0) if ok else "no CUDA device", arch)
sys.exit(0 if ok and arch in torch.cuda.get_arch_list() else 1)
'@
$r = Invoke-Native $Python @('-s', '-') $check
if ($r.Code) { Fail "the build's PyTorch does not run on this card (exit $($r.Code)): $($r.Out)" }
Say "PyTorch sees the card: $($r.Out)"

# ---------- 4. the model ----------

Step 4 "The model: $($Set.About)"
$stage = Join-Path $Dirs.Download 'models-partial'
$fetch = @'
import sys
from huggingface_hub import hf_hub_download
repo, revision, path, stage = sys.argv[1:5]
print(hf_hub_download(repo, path, revision=revision, local_dir=stage))
'@
$env:HF_ENDPOINT = $Set.Hub
$env:HF_HOME = Join-Path $stage '.hf-home'
$env:HF_HUB_DISABLE_PROGRESS_BARS = '1'
$env:HF_HUB_DISABLE_TELEMETRY = '1'
$changedModels = $false
$names = @{}
foreach ($m in $Set.Files) {
    $rel = $m.Path -replace '/', '\'
    $file = Join-Path $Dirs.Models $rel
    $stamp = "$file.sha256"
    $sha = $m.Sha256.ToLowerInvariant()
    $names[$m.Role] = Split-Path -Leaf $file
    # <file>.sha256 beside it records the hash it was checked at, so a later run does not read
    # the file whole again.
    if ((Test-Path -LiteralPath $file) -and (Get-Item -LiteralPath $file).Length -eq [long]$m.Size -and
        (Test-Path -LiteralPath $stamp) -and (Get-Content -LiteralPath $stamp -Raw).Trim() -eq $sha) {
        Say "already here: $($m.Path)"
        continue
    }
    $parent = Split-Path -Parent $file
    if (-not (Test-Path -LiteralPath $parent)) { New-Item -ItemType Directory -Path $parent | Out-Null }
    if ((Test-Path -LiteralPath $file) -and (Get-Item -LiteralPath $file).Length -eq [long]$m.Size -and
        (Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash.ToLowerInvariant() -eq $sha) {
        Set-Content -LiteralPath $stamp -Value $sha -Encoding ASCII
        Say "checked: $($m.Path)"
        $changedModels = $true
        continue
    }
    Say ('downloading {0} ({1:N1} GB)' -f $m.Path, ($m.Size / 1GB))
    $r = Invoke-Native $Python @('-s', '-', $Set.Repo, $Set.Revision, $m.Path, $stage) $fetch
    if ($r.Code) { Fail "downloading $($m.Path) from $($Set.Hub) failed (exit $($r.Code)): $($r.Out)" }
    $got = Join-Path $stage $rel
    $size = (Get-Item -LiteralPath $got).Length
    $hash = (Get-FileHash -LiteralPath $got -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($size -ne [long]$m.Size -or $hash -ne $sha) {
        Remove-Item -LiteralPath $stage -Recurse -Force  # not resumed: a bad file fails the same way again
        Fail "$($m.Path) failed its check: $size bytes, sha256 $hash; pinned $($m.Size) bytes, sha256 $sha"
    }
    Move-Item -LiteralPath $got -Destination $file -Force
    $r = Invoke-Native 'icacls.exe' @($file, '/reset', '/Q')
    if ($r.Code) { Fail "icacls could not reset the access on ${file}: $($r.Out)" }
    Set-Content -LiteralPath $stamp -Value $sha -Encoding ASCII
    Say "downloaded and checked: $($m.Path)"
    $changedModels = $true
}
if (Test-Path -LiteralPath $stage) { Remove-Item -LiteralPath $stage -Recurse -Force }
$others = @(Get-ChildItem -LiteralPath $Dirs.Models -File -Recurse | Where-Object { $_.Name -notlike '*.sha256' } |
        Where-Object { $n = $_.FullName; -not ($Set.Files | Where-Object { (Join-Path $Dirs.Models ($_.Path -replace '/', '\')) -eq $n }) })
if ($others) { Say "note: other files in $($Dirs.Models), left alone: $(($others | ForEach-Object { $_.Name }) -join ', ')" }

# ---------- 5. the image host ----------

Step 5 'The image host'
$src = Split-Path -Parent $PSScriptRoot
$want = @('image_host.py', 'backends\__init__.py', 'backends\comfyui_backend.py', 'backends\fake_backend.py')
foreach ($rel in $want) {
    if (-not (Test-Path -LiteralPath (Join-Path $src $rel))) {
        Fail "no $rel beside this script: run it from the image-host folder of Apiary's source (image-host\setup\setup-windows.ps1)"
    }
}
$changedHost = $false
foreach ($rel in $want) {
    $from = Join-Path $src $rel
    $to = Join-Path $Dirs.HostSrc $rel
    $same = (Test-Path -LiteralPath $to) -and
        (Get-FileHash -LiteralPath $from -Algorithm SHA256).Hash -eq (Get-FileHash -LiteralPath $to -Algorithm SHA256).Hash
    if (-not $same) {
        New-Item -ItemType Directory -Force -Path (Split-Path -Parent $to) | Out-Null
        Copy-Item -LiteralPath $from -Destination $to -Force
        $changedHost = $true
        Say "copied: $rel"
    }
}
$keep = @($want | ForEach-Object { Join-Path $Dirs.HostSrc $_ })
Get-ChildItem -LiteralPath $Dirs.HostSrc -File -Recurse | Where-Object { $keep -notcontains $_.FullName } | ForEach-Object {
    Remove-Item -LiteralPath $_.FullName -Force
    $changedHost = $true
    Say "removed: $($_.FullName)"
}
if (-not $changedHost) { Say "already current: $($Dirs.HostSrc)" }

# ---------- 6. the tasks ----------

Step 6 'The servers start at boot, as Local Service, on 127.0.0.1'

# A file written only when its content changes: whether it changed.
function Set-TextFile([string]$Path, [string[]]$Lines) {
    $text = ($Lines -join "`r`n") + "`r`n"
    if ((Test-Path -LiteralPath $Path) -and (Get-Content -LiteralPath $Path -Raw) -eq $text) { return $false }
    [IO.File]::WriteAllText($Path, $text, [Text.Encoding]::ASCII)
    return $true
}

# ComfyUI picks bf16 for this model on a card that has it; one without (compute capability
# under 8.0) would get fp32, twice the memory, so it is told fp16.
$extra = @()
if ([version]$Gpu.compute_cap -lt [version]'8.0') { $extra += '--fp16-unet' }
if ($ComfyUIArgs.Trim()) { $extra += $ComfyUIArgs.Trim() }
$comfyCmd = Join-Path $Root 'serve-comfyui.cmd'
$hostCmd = Join-Path $Root 'serve-image-host.cmd'
$log = $Dirs.Log
$serve = "python_embeded\python.exe -s -u ComfyUI\main.py --windows-standalone-build --listen 127.0.0.1 --port $ComfyUIPort --disable-auto-launch --base-directory `"$($Dirs.Work)`" --models-directory `"$($Dirs.Models)`""
if ($extra) { $serve += ' ' + ($extra -join ' ') }
$serve += " > `"$log\comfyui.log`" 2>&1"
$changedComfy = (Set-TextFile $comfyCmd @(
        '@echo off',
        'rem Written by setup-windows.ps1. Task \Apiary\comfyui runs this at boot as Local Service.',
        'rem 127.0.0.1 only: the image host is its one client.',
        "cd /d `"$comfyDir`"",
        "if exist `"$log\comfyui.log`" move /y `"$log\comfyui.log`" `"$log\comfyui-previous.log`" >nul",
        $serve
    )) -or $changedComfy
$hostLines = @(
    '@echo off',
    'rem Written by setup-windows.ps1. Task \Apiary\image-host runs this at boot as Local Service,',
    'rem with ComfyUI''s Python. 127.0.0.1 only: the machine connector is its one client.',
    'set "IMAGE_HOST_BACKEND=comfyui"',
    'set "IMAGE_HOST_BIND=127.0.0.1"',
    "set `"IMAGE_HOST_PORT=$HostPort`"",
    "set `"IMAGE_HOST_DATA=$($Dirs.HostData)`"",
    "set `"COMFYUI_URL=http://127.0.0.1:$ComfyUIPort`"",
    "set `"COMFYUI_MODELS=$($Dirs.Models)`"",
    "set `"COMFYUI_UNET=$($names['unet'])`"",
    "set `"COMFYUI_CLIP=$($names['clip'])`"",
    "set `"COMFYUI_VAE=$($names['vae'])`""
)
if ($CardOtherMB -gt 0) { $hostLines += "set `"CARD_OTHER_MB=$CardOtherMB`"" }
$hostLines += @(
    "cd /d `"$($Dirs.HostSrc)`"",
    "if exist `"$log\image-host.log`" move /y `"$log\image-host.log`" `"$log\image-host-previous.log`" >nul",
    "`"$Python`" -s -u `"$($Dirs.HostSrc)\image_host.py`" > `"$log\image-host.log`" 2>&1"
)
$changedHost = (Set-TextFile $hostCmd $hostLines) -or $changedHost -or $changedModels
$changedComfy = $changedComfy -or $changedModels

# A task is replaced whole when its definition changes, and left alone otherwise: the
# fingerprint of what defines it rides in its description.
function Set-BootTask([string]$Name, [string]$Cmd, [string]$About) {
    $action = New-ScheduledTaskAction -Execute 'cmd.exe' -Argument ('/c "{0}"' -f $Cmd)
    $trigger = New-ScheduledTaskTrigger -AtStartup
    $principal = New-ScheduledTaskPrincipal -UserId 'LOCAL SERVICE' -LogonType ServiceAccount
    # No time limit, normal priority (a task's default, 7, also lowers its disk priority, which
    # slows loading a model), one instance, and no restarts: a server that stops stays
    # stopped, and its log says why.
    $settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -Priority 5 -MultipleInstances IgnoreNew -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
    $definition = @($action.Execute, $action.Arguments, $trigger.CimClass.CimClassName, $principal.UserId, $principal.LogonType,
        $settings.ExecutionTimeLimit, $settings.Priority, $settings.MultipleInstances, $settings.DisallowStartIfOnBatteries,
        $settings.StopIfGoingOnBatteries) -join '|'
    $hash = [Security.Cryptography.SHA256]::Create().ComputeHash([Text.Encoding]::UTF8.GetBytes($definition))
    $description = '{0}. Written by setup-windows.ps1; definition {1}.' -f $About, (($hash[0..7] | ForEach-Object { $_.ToString('x2') }) -join '')
    $task = Get-ScheduledTask -TaskPath '\Apiary\' -TaskName $Name -ErrorAction SilentlyContinue
    if ($task -and $task.Description -eq $description) { return $false }
    Register-ScheduledTask -TaskPath '\Apiary\' -TaskName $Name -Description $description -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
    Say "task registered: \Apiary\$Name"
    return $true
}
$changedComfy = (Set-BootTask 'comfyui' $comfyCmd 'ComfyUI, on 127.0.0.1 for the image host') -or $changedComfy
$changedHost = (Set-BootTask 'image-host' $hostCmd 'The image host, on 127.0.0.1 for the machine connector') -or $changedHost
Say 'no firewall rule is made: both listen on 127.0.0.1, and the connector dials out'

# ---------- 7. start and check ----------

Step 7 'Start the servers and check them'

# The server's python.exe processes: both servers are the one python.exe, told apart by a
# piece of their command line.
function Get-Server([string]$Match) {
    @(Get-CimInstance -ClassName Win32_Process -Filter "Name = 'python.exe'" | Where-Object {
            $_.ExecutablePath -and $_.ExecutablePath.StartsWith("$($Dirs.ComfyUI)\", [StringComparison]::OrdinalIgnoreCase) -and
            $_.CommandLine -and $_.CommandLine.Contains($Match) })
}

function Restart-Server([string]$Task, [string]$Match, [string]$Url, [int]$Seconds, [string]$Log) {
    Stop-ScheduledTask -TaskPath '\Apiary\' -TaskName $Task
    # The task ends its cmd.exe; its Python is ended here, from any version folder.
    Get-Server $Match | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
    $deadline = (Get-Date).AddSeconds(30)
    while ((Get-Server $Match) -and (Get-Date) -lt $deadline) { Start-Sleep -Milliseconds 500 }
    if (Get-Server $Match) { Fail "the old $Task did not stop" }
    Start-ScheduledTask -TaskPath '\Apiary\' -TaskName $Task
    $deadline = (Get-Date).AddSeconds($Seconds)
    do {
        Start-Sleep -Seconds 2
        $ok = $false
        try { $ok = (Invoke-WebRequest -UseBasicParsing -Uri $Url -TimeoutSec 5).StatusCode -eq 200 } catch { }
    } until ($ok -or (Get-Date) -gt $deadline)
    if (-not $ok -or -not @(Get-Server $Match | Where-Object { $_.ExecutablePath -eq $Python })) {
        $tail = Get-Content -LiteralPath $Log -Tail 20 -ErrorAction SilentlyContinue
        Fail "$Task did not answer $Url from $Python within $Seconds s. Its log ($Log) ends:`n$($tail -join "`n")"
    }
    Say "started: \Apiary\$Task"
}

$comfyUrl = "http://127.0.0.1:$ComfyUIPort"
$hostUrl = "http://127.0.0.1:$HostPort"
$comfyLog = Join-Path $log 'comfyui.log'
$hostLog = Join-Path $log 'image-host.log'
if ($changedComfy -or -not (Get-Server 'ComfyUI\main.py')) {
    # The image host follows it: its websocket reconnects, and its card reader finds ComfyUI
    # by its port at every reading.
    Restart-Server 'comfyui' 'ComfyUI\main.py' "$comfyUrl/system_stats" 300 $comfyLog
}
if ($changedHost -or -not (Get-Server 'image_host.py')) {
    Restart-Server 'image-host' 'image_host.py' "$hostUrl/health" 60 $hostLog
}

$stats = Get-Json "$comfyUrl/system_stats"
$number = $ComfyUI.Version -replace '^v', ''
if ($stats.system.comfyui_version -ne $number) { Fail "ComfyUI answers as $($stats.system.comfyui_version), not $number" }
if (@($stats.devices | ForEach-Object { $_.type }) -notcontains 'cuda') { Fail "ComfyUI does not draw on the card: its devices are $(@($stats.devices | ForEach-Object { $_.name }) -join ', ')" }
$Status.comfyui_version = $number
Say "ComfyUI $number answers on $comfyUrl, on the card"

$open = @(Get-NetTCPConnection -State Listen -LocalPort $ComfyUIPort, $HostPort -ErrorAction SilentlyContinue |
        Where-Object { @('127.0.0.1', '::1') -notcontains $_.LocalAddress })
if ($open) { Fail "a server listens beyond this computer: $(($open | ForEach-Object { "$($_.LocalAddress):$($_.LocalPort)" }) -join ', ')" }
Say "both listen on 127.0.0.1 only (ports $ComfyUIPort and $HostPort)"

# The host's card reader takes its first reading a moment after it starts.
$deadline = (Get-Date).AddSeconds(60)
do {
    $health = Get-Json "$hostUrl/health"
    $readable = $health.card -and -not $health.card.error -and $null -ne $health.card.others_mb
    if (-not $readable) { Start-Sleep -Seconds 2 }
} until ($readable -or (Get-Date) -gt $deadline)
if (-not $health.ok) { Fail "the image host can't draw: $($health.problem)" }
if (-not $readable) { Fail "the image host can't read the card: $($health.card.error)" }
Say "image host answers on $hostUrl as $($health.host), model $($health.model); other programs hold $($health.card.others_mb) MB of the card"

# ---------- 8. digests ----------

Step 8 "The model's identity (the image host hashes its files)"
$deadline = (Get-Date).AddMinutes(20)
$said = Get-Date
while (-not $health.digests -and (Get-Date) -lt $deadline) {
    if (((Get-Date) - $said).TotalSeconds -ge 60) { Say 'still hashing...'; $said = Get-Date }
    Start-Sleep -Seconds 5
    $health = Get-Json "$hostUrl/health"
}
if (-not $health.digests) {
    $tail = Get-Content -LiteralPath $hostLog -Tail 20 -ErrorAction SilentlyContinue
    Fail "the image host has no digests after 20 minutes; its log ends:`n$($tail -join "`n")"
}
$files = @($health.digests.files.PSObject.Properties)
if ($files.Count -ne $Set.Files.Count) { Fail "the image host hashed $($files.Count) files; the model set has $($Set.Files.Count)" }
foreach ($m in $Set.Files) {
    $leaf = Split-Path -Leaf ($m.Path -replace '/', '\')
    if ($health.digests.files.$leaf -ne $m.Sha256.ToLowerInvariant()) { Fail "the image host's digest of $leaf is $($health.digests.files.$leaf), not the pinned $($m.Sha256)" }
}
$Status.model = $health.model
$Status.workflow = $health.digests.workflow
Say "files and workflow hashed; the files match their pins"

# ---------- 9. the test picture ----------

Step 9 'A test picture (this is the real test of the card and memory)'
if ($health.busy) {
    Fail ("another program is using the card: $($health.busy). Close it and run this again; if that is the desktop at rest, " +
        "run again with -CardOtherMB $([int]$health.card.others_mb + 1024).")
}

function Get-CardUsedMB {
    $r = Invoke-Native $smi @('--query-gpu=memory.used', '--format=csv,noheader,nounits')
    if ($r.Code) { return $null }
    [int](($r.Out -split "`r?`n")[0].Trim())
}

$oom = 'out of memory|OutOfMemory|MemoryError|paging file is too small|not enough memory|Unable to allocate|DefaultCPUAllocator|CUBLAS_STATUS_ALLOC_FAILED'
function Fail-Memory([string]$evidence, $peaks) {
    $Status.first_draw = $peaks
    Finish 3 ("THE MODEL DOES NOT FIT THIS COMPUTER. $evidence`n" +
        ('The card has {0} MB, the system {1} MB of RAM ({2} MB with the page file); the model''s files are {3:N1} GB.' -f
            $Gpu.memory_mb, $ramMB, $commitMB, ($setBytes / 1GB)) + "`n" +
        "Nothing was removed: ComfyUI, the model and the image host stay installed, and the servers stay up, idle.`n" +
        "What can change it: a model set with smaller files (another entry in this script's `$ModelSets), a larger page file, or more RAM.")
}

$base = Get-CardUsedMB
$peak = [ordered]@{ quality = $TestPicture.quality; size = $TestPicture.size; card_before_mb = $base; peak_card_mb = $base
    peak_comfyui_card_mb = $null; peak_system_ram_used_mb = $null; peak_comfyui_ram_mb = $null; ram_mb = $ramMB }
$comfyPid = $health.card.comfyui_pid

function Sample-Memory {
    $used = Get-CardUsedMB
    if ($null -ne $used -and $used -gt $peak.peak_card_mb) { $peak.peak_card_mb = $used }
    try {
        $h = Get-Json "$hostUrl/health" 5
        if ($h.card.comfyui_mb -and $h.card.comfyui_mb -gt $peak.peak_comfyui_card_mb) { $peak.peak_comfyui_card_mb = [int]$h.card.comfyui_mb }
    } catch { }
    $o = Get-CimInstance Win32_OperatingSystem
    $ramUsed = [int](($o.TotalVisibleMemorySize - $o.FreePhysicalMemory) / 1KB)
    if ($ramUsed -gt $peak.peak_system_ram_used_mb) { $peak.peak_system_ram_used_mb = $ramUsed }
    $p = Get-Process -Id $comfyPid -ErrorAction SilentlyContinue
    if ($p) { $peak.peak_comfyui_ram_mb = [int]($p.PeakWorkingSet64 / 1MB) }
}

$started = Get-Date
$task = Invoke-RestMethod -Method Post -Uri "$hostUrl/v1/tasks/generations" -ContentType 'application/json' -Body ($TestPicture | ConvertTo-Json -Compress) -UseBasicParsing
Say "job $($task.id): $($TestPicture.size), quality $($TestPicture.quality)"
$deadline = $started.AddMinutes($DrawTimeoutMinutes)
$throttled = $null
$said = Get-Date
# Polled every 2 s: a job nobody polls for 6 s counts as abandoned (API.md, Jobs).
while ($true) {
    Start-Sleep -Seconds 2
    $task = Get-Json "$hostUrl/v1/tasks/$($task.id)"
    Sample-Memory
    if ($task.status -eq 'SUCCEEDED' -or $task.status -eq 'FAILED') { break }
    if ($task.status -eq 'THROTTLED') {
        if (-not $throttled) { $throttled = Get-Date }
        if (((Get-Date) - $throttled).TotalSeconds -gt 60) {
            Fail ("the job waits for the card: $($task.card). Close the program using it and run this again; if that is the desktop at rest, " +
                "run again with -CardOtherMB $([int]$health.card.others_mb + 1024).")
        }
    } else { $throttled = $null }
    if (-not (Get-Server 'ComfyUI\main.py')) {
        $tail = Get-Content -LiteralPath $comfyLog -Tail 30 -ErrorAction SilentlyContinue
        $hit = @($tail | Where-Object { $_ -match $oom })
        if ($hit) { Fail-Memory "ComfyUI stopped while it drew: $($hit[-1])" $peak }
        Fail "ComfyUI stopped while it drew. Its log ($comfyLog) ends:`n$($tail -join "`n")"
    }
    if ((Get-Date) -gt $deadline) {
        try { Invoke-RestMethod -Method Post -Uri "$comfyUrl/interrupt" -ContentType 'application/json' -Body '{}' -UseBasicParsing | Out-Null } catch { }
        $Status.first_draw = $peak
        Fail ("the test picture did not finish in $DrawTimeoutMinutes minutes (it was told to stop). System RAM in use peaked at " +
            "$($peak.peak_system_ram_used_mb) of $ramMB MB: near the top, the system is paging, and the model does not fit well.")
    }
    if (((Get-Date) - $said).TotalSeconds -ge 15) {
        $where = if ($task.status -eq 'RUNNING') { "$($task.phase), step $($task.step) of $($task.steps)" } else { "$($task.status), waiting for $($task.waiting_for)" }
        Say ('{0:N0} s: {1}' -f ((Get-Date) - $started).TotalSeconds, $where)
        $said = Get-Date
    }
}
if ($task.status -eq 'FAILED') {
    $tail = Get-Content -LiteralPath $comfyLog -Tail 40 -ErrorAction SilentlyContinue
    $hit = @(@($task.failure) + $tail | Where-Object { $_ -match $oom })
    if ($hit) { Fail-Memory "The test picture failed: $($hit[-1])" $peak }
    $Status.first_draw = $peak
    Fail "the test picture failed ($($task.failureCode)): $($task.failure). ComfyUI's log ($comfyLog) ends:`n$($tail -join "`n")"
}
$picture = Join-Path $Root 'first-picture.png'
Invoke-WebRequest -Uri "$hostUrl/v1/tasks/$($task.id)/output" -OutFile $picture -UseBasicParsing -TimeoutSec 60
$wall = [math]::Round(((Get-Date) - $started).TotalSeconds, 1)
$peak.status = 'drawn'
$peak.wall_s = $wall
$peak.load_s = $task.result.timings.load_s
$peak.run_s = $task.result.timings.run_s
$peak.picture = $picture
$Status.first_draw = $peak
Say "drawn in $wall s (loading the model $($peak.load_s) s, drawing $($peak.run_s) s): $picture"
Say ('card memory: {0} MB in use at the peak, of {1} MB ({2} MB before; ComfyUI''s own peak {3} MB)' -f $peak.peak_card_mb, $Gpu.memory_mb, $base, $peak.peak_comfyui_card_mb)
Say ('system memory: {0} MB in use at the peak, of {1} MB (ComfyUI''s own peak {2} MB)' -f $peak.peak_system_ram_used_mb, $ramMB, $peak.peak_comfyui_ram_mb)
Finish 0 $null
