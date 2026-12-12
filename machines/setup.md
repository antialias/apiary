# Setting up an Apiary machine that draws pictures

This file is written for a coding agent (any harness, any model) running on the computer that
is to become the machine, with the member who owns it at hand. Carry it out from top to bottom.

The result: the computer runs the **image host** (ComfyUI with Qwen-Image-2.1, on 127.0.0.1
only) and the **machine connector**, `apiary-machine`, which tells Apiary what the computer
serves and keeps a few outbound connections open so Apiary can send it work. No port is
opened, and no firewall rule is made.

Windows 10 or 11 on x64, with an NVIDIA card, is the path written here. The connector also runs
on macOS and Linux; where its steps differ there, each step says so. The image host's setup
script is Windows only.

## Rules for the agent

- Run every command as written, and compare what it prints with **Expect**. A line in
  `<angle brackets>` stands for a value that differs on each computer; `…` is any text.
- When the output differs from Expect, stop. Report the step, the command and its output, and
  print the status block (the end of this file) with `"ok": false`. Do not work around a failed
  check.
- Steps marked **member** need the person who owns the computer: ask them, and wait.
- Before step 2 the graphics card and most of the system memory must be free: the test picture
  needs them, and the setup script stops if another program holds the card. If you, the agent,
  run on a model served from this computer (Ollama, LM Studio, llama.cpp and the like), you are
  that program: stop now, and ask the member to start this session again on a hosted model.
  Ask the member to close games and other local model servers before step 2.
- Two kinds of PowerShell window are used: **elevated** (Run as administrator) for step 2 only,
  and the member's own **ordinary** one for everything else. The connector runs as the member,
  never as an administrator.
- Never print, copy or send the contents of the connector's folder (`%APPDATA%\apiary-machine`):
  it holds the machine's sign-in.
- Choose the machine's name once, with the member: short, lower case, no spaces (`desktop`, say).
  It is written `<name>` below.

## 1. Prerequisites

In an ordinary PowerShell:

```powershell
nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader
Get-PSDrive -PSProvider FileSystem | Select-Object Name, @{n='FreeGB';e={[int]($_.Free/1GB)}}
(Invoke-WebRequest -UseBasicParsing -Method Head https://github.com).StatusCode
[Environment]::Is64BitOperatingSystem; $env:PROCESSOR_ARCHITECTURE
```

**Expect:**

- One line per card: `<card name>, <driver>, <memory> MiB`. The driver is 580.88 or newer.
- A drive with at least 40 GB free. The model's files are about 17 GB, and ComfyUI about 10 GB.
- `200`.
- `True` and `AMD64`.

If `nvidia-smi` is not found, or the driver is older, the member installs the current driver
from nvidia.com/drivers first. On `ARM64`, stop: ComfyUI's portable build is x64 only.

Also note the system memory, `[int]((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory/1GB)`.
With under 32 GB of RAM the model may not fit: step 2's test picture decides it.

## 2. The backend: the image host (elevated)

Download Apiary's source at its newest commit, in an ordinary PowerShell:

```powershell
$sha = (Invoke-RestMethod https://api.github.com/repos/antialias/apiary/commits/main).sha
$dir = Join-Path $env:USERPROFILE 'apiary-source'
New-Item -ItemType Directory -Force $dir | Out-Null
Invoke-WebRequest -UseBasicParsing "https://github.com/antialias/apiary/archive/$sha.zip" -OutFile "$dir\apiary-$sha.zip"
Expand-Archive -Force "$dir\apiary-$sha.zip" $dir
Test-Path "$dir\apiary-$sha\image-host\setup\setup-windows.ps1"
$sha
```

**Expect:** `True`, then the 40-character commit. Record it for the status block.

Then open an **elevated** PowerShell (member: approve the administrator prompt) and run the
setup script from that folder, putting the commit in place of `<sha>`:

```powershell
cd "$env:USERPROFILE\apiary-source\apiary-<sha>\image-host"
powershell -NoProfile -ExecutionPolicy Bypass -File .\setup\setup-windows.ps1
```

`$env:USERPROFILE` in an elevated window is still the member's folder when the member is an
administrator; if the administrator is another account, use the full path of the folder above.

It takes from minutes to over an hour (it downloads about 25 GB), and it is safe to run again:
a second run checks what is there and keeps it. It prints nine steps, `[1/9]` to `[9/9]`, and
ends with a line `IMAGE-HOST-SETUP {…}`.

**Expect:** exit code 0 (`$LASTEXITCODE`), and in the last line `"ok":true`, `"model":"qwen-image-2.1"`
and a `first_draw` with `"status":"drawn"`, its `wall_s` (seconds for the test picture, the
model's first load included), `peak_card_mb` (the card's memory in use at its peak) and
`peak_system_ram_used_mb` (the system's). Record that line for the status block. The test
picture is in `%ProgramData%\ApiaryImageHost\first-picture.png`; the member may look at it.

**If it exits 3,** the model does not fit this computer: the text above the last line says what
ran out (the card, or system memory and the page file) and what could change it. Nothing was
removed. Stop here and report it with the status block: this computer cannot serve this model
as it stands, and the next steps would only make a machine that serves nothing.

**If it exits 1,** the text above the last line says what failed and at which step. A failure
of the network or the disk can be fixed and the script run again; report anything else.

Check the image host from an ordinary PowerShell:

```powershell
$h = Invoke-RestMethod http://127.0.0.1:8190/health; $h.ok; $h.model; [bool]$h.digests; $h.busy
```

**Expect:** `True`, `qwen-image-2.1`, `True`, and an empty line (not busy).

Both servers start at every boot, before anyone logs on, as Windows' Local Service account:
the tasks `\Apiary\comfyui` and `\Apiary\image-host`. Their logs are in
`%ProgramData%\ApiaryImageHost\log`. After a restart of Windows, the image host takes some
minutes to hash the model's files again before it serves.

## 3. The connector

In an ordinary PowerShell, download the connector and check it against the release's
`SHA256SUMS` (on Arm64 Windows the asset is `windows-arm64`, but the image host needs x64):

```powershell
$v = '0.1.1'; $asset = "apiary-machine-$v-windows-amd64.exe"
$base = "https://github.com/antialias/apiary/releases/download/apiary-machine-v$v"
$dir = Join-Path $env:USERPROFILE 'apiary-machine'
New-Item -ItemType Directory -Force $dir | Out-Null
Invoke-WebRequest -UseBasicParsing "$base/$asset" -OutFile "$dir\apiary-machine.exe"
$want = ((Invoke-WebRequest -UseBasicParsing "$base/SHA256SUMS").Content -split "`n" | Where-Object { $_ -match " $([regex]::Escape($asset))$" }) -split '\s+' | Select-Object -First 1
(Get-FileHash "$dir\apiary-machine.exe" -Algorithm SHA256).Hash.ToLower() -eq $want
cd $dir
.\apiary-machine.exe version
```

**Expect:** `True`, then `apiary-machine 0.1.1 windows/amd64`.

Every command below runs from that folder as `.\apiary-machine.exe`. Version 0.1.1 is the one
this file was written against; a newer release's commands are the same unless its notes say
otherwise.

**macOS and Linux:** the assets are `apiary-machine-0.1.1-darwin-arm64`,
`apiary-machine-0.1.1-linux-amd64` and `apiary-machine-0.1.1-linux-arm64`. Download with
`curl -fLO`, check with `shasum -a 256` (macOS) or `sha256sum` (Linux) against the same
`SHA256SUMS`, `chmod +x` it, and run it as `./apiary-machine-0.1.1-<platform>` wherever this
file says `.\apiary-machine.exe`. `version` prints `darwin/arm64`, `linux/amd64` or
`linux/arm64`.

## 4. Enrol (member)

```powershell
.\apiary-machine.exe enrol --name <name>
```

**Expect:**

```
Approve machine "<name>" from a browser where you are signed in to Apiary:

  open   https://apiary.wtf/devices
  enter  <code>

Waiting for approval; the code expires in <n> minutes. Ctrl-C to stop.
```

The `<code>` is 8 characters. Give the member the address and the code; they sign in to Apiary
in any browser, open the address, enter the code and approve the machine. The command waits.
Then:

**Expect:** `enrolled: <name> (dev_<…>) in <tenant>`, where `<tenant>` is the member's Apiary
(`ten_<…>`) or the words `your Apiary`.

If it prints a line starting `note: Apiary signed this device in as a client, not a machine`,
stop and report it: Apiary cannot attach this machine yet.

If it prints `a connector is running on this machine: stop it first (…)`, the computer was
enrolled before: report it, and do not enrol again unless the member asks.

## 5. Discover

```powershell
.\apiary-machine.exe discover
```

**Expect** (the other backends it looks for, which are not running, print an error line each,
`<kind> <address>: <error>`; that is normal):

```
image-host 127.0.0.1:8190
  qwen-image-2.1-<12 hex>
    model      qwen-image-2.1
    manifest   sha256:<…>
    component  <file> sha256:<…>
    component  <file> sha256:<…>
    component  <file> sha256:<…>
    workflow   sha256:<…>
    serves     images: sides 256 to 2048 px in steps of 32, at most 4194304 px; up to 10 images in an edit; quality auto, low, medium, high
1 model with an id; 0 serve nothing
```

The three `component` lines are the model's files, `qwen_image_2.1_int8_convrot.safetensors`,
`qwen3vl_8b_int8_convrot.safetensors` and `qwen_image_2.1_vae_bf16.safetensors`. If the first
line reads `image-host 127.0.0.1:8190: busy: <reason>`, another program holds the card; that is
fine for now (step 11). Record the model id (`qwen-image-2.1-<12 hex>`). If the model's line reads
`qwen-image-2.1  serves nothing: no digest (…)`, the image host is still hashing its files
(after a restart of Windows): wait two minutes, and run `discover` again.

## 6. Run once in the foreground

```powershell
.\apiary-machine.exe run
```

**Expect,** among its first lines (each log line starts with the time):

```
apiary-machine 0.1.1 windows/amd64, machine <name> (dev_<…>), to switch.apiary.wtf
declared 1 model: qwen-image-2.1-<12 hex>
attached switch.apiary.wtf as <name>; 1 model; 2 connections; idle
```

When the `attached` line has printed, stop it with Ctrl-C. If instead it repeats a line starting
`attach:`, stop it and report that line: `the proxy does not serve machines yet (HTTP 404)` and
`the proxy refused this machine (HTTP 403 …)` are Apiary's side, not this computer's.

## 7. Install as a service

```powershell
.\apiary-machine.exe service install
.\apiary-machine.exe status
```

**Expect:** `installed: a scheduled task 'apiary-machine' at logon, started now`, then, once it
has attached (run `status` again after 10 seconds if the first line says `not attached`):

```
service: running; attached; busy: no; served: 0; token: refreshed <YYYY-MM-DD HH:MM>; sign-in lapses <YYYY-MM-DD> if off
machine: <name> (dev_<…>) in <tenant>; 1 model declared
offered: <yes, no, or unknown (the proxy has not said)>
rules: hours always; gpu-busy-mb 2000; slots 1; paused: no
```

The task runs as the member, at the member's logon, so the machine serves while the member is
logged on (the image host itself runs from boot). `service install` copies the program into its
own folder; the downloaded copy can stay or go.

**macOS:** `installed: launchd agent wtf.apiary.machine at login, started now`.
**Linux:** `installed: user unit apiary-machine.service, enabled and started`, and the hint
`loginctl enable-linger` for serving while the member is logged out; run it only if the member
wants that.

## 8. Refresh

```powershell
.\apiary-machine.exe service restart
.\apiary-machine.exe status
```

**Expect:** `restarted: it refreshes its sign-in as it starts`, then a `status` whose first line
still says `attached` (wait 10 seconds if not yet), with a `token: refreshed` time no earlier
than step 7's.

## 9. Offer to the pool (member)

Offering the machine to other members is the member's choice, made signed in at
https://apiary.wtf/sources: the machine's row there has a switch, **Offer to the pool**. The
connector has no command for it. Ask the member whether to offer it, and if yes, to turn the
switch on. Other members then see the machine's name, that it is the member's, its card and
whether it is busy, and their requests in classes that take the pool can reach it.

```powershell
.\apiary-machine.exe status
```

**Expect:** `offered: yes` if the member offered it, `offered: no` if not. `unknown` means the
proxy has not said yet; run it again in a minute.

## 10. First job

Nothing to run: a job comes when a request for this model reaches the machine, the member's
own or, when offered, another member's.

```powershell
.\apiary-machine.exe status
```

**Expect:** the first line's `served:` is 1 or more once a job has come. While one runs, `busy`
reads the job's state and the image host's log shows it. Each job served for another member
leaves a receipt the member sees at https://apiary.wtf/pool. If no job has come by the end of
the session, record `served` as it stands; that is not a failure.

## 11. Busy rules (member)

The member comes first: the machine takes no new job while another program uses the card,
while paused, or outside its hours. Ask the member which hours it may serve (by default,
always), then set them, for example 22:00 to 08:00:

```powershell
.\apiary-machine.exe config --hours 22-08
.\apiary-machine.exe pause
.\apiary-machine.exe status
.\apiary-machine.exe resume
```

**Expect:**

- `config` prints the settings, including `hours: 22-08` and
  `backend image-host: http://127.0.0.1:8190`. `--hours always` serves at all hours again.
- `pause`: `paused: the machine takes no new job until 'apiary-machine resume'; a job already running finishes`
- `status`: its first line says `busy: <reason>`, and its `rules:` line `hours 22-08` and `paused: yes`.
- `resume`: `resumed: the machine serves again, within its hours and while its card is free`

The connector reads these settings again as it runs; nothing needs a restart. For a picture
machine, "another program uses the card" is the image host's own test: it counts the card busy
when programs other than ComfyUI hold more than a set amount of its memory (`CARD_OTHER_MB`,
which the setup script's `-CardOtherMB` sets). If `status` says busy while the desktop is idle,
run step 2's script again with `-CardOtherMB <the idle amount + 1024>`; the idle amount is
`(Invoke-RestMethod http://127.0.0.1:8190/health).card.others_mb`.

## Undoing it

- The connector: `.\apiary-machine.exe service remove`, which prints
  `removed: the connector no longer starts at logon; the machine stays enrolled (revoke it at https://apiary.wtf/devices)`.
  The member revokes it there.
- The image host: its README (`image-host/README.md`, *Setting up a Windows PC*) says how.

## Status block

End by printing one line, `APIARY-MACHINE-SETUP ` followed by this JSON on one line, filled in.
Use `null` for what was not reached.

```json
{
  "ok": true,
  "failed_step": null,
  "problem": null,
  "apiary_commit": "<sha from step 2>",
  "card": "<name>, <memory MiB>, driver <version>",
  "system_ram_gb": 0,
  "image_host": {
    "exit": 0,
    "model": "qwen-image-2.1",
    "first_draw": { "status": "drawn", "wall_s": 0, "peak_card_mb": 0, "peak_system_ram_used_mb": 0 }
  },
  "connector_version": "0.1.1 windows/amd64",
  "machine": "<name>",
  "device_id": "dev_<…>",
  "model_id": "qwen-image-2.1-<12 hex>",
  "attached": true,
  "service_installed": true,
  "offered": "yes | no | unknown",
  "served": 0,
  "rules": "hours always; gpu-busy-mb 2000; slots 1; paused: no"
}
```

`ok` is true only when steps 1 to 8 all met their Expect. A machine whose model does not fit
(step 2, exit 3) is `"ok": false`, `"failed_step": 2`, with `image_host.exit` 3 and its
`first_draw` as the script reported it.
