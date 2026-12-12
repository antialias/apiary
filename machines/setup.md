# Setting up an Apiary machine

This file is written for a coding agent (any harness, any model) running on the computer that
is to become the machine, with the member who owns it at hand. Carry it out from top to bottom.

The member decides what the machine serves. The **machine connector**, `apiary-machine`, serves
models from model servers on this computer: llama.cpp's `llama-server`, Ollama and LM Studio for
chat, and Apiary's **image host** (ComfyUI with Qwen-Image-2.1) for pictures. It serves only the
models the member names, tells Apiary what they are, and keeps a few outbound connections open
so Apiary can send it work. No port is opened, and no firewall rule is made.

The connector runs on Windows, macOS and Linux. The commands below are Windows PowerShell; each
step says where macOS and Linux differ. The image host is optional, and its setup script is for
Windows on x64 with an NVIDIA card only.

## Rules for the agent

- Run every command as written, and compare what it prints with **Expect**. A line in
  `<angle brackets>` stands for a value that differs on each computer; `…` is any text.
- When the output differs from Expect, stop. Report the step, the command and its output, and
  print the status block (the end of this file) with `"ok": false`. Do not work around a failed
  check.
- Steps marked **member** need the person who owns the computer: ask them, and wait.
- What the machine serves is the member's choice (step 3). Do not choose models for them, and do
  not install or download a model they did not ask for.
- Use an ordinary PowerShell, the member's own. Only the image host (step 4) needs an
  **elevated** one (Run as administrator). The connector runs as the member, never as an
  administrator.
- Never print, copy or send the contents of the connector's folder (`%APPDATA%\apiary-machine`):
  it holds the machine's sign-in.
- In PowerShell, quote a list with commas (`"a,b"`): bare, `a,b` becomes two arguments and the
  connector refuses the second.
- Choose the machine's name once, with the member: short, lower case, no spaces (`desktop`, say).
  It is written `<name>` below.

## 1. Prerequisites

```powershell
[Environment]::Is64BitOperatingSystem; $env:PROCESSOR_ARCHITECTURE
(Invoke-WebRequest -UseBasicParsing -Method Head https://github.com).StatusCode
nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader
[int]((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory/1GB)
```

**Expect:** `True` and `AMD64` (or `ARM64`); `200`; one line per NVIDIA card,
`<card name>, <driver>, <memory> MiB`; the system memory in GB. Record the card line and the
memory for the status block.

With no NVIDIA card (`nvidia-smi` is not found), record `"card": null` and go on: the machine can
serve, but it cannot tell when another program is using the card (step 11).

**macOS and Linux:** `uname -sm` and `curl -sI https://github.com | head -1` in place of the
first two lines; `nvidia-smi` as written on Linux.

## 2. The connector

Download the connector and check it against the release's `SHA256SUMS` (on Arm64 Windows the
asset is `windows-arm64`):

```powershell
$v = '0.2.1'; $asset = "apiary-machine-$v-windows-amd64.exe"
$base = "https://github.com/antialias/apiary/releases/download/apiary-machine-v$v"
$dir = Join-Path $env:USERPROFILE 'apiary-machine'
New-Item -ItemType Directory -Force $dir | Out-Null
Invoke-WebRequest -UseBasicParsing "$base/$asset" -OutFile "$dir\apiary-machine.exe"
Invoke-WebRequest -UseBasicParsing "$base/SHA256SUMS" -OutFile "$dir\SHA256SUMS"
$want = ((Get-Content "$dir\SHA256SUMS" | Where-Object { $_ -match " $([regex]::Escape($asset))$" }) -split '\s+')[0]
(Get-FileHash "$dir\apiary-machine.exe" -Algorithm SHA256).Hash.ToLower() -eq $want
cd $dir
.\apiary-machine.exe version
```

**Expect:** `True`, then `apiary-machine 0.2.1 windows/amd64`.

Every command below runs from that folder as `.\apiary-machine.exe`. Version 0.2.1 is the one
this file was written against; a newer release's commands are the same unless its notes say
otherwise.

**macOS and Linux:** the assets are `apiary-machine-0.2.1-darwin-arm64`,
`apiary-machine-0.2.1-linux-amd64` and `apiary-machine-0.2.1-linux-arm64`. Download with
`curl -fLO`, check with `shasum -a 256` (macOS) or `sha256sum` (Linux) against the same
`SHA256SUMS`, `chmod +x` it, and run it as `./apiary-machine-0.2.1-<platform>` wherever this
file says `.\apiary-machine.exe`. `version` prints `darwin/arm64`, `linux/amd64` or
`linux/arm64`.

## 3. What it will serve (member)

See what the model servers on this computer have:

```powershell
.\apiary-machine.exe discover
```

**Expect:** a block for each model server that is running, then its models, each marked
`not serving` (nothing is served until the member names it). A server that is not running prints
one line, `<kind> <address>: <error>`. For example, with Ollama:

```
ollama 127.0.0.1:11434
  llama3.1-8b-<12 hex>  not serving (config --serve llama3.1:8b to serve it)
    model      llama3.1:8b
    manifest   sha256:<…>
    component  sha256-<…> sha256:<…>
    quant      Q4_K_M
    serves     chat (POST /v1/messages), context <n>
1 model with an id, 0 serving; 0 serve nothing
the serve list is empty: this machine serves nothing until you name models with 'apiary-machine config --serve NAME[,NAME…]'
```

If a model server the member uses is not in the list, it is not running: ask them to start it
(Ollama runs as an app or `ollama serve`; LM Studio's server is off until they start it, on its
Developer tab or with `lms server start`) and run `discover` again.

Show the member the list, and ask which models the machine should serve. Each one is what other
requests can reach, so it is theirs to choose. Then:

- **A chat model the member has in Ollama, LM Studio or llama-server:** it is in the list. Go on.
- **A chat model they don't have yet:** they get it into their own model server (`ollama pull
  <model>`, say, or LM Studio's download), and you run `discover` again.
- **An LM Studio model:** LM Studio names no model files, so each one it lists says
  `serves nothing: no digest (LM Studio names no model files; …)` until its `.gguf` is named.
  The file is under LM Studio's models folder (`%USERPROFILE%\.lmstudio\models` unless the member
  moved it; LM Studio's My Models page shows where). For a chosen model, put its name as
  `discover` prints it in place of `<model>`, and run `discover` again:
  `.\apiary-machine.exe config --model-file "<model>=<path to the .gguf>"`. A vision model's
  projector (`mmproj-….gguf`) goes in too, after a comma: `"<model>=<path>,<mmproj path>"`.
- **Any other `serves nothing` line,** or `this Ollama does not answer /v1/messages` (the
  member's Ollama is too old: they update it, and you run `discover` again): tell the member;
  that model can't be served as it stands. Report a `no digest (…)` from Ollama or llama-server
  in the status block's `problem`.
- **Pictures:** step 4 installs the image host. Skip step 4 if the member doesn't want pictures.

Record the names the member chose, as `discover` prints them on each model's `model` line
(`llama3.1:8b`, say), for step 5. If they chose no model and don't want pictures, stop: there is
nothing for the machine to serve. Print the status block with `"ok": false` and
`"problem": "nothing chosen"`.

## 4. Pictures: the image host (optional, elevated)

Only if the member wants the machine to draw pictures. The image host serves one model,
Qwen-Image-2.1. It needs Windows on x64, an NVIDIA card (driver 580.88 or newer) and a drive
with 40 GB free: it downloads about 25 GB (the model's files are about 17 GB, ComfyUI about
10 GB). With under 32 GB of system memory the model may not fit; the test picture at the end of
the script decides it.

The test picture needs the card and most of the system memory, and the script stops if another
program holds the card. Ask the member to close games and to stop their local model servers
(or unload their models) until the end of this step. If you, the agent, run on a model served
from this computer, you are such a program: ask the member to run this step from a session on a
hosted model. When this step is over, the member starts their model servers again.

Check the computer for it:

```powershell
$env:PROCESSOR_ARCHITECTURE
nvidia-smi --query-gpu=driver_version --format=csv,noheader
Get-PSDrive -PSProvider FileSystem | Select-Object Name, @{n='FreeGB';e={[int]($_.Free/1GB)}}
```

**Expect:** `AMD64`; a driver of 580.88 or newer; a drive with at least 40 GB free. On `ARM64`, or
with no NVIDIA card, there are no pictures on this computer: tell the member and skip to step 5.
With an older driver, the member installs the current one from nvidia.com/drivers first.

Download Apiary's source at its newest commit:

```powershell
$sha = (Invoke-RestMethod https://api.github.com/repos/antialias/apiary/commits/main).sha
$src = Join-Path $env:USERPROFILE 'apiary-source'
New-Item -ItemType Directory -Force $src | Out-Null
Invoke-WebRequest -UseBasicParsing "https://github.com/antialias/apiary/archive/$sha.zip" -OutFile "$src\apiary-$sha.zip"
Expand-Archive -Force "$src\apiary-$sha.zip" $src
Test-Path "$src\apiary-$sha\image-host\setup\setup-windows.ps1"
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

It takes from minutes to over an hour, and it is safe to run again: a second run checks what is
there and keeps it. It prints nine steps, `[1/9]` to `[9/9]`, and ends with a line
`IMAGE-HOST-SETUP {…}`.

**Expect:** exit code 0 (`$LASTEXITCODE`), and in the last line `"ok":true`,
`"model":"qwen-image-2.1"` and a `first_draw` with `"status":"drawn"`, its `wall_s` (seconds for
the test picture, the model's first load included), `peak_card_mb` and
`peak_system_ram_used_mb`. Record that line for the status block. The test picture is in
`%ProgramData%\ApiaryImageHost\first-picture.png`; the member may look at it.

**If it exits 3,** the model does not fit this computer: the text above the last line says what
ran out (the card, or system memory and the page file) and what could change it. Nothing was
removed. Tell the member, record it for the status block, and go on without pictures: the
machine can still serve the chat models they chose.

**If it exits 1,** the text above the last line says what failed and at which step. A failure
of the network or the disk can be fixed and the script run again; report anything else.

Back in the ordinary PowerShell, check the image host and look at it with the connector:

```powershell
$h = Invoke-RestMethod http://127.0.0.1:8190/health; $h.ok; $h.model; [bool]$h.digests; $h.busy
.\apiary-machine.exe discover
```

**Expect:** `True`, `qwen-image-2.1`, `True`, and nothing for `busy` (not busy); then `discover`
lists `image-host 127.0.0.1:8190` with the model `qwen-image-2.1`, `not serving`. If its line
reads `serves nothing: no digest (…)`, the image host is still hashing its files: run `discover`
again every two minutes, for up to 20 minutes. Add `qwen-image-2.1` to the member's choices.

Pictures and chat share one card. The image host counts every other program on the card as the
member's own use, a chat model loaded in Ollama or LM Studio included: while one holds more than
about 4 GB of the card, the machine draws no pictures, and it draws again once the model unloads
(Ollama unloads one after 5 idle minutes).

Both servers start at every boot, before anyone logs on, as Windows' Local Service account:
the tasks `\Apiary\comfyui` and `\Apiary\image-host`. Their logs are in
`%ProgramData%\ApiaryImageHost\log`. After a restart of Windows, the image host takes some
minutes to hash the model's files again before it serves.

## 5. Name what it serves

Put the member's choices from steps 3 and 4 in place of `<model>,<model>`:

```powershell
.\apiary-machine.exe config --serve "<model>,<model>"
.\apiary-machine.exe discover
```

**Expect:** `config` prints the settings, ending with

```
serve: <model>, <model>
a running connector declares the new list within a minute, at its next look at the backends; 'apiary-machine discover' shows what each name matches
```

and in `discover`, each chosen model marked `serving`, the others `not serving`, and no line
`named but not found`. If there is one, the name was mistyped: run `config --serve` again with
the names exactly as `discover` prints them.

The member can change this list at any time with `config --serve` (`--serve none` serves
nothing). It replaces the list, so name every model to keep.

## 6. Enrol (member)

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

## 7. Run once in the foreground

```powershell
.\apiary-machine.exe run
```

**Expect,** among its first lines (each log line starts with the time), with the number of
models the member chose (`1 model` for one):

```
apiary-machine 0.2.1 windows/amd64, machine <name> (dev_<…>), to switch.apiary.wtf
declared <n> models: <model id>, <model id>
attached switch.apiary.wtf as <name>; <n> models; 2 connections; idle
```

The `declared` line may go on with `; <n> not on the serve list` (models the member didn't
choose) and `; <n> serves nothing (…)`; both are fine. The `attached` line may end in what the
machine is doing instead of `idle`.

When the `attached` line has printed, stop it with Ctrl-C. If instead it repeats a line starting
`attach:`, stop it and report that line: `the proxy does not serve machines yet (HTTP 404)` and
`the proxy refused this machine (HTTP 403 …)` are Apiary's side, not this computer's.

## 8. Install as a service

```powershell
.\apiary-machine.exe service install
.\apiary-machine.exe status
```

**Expect:** `installed: a scheduled task 'apiary-machine' at logon, started now`, then, once it
has attached (run `status` again after 10 seconds if the first line says `not attached`):

```
service: running; attached; busy: no; served: 0; token: refreshed <YYYY-MM-DD HH:MM>; sign-in lapses <YYYY-MM-DD> if off
machine: <name> (dev_<…>) in <ten_… or ->; <n> models declared
serve: <model>, <model>
offered: <yes, no, or unknown (the proxy has not said)>
rules: hours always; gpu-busy-mb 2000; slots 1; paused: no
```

`busy: no (held: <model id>: card)` in place of `busy: no` is fine: that model is waiting for
the card (step 4's note). The tenant is `-` when step 6 said `your Apiary`.

The task runs as the member, at the member's logon, so the machine serves while the member is
logged on. `service install` copies the program into its own folder; the downloaded copy can stay
or go.

**macOS:** `installed: launchd agent wtf.apiary.machine at login, started now`.
**Linux:** `installed: user unit apiary-machine.service, enabled and started`, and the hint
`loginctl enable-linger` for serving while the member is logged out; run it only if the member
wants that.

## 9. Refresh

```powershell
.\apiary-machine.exe service restart
.\apiary-machine.exe status
```

**Expect:** `restarted: it refreshes its sign-in as it starts`, then a `status` whose first line
still says `attached` (wait 10 seconds if not yet), with a `token: refreshed` time no earlier
than step 8's.

## 10. Offer to the pool (member)

The machine serves its member's own requests from now on. Offering it to other members too is
the member's choice, made signed in at https://apiary.wtf/sources: the machine's row there has a
switch, **Offer to the pool**. The connector has no command for it. Ask the member whether to
offer it, and if yes, to turn the switch on. Other members then see the machine's name, that it
is the member's, the models it serves and whether it is busy; they can add those models to their
classes, and their requests in classes that take the pool can reach it. Each job served for
another member leaves a receipt the member sees at https://apiary.wtf/pool.

```powershell
.\apiary-machine.exe status
```

**Expect:** `offered: yes` if the member offered it, `offered: no` if not. `unknown` means the
proxy has not said yet; run it again in a minute.

## 11. Busy rules (member)

The member comes first. The machine takes no new job while paused, outside its hours, or while
another program uses the card: for pictures, the image host's own test (step 4's note); for
chat, the card's use while no job of Apiary's runs on it, which includes the member's own use of
the same model server. A prompt of the member's that starts while a job of Apiary's is running
shares the model server with it until that job ends. With no NVIDIA card, only pause and hours
apply.

Ask the member whether the machine should serve only at some hours (by default, always). If they
name hours, set them, for example 22:00 to 08:00, with `.\apiary-machine.exe config --hours 22-08`;
`config` prints the settings, including `hours: 22-08`. `--hours always` serves at all hours
again.

Then show them pausing:

```powershell
.\apiary-machine.exe pause
Start-Sleep 10
.\apiary-machine.exe status
.\apiary-machine.exe resume
```

**Expect:**

- `pause`: `paused: the machine takes no new job until 'apiary-machine resume'; a job already running finishes`
- `status`: its first line says `busy: paused`, and its `rules:` line `paused: yes`.
- `resume`: `resumed: the machine serves again, within its hours and while its card is free`

The connector reads these settings again as it runs; nothing needs a restart. If `status` says
the card is busy while the computer is idle, tell the member: `config --gpu-busy-mb` raises the
amount of card memory other programs may hold for chat (it can't help when the card is busy
with work, at 25% use or more). For pictures, first check that no chat model is loaded (step 4's
note): raising the image host's amount over a loaded model would draw on top of it and can run
the card out of memory. Otherwise its amount is set by running step 4's script again with
`-CardOtherMB <the idle amount + 1024>` (the idle amount is
`(Invoke-RestMethod http://127.0.0.1:8190/health).card.others_mb`).

## Undoing it

- What it serves: `.\apiary-machine.exe config --serve none`.
- The connector: `.\apiary-machine.exe service remove`, which prints
  `removed: the connector no longer starts at logon; the machine stays enrolled (revoke it at https://apiary.wtf/devices)`.
  The member revokes it there.
- The image host: its README (`image-host/README.md`, *Setting up a Windows PC*) says how.

## Status block

End by printing one line, `APIARY-MACHINE-SETUP ` followed by this JSON on one line, filled in.
Use `null` for what was not reached, and for `image_host` when the member chose no pictures.

```json
{
  "ok": true,
  "failed_step": null,
  "problem": null,
  "card": "<name>, <memory MiB>, driver <version>",
  "system_ram_gb": 0,
  "connector_version": "0.2.1 windows/amd64",
  "serving": ["<model id>", "…"],
  "image_host": {
    "apiary_commit": "<sha from step 4>",
    "exit": 0,
    "model": "qwen-image-2.1",
    "first_draw": { "status": "drawn", "wall_s": 0, "peak_card_mb": 0, "peak_system_ram_used_mb": 0 }
  },
  "machine": "<name>",
  "device_id": "dev_<…>",
  "attached": true,
  "service_installed": true,
  "offered": "yes | no | unknown",
  "rules": "hours always; gpu-busy-mb 2000; slots 1; paused: no"
}
```

`ok` is true only when steps 1 to 9 met their Expect and the machine serves at least one model.
When the image host's model did not fit (step 4, exit 3) and the member chose nothing else,
`ok` is false with `"failed_step": 4`; when they chose chat models too, `ok` can be true and
`image_host` says what happened.
