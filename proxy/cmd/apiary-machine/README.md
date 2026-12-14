# apiary-machine: the machine connector

A member runs `apiary-machine` on a computer whose GPU serves models to Apiary.
It finds the model servers already running
on the machine's loopback, declares the models its member chooses to serve
(and it can name by digest), keeps a
few outbound connections open to the switch proxy so the proxy can send it
jobs, forwards only those models' routes, signs a statement of each job, and
says when the machine is busy. Standard library only, no build tag (the same in
both editions); it builds for windows/amd64, windows/arm64, darwin/arm64,
linux/amd64 and linux/arm64:

    GOOS=windows GOARCH=amd64 go build -ldflags "-X main.version=1.0.0" ./cmd/apiary-machine

Each version in `VERSION` is released once, as `apiary-machine-v<VERSION>`,
with a build for each of those platforms (`apiary-machine-<VERSION>-<os>-<arch>`,
`.exe` on Windows) and their `SHA256SUMS`, built with Go from `go.mod`,
`CGO_ENABLED=0 -trimpath -buildvcs=false -ldflags "-s -w -X main.version=<VERSION>"`,
so the same source builds the same bytes.

A proxy that does not serve the machine doors answers the attach with 404,
and the connector backs off: inert.

## Commands

| Command | What it does |
|---|---|
| `enrol --name NAME [--proxy URL]` | the device flow with `kind: machine`; writes the credential and a new Ed25519 receipt key; prints `enrolled: NAME (dev_…) in ten_…` |
| `discover` | the backends it finds and each model's id, manifest and components, every model marked `serving` or `not serving (config --serve … to serve it)`; a model it can't name by digest is listed as `serves nothing: no digest (why)`; then `named but not found: NAME` for each name on the serve list that no backend has |
| `run [--service]` | serves in the foreground; `--service` logs to `apiary-machine.log` in the state folder, set aside as `apiary-machine.log.1` when it is over 10 MB at start |
| `status` | `service: running; attached; busy: no; served: 0; token: refreshed …; sign-in lapses … if off`, then the machine, `serve:` (the list, any `named but not found`, or `none (this machine serves nothing until you name models …)`), `offered:` and the rules (`rules: hours always; card share; gpu-busy-mb 2000; slots 1; paused: no`) |
| `pause`, `resume` | take no new job (`paused`), or take them again; a job already running when the member pauses finishes, and `status` says `busy: paused (1 job finishing)` |
| `config` | `--hours 22-08` (or `always`), `--card share\|own` (whose the card is: `share`, the default, or `own`; see *Busy and held*), `--gpu-busy-mb 2000`, `--slots 1` (1 to 4), `--backend KIND=URL\|off\|default`, `--model-file NAME=PATH[,PATH]`, `--serve NAME[,NAME…]\|none`, `--proxy URL` (`https://`, or `http://` on loopback only; kept as its origin); with no flags prints the config |
| `service install\|remove\|restart` | Windows: a scheduled task at logon (no time limit); macOS: the launchd agent `wtf.apiary.machine`; Linux: the user unit `apiary-machine.service`. Install copies the program to `bin/` in the state folder and runs it from there, so the service does not depend on the download (on Windows the running task is ended first) |
| `version` | `apiary-machine VERSION GOOS/GOARCH` |

State lives in `APIARY_MACHINE_HOME`, else the user config folder's
`apiary-machine/`: `config.json`, `credential.json`, `receipt.key`,
`digests.json` (file hashes by path, size and mtime), `status.json`, and the
locks `run.lock` (one connector per folder; `enrol` refuses while it is held)
and `refresh.lock` (every refresh, `enrol`'s write and `status`'s read). The
folder is the member's alone, made so whenever the connector uses it, not only
when it makes it: mode 0700, and on Windows an access list granting only the
current user, inheritance removed (`%SystemRoot%\System32\icacls.exe`, by its
full path), wherever `APIARY_MACHINE_HOME` points. A folder that holds other
files than the connector's is refused, not changed: the state needs a folder
of its own.

**An installer that runs the connector as a service account** (a boot task
as Local Service, say, while an administrator runs `status` and `discover`)
sets `APIARY_MACHINE_ACCESS=managed` for every invocation. The folder's access
list is then the installer's: the connector never changes it, so a command an
administrator runs does not take the folder from the service account. It still
refuses a folder that holds other files, and it refuses a folder that does not
exist (made by the connector it would take its parent's access, which nobody
chose): the installer makes the folder and gives the service account and the
administrators exactly what they need, inheritance removed, and keeps
anything else (the service's own logs) outside it. `APIARY_MACHINE_ACCESS`
takes no other value.

## Choosing what the machine serves

The connector finds every model its backends have, but declares only the
ones its member names, and none until they name one:

    apiary-machine discover
    apiary-machine config --serve "llama3.1:8b,qwen-image-2.1"

Quote the list: PowerShell splits a bare `a,b` into two arguments. `--serve` replaces the list (`config` prints it as `serve:`); `--serve none`
empties it. A name is the backend's own name for the model, as `discover`
prints it on its `model` line (Ollama's `llama3.1:8b`, llama-server's
`Qwen2.5-7B-Instruct-Q4_K_M.gguf`, LM Studio's `qwen2.5-7b-instruct`, the image
host's `qwen-image-2.1`), or the model's id, with or without `machine/`
(`llama3.1-8b-094e04385aa3`), in any case. A name follows whatever the backend
serves under it, so a model pulled or rebuilt anew is still served; an id
names exactly those files, and stops matching when they change. A model not
on the list is not declared, not forwarded to and never held: to the proxy it
is not there. A name no backend has is reported (`named but not found`) and
waits until one has it.

With an empty list the connector still attaches and posts its state, with no
models declared (busy, `backend`). A running connector reads the list as it
reads its other settings: the change is declared within a minute, at its
next look at the backends, with no restart.

## Backends and model ids

| Kind | Default | Discovery | Forwarded (exactly these) |
|---|---|---|---|
| `image-host` | `127.0.0.1:8190` | `GET /health` (its `digests`) | `GET /health`, `POST /v1/tasks/generations`, `POST /v1/tasks/edits`, `GET /v1/tasks/{id}`, `GET /v1/tasks/{id}/output` |
| `llama-server` | `127.0.0.1:8080` | `GET /models`, `GET /props` | `POST /v1/messages`, `GET /models` |
| `ollama` | `127.0.0.1:11434` | `GET /api/tags`, `POST /api/show`, a `POST /v1/messages` probe | `POST /v1/messages` (if it answers it), `GET /api/tags` |
| `lmstudio` | `127.0.0.1:1234` | `GET /api/v0/models`, a `POST /v1/messages` probe | `POST /v1/messages` (if it answers it), `GET /v1/models` |

Backends are loopback only. Discovery's own reads (`/props`, `/api/show`,
`/api/v0/models`) are never forwarded. A task poll or output is forwarded only
for a task this connector created, within the hour. A request with a query, an
escaped path, an absolute URL or CONNECT is refused; so is a model this machine
did not declare. A refusal is `{"error":{"type":"machine_refused","code",…}}`;
the backend is not dialled for any of these.

A model's **manifest digest** is sha256 over its component digests, lowercased
and sorted, each followed by `\n`, then `workflow <digest>\n` (`workflow -\n`
for a text model). Its id is `machine/<label>-<first 12 hex>`, the label being
the backend's name for it, lowercased. Components:

- llama-server, one model: the GGUF named by `/props` `model_path`, hashed once
  and cached by size and mtime; more files (a projector) through `--model-file`.
  Its context is `/props` `default_generation_settings.n_ctx`.
- llama-server in router mode (`/props` `role: router`): read from `/models`,
  each entry's `status.args`, the command line the router starts that model
  with: its `--model` and any `--mmproj` are the components, its `--ctx-size`
  the context (left undeclared when unset or 0: the model's own, after
  llama.cpp's fitting, which the connector can't see). An entry whose args name
  no file (a model from a Hugging Face repo, say) serves nothing until
  `--model-file` names its files; so does a GGUF split across files, whose
  first part alone the args name. The quant, here and for one model, is read
  from the file's name.
- Ollama: the `sha256-<hex>` blobs its modelfile's `FROM` and `ADAPTER` name
  (content-addressed, checked by Ollama as it pulls).
- LM Studio: only the files named with `--model-file` (its API names none).
- The image host: its `/health.digests`, its three model files and its
  workflow, hashed once at its start.

## Contract with the proxy

What the proxy's side has to match, in short; the
paragraphs after it give the detail.

| | |
|---|---|
| Attach | `POST /_switch/machine/attach`, `Authorization: Bearer <device token>`, `Connection: Upgrade`, `Upgrade: apiary-machine/1`; the proxy answers `101` with the same `Upgrade` and then sends HTTP/1.1 requests on the connection |
| Request headers | `X-Apiary-Model` (required: the id, its 12 hex, or the id without `machine/`), `X-Apiary-Job`, `X-Apiary-Drawer` |
| Refusals | `{"error":{"type":"machine_refused","code","message"}}`. Refused before the backend is dialled: `503` `paused`, `hours`, `card`, `backend` (the machine's rules, for the job's model: the backstop for a proxy whose view of `held` is stale) or `full` (`slots` jobs already running: refused, never queued); `403` `off_list`; `404` `unknown_model`, `unknown_task`; `400` `body`; `413` `too_large` when the declared length is over the cap. After the backend was dialled: `502` `backend` (it failed or did not answer), and `413` `too_large` for a body sent with no length that passes 210 MB on its way to the image host (the part already sent is dropped there) |
| Receipt | HTTP trailer `X-Apiary-Receipt` on the response that ends a job: `base64url(statement JSON) "." base64url(Ed25519 signature over those bytes)`; statement `{job_id, request_sha256, model, drawer, gpu_ms, response_sha256, energy_wh}`; once per job |
| State | `POST /_switch/machine/state`, same token: `{declaration, busy, reason, held, in_flight}`; posted at once on any change, else every 30 s; reply `{"offered": bool}` (optional) |
| Held | `held` maps each declared model id that can't take a job now to its reason (`card`, `paused`, `hours`, `backend`); a declared model not in it can. The proxy's overlay reads `held` per model id and never dials a machine for a held model; `busy` is true only when every declared model is held, with `reason` `paused` or `hours` when the machine's rule holds them all, else `card` if any is held by the card, else `backend` |
| Declaration | `{name, version, platform, slots, receipt_key, hardware: {os, arch, gpus: [{name, memory_mb, driver}]}, models: [{id, name, kind, backend, digest, components, workflow, quant, context, accepts}]}` |

## The protocol with the proxy

**Attach.** `POST /_switch/machine/attach` with `Authorization: Bearer <device
token>`, `Connection: Upgrade`, `Upgrade: apiary-machine/1`. On `101` with the
same `Upgrade`, the connection is the proxy's to send HTTP/1.1 requests on; the
connector serves it with `http.Server`. It keeps `slots`+1 idle connections;
one the proxy starts using is replaced at once, up to `2×slots+1` connections
in all. The first attach is made alone, then the pool is filled. On anything
else it backs off, one dial at a time: 1 s doubling to 60 s, each stretched by
up to half again, never past 60 s. A connection the proxy closes before using
it, within 30 s of its attach, counts the same as a refused attach, so a proxy
that upgrades and hangs up is not redialled in a loop. Only a connection
attached after the latest failure ends a run of failures, once it carries a
request or stays up 30 s; an older connection, however long it has been up,
proves nothing about the proxy now, so a proxy that keeps fewer connections
than the connector wants and hangs up on the rest leaves it backing off. TCP keepalive 30 s idle, 15 s
interval, 4 probes.

**Admission.** A new job (a chat, an image create) is refused with `503` and
the reason while the machine is paused, outside its hours, or the job's model
is held, and with `full` once `slots` jobs are running; it is never
queued. The check and the job's count are one step, so `slots` is never passed. A job already running
finishes. An image job counts from its create until its output is fetched, it
fails, or 60 s pass without a poll. Image bodies are streamed to the image host
and hashed on the way (at most 210 MB); a chat body is read whole, after
admission (at most 32 MB, so `slots`×32 MB in all), because its `model` is set
to the backend's own name, added when absent. Redirects from a backend, the
relay or discovery are never followed.

**Requests on an attached connection** name their model and job in headers:

| Header | Meaning |
|---|---|
| `X-Apiary-Model` | the model id, its 12 hex, or the id without `machine/` (required) |
| `X-Apiary-Job` | the proxy's job id, put in the statement (else one is made) |
| `X-Apiary-Drawer` | the drawing member, put in the statement |

The backend sees only `Content-Type`, `Accept`, `Anthropic-Version` and
`Anthropic-Beta`; a chat body's `model` is rewritten to the backend's own name.

**The receipt statement** travels as the HTTP trailer
`X-Apiary-Receipt` on the response that ends a job (a chat reply; an image's
`GET …/output`), because the response's sha256 is known only after its body:
`base64url(statement JSON) "." base64url(Ed25519 signature over those bytes)`,
the statement `{job_id, request_sha256, model, drawer, gpu_ms, response_sha256,
energy_wh}`. `gpu_ms` is the backend's wall time for a chat and the image
host's `run_s` for a drawing; `energy_wh` is the card's energy counter across
the job where nvidia-smi reports one, else null. Steps, seeds and token counts
are in the backend's own response body, which passes through unchanged. No
statement is sent when the drawer left mid-body. `verifyStatement` in
`receipt.go` is the reference check. A job's statement is signed once, from the
job's own record: a second `GET …/output` gets the picture with no statement.
`energy_wh` is null when another job ran on the card during this one, and when
nvidia-smi does not answer within 0.5 s.

**State.** `POST /_switch/machine/state` with the same token, at start, on
every change and every 30 s:

    {"declaration": {"name", "version", "platform", "slots", "receipt_key",
                     "hardware": {"os", "arch", "gpus": [{"name", "memory_mb", "driver"}]},
                     "models": [{"id", "name", "kind", "backend", "digest", "components",
                                 "workflow", "quant", "context", "accepts"}]},
     "busy": bool, "reason": "card"|"paused"|"hours"|"backend"|null,
     "held": {"<model id>": "card"|"paused"|"hours"|"backend", …}, "in_flight": n}

`receipt_key` is base64url of the raw 32-byte Ed25519 public key. Only models
with an id that the serve list names are declared. The reply may carry `{"offered": bool}`, which
`status` shows.

**Busy and held**, in order: `paused`; `hours` (outside the serving hours);
`card`; `backend`. `paused` and `hours` hold every declared model. `card` and
`backend` are judged per backend, since each has its own signal, and hold
that backend's models: `backend` when the image host is up but can't draw (a
backend that is down declares nothing, so holds nothing), `card` when its
card rule says so. `held` lists each held model; the machine says busy only
when every declared model is held (or none is declared: `backend`). While some
models serve and others are held, it says not busy, a held model's jobs are
refused with its reason, and `status` shows
`busy: no (held: machine/qwen3-8b-…: card)`. The image host's card rule is its
own `/health.busy`; the text backends' is either of:

- other programs' compute memory on the card above the threshold, from
  nvidia-smi's compute apps (the backends' own processes and ComfyUI's pid
  don't count). Used only where the card reports per-process memory: under
  Windows' WDDM it reports none, and that is never taken as zero.
- while no job of ours is running: the card's total utilization at 25 % or
  more, or its memory used beyond the backends' own more than the threshold
  over its idle baseline. Where the card reports per-process memory, the
  backends' own processes are subtracted, so a backend that loads a bigger
  model is never taken for another program; where it doesn't (WDDM), the
  whole card's memory is measured. The baseline is the least seen while
  idle, raised to what is held just after a job (a model the backends keep
  loaded is theirs), and measured afresh whenever the declared backends or
  models change (discovery runs every 30 s), so a backend restarted with
  another model is re-measured. For 10 s after a job, the last verdict
  stands.

What it can see: CUDA programs on Linux, and on Windows any program that draws
on the card or holds its memory, games included (by the card's totals). What it
can't: a program that holds less than the threshold and draws below 25 % (a
game paused in a menu with little memory); utilization during our own jobs,
which is ours; a program already on the card when the declaration last
changed, under WDDM, until it leaves; cards other than NVIDIA's (no
nvidia-smi: never busy by `card`).

All of the card rule above is `config --card share`, the default: the
member's other programs come first. On a machine whose card is for jobs,
`config --card own` turns it the other way, and other programs get what is
left:

- the card is never judged: nvidia-smi is not read for busy, the image host's
  `/health.busy` is not taken, and nothing is held with reason `card` (paused,
  hours and backend hold as before). Set the image host's own rule to match
  (`CARD_RULE=own`, its API.md), or it still steps aside for other programs.
- before a job goes to one backend, every other declared backend is asked to
  drop its idle loaded models, so the job has the whole card: the image host
  by `POST /unload` (a no-op while it draws); llama-server in router mode by
  `POST /models/unload` for each model `GET /models` says is `loaded` or
  `sleeping`, then `GET /models` until it no longer says so (a one-model
  llama-server can't unload, and is left); Ollama by a request with
  `keep_alive: 0` for each model `GET /api/ps` lists, then the same wait; LM
  Studio's API has no unload, and is left. Each waits at most 30 s. An unload
  that fails is logged (`card: … did not let its models go …`) and the job
  goes on. This is done only with `slots 1`, where no other job of this
  machine can be on the card; with more slots, jobs share it.

## The sign-in

The credential rotates on every refresh. The connector refreshes at start, on a
reconnect after the pool emptied or the proxy answered 401 (at most once per
10 minutes unless the token is due), and on its timer once under 12 h of the
token remains.
Whether a refresh is due is answered from memory; only a due refresh takes
`refresh.lock` (waiting no longer than its caller's context) and re-reads the
file under it, so two processes on one credential refresh once. The timer's
refresh runs beside the main loop, so a refresh retrying a lost reply never
holds up the busy checks or the state posts. The credential is marked as sent
once the connection is up and the request is about to be written; a refresh
that never got a connection leaves it unmarked. The successor is written
atomically before use (on Windows, a rename or read that meets a sharing
violation is retried for up to 2 s). If it can't be written, the process keeps
it in memory, uses it, never takes the spent one on disk back, and writes it
again before its next refresh. Each attempt has a deadline: the first send
plus the grace, less 15 s. A send under way when the connector is stopped
finishes (within that deadline and the relay client's 30 s timeout), and the
connector exits only once its successor is written; waiting to retry ends at
once. A refresh
whose answer was lost is sent again with the same credential only inside
Apiary's 120 s grace (with 15 s to spare); past that the connector sends
nothing and says to enrol again, since reuse outside the grace revokes the
device. A 429 or a 400 from the relay never reached Apiary and leaves the
credential as it was.
