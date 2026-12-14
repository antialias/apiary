# Image host API, v2

One small HTTP server that draws images on the computer it runs on. Its client is
the machine connector (`apiary-machine`) on the same computer, which serves it to
Apiary through the switch proxy.

| Backend | Model id | Drawn by |
|---|---|---|
| `comfyui` (Windows, an NVIDIA card) | `qwen-image-2.1` | Qwen-Image-2.1 through a ComfyUI on `127.0.0.1:8188`, int8 by default (the files are settings) |
| `fake` | `fake` | a gradient, for tests and for trying the API with no model |

- Port `8190` on `127.0.0.1`. No authentication: nothing but the computer itself
  can reach it, and nothing should (`IMAGE_HOST_BIND` changes the address).
- Errors are OpenAI's dialect: `{"error": {"type", "code", "message", "param"}}`, with
  `type` `invalid_request_error` (a 400 or a 404). A job that fails is not an error
  reply: it is the job's `FAILED` state.
- One image per job. The proxy makes `n` jobs for `n` images.
- A picture takes from under two minutes to over twelve (a 1536x1024 `high` edit
  with two images: 40 steps of 18.3 s). So a request is a **job**: submit it, then
  poll it until it ends. Nothing ends a job for taking long; see *Jobs*.

## `GET /health`

Always `200` while the server runs; anything else (refused, no answer) means the
host is not serving. `ok` is false while it runs but can't draw, with `problem`
saying why. `busy` is apart from `ok`: the host can draw, but another program has
been using the card for `CARD_HOLD_S`.

```json
{
  "ok": true,
  "problem": null,
  "busy": null,
  "alive_s": 4.1,
  "host": "comfyui",
  "backend": "comfyui",
  "model": "qwen-image-2.1",
  "loaded": false,
  "queue": 0,
  "waiting_for_card": null,
  "card": {"luid": "0x00000000_0x0000a1b2", "comfyui_mb": 230, "others_mb": 2872,
           "comfyui_pid": 22696, "gpu_percent": 0, "used_mb": 763, "quiet": true,
           "words": "other programs use 2872 MB of the card"},
  "accepts": {
    "sizes": {"min_side": 256, "max_side": 2048, "max_pixels": 4194304, "multiple": 32},
    "references": 10,
    "mask": false,
    "background": ["auto", "opaque"],
    "output_format": ["png"],
    "quality": ["auto", "low", "medium", "high"]
  },
  "digests": {
    "files": {"qwen_image_2.1_int8_convrot.safetensors": "3b0f…",
              "qwen3vl_8b_int8_convrot.safetensors": "9c41…",
              "qwen_image_2.1_vae_bf16.safetensors": "e27a…"},
    "workflow": "5d8c…"
  }
}
```

- `ok` is false, and `problem` says why, while: the worker that draws the line
  has stopped; the host no longer reads the card, the card has been unreadable
  for `CARD_HOLD_S`, or it has not been read for `CARD_STALE_S` ("the PC's
  graphics card can't be read: …"); or ComfyUI was told to stop a stuck job and
  still holds it ("ComfyUI showed no sign of life for 30 s on job … and was told
  to stop; no job is drawn until it lets go: a person has to look"). While it is
  false, jobs in line fail `host_not_ok` with the same words, at once, while a
  job draws too.
- `busy`: words once another program has used the card for `CARD_HOLD_S`
  ("other programs use 6872 MB of the card (over 3896)"), else `null`; one
  reading is never enough; always `null` under `CARD_RULE=own`. Jobs wait for it in line (`THROTTLED`); the machine
  connector says the machine is busy, and the switch proxy walks on to another
  source. A card that can't be read is never busy.
- `alive_s`: seconds since ComfyUI last showed a sign of life (see *Stuck*), or
  `null` before the first.
- `loaded`: the model is resident now (a job starts drawing without a load).
- `queue`: jobs not finished, the one drawing included.
- `waiting_for_card`: why the next job waits for the graphics card, or `null`.
- `card`: the latest reading (see *The card*), taken every `CARD_POLL_S` by the
  host's own reader, never by this request, with `quiet` and `words` from the
  card rule (neither under `CARD_RULE=own`); when it can't be read, only
  `error`; `null` for a backend with no card.
- `accepts` is what this host draws; the connector declares it as the model's
  capabilities.
- `digests`: what the model is. `files` is each model file's sha256 (64 lowercase
  hex) by its name in ComfyUI, and `workflow` the sha256 of the graphs the host
  sends: the generation graph and the one-image edit graph, as canonical JSON
  (sorted keys, no spaces) with an empty prompt and every number of the job 0.
  Hashed once, at start, beside the line (the files are tens of GB): `null` until
  that is done, and `null` for the host's life when a file can't be found under
  `COMFYUI_MODELS` or read, which the log says. A machine's connector makes the
  model's identity from them (sha256 over the sorted file digests and the
  workflow's); a host with no digests serves nothing through it. A file replaced
  after it was hashed (its size or modification time changed, looked at no more
  than every 10 s when `/health` is read) makes `digests` `null` again until the
  new file is hashed. While `digests` is `null` because a file was missing or
  unreadable, the hash is tried again on the same check, so a file put in place
  later is found.

## `POST /v1/tasks/generations`

JSON body.

| Field | |
|---|---|
| `prompt` | required, non-empty |
| `size` | `auto` (1024x1024) or `WxH` inside `accepts.sizes`; each side must be a multiple of `accepts.sizes.multiple` |
| `quality` | `auto` (= `medium`), `low`, `medium`, `high`: the step count |
| `seed` | optional integer; random when absent |
| `n` | absent or `1` |
| `output_format` | absent or `png` |
| `background` | absent, `auto` or `opaque` |
| `model` | ignored (the host has one model) |

Any other field is ignored. A value outside these sets is `400`
`invalid_request_error`, `code: invalid_value`, `param` the field, and a
message naming what is accepted; for `size`, the message names the nearest size
the host draws.

`200` answers at once with the job (below).

## `POST /v1/tasks/edits`

`multipart/form-data`: `image` or `image[]` file parts, 1 to `accepts.references`
of them (PNG, JPEG or WebP), plus the same fields as a generation. The first image
is the edit target and sets the canvas: with `size` absent or `auto` the output
keeps its size, rounded to `multiple` and scaled down inside `max_pixels`; the
others are references the prompt may name as `<image1>` … `<image10>`
(`image1` is the target). A `mask` part is `400 invalid_value`, `param: mask`.
Each image is turned upright by its EXIF orientation first (the size is the
upright one); references are scaled down to about 1 MP. An image that does not
decode is `400 invalid_value`, `param: image`.

`200` answers at once with the job.

## `GET /v1/tasks/{id}`

The job, in the shape of Runway's tasks: `id`, `status`, `createdAt`, and what
its status adds.

| `status` | | Adds |
|---|---|---|
| `PENDING` | in line | `position` (1 is next), `waiting_for`: `"its turn"`, or `"the graphics card"` while the next job waits for the card to be quiet for `CARD_HOLD_S` |
| `THROTTLED` | in line, and another program has used the card for `CARD_HOLD_S` | `position`, `waiting_for: "the graphics card"`, `card` (what was measured) |
| `RUNNING` | drawing | `phase`, `step`, `steps`, `progress`, `since_progress_s`, `eta_s` |
| `SUCCEEDED` | drawn | `output: ["/v1/tasks/{id}/output"]`, `result` |
| `FAILED` | ended without a picture | `failure` (words), `failureCode` |

```json
{"id": "6f1c…", "status": "RUNNING", "createdAt": "2026-01-01T18:02:11Z",
 "phase": "sampling", "step": 12, "steps": 40, "progress": 0.3,
 "since_progress_s": 6.2, "eta_s": 514.8}
```

- `phase`: `preparing` (uploads, loading, the text encoder), `sampling` (the
  steps), `decoding` (the picture made and fetched).
- `eta_s`: during sampling, the steps left at this job's own pace so far; `null`
  in any other phase.
- `result`: `size`, `quality`, `output_format`, `background`, `model`, `host`,
  `seed`, and `timings` (`queue_s`, `load_s`, `run_s`).

| `failureCode` | |
|---|---|
| `generation_failed` | the backend failed (an error, an out-of-memory, ComfyUI stopped answering or lost the job, a black or blank image), or the picture could not be written |
| `stuck` | ComfyUI showed no sign of life for `NO_SIGN_OF_LIFE_S` while it drew on a quiet card |
| `card_taken` | another program took the card while it drew, and ComfyUI stopped the job when told to (a job that ended another way meanwhile fails with that cause) |
| `abandoned` | its turn came and nobody had polled it for `REJOIN_AFTER_S` |
| `host_not_ok` | in line while the host could not draw (its `/health` problem, in `failure`) |
| `host_restarted` | the host restarted before the job finished |

Polling a job (this request, not its output) tells the host its caller is still
waiting on it; see *Identity*. An unknown id, or a job finished over an hour
ago, is `404 not_found`.

## `GET /v1/tasks/{id}/output`

The picture, `image/png`, once the job is `SUCCEEDED`; before that, `404`.

## `POST /unload`

Unloads the model now if it is loaded and no job draws with it, so another
program on the machine (the machine connector's other backend, for its next job)
can have the card. Any body is ignored. Always `200`, saying what it did:

```json
{"unloaded": true, "loaded": false, "why": null}
```

- Nothing loaded: a no-op, `{"unloaded": false, "loaded": false, "why": "nothing is loaded"}`.
- A job drawing (or the model being loaded or unloaded): a no-op, never waiting on
  it, `{"unloaded": false, "loaded": true, "why": "a job is drawing"}`.

Harmless under either card rule; a job in line loads the model again when its turn
comes.

## Jobs

- **Identity.** A job is known by its operation, the fields above as sent, and
  each image's bytes. An identical request rejoins that job when nobody has
  polled it for `REJOIN_AFTER_S` (6 s, three of the switch proxy's 2 s polls),
  whether it waits, draws, or is drawn and not yet collected: a client whose
  connection dropped and asks again gets its job back. While the job is being
  polled, the identical request waits for the next poll (at most
  `REJOIN_AFTER_S`): a poll means another caller holds the job, and this request
  gets its own. Fetching the output, or reading a `FAILED` job, collects it, and
  the next identical request is a new job. A failed job's identity ends as it
  fails.
- **Kept an hour.** A finished job and its picture are kept on disk under
  `IMAGE_HOST_DATA` for an hour, collected or not; one past its hour is gone
  whenever it is next asked for (submit, poll or output), and its files go at
  the next expiry pass. A file Windows won't let go of is tried again at each
  pass. A host that restarts marks the jobs it had not finished
  `FAILED host_restarted`, and keeps the rest. A job's record that can't be
  written costs it only that; a picture that can't be written fails it.
- **First come, first served**, with no cap on the line. When a job's turn comes
  (after the card is quiet) and nobody has polled it for `REJOIN_AFTER_S`, its
  caller has left: it ends `FAILED abandoned` and the next is drawn. A job
  already drawing is never ended because its caller left.
- **Stuck.** A drawing job is watched every second. It is stuck when ComfyUI has
  shown no sign of life for `NO_SIGN_OF_LIFE_S` (30 s) while no other program is
  using the card. The signs of life (either is enough):
  - any event of its prompt on ComfyUI's websocket (execution_start,
    execution_cached, executing, progress, progress_state, executed, …);
  - the card computing: its utilization (nvidia-smi) over `CARD_IDLE_PERCENT`
    (5). It is the whole card's, so another program computing on it keeps a job
    alive too; Windows' count of ComfyUI's own use reads nothing (*The card*).
    While a job shows no progress for `NO_SIGN_OF_LIFE_S`, the log says which
    sign keeps it alive, once a minute per kind, and says so when the card alone
    does.
  ComfyUI's process (its reads from disk, its page faults) is not read: the host
  can't open it, and idle ComfyUI reads and faults by itself.
  No check depends on the job's size, quality or number of images, and there is
  no other clock. A busy card is not judged: another program's work would hide
  ComfyUI's. A card that can't be read counts as quiet, and the job is judged on
  its events alone.
  - A stuck job is told to stop (ComfyUI's `/interrupt` for its prompt) and ends
    `FAILED stuck` at once, without waiting on ComfyUI; the model is unloaded.
    Until ComfyUI lets go of the prompt, the host is not ok and jobs in line fail
    `host_not_ok`: a person has to look. The host never restarts ComfyUI. Once
    ComfyUI holds no prompt, the host draws again.
- **What the host asks ComfyUI.** Its websocket stays open for the host's life,
  with a ping every 30 s (aiohttp's heartbeat), which notices a dead link. While
  the websocket is down (it reconnects every second), the host asks ComfyUI how
  the job stands (`/history`, `/queue`) when it drops, when it is back, and every
  60 s between: twice `NO_SIGN_OF_LIFE_S`, so the host's own questions never
  keep a silent ComfyUI alive. While
  ComfyUI holds a prompt it was told to stop, the host asks `/queue` each second
  until it lets go; no job draws meanwhile.
- **The card comes first** (the `comfyui` backend, `CARD_RULE=share`, the
  default). The host's reader takes a
  reading every `CARD_POLL_S` (2 s). Another program is using the card when
  every program but ComfyUI together holds over `CARD_OTHER_MB` of its memory,
  whether or not the host is drawing.
  - A job starts only once the card has been quiet for `CARD_HOLD_S` (10 s).
    Until then the line waits: `PENDING` (waiting for the graphics card), and
    `THROTTLED` once another program has used the card for `CARD_HOLD_S`, on
    which the proxy walks on. Neither is stuck.
  - A drawing job gives the card up when another program has used it for
    `CARD_HOLD_S` straight: ComfyUI is told to stop its prompt, and the job runs
    to ComfyUI's own end of it, still watched for signs of life, with no other
    deadline. If ComfyUI ends it for the stop, it ends `FAILED card_taken` and the
    model is unloaded; if ComfyUI finished the picture anyway, the job succeeds
    with it; if it ended another way (ComfyUI stopped answering, say), it fails
    with that cause.
  - An idle loaded model is unloaded as soon as another program uses the card.
  - A card that can't be read (ComfyUI's process not found, Windows counting no
    memory for it, `nvidia-smi` failing) is never read as ComfyUI using nothing.
    Briefly, the line waits `PENDING`, never `THROTTLED`; for `CARD_HOLD_S`, or
    with no reading for `CARD_STALE_S` (10 s), the host is not ok and the line
    fails `host_not_ok` at once ("the PC's graphics card can't be read"), while
    a job draws too. A job already drawing goes on, watched for stuck.
- **The card is the jobs'** (`CARD_RULE=own`, on a machine whose card is for
  jobs). The host does not judge the card at all: no `PENDING` or `THROTTLED`
  for it, no `card_taken`, no unload because another program uses it, no
  `host_not_ok` because it can't be read, and `/health.busy` is always `null`.
  The reader still reads it, and the card computing is still a sign of life, so
  *Stuck* is judged as before (every card counts as quiet), and the idle unload
  stays. Another program on the card shares it as it can; the machine connector
  frees the card from its other backend before each job (`POST /unload` here).
- **Load on demand, unload when idle.** The model loads for the first job and is
  unloaded after `IDLE_UNLOAD_S` (600) without one, freeing the card. A failed
  job unloads it too.
- **Steps by quality** (Qwen-Image-2.1, euler, cfg 1): low 16, medium 25, high 40.

## The card

Each reading, every `CARD_POLL_S`, takes, without asking ComfyUI anything:

- **Memory by process**: Windows' `GPU Process Memory(*)\Dedicated Usage`
  (`pdh.dll`), one instance per process and adapter (LUID). ComfyUI is the
  process listening on its port (`netstat -ano`, IPv4 or IPv6). The adapter is
  the one where ComfyUI holds the most; every other process's memory on it, added
  up, is `others_mb`. Neither `nvidia-smi` (no per-process figures under WDDM) nor
  ComfyUI's `/system_stats` (it misses the weights its allocator places outside
  torch) can split the card this way.
- **The whole card**: `nvidia-smi`'s `utilization.gpu` (`gpu_percent`) and
  `memory.used` (`used_mb`).
ComfyUI's process is known by its pid alone and never opened. The card rule
(busy or quiet) reads memory only; the stuck rule, the card's utilization (see
*Stuck*). Whatever part can't be read makes the whole reading unreadable.

### Measured

The defaults were set from a measurement on one Windows PC (a by-hand tool, not
published, which restarts ComfyUI and samples every second), never asking
ComfyUI anything but at a stage's edges, through a cold 1536x1024 generation, a
warm two-image edit, 120 s loaded and idle with nothing sent to ComfyUI, and 60 s
at rest after its models are freed. Its summary gives, per stage and per kind of
sign, the longest stretch with no sign (with all signs, and with the host's:
events and the card), the rows it could not read, the card's
utilization while ComfyUI samples and while it is idle, the adapters seen, and
other programs' memory at rest. It ran 401 s with no unreadable row. What each
reading decided:

- **The card's utilization is the computing sign.** While ComfyUI sampled, the
  card read 98.7% on average and Windows' count of ComfyUI's own engine use
  (`GPU Engine(*)\Utilization Percentage`) read 0 throughout. The per-process
  count is not read; the card's is, over `CARD_IDLE_PERCENT` (5): it read 0
  loaded and idle.
- **`NO_SIGN_OF_LIFE_S` stays 30 s.** Through both drawings, the longest stretch
  with neither of the host's signs (events, the card) was 0 s. The card alone
  went 1.0 s without a sign (while preparing); the prompt's events alone, 6.1 s.
- **Page faults are not a sign.** Loaded and idle for 120 s with nothing asked
  of it, ComfyUI faulted pages in 4 times and read from disk once; at rest it
  faulted 3 times in 59 s. Faults were idle ComfyUI's most frequent sign: with
  them, its longest idle stretch without a sign was 53.4 s; with reads alone,
  118.8 s. Each would put off judging a hung ComfyUI. The card computing covered
  the cold generation on 100 of its 101 rows, loads included; that a model
  moving from memory to the card always shows there is inferred, not measured.
- **ComfyUI's process is not read** (found once the host ran in service). The
  measurement ran as an administrator, which can open any process. In service,
  ComfyUI and the host are scheduled tasks, both as Local Service, and each
  process's token carries its own task's SID, which its default DACL grants
  access to rather than Local Service: neither task's process can open the
  other's, even for limited query (error 5). So the host reads neither ComfyUI's
  disk reads nor its page faults. Nothing is lost: events and the card left no
  healthy stretch without a sign (0 s, above), and loaded and idle the reads
  were what could keep a hung ComfyUI alive. With events and the card alone, idle
  ComfyUI showed no sign for its whole 120 s (119.8 s), and none for 59.4 s at
  rest.
- **One adapter.** Windows counted two LUIDs. Only one held memory, ComfyUI's
  among it (9905 MB at most for one process); the other held 0 MB. The host
  reads the adapter where ComfyUI holds the most.
- **`CARD_OTHER_MB` is 3896**: other programs held 2872 MB on every reading,
  plus 1 GiB, room for the desktop to grow without counting as another program.
  A desktop that holds more at rest needs its own: its `/health` `card.others_mb`
  at rest, plus 1024.
- **Timings**: the cold generation (1536x1024, medium, every model loaded from
  disk) took 102.6 s; the warm edit (two images, 992x736, medium), 72.8 s.
