# Image host

One small HTTP server that draws images on the computer it runs on, through a
ComfyUI beside it. Its client is the machine connector, `apiary-machine`, on the
same computer, which serves it to Apiary; the API is `API.md`. It has no
authentication, so it listens on `127.0.0.1` only, and so does its ComfyUI.

Standard library plus Pillow and aiohttp, and no pip installs: it runs on the
Python ComfyUI's Windows portable build ships (which has both). Uploaded images
are decoded, turned upright by EXIF, made RGB and re-encoded as PNG before a
backend sees them.

| File | What |
|---|---|
| `image_host.py` | the server: validation, jobs and their identity, the line, the card reader, the card rule and the stuck rule, idle unload, the black-image check, the model's digests |
| `backends/comfyui_backend.py` | Qwen-Image-2.1 through ComfyUI on `127.0.0.1:8188`, followed over one websocket; the workflow is built here |
| `backends/fake_backend.py` | draws a gradient, step by step; for tests and for trying the API with no model |
| `setup/setup-windows.ps1` | installs ComfyUI, the model and this host on a Windows PC with an NVIDIA card, and draws a first picture (below) |

## Setting up a Windows PC

`setup/setup-windows.ps1`, run from an elevated PowerShell, does the whole
install and is safe to run again: it checks the card, its driver, the free disk
and outbound HTTPS; installs ComfyUI's portable build at a pinned version
(checked by sha256); downloads the model's files from Hugging Face at a pinned
commit (each checked by sha256 and size); copies this host beside them; and
registers both servers as tasks that start at boot as Local Service, on
`127.0.0.1` only, with no firewall rule. Its last step draws one test picture
and reports the wall time, the card's peak memory and the system's peak memory,
or says plainly that the model does not fit.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\setup\setup-windows.ps1
```

| Parameter | Default | |
|---|---|---|
| `-Root` | `%ProgramData%\ApiaryImageHost` | everything it installs: ComfyUI, the models, this host, logs |
| `-ModelSet` | `qwen-image-2.1-int8` | which entry of the script's model sets (`$ModelSets`); another quantisation is one more entry |
| `-CardOtherMB` | the host's default | `CARD_OTHER_MB`: memory other programs may hold on the card before it counts as in use |
| `-ComfyUIArgs` | none | more arguments for ComfyUI's command line (`--lowvram`, say) |
| `-DrawTimeoutMinutes` | `30` | how long the test picture may take |

It ends with one line a program can read, `IMAGE-HOST-SETUP {json}`, and exit
code 0 (drawn), 3 (the model does not fit this computer: nothing is removed),
or 1 (anything else, said in words). To remove it all, from an elevated
PowerShell: `Unregister-ScheduledTask -TaskPath '\Apiary\' -TaskName comfyui,
image-host -Confirm:$false`, end the `python.exe` processes that run from the
`-Root` folder (or restart Windows), then delete the folder.

## How a job runs

A request becomes a job (`API.md`, *Jobs*); one worker draws them in arrival
order. Before each job it waits for the card to be quiet (other programs' memory
on the card, from Windows' per-process count), skips the job if its caller has
left, loads the model if it isn't, and draws. A reader thread samples the card
every 2 s (`API.md`, *The card*); nothing else reads it.

The ComfyUI backend keeps one websocket open to ComfyUI for the host's life, as
client `image-host`, and names each prompt's id itself, so every message for the
job reaches it: the node running (the phase), each sampler step, the output, the
end. Each event is a sign of life. If the websocket drops, the backend asks ComfyUI over HTTP how the prompt
stands: finished (the picture is fetched), still held (it waits for the
websocket), gone (ComfyUI restarted: the job fails), or no answer (ComfyUI
stopped: the job fails).

While a job draws, a watch checks it every second. Stuck (no sign of life from
ComfyUI for 30 s on a card no other program is using) tells ComfyUI to stop and
fails the job at once; the host draws nothing more until ComfyUI lets go of the
prompt. While a job shows no progress, the log says what keeps it alive, once a
minute per kind of sign. Another program taking the card's memory for 10 s tells
ComfyUI to stop, and the job ends `card_taken` when ComfyUI ends the prompt for
it. A card unreadable for 10 s fails the jobs in line at once. Telling ComfyUI to stop posts its
`/interrupt` with the prompt's id; unloading posts `/free` (unload models, free
memory). A failed job is unloaded only after
its exception is gone, since its traceback can hold the model.

Jobs live in `IMAGE_HOST_DATA`: `jobs/<id>.json` and `jobs/<id>.png`, kept an hour
after they finish. The setup script makes it a folder the service (Local
Service) may write.

The card reader is Windows' (its per-process GPU memory counters, `netstat` and
`nvidia-smi`): the `comfyui` backend runs on Windows with an NVIDIA card.

## Settings (environment)

| Variable | Default | |
|---|---|---|
| `IMAGE_HOST_BACKEND` | `fake` | `comfyui` or `fake` |
| `IMAGE_HOST_NAME` | the backend's name | `host` in replies |
| `IMAGE_HOST_PORT` | `8190` | |
| `IMAGE_HOST_BIND` | `127.0.0.1` | the address it listens on; it has no authentication, so keep it loopback |
| `IMAGE_HOST_DATA` | `data` next to `image_host.py` | jobs and their pictures |
| `IDLE_UNLOAD_S` | `600` | unload after this long without a job |
| `CARD_RULE` | `share` | `share`: the card comes first, and the host steps aside for other programs; `own`: on a machine whose card is for jobs, the host never judges the card (API.md, *The card comes first*) |
| `CARD_OTHER_MB` | `3896` | memory every other program together may hold before the card counts as in use; set it to `/health`'s `card.others_mb` at rest plus 1024 on a desktop that holds more |
| `CARD_IDLE_PERCENT` | `5` | utilization over which the card is computing: a sign of life |
| `NO_SIGN_OF_LIFE_S` | `30` | a drawing job with no sign of life for this long on a quiet card is stuck |
| `CARD_HOLD_S` | `10` | how long the card must be quiet before a job starts, in use before a job steps aside, or unreadable before the host is not ok |
| `CARD_POLL_S` | `2` | how often the host's reader reads the card |
| `CARD_STALE_S` | `10` | a reading older than this means the card isn't being read |
| `REJOIN_AFTER_S` | `6` | an identical request rejoins a job nobody has polled for this long; a job nobody has polled for this long when its turn comes is abandoned |
| `COMFYUI_URL` | `http://127.0.0.1:8188` | |
| `COMFYUI_UNET`, `COMFYUI_CLIP`, `COMFYUI_VAE` | the Qwen-Image-2.1 int8 files | model file names in ComfyUI |
| `COMFYUI_MODELS` | `ComfyUI/models` beside the Python the host runs on, when there is one | ComfyUI's models folder, where the three files are found (`diffusion_models` or `unet`, `text_encoders` or `clip`, `vae`) and hashed for `/health.digests`. Only this folder is looked in: files ComfyUI finds through its `extra_model_paths.yaml` are not, so `digests` stays `null` until `COMFYUI_MODELS` names the folder that holds them |

Steps by quality (Qwen-Image-2.1): low 16, medium 25, high 40. Size multiple: 32.
How the card settings were measured and what each reading decided is in
`API.md`, *The card*.

## Tests

```sh
python3 -m unittest
```

In this folder. Needs Pillow and aiohttp. The fake backend, fake card readings,
and a fake ComfyUI (aiohttp) for the websocket backend; no model is loaded.
