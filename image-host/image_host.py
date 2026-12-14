#!/usr/bin/env python3
"""Image host: one small HTTP server that draws images on this machine, one job at a time.

The contract is API.md next to this file. Standard library plus Pillow, and aiohttp for the
ComfyUI backend's websocket; the Python of ComfyUI's Windows portable build ships both.
"""
import ctypes
import datetime
import hashlib
import io
import json
import math
import os
import re
import secrets
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# The embedded Python on Windows ignores the script's folder; put it on the path.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from backends.comfyui_backend import Interrupted  # noqa: E402 (stdlib only at import)

MIN_SIDE, MAX_SIDE, MAX_PIXELS = 256, 2048, 4194304
MAX_REFERENCES = 10
REF_MAX_PIXELS = 1024 * 1024  # references 2..10 are scaled down to about 1 MP
QUALITIES = ["auto", "low", "medium", "high"]
BACKGROUNDS = ["auto", "opaque"]
OUTPUT_FORMATS = ["png"]
MAX_BODY = 200 * 1024 * 1024
SEED_LIMIT = 2 ** 32
# The fields a job's identity is made of, with the operation and each image's bytes.
IDENTITY_FIELDS = ("prompt", "size", "quality", "seed", "n", "background", "output_format")

# A job's phases, in order, as the task shows them. Preparing is everything before the
# sampler (uploads, loaders, the text encoder).
PREPARING, SAMPLING, DECODING, FINISHED = "preparing", "sampling", "decoding", "finished"

def log(msg):
    sys.stderr.write(time.strftime("%Y-%m-%d %H:%M:%S ") + msg + "\n")
    sys.stderr.flush()


# ---------- configuration ----------

def config_from_env(env=None):
    env = os.environ if env is None else env
    backend = env.get("IMAGE_HOST_BACKEND", "fake")
    default_host = "comfyui" if backend == "comfyui" else "fake"
    here = os.path.dirname(os.path.abspath(__file__))
    return {
        "host": env.get("IMAGE_HOST_NAME", default_host),
        "backend": backend,
        # Loopback unless told otherwise: the host has no authentication, and its one client
        # (the machine connector) runs on the same computer.
        "bind": env.get("IMAGE_HOST_BIND", "127.0.0.1"),
        "port": int(env.get("IMAGE_HOST_PORT", "8190")),
        "data": env.get("IMAGE_HOST_DATA", os.path.join(here, "data")),
        "idle_unload_s": float(env.get("IDLE_UNLOAD_S", "600")),
        # Other programs held 2872 MB of the card at rest on the PC this was measured on (API.md,
        # *The card*); 1 GiB over that. A desktop that holds more at rest sets its own.
        "card_other_mb": int(env.get("CARD_OTHER_MB", "3896")),
        "card_idle_percent": int(env.get("CARD_IDLE_PERCENT", "5")),
        "no_sign_of_life_s": float(env.get("NO_SIGN_OF_LIFE_S", "30")),
        "card_hold_s": float(env.get("CARD_HOLD_S", "10")),
        "card_poll_s": float(env.get("CARD_POLL_S", "2")),
        "card_stale_s": float(env.get("CARD_STALE_S", "10")),
        # share: the card comes first, and the host steps aside for other programs. own: the
        # card is for jobs (a machine whose card is for jobs), and the host never judges it.
        "card_rule": card_rule(env.get("CARD_RULE", "share")),
        "rejoin_after_s": float(env.get("REJOIN_AFTER_S", "6")),
        "comfyui_url": env.get("COMFYUI_URL", "http://127.0.0.1:8188"),
        "comfyui_unet": env.get("COMFYUI_UNET", "qwen_image_2.1_int8_convrot.safetensors"),
        "comfyui_clip": env.get("COMFYUI_CLIP", "qwen3vl_8b_int8_convrot.safetensors"),
        "comfyui_vae": env.get("COMFYUI_VAE", "qwen_image_2.1_vae_bf16.safetensors"),
        "comfyui_models": env.get("COMFYUI_MODELS", default_models_dir()),
        "tick_s": 1.0,          # how often a drawing job is watched
        "keep_s": 3600.0,       # a finished job and its picture are kept this long
    }


def card_rule(value):
    if value not in ("share", "own"):
        raise SystemExit("CARD_RULE must be share or own, not %r" % value)
    return value


def default_models_dir():
    """ComfyUI's model folder beside the Python the host runs on: the portable build keeps its
    Python in python_embeded/ and its models in ComfyUI/models/. Empty when there is none."""
    here = os.path.join(os.path.dirname(os.path.abspath(sys.executable)), os.pardir, "ComfyUI", "models")
    return os.path.normpath(here) if os.path.isdir(here) else ""


def make_backend(cfg):
    name = cfg["backend"]
    if name == "comfyui":
        from backends.comfyui_backend import ComfyUIBackend
        return ComfyUIBackend(cfg["comfyui_url"], cfg["comfyui_unet"], cfg["comfyui_clip"], cfg["comfyui_vae"],
                              models_dir=cfg["comfyui_models"])
    if name == "fake":
        from backends.fake_backend import FakeBackend
        return FakeBackend()
    raise SystemExit("IMAGE_HOST_BACKEND must be comfyui or fake, not %r" % name)


# ---------- digests (what the model is: its files and its workflow) ----------

def sha256_file(path, chunk=4 << 20):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def file_stamp(path):
    """What says a file changed without reading it: its size and modification time."""
    st = os.stat(path)
    return (st.st_size, st.st_mtime_ns)


def manifest_digests(backend, stamps=None):
    """/health's digests: each model file's sha256 by its name, and the workflow's. A machine's
    connector (apiary-machine) makes the model's identity from them. Raises when a file
    can't be found or read: then there are none. stamps, when given, gets each file's stamp as
    it was before it was read."""
    files, workflow = backend.manifest()
    out = {}
    for name, path in files:
        if not path:
            raise FileNotFoundError("%s is not in ComfyUI's model folders" % name)
        if stamps is not None:
            stamps[path] = file_stamp(path)
        out[name] = sha256_file(path)
    return {"files": out, "workflow": hashlib.sha256(workflow).hexdigest()}


# ---------- the card (the card rule and the stuck rule read these) ----------

def _run(cmd):
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    return subprocess.run(cmd, capture_output=True, text=True, timeout=15, creationflags=flags).stdout


class CardUnreadable(Exception):
    """The card can't be read, or its use can't be told apart: ComfyUI's from other programs'."""


def listening_pid(netstat, port):
    """The pid listening on TCP `port` on loopback or every address, IPv4 or IPv6, in
    `netstat -ano`."""
    for line in netstat.splitlines():
        cols = line.split()
        if (len(cols) >= 5 and cols[0] == "TCP" and cols[3] == "LISTENING"
                and cols[1] in ("127.0.0.1:%d" % port, "0.0.0.0:%d" % port, "[::]:%d" % port, "[::1]:%d" % port)):
            return int(cols[4])
    return None


def card_memory(instances, comfyui_pid):
    """ComfyUI's and every other program's dedicated video memory in MB, on the adapter
    that holds ComfyUI's allocation, from one sample of Windows' per-process counters:
    (instance, bytes) pairs named "pid_<pid>_luid_<luid>_phys_<n>". Another adapter's
    figures (a second GPU, a software one) are not this card's."""
    per = {}
    for name, value in instances:
        m = re.match(r"pid_(\d+)_luid_(0x[0-9A-Fa-f]+_0x[0-9A-Fa-f]+)_phys_\d+$", name)
        if m:
            pids = per.setdefault(m.group(2), {})
            pids[int(m.group(1))] = pids.get(int(m.group(1)), 0) + value
    ours = {luid: pids[comfyui_pid] for luid, pids in per.items() if comfyui_pid in pids}
    if not ours:
        raise CardUnreadable("Windows counts no video memory for ComfyUI's process (pid %d), so its "
                             "share of the card can't be told apart" % comfyui_pid)
    luid = max(sorted(ours), key=ours.get)
    pids = per[luid]
    return {"luid": luid, "comfyui_mb": int(pids[comfyui_pid] / 2 ** 20),
            "others_mb": int(sum(v for pid, v in pids.items() if pid != comfyui_pid) / 2 ** 20)}


def nvidia_smi(text):
    """(gpu_percent, used_mb) from `nvidia-smi --query-gpu=utilization.gpu,memory.used
    --format=csv,noheader,nounits`: the first GPU's line."""
    try:
        gpu, used = [int(x.strip()) for x in text.strip().splitlines()[0].split(",")]
    except (ValueError, IndexError):
        raise CardUnreadable("nvidia-smi answered %r" % text[:200])
    return gpu, used


class PdhCounters:
    """One open query of Windows' GPU counters through pdh.dll: each process's dedicated
    video memory (`GPU Process Memory(*)\\Dedicated Usage`, bytes). nvidia-smi shows no
    per-process figures under WDDM."""
    MEMORY = "\\GPU Process Memory(*)\\Dedicated Usage"
    MORE = 0x800007D2
    LARGE = 0x00000400

    def __init__(self):
        from ctypes import wintypes
        self.w = wintypes
        self.pdh = ctypes.WinDLL("pdh")
        self.query = wintypes.HANDLE()
        self.memory = wintypes.HANDLE()
        self._check("PdhOpenQuery", self.pdh.PdhOpenQueryW(None, 0, ctypes.byref(self.query)))
        self._check("PdhAddEnglishCounter", self.pdh.PdhAddEnglishCounterW(
            self.query, self.MEMORY, 0, ctypes.byref(self.memory)))

    @staticmethod
    def _check(what, st, ok=0):
        if (st & 0xFFFFFFFF) != ok:
            raise CardUnreadable("%s failed (%#x)" % (what, st & 0xFFFFFFFF))

    def sample(self):
        """[(instance, bytes)], one moment."""
        self._check("PdhCollectQueryData", self.pdh.PdhCollectQueryData(self.query))
        return self._array(self.memory)

    def _array(self, counter):
        w = self.w

        class Value(ctypes.Structure):
            class U(ctypes.Union):
                _fields_ = [("long", ctypes.c_long), ("double", ctypes.c_double), ("large", ctypes.c_longlong)]
            _fields_ = [("status", w.DWORD), ("u", U)]

        class Item(ctypes.Structure):
            _fields_ = [("name", w.LPWSTR), ("value", Value)]
        size, count = w.DWORD(0), w.DWORD(0)
        st = self.pdh.PdhGetFormattedCounterArrayW(counter, self.LARGE, ctypes.byref(size), ctypes.byref(count), None)
        if (st & 0xFFFFFFFF) == 0 and size.value == 0:
            return []
        self._check("PdhGetFormattedCounterArray", st, self.MORE)
        buf = (ctypes.c_byte * size.value)()
        self._check("PdhGetFormattedCounterArray", self.pdh.PdhGetFormattedCounterArrayW(
            counter, self.LARGE, ctypes.byref(size), ctypes.byref(count), buf))
        items = ctypes.cast(buf, ctypes.POINTER(Item))
        return [(items[i].name, items[i].value.u.large)
                for i in range(count.value)
                if items[i].value.status in (0, 1)]  # PDH_CSTATUS_VALID_DATA, PDH_CSTATUS_NEW_DATA

    def close(self):
        self.pdh.PdhCloseQuery(self.query)


class SystemProbes:
    """The card as the host reads it, every reading from one moment: ComfyUI's dedicated
    memory apart from every other program's (Windows' counters, on ComfyUI's adapter), and
    the whole card's utilization and memory in use (nvidia-smi). ComfyUI is the process
    listening on its port, known by its pid alone: its process is never opened, since
    another task's process can't open it (API.md, *The card*). Its own count (/system_stats)
    misses the weights its allocator places outside torch, so Windows' count is the one used.
    Whatever can't be read makes the reading unreadable."""

    def __init__(self, comfyui_port):
        self.port = comfyui_port
        self.pdh = None

    def card(self):
        reading, problems = {}, []
        pid = listening_pid(_run(["netstat", "-ano"]), self.port)
        if pid is None:
            raise CardUnreadable("no process listens on port %d, so ComfyUI's share of the card can't "
                                 "be told apart" % self.port)
        reading["comfyui_pid"] = pid
        try:
            if self.pdh is None:
                self.pdh = PdhCounters()
            try:
                memory = self.pdh.sample()
            except Exception:
                self.pdh.close()
                self.pdh = None  # opened again for the next reading
                raise
            reading.update(card_memory(memory, pid))
        except CardUnreadable as e:
            problems.append(str(e))
        try:
            reading["gpu_percent"], reading["used_mb"] = nvidia_smi(_run(
                ["nvidia-smi", "--query-gpu=utilization.gpu,memory.used", "--format=csv,noheader,nounits"]))
        except (OSError, subprocess.SubprocessError) as e:
            problems.append("nvidia-smi failed: %s" % e)
        except CardUnreadable as e:
            problems.append(str(e))
        if problems:
            raise CardUnreadable("; ".join(problems))
        return reading


def card_quiet(reading, cfg):
    """(quiet, words) for one card reading: another program is using the card when every
    program but ComfyUI together holds more than card_other_mb of its memory."""
    other = reading["others_mb"]
    if other > cfg["card_other_mb"]:
        return False, "other programs use %d MB of the card (over %d)" % (other, cfg["card_other_mb"])
    return True, "other programs use %d MB of the card" % other


# The kinds of sign of life (API.md, *The card*, says what settled them): an event of the
# job's prompt on ComfyUI's websocket, and the whole card computing (nvidia-smi). Only the
# first is the prompt's own: the card is every program's. So when the card alone keeps a
# job without progress alive, the log says so.
EVENTS, COMPUTING = "events", "computing"
NOT_THE_PROMPTS = {COMPUTING: "the whole card's use"}
SIGN_LOG_S = 60.0  # what keeps a job without progress alive is logged at most this often per kind


def signs_of_life(reading, cfg):
    """What in this reading shows ComfyUI working: [(kind, words)], [] when nothing does."""
    gpu = reading["gpu_percent"]
    if gpu > cfg["card_idle_percent"]:
        return [(COMPUTING, "the card computing (%d%%)" % gpu)]
    return []


# ---------- images ----------

def normalize_images(images):
    """Decode each upload fully, turn it upright by its EXIF, make it RGB and re-encode it
    as PNG. The target (first) is kept inside MAX_PIXELS, references inside about 1 MP.
    Returns (pngs, (width, height) of the upright target). A bad image is a 400."""
    from PIL import Image, ImageOps
    pngs, target = [], None
    for i, data in enumerate(images):
        problem = None
        try:
            with Image.open(io.BytesIO(data)) as raw:
                if raw.format not in ("PNG", "JPEG", "WEBP"):
                    problem = "is %s, not PNG, JPEG or WebP" % raw.format
                else:
                    raw.load()
                    im = ImageOps.exif_transpose(raw).convert("RGB")
        except Exception as e:  # PIL raises many kinds for broken or hostile files
            problem = "could not be read (%s)" % e
        if problem:
            raise invalid("image", "image %d %s" % (i + 1, problem))
        w, h = im.size
        if i == 0:
            target = (w, h)
        limit = MAX_PIXELS if i == 0 else REF_MAX_PIXELS
        if w * h > limit:
            scale = math.sqrt(limit / (w * h))
            im = im.resize((max(1, int(w * scale)), max(1, int(h * scale))), Image.Resampling.LANCZOS)
        out = io.BytesIO()
        im.save(out, format="PNG", compress_level=1)
        pngs.append(out.getvalue())
    return pngs, target


def png_size_and_blank(png, tolerance=2):
    """(width, height, blank) of the backend's output. Blank: every colour sample is
    within `tolerance` of one value."""
    from PIL import Image
    with Image.open(io.BytesIO(png)) as im:
        im.load()
        w, h = im.size
        extrema = im.convert("RGB").getextrema()
    lo, hi = min(e[0] for e in extrema), max(e[1] for e in extrema)
    return w, h, hi - lo <= 2 * tolerance


# ---------- sizes ----------

def fit_size(w, h, multiple):
    """The nearest size this host draws to w x h, keeping the aspect."""
    scale = min(1.0, math.sqrt(MAX_PIXELS / (w * h)), MAX_SIDE / max(w, h))
    w, h = w * scale, h * scale

    def side(v):
        return min(MAX_SIDE, max(MIN_SIDE, int(v / multiple + 0.5) * multiple))
    W, H = side(w), side(h)
    while W * H > MAX_PIXELS:
        if W >= H:
            W -= multiple
        else:
            H -= multiple
    return W, H


def size_ok(w, h, multiple):
    return (MIN_SIDE <= w <= MAX_SIDE and MIN_SIDE <= h <= MAX_SIDE and w * h <= MAX_PIXELS
            and w % multiple == 0 and h % multiple == 0)


# ---------- requests ----------

class Refusal(Exception):
    def __init__(self, status, code, message, param=None):
        super().__init__(message)
        self.status, self.code, self.message, self.param = status, code, message, param

    def body(self):
        return {"error": {"type": "invalid_request_error", "code": self.code, "message": self.message,
                          "param": self.param}}


def invalid(param, message):
    return Refusal(400, "invalid_value", message, param)


def not_found(message):
    return Refusal(404, "not_found", message)


def parse_request(fields, images, multiple, steps):
    """Validate a generation or edit. `fields` maps names to JSON values (or form strings);
    `images` is a list of bytes, empty for a generation. Returns the job's spec."""
    prompt = fields.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip():
        raise invalid("prompt", "prompt is required and must be a non-empty string")

    n = fields.get("n")
    if n is not None and (isinstance(n, bool) or str(n).strip() != "1"):
        raise invalid("n", "n must be 1 (one image per request)")
    fmt = fields.get("output_format")
    if fmt is not None and fmt not in OUTPUT_FORMATS:
        raise invalid("output_format", "output_format must be one of %s" % OUTPUT_FORMATS)
    bg = fields.get("background")
    if bg is not None and bg not in BACKGROUNDS:
        raise invalid("background", "background must be one of %s" % BACKGROUNDS)
    quality = fields.get("quality", "auto")
    if quality is None:
        quality = "auto"
    if quality not in QUALITIES:
        raise invalid("quality", "quality must be one of %s" % QUALITIES)
    quality = "medium" if quality == "auto" else quality

    seed = fields.get("seed")
    if seed is None or seed == "":
        seed = secrets.randbelow(SEED_LIMIT)
    else:
        if isinstance(seed, str) and re.fullmatch(r"\d+", seed.strip()):
            seed = int(seed)
        if isinstance(seed, bool) or not isinstance(seed, int) or not 0 <= seed < SEED_LIMIT:
            raise invalid("seed", "seed must be an integer from 0 to %d" % (SEED_LIMIT - 1))

    rule = ("sides must be multiples of %d from %d to %d, at most %d pixels"
            % (multiple, MIN_SIDE, MAX_SIDE, MAX_PIXELS))
    size = fields.get("size", "auto")
    width = height = None
    if size is not None and size != "auto":
        m = re.fullmatch(r"(\d+)x(\d+)", str(size).strip())
        if not m:
            raise invalid("size", "size must be auto or WxH; %s" % rule)
        width, height = int(m.group(1)), int(m.group(2))
        if not size_ok(width, height, multiple):
            if width and height:
                nw, nh = fit_size(width, height, multiple)
                raise invalid("size", "size %s is not drawn here; %s; nearest is %dx%d"
                              % (size, rule, nw, nh))
            raise invalid("size", "size %s is not drawn here; %s" % (size, rule))

    pngs, target = normalize_images(images) if images else ([], None)
    if width is None:
        width, height = fit_size(target[0], target[1], multiple) if target else (1024, 1024)

    return {"prompt": prompt, "width": width, "height": height, "quality": quality,
            "steps": steps[quality], "seed": seed, "images": pngs}


def identity(op, fields, images):
    """A job's identity: the operation, the fields that shape the picture as the client sent
    them, and each image's bytes in order. An identical request is the same job."""
    h = hashlib.sha256()
    h.update(json.dumps([op] + [[k, fields.get(k)] for k in IDENTITY_FIELDS]).encode())
    for data in images:
        h.update(hashlib.sha256(data).digest())
    return h.hexdigest()


def parse_multipart(body, content_type):
    """[(name, filename or None, bytes)] from a multipart/form-data body."""
    m = re.search(r'boundary="?([^";]+)"?', content_type)
    if not m:
        raise invalid(None, "multipart body without a boundary")
    delim = b"--" + m.group(1).encode()
    parts = []
    for chunk in body.split(delim)[1:]:
        if chunk.startswith(b"--"):
            break
        chunk = chunk[2:] if chunk.startswith(b"\r\n") else chunk
        head, sep, data = chunk.partition(b"\r\n\r\n")
        if not sep:
            continue
        if data.endswith(b"\r\n"):
            data = data[:-2]
        headers = head.decode("utf-8", "replace")
        disp = re.search(r"content-disposition:([^\r\n]*)", headers, re.I)
        if not disp:
            continue
        name = re.search(r'\bname="([^"]*)"', disp.group(1))
        fname = re.search(r'\bfilename="([^"]*)"', disp.group(1))
        parts.append((name.group(1) if name else "", fname.group(1) if fname else None, data))
    return parts


def edit_fields(body, ctype):
    """(fields, images) of an edit's multipart body."""
    if "multipart/form-data" not in ctype:
        raise invalid(None, "edits take multipart/form-data")
    fields, images = {}, []
    for name, fname, data in parse_multipart(body, ctype):
        if name in ("image", "image[]"):
            images.append(data)
        elif name == "mask":
            raise invalid("mask", "this host takes no mask")
        elif fname is None:
            fields[name] = data.decode("utf-8", "replace")
    if not images:
        raise invalid("image", "an edit needs 1 to %d images" % MAX_REFERENCES)
    if len(images) > MAX_REFERENCES:
        raise invalid("image", "an edit takes at most %d images" % MAX_REFERENCES)
    return fields, images


def generation_fields(body):
    try:
        fields = json.loads(body or b"null")
    except ValueError:
        raise invalid(None, "the body must be JSON")
    if not isinstance(fields, dict):
        raise invalid(None, "the body must be a JSON object")
    return fields


# ---------- jobs ----------

STATUS = {"running": "RUNNING", "succeeded": "SUCCEEDED", "failed": "FAILED"}  # queued: PENDING or THROTTLED


def _write_synced(path, obj, **dump):
    """Write JSON to path through a temporary file, on disk before it takes path's place."""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, **dump)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def iso(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class Job:
    def __init__(self, op, key, spec, jid=None, created=None):
        self.id = jid or str(uuid.uuid4())
        self.op, self.key, self.spec = op, key, spec
        self.state = "queued"  # queued, running, succeeded, failed
        self.created = created or time.time()
        self.arrived = time.monotonic()
        self.last_poll = self.arrived  # when a caller last asked after it (its submit counts)
        self.finished = None
        self.collected = False
        self.failure = self.failure_code = None
        self.result = None  # the picture's facts, once succeeded; the PNG is on disk
        self.started = None
        self.phase = None
        self.step = self.steps = None
        self.sampling_at = self.step_at = None
        self.last_progress = None
        self.stop = None        # why the host stopped it: "card" or "stuck"
        self.stop_words = None
        self.run = None

    def record(self):
        return {"id": self.id, "op": self.op, "key": self.key, "state": self.state,
                "created": self.created, "finished": self.finished, "collected": self.collected,
                "failure": self.failure, "failure_code": self.failure_code, "result": self.result}

    @classmethod
    def from_record(cls, r):
        job = cls(r["op"], r["key"], None, r["id"], r["created"])
        job.state, job.finished, job.collected = r["state"], r["finished"], r["collected"]
        job.failure, job.failure_code, job.result = r["failure"], r["failure_code"], r["result"]
        return job


class ImageHost:
    def __init__(self, cfg, backend, probes=None):
        self.cfg, self.backend = cfg, backend
        self.probes = probes or SystemProbes(urllib.parse.urlsplit(cfg["comfyui_url"]).port or 80)
        self.gpu = backend.kind == "gpu"
        # The card rule applies (busy, waiting, giving up the card, an unreadable card): only
        # with a card, and only when the card is shared. The reader still runs on a card the
        # jobs own: its readings are a sign of life for the stuck rule.
        self.judge = self.gpu and cfg["card_rule"] == "share"
        # Held while the model is loaded, drawn with or unloaded: the unload door takes it
        # without waiting, so it never unloads under a job.
        self.model_lock = threading.RLock()
        self.lock = threading.Lock()
        self.wake = threading.Condition(self.lock)
        self.jobs = {}      # id: Job, until an hour after it finishes
        self.by_key = {}    # identity: id, until its outcome is collected or it fails
        self.line = []      # ids of the queued jobs, the next first
        self.running = None
        self.card_wait = None  # another program has used the card for card_hold_s: why the line waits
        self.card_checking = False  # the worker waits for the card before the next job
        self.card = None       # the latest card sample: state, words, reading, at, since
        self.alive_at = None   # the last sign of life from ComfyUI (monotonic)
        self.signs = {}        # kind of sign: (when last seen, its words)
        self.wedged = None     # why ComfyUI can't be trusted with a job: it was told to stop one
        self.loaded = False
        self.digests = None    # the model's files and workflow, once hashed (manifest_digests)
        self.stamps = {}       # each hashed file's stamp (file_stamp) as it was when hashed
        self.hashing = False
        self.hash_error = None  # why the last hash failed, logged once while it lasts
        self.stamps_checked = 0.0
        self.last_used = time.monotonic()
        self.started = time.monotonic()
        self.leftovers = set()  # files of forgotten jobs that could not be removed yet
        self.dir = os.path.join(cfg["data"], "jobs")
        os.makedirs(self.dir, exist_ok=True)
        self._recover()
        if hasattr(backend, "start"):
            backend.start()
        self.card_reader = None
        if self.gpu:
            self.card_reader = threading.Thread(target=self._read_card, name="image-host-card", daemon=True)
            self.card_reader.start()
        self.worker = threading.Thread(target=self._work, name="image-host-worker", daemon=True)
        self.worker.start()
        # Hashed once, at start, beside the line: the files are tens of GB, and the host draws
        # meanwhile; /health says null until they are done.
        self._start_hash()

    def _start_hash(self):
        with self.lock:
            if self.hashing:
                return
            self.hashing = True
        threading.Thread(target=self._hash, name="image-host-digests", daemon=True).start()

    def _hash(self):
        started = time.monotonic()
        stamps = {}
        try:
            digests = manifest_digests(self.backend, stamps)
        except Exception as e:  # noqa: BLE001 (any failure means no digests, said once)
            if str(e) != self.hash_error:
                log("no digests: %s" % e)
            self.hash_error = str(e)
            digests = None
        else:
            self.hash_error = None
        with self.lock:
            self.digests, self.stamps, self.hashing = digests, stamps, False
        if digests:
            log("digests of %d files and the workflow in %.1f s" % (len(digests["files"]), time.monotonic() - started))

    def _check_files(self, every_s=10.0):
        """A model file replaced since it was hashed (its size or time changed): the digests no
        longer say what the host draws with, so they go (null) and the files are hashed again,
        beside the line. Only stats, at most every every_s. With no digests (a file was missing
        or unreadable), the hash is tried again on the same check, so a file put in place later
        is found."""
        now = time.monotonic()
        with self.lock:
            if self.hashing or now - self.stamps_checked < every_s:
                return
            self.stamps_checked = now
            stamps = dict(self.stamps)
            missing = self.digests is None
        if missing:
            self._start_hash()
            return
        for path, stamp in stamps.items():
            try:
                changed = file_stamp(path) != stamp
            except OSError:
                changed = True
            if changed:
                log("%s changed since it was hashed: hashing the model again" % path)
                with self.lock:
                    self.digests = None
                self._start_hash()
                return

    def accepts(self):
        return {
            "sizes": {"min_side": MIN_SIDE, "max_side": MAX_SIDE, "max_pixels": MAX_PIXELS,
                      "multiple": self.backend.multiple},
            "references": MAX_REFERENCES,
            "mask": False,
            "background": BACKGROUNDS,
            "output_format": OUTPUT_FORMATS,
            "quality": QUALITIES,
        }

    def health(self):
        """/health: what the brain reads. ok is false, with the problem in words, while the
        host can't draw: its worker stopped, the card can't be read, or ComfyUI was told to
        stop a job and has not let it go. busy says, apart from ok, that another program has
        used the card for card_hold_s: the host can draw, but not now."""
        self._check_files()
        problems = []
        if not self.worker.is_alive():
            problems.append("the image host's worker has stopped")
        if self.judge and not self.card_reader.is_alive():
            problems.append("the image host no longer reads the graphics card")
        card = busy = None
        if self.judge:
            state, words, reading, held = self._card_now()
            if state in ("quiet", "busy"):
                card = dict(reading, quiet=state == "quiet", words=words)
            else:
                card = dict(reading or {}, error=words)
            busy = words if state == "busy" and held >= self.cfg["card_hold_s"] else None
            if self._card_unreadable():
                problems.append(self._card_unreadable())
        elif self.gpu:  # the jobs own the card: the reading, judged by nothing
            state, words, reading, _ = self._card_now()
            card = dict(reading) if state in ("quiet", "busy") else dict(reading or {}, error=words)
        now = time.monotonic()
        with self.lock:
            queue = len(self.line) + (1 if self.running else 0)
            waiting, wedged, alive = self.card_wait, self.wedged, self.alive_at
        if wedged:
            problems.append(wedged)
        return {"ok": not problems, "problem": "; ".join(problems) or None, "busy": busy,
                "alive_s": round(now - alive, 1) if alive is not None else None,
                "host": self.cfg["host"], "backend": self.cfg["backend"],
                "model": self.backend.model_id, "loaded": self.loaded, "queue": queue,
                "waiting_for_card": waiting, "card": card, "accepts": self.accepts(),
                "digests": self.digests}

    # ----- the card -----

    def _read_card(self):
        """Read the card every card_poll_s for the host's life; everything else reads the
        latest sample, and how long its state (quiet, busy, unreadable) has held. A reading
        that shows ComfyUI working is a sign of life. A card unreadable for card_hold_s fails
        the jobs in line at once, while a job draws too."""
        while True:
            try:
                reading, signs = None, []
                try:
                    reading = self.probes.card()
                except Exception as e:
                    state, words = "unreadable", "the card could not be read: %s" % e
                else:
                    quiet, words = card_quiet(reading, self.cfg)
                    state = "quiet" if quiet else "busy"
                    signs = signs_of_life(reading, self.cfg)
                now = time.monotonic()
                with self.lock:
                    same = self.card is not None and self.card["state"] == state
                    self.card = {"state": state, "words": words, "reading": reading, "at": now,
                                 "since": self.card["since"] if same else now}
                    for kind, sign in signs:
                        self.alive_at = now
                        self.signs[kind] = (now, sign)
                    self.wake.notify_all()
                problem = self._card_unreadable() if self.judge else None
                if problem:
                    self._fail_line(problem)
            except Exception as e:  # never let the reader die
                log("reading the card failed: %s" % e)
            time.sleep(self.cfg["card_poll_s"])

    def _card_now(self):
        """(state, words, reading, held_s) of the latest sample. No sample for card_stale_s
        means the card isn't being read: unreadable."""
        now = time.monotonic()
        with self.lock:
            c = self.card
        last = c["at"] if c else self.started
        if now - last > self.cfg["card_stale_s"]:
            return "unreadable", "the card has not been read for %.0f s" % (now - last), None, now - last
        if c is None:
            return "unread", "the card has not been read yet", None, 0.0
        return c["state"], c["words"], c["reading"], now - c["since"]

    def _card_unreadable(self):
        """Words when the card has been unreadable for card_hold_s, else None."""
        state, words, _, held = self._card_now()
        if state == "unreadable" and held >= self.cfg["card_hold_s"]:
            return "the PC's graphics card can't be read: %s" % words
        return None

    # ----- files -----

    def _path(self, jid, ext):
        return os.path.join(self.dir, jid + ext)

    def _save(self, job):
        """Write the job's record (under the lock). Best effort: a record that can't be
        written costs the job only its survival of a restart."""
        try:
            _write_synced(self._path(job.id, ".json"), job.record())
        except OSError as e:
            log("could not save job %s's record: %s" % (job.id, e))

    def _remove(self, path):
        """Remove a file; one Windows won't let go of yet is tried again at the next expiry."""
        try:
            os.remove(path)
            self.leftovers.discard(path)
        except FileNotFoundError:
            self.leftovers.discard(path)
        except OSError as e:
            if path not in self.leftovers:
                log("could not remove %s yet (%s); trying again later" % (path, e))
            self.leftovers.add(path)

    def _forget(self, job):
        """Drop a job and its files (under the lock)."""
        self.jobs.pop(job.id, None)
        if self.by_key.get(job.key) == job.id:
            del self.by_key[job.key]
        for ext in (".json", ".png"):
            self._remove(self._path(job.id, ext))

    def _expired(self, job, now=None):
        return job.finished is not None and job.finished + self.cfg["keep_s"] < (now or time.time())

    def _recover(self):
        """Read the jobs a previous run left. One that had not finished failed with it; a
        finished one is kept out its hour, and an uncollected picture keeps its identity."""
        now = time.time()
        names = sorted(os.listdir(self.dir))
        for name in names:
            if not name.endswith(".json"):
                continue
            try:
                with open(os.path.join(self.dir, name), encoding="utf-8") as f:
                    job = Job.from_record(json.load(f))
            except (ValueError, KeyError, TypeError) as e:
                log("dropping an unreadable job record %s: %s" % (name, e))
                self._remove(os.path.join(self.dir, name))
                continue
            self.jobs[job.id] = job
            if job.state in ("queued", "running"):
                job.state, job.finished = "failed", now
                job.failure_code = "host_restarted"
                job.failure = "the image host restarted before this job finished"
                self._save(job)
                log("job %s failed: the host restarted before it finished" % job.id)
            elif self._expired(job, now):
                self._forget(job)
            elif job.state == "succeeded" and not job.collected:
                self.by_key[job.key] = job.id
        for name in names:  # a picture whose record is gone, or a record half written
            if (name.endswith(".png") and name[:-4] not in self.jobs) or name.endswith(".tmp"):
                self._remove(os.path.join(self.dir, name))

    def _expire(self):
        now = time.time()
        with self.lock:
            for job in [j for j in self.jobs.values() if self._expired(j, now)]:
                self._forget(job)
            for path in list(self.leftovers):
                self._remove(path)

    # ----- what clients do -----

    def submit(self, op, fields, images):
        """The job for this request: the one already made for an identical request, if
        nobody has asked after it for rejoin_after_s (its caller left); else a new one at the
        end of the line. A request identical to a job asked after lately waits to see
        whether its caller asks again: if it does, the job is theirs and this request gets
        its own; if not, they left, and this request rejoins it. Returns (job, rejoined)."""
        key = identity(op, fields, images)
        with self.lock:
            seen = None
            while True:
                job = self.jobs.get(self.by_key.get(key))
                if job is not None and self._expired(job):
                    self._forget(job)
                    job = None
                if job is None:
                    break
                now = time.monotonic()
                if seen is not None and job.last_poll != seen:
                    break  # its caller asked again: it is theirs
                if now - job.last_poll >= self.cfg["rejoin_after_s"]:
                    job.last_poll = now
                    return job, True
                seen = job.last_poll
                self.wake.wait(job.last_poll + self.cfg["rejoin_after_s"] - now)
        spec = parse_request(fields, images, self.backend.multiple, self.backend.steps)
        with self.lock:
            job = Job(op, key, spec)
            self.jobs[job.id] = job
            self.by_key[key] = job.id
            self.line.append(job.id)
            ahead = len(self.line) - 1 + (1 if self.running else 0)
            self._save(job)
            self.wake.notify_all()
        log("job %s queued (%s %dx%d %s, %d images), %d ahead of it"
            % (job.id, op, spec["width"], spec["height"], spec["quality"], len(spec["images"]), ahead))
        return job, False

    def job(self, jid, polled=False):
        """The job by id; polled: a caller is asking how it stands (it is waiting on it)."""
        with self.lock:
            job = self.jobs.get(jid)
            if job is not None and self._expired(job):
                self._forget(job)
                job = None
            if job is not None and polled:
                job.last_poll = time.monotonic()
                self.wake.notify_all()
        if job is None:
            raise not_found("no such job: %s (a finished job is kept %d s)" % (jid, self.cfg["keep_s"]))
        return job

    def collect(self, job):
        """The job's outcome reached a client: its identity ends, so an identical request
        later draws a new picture. The job itself is kept out its hour."""
        with self.lock:
            if self.by_key.get(job.key) == job.id:
                del self.by_key[job.key]
            if not job.collected:
                job.collected = True
                self._save(job)

    def picture(self, job):
        with open(self._path(job.id, ".png"), "rb") as f:
            return f.read()

    def task(self, job):
        """The job as GET /v1/tasks/{id} shows it (API.md)."""
        now = time.monotonic()
        with self.lock:
            t = {"id": job.id, "createdAt": iso(job.created)}
            if job.state == "queued":
                t["status"] = "THROTTLED" if self.card_wait else "PENDING"
                t["position"] = self.line.index(job.id) + 1 if job.id in self.line else None
                t["waiting_for"] = "the graphics card" if self.card_wait or self.card_checking else "its turn"
                if self.card_wait:
                    t["card"] = self.card_wait
                return t
            t["status"] = STATUS[job.state]
            if job.state == "running":
                t.update(self._progress_view(job, now))
            elif job.state == "succeeded":
                t["output"] = ["/v1/tasks/%s/output" % job.id]
                t["result"] = job.result
            else:
                t["failure"], t["failureCode"] = job.failure, job.failure_code
            return t

    def _progress_view(self, job, now):
        """Where a drawing job is, and the time left at its own pace so far."""
        phase = job.phase or PREPARING
        if job.step and job.steps:
            progress = round(job.step / job.steps, 3)
        else:
            progress = 1.0 if phase in (DECODING, FINISHED) else 0.0
        view = {"phase": phase, "step": job.step, "steps": job.steps, "progress": progress,
                "since_progress_s": round(now - job.last_progress, 1), "eta_s": None}
        if phase == SAMPLING and job.step and job.steps:
            per = (job.step_at - job.sampling_at) / job.step
            view["eta_s"] = round(max(0.0, (job.steps - job.step) * per - (now - job.step_at)), 1)
        return view

    # ----- the worker -----

    def _work(self):
        """Draw the line, one job at a time, for the host's life. Nothing here may end the
        thread: whatever fails is the current job's failure, and the loop goes on."""
        while True:
            current = None
            try:
                self._expire()
                problem = self._cannot_draw()
                if problem:
                    self._fail_line(problem)
                    with self.lock:
                        self.wake.wait(self.cfg["tick_s"])
                    continue
                with self.lock:
                    current = self.jobs.get(self.line[0]) if self.line else None
                    if current is None:
                        self.wake.wait(self._idle_wait())
                if current is None:
                    self._idle()
                    continue
                self._serve(current)
            except Exception as e:  # whatever it was, the job in hand failed with it
                log("the worker failed: %s" % e)
                try:
                    if current is not None and current.state in ("queued", "running"):
                        with self.lock:
                            if current.id in self.line:
                                self.line.remove(current.id)
                        self._unload("after a failure")
                        self._finish(current, "failed", failure="the host failed: %s" % e, code="generation_failed")
                except Exception as e2:
                    log("failing job %s failed too: %s" % (current.id, e2))
                time.sleep(self.cfg["tick_s"])

    def _cannot_draw(self):
        """Why no job can be drawn now, or None: ComfyUI holds a job it was told to stop
        (until it lets go), or the card has been unreadable for card_hold_s."""
        with self.lock:
            wedged = self.wedged
        if wedged:
            if not self._holds_prompt():
                log("ComfyUI let go of the job it had been told to stop")
                with self.lock:
                    self.wedged = None
                return None
            return wedged
        return self._card_unreadable() if self.judge else None

    def _fail_line(self, why):
        with self.lock:
            failing = [self.jobs[jid] for jid in self.line]
            self.line.clear()
        for job in failing:
            self._finish(job, "failed", failure=why, code="host_not_ok")

    def _idle_wait(self):
        wait = 60.0  # expiry
        if self.loaded:
            wait = min(wait, max(0.0, self.last_used + self.cfg["idle_unload_s"] - time.monotonic()))
            if self.judge:
                wait = min(wait, self.cfg["card_poll_s"])
        return wait

    def _idle(self):
        if not self.loaded:
            return
        if time.monotonic() >= self.last_used + self.cfg["idle_unload_s"]:
            self._unload("idle %.0fs" % self.cfg["idle_unload_s"])
        elif self.judge:
            state, words, _, _ = self._card_now()
            if state == "busy":
                self._unload("another program is using the card: %s" % words)

    def _wait_for_card(self):
        """True once the card has been quiet for card_hold_s; False when it has been
        unreadable that long (the line then fails). Until then the queued jobs wait for the
        graphics card: PENDING, or THROTTLED once another program has used the card for
        card_hold_s. A card that can't be read is not busy."""
        with self.lock:
            self.card_checking = True
        try:
            while True:
                state, words, _, held = self._card_now()
                if state == "quiet" and held >= self.cfg["card_hold_s"]:
                    self._throttle(None, words)
                    return True
                if self._card_unreadable():
                    self._throttle(None, words)
                    return False
                self._throttle(words if state == "busy" and held >= self.cfg["card_hold_s"] else None, words)
                if state == "busy" and self.loaded:
                    self._unload("another program is using the card")
                with self.lock:
                    self.wake.wait(self.cfg["card_poll_s"])
        finally:
            with self.lock:
                self.card_checking = False

    def _throttle(self, busy, words):
        """The line is THROTTLED while `busy` (words), PENDING otherwise."""
        with self.lock:
            if busy and not self.card_wait:
                log("waiting for the graphics card: %s" % busy)
            elif self.card_wait and not busy:
                log("the card is no longer busy: %s" % words)
            self.card_wait = busy

    def _serve(self, job):
        if self.judge and not self._wait_for_card():
            return
        with self.model_lock:
            self._take_turn(job)

    def _take_turn(self, job):
        with self.lock:
            if job.id not in self.line:  # the line failed while it waited
                return
            self.line.remove(job.id)
            left = time.monotonic() - job.last_poll
            abandoned = left >= self.cfg["rejoin_after_s"]
            if not abandoned:
                job.state, job.started = "running", time.monotonic()
                job.phase, job.last_progress = PREPARING, job.started
                self.alive_at = job.started
                self.running = job
                self._save(job)
        if abandoned:
            self._finish(job, "failed", code="abandoned",
                         failure="nobody had asked after this job for %.0f s when its turn came" % left)
            return
        log("job %s drawing" % job.id)
        load_s = 0.0
        if not self.loaded:
            failed = None
            with self.lock:
                self.loaded = True  # so _unload cleans up whatever did load
            try:
                self.backend.load()
            except Exception as e:
                failed = str(e)
            if failed:
                self._unload("load failed")
                self._finish(job, "failed", failure="loading the model failed: %s" % failed, code="generation_failed")
                return
            load_s = time.monotonic() - job.started
        run_start = time.monotonic()
        png, failed, interrupted = self._draw(job)
        run_s = time.monotonic() - run_start
        self.last_used = time.monotonic()
        # Failures are kept as text and acted on here, after the except block: a live
        # exception's traceback holds the backend's frames, which would keep the model. A
        # failed job's model is unloaded before the job is told failed, so a caller that
        # tries again finds the card as it was.
        if job.stop == "stuck":
            self._unload("after a stuck job")
            with self.lock:
                self.wedged = ("%s and was told to stop; no job is drawn until it lets go: a person has to look"
                               % job.stop_words)
            self._finish(job, "failed", failure=job.stop_words, code="stuck")
            return
        if png is None and job.stop == "card" and interrupted:
            self._unload("another program took the card")
            self._finish(job, "failed", code="card_taken",
                         failure="another program took the graphics card while this job drew (%s); ComfyUI "
                                 "stopped it" % job.stop_words)
            return
        if png is None:
            self._unload("after a failure")
            self._finish(job, "failed", failure="the backend failed: %s" % failed, code="generation_failed")
            return
        try:
            w, h, blank = png_size_and_blank(png)
        except Exception as e:
            failed = str(e)
        if failed:
            self._finish(job, "failed", failure="the backend's output is unreadable: %s" % failed,
                         code="generation_failed")
            return
        if blank:
            self._finish(job, "failed", failure="the output is black or blank", code="generation_failed")
            return
        spec = job.spec
        try:
            with open(self._path(job.id, ".png"), "wb") as f:
                f.write(png)
        except OSError as e:
            failed = str(e)
        if failed:
            self._finish(job, "failed", failure="the picture could not be kept: %s" % failed, code="generation_failed")
            return
        log("job %s drew %dx%d %s seed %d refs %d in %.1fs (load %.1fs)"
            % (job.id, w, h, spec["quality"], spec["seed"], len(spec["images"]), run_s, load_s))
        self._finish(job, "succeeded", result={
            "size": "%dx%d" % (w, h), "quality": spec["quality"], "output_format": "png",
            "background": "opaque", "model": self.backend.model_id, "host": self.cfg["host"],
            "seed": spec["seed"],
            "timings": {"queue_s": round(job.started - job.arrived, 1), "load_s": round(load_s, 1),
                        "run_s": round(run_s, 1)}})

    def _holds_prompt(self):
        """Whether ComfyUI still runs the last prompt it was given; True when it can't say."""
        if not hasattr(self.backend, "holds_prompt"):
            return False
        try:
            return self.backend.holds_prompt()
        except Exception as e:
            log("could not ask ComfyUI whether it let go: %s" % e)
            return True

    def _draw(self, job):
        """Run the backend, watched: (png, None, False), or (None, why it failed, whether
        ComfyUI ended it because it was told to stop). A stuck job ends
        as soon as the backend sees it, without waiting for ComfyUI; a job stopped for the
        card ends when ComfyUI ends it."""
        stop = threading.Event()
        watch = threading.Thread(target=self._watch, args=(job, stop), name="job-watch", daemon=True)
        watch.start()
        png = failed = None
        interrupted = False
        run = job.run = object()  # a sign from a run the host has left behind is not progress

        def progress(*a):
            if job.run is run:
                self._progress(job, *a)
        try:
            png = self.backend.generate(job.spec, progress, lambda: job.stop == "stuck")
            self._progress(job, FINISHED)
        except Exception as e:
            failed = str(e) or type(e).__name__
            interrupted = isinstance(e, Interrupted)
        job.run = None
        stop.set()
        watch.join()
        return png, failed, interrupted

    def _progress(self, job, phase=None, step=None, steps=None):
        """A sign of life from the backend: an event of the job's prompt, with the phase it
        is in when it says one."""
        now = time.monotonic()
        with self.lock:
            self.alive_at = now
            self.signs[EVENTS] = (now, "events of its prompt")
            if phase is None:
                return
            if phase == SAMPLING and job.sampling_at is None:
                job.sampling_at = now
            if phase == SAMPLING and step:
                job.step, job.steps, job.step_at = step, steps, now
            job.phase, job.last_progress = phase, now

    def _watch(self, job, stop):
        """While a job draws: stuck when ComfyUI has shown no sign of life for
        no_sign_of_life_s while another program is not using the card (on a busy card a
        silent ComfyUI may only be waiting for it; a card that can't be read counts as quiet,
        judged on the signs that can be read); stopped for the card when another program has
        used the card for card_hold_s, and still watched until ComfyUI ends it. While it shows
        no progress, what keeps it alive is logged."""
        logged = {}
        while not stop.wait(self.cfg["tick_s"]):
            now = time.monotonic()
            card = self._card_now() if self.judge else None
            busy = card is not None and card[0] == "busy"
            with self.lock:
                silent = now - self.alive_at
            if not busy and silent >= self.cfg["no_sign_of_life_s"]:
                self._stop(job, "stuck", "ComfyUI showed no sign of life for %.0f s on job %s" % (silent, job.id))
                return
            if job.stop is None and busy and card[3] >= self.cfg["card_hold_s"]:
                self._stop(job, "card", card[1])
            problem = self._card_unreadable() if self.judge else None
            if problem:  # a reader that stopped reading can't say so itself
                self._fail_line(problem)
            self._say_what_keeps_it_alive(job, now, logged)

    def _say_what_keeps_it_alive(self, job, now, logged):
        """Log, at most once each SIGN_LOG_S per kind, the signs that keep a job alive while
        it shows no progress for no_sign_of_life_s: signs that aren't the prompt's own are
        not proof that ComfyUI draws."""
        quiet_for = now - job.last_progress
        if quiet_for < self.cfg["no_sign_of_life_s"]:
            return
        with self.lock:
            recent = {k: w for k, (at, w) in self.signs.items()
                      if at >= now - self.cfg["no_sign_of_life_s"] and at > job.started}
        alone = recent and all(k in NOT_THE_PROMPTS for k in recent)
        for kind, words in sorted(recent.items()):
            if now - logged.get(kind, -SIGN_LOG_S) >= SIGN_LOG_S:
                logged[kind] = now
                log("job %s has shown no progress for %.0f s; ComfyUI is kept alive by %s%s"
                    % (job.id, quiet_for, words,
                       " (%s: not proof that it draws)" % NOT_THE_PROMPTS[kind] if alone else ""))

    def _stop(self, job, why, words):
        job.stop_words = words
        job.stop = why
        log("job %s: %s; interrupting it" % (job.id, words))
        failed = None
        try:
            self.backend.interrupt()
        except Exception as e:
            failed = str(e)
        if failed:
            log("interrupt failed: %s" % failed)

    def _finish(self, job, state, failure=None, code=None, result=None):
        with self.lock:
            job.state, job.finished = state, time.time()
            job.failure, job.failure_code, job.result = failure, code, result
            if state == "failed":
                log("job %s failed (%s): %s" % (job.id, code, failure))
                if self.by_key.get(job.key) == job.id:  # nothing to collect: an identical request starts again
                    del self.by_key[job.key]
            if self.running is job:
                self.running = None
            self._save(job)
            self.wake.notify_all()  # an identical request waiting to see may rejoin a drawn job

    def _unload(self, why):
        with self.model_lock:
            if not self.loaded:
                return
            log("unloading (%s)" % why)
            failed = None
            try:
                self.backend.unload()
            except Exception as e:
                failed = str(e)
            if failed:
                log("unload failed: %s" % failed)
            with self.lock:
                self.loaded = False

    def unload_idle(self):
        """POST /unload: unload the model now if it is loaded and no job draws with it, so
        another backend on the machine can have the card. Never waits on a job: while one
        draws (or the model is being loaded or unloaded) it does nothing."""
        if not self.model_lock.acquire(blocking=False):
            return {"unloaded": False, "loaded": self.loaded, "why": "a job is drawing"}
        try:
            if not self.loaded:
                return {"unloaded": False, "loaded": False, "why": "nothing is loaded"}
            self._unload("asked to, for another job")
            return {"unloaded": True, "loaded": self.loaded, "why": None}
        finally:
            self.model_lock.release()


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    host = None  # the ImageHost, set by serve()
    server_version = "image-host/2"

    def log_message(self, fmt, *args):
        log("%s %s" % (self.address_string(), fmt % args))

    def _send(self, status, obj):
        self._send_bytes(status, json.dumps(obj).encode(), "application/json")

    def _send_bytes(self, status, body, ctype):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _refuse(self, r):
        self._send(r.status, r.body())

    def _read_body(self):
        if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
            parts, total = [], 0
            while True:
                line = self.rfile.readline(1024)
                try:
                    size = int(line.split(b";")[0].strip(), 16)
                except ValueError:
                    size = -1
                if size < 0:
                    raise invalid(None, "a broken chunked body")
                if size == 0:
                    while self.rfile.readline(1024) not in (b"\r\n", b"\n", b""):
                        pass
                    return b"".join(parts)
                total += size
                if total > MAX_BODY:
                    raise invalid(None, "the body is over %d bytes" % MAX_BODY)
                chunk = self.rfile.read(size)
                if len(chunk) < size:
                    raise invalid(None, "the body ended early")
                parts.append(chunk)
                self.rfile.readline(1024)
        length = (self.headers.get("Content-Length") or "0").strip()
        if not length.isdigit():
            raise invalid(None, "Content-Length must be a number")
        length = int(length)
        if length > MAX_BODY:
            raise invalid(None, "the body is over %d bytes" % MAX_BODY)
        body = self.rfile.read(length)
        if len(body) < length:
            raise invalid(None, "the body ended early")
        return body

    def _request(self, op, body):
        if op == "generations":
            return generation_fields(body), []
        return edit_fields(body, self.headers.get("Content-Type", ""))

    def do_GET(self):
        path = self.path.split("?")[0]
        try:
            if path == "/health":
                return self._send(200, self.host.health())
            m = re.fullmatch(r"/v1/tasks/([0-9a-f-]{36})(/output)?", path)
            if not m:
                raise not_found("no such path: %s" % path)
            job = self.host.job(m.group(1), polled=not m.group(2))
            if m.group(2):
                if job.state != "succeeded":
                    raise not_found("job %s has no picture: it is %s" % (job.id, self.host.task(job)["status"]))
                self._send_bytes(200, self.host.picture(job), "image/png")
                self.host.collect(job)
                return
            task = self.host.task(job)
            self._send(200, task)
            if task["status"] == "FAILED":
                self.host.collect(job)
        except Refusal as r:
            self._refuse(r)

    def do_POST(self):
        path = self.path.split("?")[0]
        try:
            if path == "/unload":
                self._read_body()  # any body is ignored
                return self._send(200, self.host.unload_idle())
            m = re.fullmatch(r"/v1/tasks/(generations|edits)", path)
            if not m:
                raise not_found("no such path: %s" % path)
            fields, images = self._request(m.group(1), self._read_body())
            job, rejoined = self.host.submit(m.group(1), fields, images)
            if rejoined:
                log("job %s rejoined by an identical request" % job.id)
            return self._send(200, self.host.task(job))
        except Refusal as r:
            return self._refuse(r)


def serve(host, bind="127.0.0.1", port=8190):
    handler = type("BoundHandler", (Handler,), {"host": host})
    server = ThreadingHTTPServer((bind, port), handler)
    server.daemon_threads = True
    return server


def main():
    cfg = config_from_env()
    backend = make_backend(cfg)
    host = ImageHost(cfg, backend)
    server = serve(host, cfg["bind"], cfg["port"])
    log("image host %s (%s, %s) on port %d, data in %s"
        % (cfg["host"], cfg["backend"], backend.model_id, cfg["port"], cfg["data"]))
    server.serve_forever()


if __name__ == "__main__":
    main()
