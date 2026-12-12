"""ComfyUI backend: draws Qwen-Image-2.1 through a ComfyUI on the same computer.

The workflows are API-format graphs proven by hand, built here with the
prompt, seed, steps and size filled in. Progress comes from one websocket to ComfyUI, kept
open for the host's life under a fixed client id (aiohttp, which ComfyUI's Python ships).
"""
import json
import os
import queue
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

CLIENT_ID = "image-host"


class Interrupted(RuntimeError):
    """ComfyUI ended the prompt because it was told to stop (/interrupt)."""

# The phase each node of the graph belongs to; any other node is preparing.
PHASES = {"KSampler": "sampling", "VAEDecode": "decoding", "PreviewImage": "decoding"}

# Where ComfyUI looks for each model file, under its models folder: the current folder first.
MODEL_FOLDERS = {"unet": ("diffusion_models", "unet"), "clip": ("text_encoders", "clip"), "vae": ("vae",)}

# The job a workflow's digest is taken over: the graph's shape and its fixed settings, with
# nothing of any one job in it.
WORKFLOW_SHAPE = {"prompt": "", "seed": 0, "steps": 0, "width": 0, "height": 0}


class ComfyUIBackend:
    kind = "gpu"
    model_id = "qwen-image-2.1"
    multiple = 32
    steps = {"low": 16, "medium": 25, "high": 40}

    def __init__(self, url, unet, clip, vae, retry_s=1.0, check_s=60.0, heartbeat_s=30.0, models_dir=""):
        self.url = url.rstrip("/")
        self.unet, self.clip, self.vae = unet, clip, vae
        self.models_dir = models_dir  # ComfyUI's models folder, where the files are hashed
        self.retry_s = retry_s  # the websocket reconnects this often while it is down
        # While the websocket is down, ComfyUI is asked how the job stands as it drops, as it
        # comes back, and this often between: enough to notice ComfyUI stopped or lost the job,
        # and twice the host's no-sign-of-life limit, so the host's own questions (which may make
        # ComfyUI's process read) never keep a silent ComfyUI alive.
        self.check_s = check_s
        self.heartbeat_s = heartbeat_s  # the websocket's ping, which notices a dead link

        self.lock = threading.Lock()
        self.up = False
        self.connects = 0
        self.connected = threading.Event()
        self.waiters = {}  # prompt id: queue of its events
        self.pid = None    # the last prompt given

    # ----- HTTP -----

    def _get(self, path, timeout=30):
        with urllib.request.urlopen(self.url + path, timeout=timeout) as r:
            return r.read()

    def _post(self, path, body, ctype="application/json", timeout=60):
        req = urllib.request.Request(self.url + path, data=body, headers={"Content-Type": ctype})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            raise RuntimeError("ComfyUI %s answered %d: %s" % (path, e.code, e.read()[:1000].decode("utf-8", "replace")))

    def _upload(self, name, data):
        boundary = uuid.uuid4().hex
        body = b"".join([
            b"--%s\r\n" % boundary.encode(),
            b'Content-Disposition: form-data; name="image"; filename="%s"\r\n' % name.encode(),
            b"Content-Type: application/octet-stream\r\n\r\n", data, b"\r\n",
            b"--%s\r\n" % boundary.encode(),
            b'Content-Disposition: form-data; name="overwrite"\r\n\r\ntrue\r\n',
            b"--%s--\r\n" % boundary.encode(),
        ])
        reply = json.loads(self._post("/upload/image", body, "multipart/form-data; boundary=" + boundary))
        sub = reply.get("subfolder") or ""
        return (sub + "/" if sub else "") + reply["name"]

    def _view(self, img):
        q = urllib.parse.urlencode({"filename": img["filename"], "subfolder": img.get("subfolder", ""),
                                    "type": img.get("type", "output")})
        return self._get("/view?" + q, timeout=60)

    # ----- the websocket -----

    def start(self):
        threading.Thread(target=self._ws_thread, name="comfyui-ws", daemon=True).start()

    def _ws_thread(self):
        import asyncio
        asyncio.run(self._ws_loop())

    async def _ws_loop(self):
        import asyncio
        import aiohttp
        url = "ws" + self.url[len("http"):] + "/ws?" + urllib.parse.urlencode({"clientId": CLIENT_ID})
        while True:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(url, heartbeat=self.heartbeat_s) as ws:
                        self._link(True)
                        async for msg in ws:
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                self._dispatch(json.loads(msg.data))
                            elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                                break
            except Exception:  # refused, reset, a bad message: connect again
                pass
            self._link(False)
            await asyncio.sleep(self.retry_s)

    def _link(self, up):
        with self.lock:
            was, self.up = self.up, up
            if up:
                self.connects += 1
                self.connected.set()
            else:
                self.connected.clear()
            event = None
            if up and not was and self.connects > 1:
                event = ("reconnected", None)
            elif was and not up:
                event = ("disconnected", None)
            if event:
                for q in self.waiters.values():
                    q.put(event)

    def _dispatch(self, msg):
        data = msg.get("data")
        if not isinstance(data, dict):
            return
        with self.lock:
            q = self.waiters.get(data.get("prompt_id"))
        if q is not None:
            q.put((msg.get("type"), data))

    # ----- the graph -----

    def workflow(self, job, uploaded):
        """The API-format graph for a job; `uploaded` are ComfyUI's names for the images."""
        wf = {
            "1": {"class_type": "UNETLoader", "inputs": {"unet_name": self.unet, "weight_dtype": "default"}},
            "2": {"class_type": "QwenImage21Cache", "inputs": {"model": ["1", 0], "device": "auto", "dtype": "default"}},
            "3": {"class_type": "CLIPLoader", "inputs": {"clip_name": self.clip, "type": "qwen_image", "device": "default"}},
            "4": {"class_type": "VAELoader", "inputs": {"vae_name": self.vae}},
            "5": {"class_type": "TextEncodeQwenImage21",
                  "inputs": {"clip": ["3", 0], "prompt": job["prompt"], "negative_prompt": "", "resolution": 1024}},
            "7": {"class_type": "KSampler",
                  "inputs": {"model": ["2", 0], "positive": ["5", 0], "negative": ["5", 1],
                             "seed": job["seed"], "steps": job["steps"], "cfg": 1.0, "sampler_name": "euler",
                             "scheduler": "simple", "denoise": 1.0}},
            "8": {"class_type": "VAEDecode", "inputs": {"samples": ["7", 0], "vae": ["4", 0]}},
            # PreviewImage writes to ComfyUI's temp folder, which it empties itself.
            "9": {"class_type": "PreviewImage", "inputs": {"images": ["8", 0]}},
        }
        if not uploaded:
            wf["6"] = {"class_type": "EmptyLatentImage",
                       "inputs": {"width": job["width"], "height": job["height"], "batch_size": 1}}
            wf["7"]["inputs"]["latent_image"] = ["6", 0]
            return wf
        enc = wf["5"]["inputs"]
        enc["vae"] = ["4", 0]
        enc["resolution"] = 0  # keep the target's size; the target is scaled to the output size below
        for i, name in enumerate(uploaded, start=1):
            wf[str(10 + i)] = {"class_type": "LoadImage", "inputs": {"image": name}}
            enc["images.image_%d" % i] = [str(10 + i), 0]
        wf["30"] = {"class_type": "ImageScale",
                    "inputs": {"image": ["11", 0], "upscale_method": "lanczos", "width": job["width"],
                               "height": job["height"], "crop": "center"}}
        enc["images.image_1"] = ["30", 0]
        wf["7"]["inputs"]["latent_image"] = ["5", 2]
        return wf

    # ----- what the model is -----

    def _find(self, role, name):
        if not self.models_dir:
            return None
        for sub in MODEL_FOLDERS[role]:
            path = os.path.join(self.models_dir, sub, *name.split("/"))
            if os.path.isfile(path):
                return path
        return None

    def manifest(self):
        """The model's files, as (name, path or None), and its workflow as canonical bytes:
        the generation graph and the one-image edit graph, with WORKFLOW_SHAPE for the job."""
        files = [(n, self._find(role, n)) for role, n in (("unet", self.unet), ("clip", self.clip), ("vae", self.vae))]
        graphs = {"generations": self.workflow(dict(WORKFLOW_SHAPE), []),
                  "edits": self.workflow(dict(WORKFLOW_SHAPE), ["image_1.png"])}
        return files, json.dumps(graphs, sort_keys=True, separators=(",", ":")).encode()

    # ----- the backend interface -----

    def load(self):
        # ComfyUI loads the weights inside the first prompt; here we only check it answers.
        self._get("/system_stats", timeout=10)

    def generate(self, job, progress, should_stop=lambda: False):
        """Draw one job, telling `progress(phase, step, steps)` each event of its prompt, a
        sign of life (`phase` None when the event says none). Ends when ComfyUI ends the
        prompt (Interrupted when it was told to stop), or stops answering, or loses it, or
        within a second of `should_stop()` turning true (the host stopped the job; whether
        ComfyUI lets it go is the host's to watch, through holds_prompt)."""
        if not self.connected.wait(10):
            raise RuntimeError("ComfyUI's websocket is not connected")
        uploaded = []
        for i, data in enumerate(job["images"], start=1):  # PNGs, already made upright and RGB
            uploaded.append(self._upload("image_host_ref_%d.png" % i, data))
            progress("preparing")
        wf = self.workflow(job, uploaded)
        pid = str(uuid.uuid4())
        events = queue.Queue()
        with self.lock:
            self.waiters[pid] = events
            self.pid = pid
        try:
            self._post("/prompt", json.dumps({"prompt": wf, "client_id": CLIENT_ID, "prompt_id": pid}).encode())
            return self._follow(pid, wf, events, progress, should_stop)
        finally:
            with self.lock:
                self.waiters.pop(pid, None)

    def _follow(self, pid, wf, events, progress, should_stop):
        images, down, asked = [], False, time.monotonic()
        while True:
            try:
                kind, data = events.get(timeout=min(1.0, self.check_s))
            except queue.Empty:
                if should_stop():
                    raise RuntimeError("stopped by the host")
                if down and time.monotonic() - asked >= self.check_s:
                    # no events while the websocket is down: ask how the job stands
                    asked = time.monotonic()
                    png = self._stands(pid)
                    if png is not None:
                        return png
                continue
            if kind in ("disconnected", "reconnected"):
                down = kind == "disconnected"
                asked = time.monotonic()
                png = self._stands(pid)
                if png is not None:
                    return png
                continue
            # Every event of the prompt is a sign of life: execution_start, execution_cached,
            # executing, progress, progress_state, executed, and whatever ComfyUI adds.
            if kind == "executing":
                node = data.get("node")
                if node is None:
                    return self._picture(pid, images)
                progress(PHASES.get(wf.get(node, {}).get("class_type"), "preparing"))
            elif kind == "progress":
                cls = wf.get(data.get("node"), {}).get("class_type")
                if cls == "KSampler":
                    progress("sampling", data.get("value"), data.get("max"))
                else:
                    progress(PHASES.get(cls, "preparing"))
            elif kind == "execution_success":
                return self._picture(pid, images)
            elif kind == "execution_error":
                raise RuntimeError("execution_error in %s: %s" % (data.get("node_type"),
                                                                  str(data.get("exception_message", ""))[:500]))
            elif kind == "execution_interrupted":
                raise Interrupted("ComfyUI stopped the prompt when told to")
            else:
                if kind == "executed":
                    images.extend((data.get("output") or {}).get("images") or [])
                progress(None)  # its phase unchanged

    def _picture(self, pid, images):
        if not images:
            entry = json.loads(self._get("/history/" + pid)).get(pid) or {}
            for out in entry.get("outputs", {}).values():
                images.extend(out.get("images", []))
        if not images:
            raise RuntimeError("ComfyUI finished without an image")
        return self._view(images[0])

    def _stands(self, pid):
        """After the websocket dropped: the picture, if ComfyUI finished the prompt; None
        while it still holds the prompt; an error when ComfyUI stopped answering or lost it."""
        try:
            entry = json.loads(self._get("/history/" + pid, timeout=10)).get(pid)
            if entry is None:
                q = json.loads(self._get("/queue", timeout=10))
        except (OSError, ValueError) as e:
            raise RuntimeError("ComfyUI stopped answering: %s" % e)
        if entry is not None:
            for kind, detail in entry.get("status", {}).get("messages", []):
                if kind == "execution_interrupted":
                    raise Interrupted("ComfyUI stopped the prompt when told to")
                if kind == "execution_error":
                    raise RuntimeError("%s in %s: %s" % (kind, detail.get("node_type"),
                                                          str(detail.get("exception_message", ""))[:500]))
            return self._picture(pid, [])
        held = [item[1] for item in q.get("queue_running", []) + q.get("queue_pending", [])]
        if pid not in held:
            raise RuntimeError("ComfyUI lost the job (it restarted)")
        return None

    def interrupt(self):
        """Interrupt the last prompt given (a no-op once ComfyUI has finished it)."""
        with self.lock:
            pid = self.pid
        self._post("/interrupt", json.dumps({"prompt_id": pid} if pid else {}).encode())

    def holds_prompt(self):
        """Whether ComfyUI still runs or queues the last prompt it was given."""
        with self.lock:
            pid = self.pid
        if pid is None:
            return False
        q = json.loads(self._get("/queue", timeout=10))
        return pid in [item[1] for item in q.get("queue_running", []) + q.get("queue_pending", [])]

    def unload(self):
        self._post("/free", json.dumps({"unload_models": True, "free_memory": True}).encode())
