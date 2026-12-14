"""Tests for the image host, with the fake backend, fake card probes and a fake ComfyUI.

Run: python3 -m unittest   (in this folder; needs Pillow and aiohttp)
"""
import asyncio
import base64
import gc
import hashlib
import http.client
import io
import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
import urllib.error
import urllib.request
import weakref

from PIL import Image

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import image_host as ih  # noqa: E402

ih.log = lambda msg: None  # quiet
from backends import comfyui_backend  # noqa: E402
from backends.comfyui_backend import ComfyUIBackend  # noqa: E402
from backends.fake_backend import FakeBackend, encode_png  # noqa: E402

# A card at rest, as one was read (ComfyUI idle with its model unloaded; the desktop, a
# browser and a small model server holding the rest).
AT_REST = {"luid": "0x00000000_0x0000a1b2", "comfyui_mb": 230, "others_mb": 2881, "comfyui_pid": 22696,
           "gpu_percent": 0, "used_mb": 763}


class FakeProbes:
    """The card: a reading the test changes, or an error to raise; `stall` (an Event) holds
    the next reading until it is set, and `stalled` is set once a reading is held there."""

    def __init__(self):
        self.reading = dict(AT_REST)
        self.error = None
        self.stall = None
        self.stalled = threading.Event()
        self.calls = 0

    def card(self):
        self.calls += 1
        stall = self.stall
        if stall is not None:
            self.stalled.set()
            stall.wait()
        if self.error:
            raise self.error
        return dict(self.reading)

    def other_program(self, mb=4000):
        self.reading = dict(AT_REST, others_mb=AT_REST["others_mb"] + mb)

    def quiet(self):
        self.reading = dict(AT_REST)


def cfg(data, **over):
    """Quick settings for tests. Nobody is taken to have left a job for 30 s, and ComfyUI
    is stuck after 60 s: a test that needs either sets it."""
    c = ih.config_from_env({})
    c.update(host="testhost", backend="fake", data=data, idle_unload_s=600,
             card_hold_s=0.05, card_poll_s=0.02, tick_s=0.02, rejoin_after_s=30, no_sign_of_life_s=60)
    c.update(over)
    return c


def picture(w, h, fmt="JPEG", orientation=None):
    im = Image.new("RGB", (w, h))
    im.paste((200, 30, 30), (0, 0, w // 2, h))  # left half red, to see rotation
    out = io.BytesIO()
    kw = {}
    if orientation:
        exif = Image.Exif()
        exif[0x0112] = orientation
        kw["exif"] = exif
    im.save(out, format=fmt, **kw)
    return out.getvalue()


def png_dims(data):
    with Image.open(io.BytesIO(data)) as im:
        return im.size


def multipart(fields, files):
    boundary = "testboundary123"
    out = []
    for k, v in fields.items():
        out.append(('--%s\r\nContent-Disposition: form-data; name="%s"\r\n\r\n%s\r\n' % (boundary, k, v)).encode())
    for name, data in files:
        out.append(('--%s\r\nContent-Disposition: form-data; name="%s"; filename="x.png"\r\n'
                    'Content-Type: image/png\r\n\r\n' % (boundary, name)).encode() + data + b"\r\n")
    out.append(("--%s--\r\n" % boundary).encode())
    return b"".join(out), "multipart/form-data; boundary=" + boundary


def wait_for(pred, timeout=5.0, what="the condition"):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = pred()
        if value:
            return value
        time.sleep(0.01)
    raise AssertionError("timed out waiting for %s" % what)


class HostCase(unittest.TestCase):
    kind = "none"

    def make(self, probes=None, data=None, **over):
        """A host on a fresh data folder (or `data`, to start again on one), serving HTTP."""
        if data is None:
            data = tempfile.mkdtemp(prefix="image-host-test-")
            self.addCleanup(shutil.rmtree, data, True)
        self.data = data
        self.backend = getattr(self, "backend_class", FakeBackend)(kind=self.kind)
        self.probes = probes or FakeProbes()
        self.host = ih.ImageHost(cfg(data, **over), self.backend, self.probes)
        self.addCleanup(self.settle, self.host, self.backend, self.probes)
        self.server = ih.serve(self.host, "127.0.0.1", 0)
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        self.base = "http://127.0.0.1:%d" % self.server.server_address[1]
        self.addCleanup(self.server.shutdown)
        self.addCleanup(self.server.server_close)

    def hold(self):
        """Hold the next job at its first sampling step until release()."""
        self.backend.gate = threading.Event()
        self.backend.started.clear()

    def release(self):
        if self.backend.gate is not None:
            self.backend.gate.set()

    @staticmethod
    def settle(host, backend, probes):
        """Let the host's worker finish its line before its folder goes."""
        probes.error = None
        probes.quiet()
        if probes.stall is not None:
            probes.stall.set()
        backend.deaf = False
        if backend.gate is not None:
            backend.gate.set()
        try:
            wait_for(lambda: host.running is None and not host.line, 10, "the host to settle")
        except AssertionError:
            pass

    def call(self, path, body=None, ctype="application/json", timeout=20):
        if isinstance(body, dict):
            body = json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, data=body, headers={"Content-Type": ctype})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, dict(r.headers), json.loads(r.read())
        except urllib.error.HTTPError as e:
            with e:
                return e.code, dict(e.headers), json.loads(e.read())

    def fetch(self, path):
        try:
            with urllib.request.urlopen(self.base + path, timeout=20) as r:
                return r.status, r.headers["Content-Type"], r.read()
        except urllib.error.HTTPError as e:
            with e:
                return e.code, e.headers["Content-Type"], e.read()

    def gen(self, **fields):
        fields.setdefault("prompt", "a bee")
        return self.draw("/v1/tasks/generations", fields)

    def edit(self, files, **fields):
        fields.setdefault("prompt", "make it blue")
        body, ctype = multipart(fields, files)
        return self.draw("/v1/tasks/edits", body, ctype)

    def draw(self, path, body, ctype="application/json"):
        """Submit, poll to the end and collect, as the switch proxy does: (200, headers, the
        result with the picture as `data`), a refusal at submit as it came, or a failed
        job as a 500 with its failureCode and words."""
        status, headers, task = self.call(path, body, ctype)
        if status != 200:
            return status, headers, task
        t = wait_for(lambda: (lambda t: t if t["status"] in ("SUCCEEDED", "FAILED") else None)(
            self.task(task["id"])), 20, "job %s to end" % task["id"])
        if t["status"] == "FAILED":
            return 500, {}, {"error": {"type": "server_error", "code": t["failureCode"],
                                       "message": t["failure"], "param": None}}
        status, _, png = self.fetch(t["output"][0])
        self.assertEqual(status, 200)
        return 200, {}, dict(t["result"], data=[{"b64_json": base64.b64encode(png).decode("ascii")}])

    def submit(self, **fields):
        fields.setdefault("prompt", "a bee")
        status, _, task = self.call("/v1/tasks/generations", fields)
        self.assertEqual(status, 200, task)
        return task

    def task(self, jid):
        status, _, task = self.call("/v1/tasks/" + jid)
        self.assertEqual(status, 200, task)
        return task

    def until(self, jid, status, timeout=5.0):
        return wait_for(lambda: (lambda t: t if t["status"] == status else None)(self.task(jid)),
                        timeout, "job %s to be %s" % (jid, status))

    def assertRefused(self, reply, status, code, param):
        got_status, _, body = reply
        self.assertEqual(got_status, status, body)
        self.assertEqual(body["error"]["code"], code)
        self.assertEqual(body["error"]["param"], param)
        self.assertIn("type", body["error"])
        self.assertTrue(body["error"]["message"])


class TestReplyAndHealth(HostCase):
    def setUp(self):
        self.make()

    def test_health_shape(self):
        status, _, h = self.call("/health")
        self.assertEqual(status, 200)
        self.assertEqual(set(h), {"ok", "problem", "busy", "alive_s", "host", "backend", "model", "loaded",
                                  "queue", "waiting_for_card", "card", "accepts", "digests"})
        self.assertEqual((h["ok"], h["problem"], h["busy"], h["alive_s"], h["host"], h["loaded"], h["queue"],
                          h["waiting_for_card"], h["card"]),
                         (True, None, None, None, "testhost", False, 0, None, None))  # no card without a GPU
        self.assertEqual(h["accepts"], {
            "sizes": {"min_side": 256, "max_side": 2048, "max_pixels": 4194304, "multiple": 16},
            "references": 10, "mask": False, "background": ["auto", "opaque"],
            "output_format": ["png"], "quality": ["auto", "low", "medium", "high"]})

    def test_reply_shape(self):
        status, _, r = self.gen(size="1536x1024", seed=42, quality="auto", model="whatever", extra=1)
        self.assertEqual(status, 200, r)
        self.assertEqual(set(r), {"data", "size", "quality", "output_format", "background",
                                  "model", "host", "seed", "timings"})
        self.assertEqual((r["size"], r["quality"], r["output_format"], r["background"], r["model"],
                          r["host"], r["seed"]),
                         ("1536x1024", "medium", "png", "opaque", "fake", "testhost", 42))
        self.assertEqual(set(r["timings"]), {"queue_s", "load_s", "run_s"})
        self.assertEqual(len(r["data"]), 1)
        self.assertTrue(base64.b64decode(r["data"][0]["b64_json"]).startswith(b"\x89PNG"))
        self.assertEqual(self.backend.jobs[0]["steps"], 2)  # medium
        status, _, h = self.call("/health")
        self.assertTrue(h["loaded"])

    def test_defaults(self):
        status, _, r = self.gen()
        self.assertEqual(status, 200)
        self.assertEqual(r["size"], "1024x1024")
        self.assertIsInstance(r["seed"], int)
        self.assertEqual(self.backend.jobs[0]["steps"], 2)

    def test_quality_sets_steps(self):
        self.gen(quality="high")
        self.gen(quality="low")
        self.assertEqual([j["steps"] for j in self.backend.jobs], [3, 1])

    def test_unknown_path(self):
        for path in ("/nope", "/v1/tasks/not-a-job", "/v1/tasks/%s" % ("0" * 36)):
            status, _, body = self.call(path)
            self.assertEqual(status, 404)
            self.assertEqual(body["error"]["code"], "not_found")
        self.assertEqual(self.call("/v1/nope", {"prompt": "x"})[0], 404)


class TestDigests(HostCase):
    """/health.digests: each model file's sha256 by name and the workflow's, hashed once at start."""

    def files(self, *contents):
        d = tempfile.mkdtemp(prefix="image-host-files-")
        self.addCleanup(shutil.rmtree, d, True)
        out = []
        for i, data in enumerate(contents):
            path = os.path.join(d, "model_%d.safetensors" % i)
            with open(path, "wb") as f:
                f.write(data)
            out.append((os.path.basename(path), path))
        return out

    def make_with(self, files):
        data = tempfile.mkdtemp(prefix="image-host-test-")
        self.addCleanup(shutil.rmtree, data, True)
        self.backend = FakeBackend(files=files)
        self.probes = FakeProbes()
        self.host = ih.ImageHost(cfg(data), self.backend, self.probes)
        self.addCleanup(self.settle, self.host, self.backend, self.probes)
        self.server = ih.serve(self.host, "127.0.0.1", 0)
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        self.base = "http://127.0.0.1:%d" % self.server.server_address[1]
        self.addCleanup(self.server.shutdown)
        self.addCleanup(self.server.server_close)

    def test_health_carries_the_files_and_the_workflow(self):
        files = self.files(b"unet weights", b"text encoder", b"vae")
        self.make_with(files)
        h = wait_for(lambda: (lambda h: h if h["digests"] else None)(self.call("/health")[2]), 5, "the digests")
        self.assertEqual(h["digests"], {
            "files": {name: hashlib.sha256(open(path, "rb").read()).hexdigest() for name, path in files},
            "workflow": hashlib.sha256(b"fake workflow").hexdigest()})
        self.assertTrue(h["ok"])

    def test_a_replaced_file_is_hashed_again(self):
        files = self.files(b"unet weights", b"text encoder", b"vae")
        self.make_with(files)
        wait_for(lambda: self.call("/health")[2]["digests"], 5, "the digests")
        name, path = files[2]
        with open(path, "wb") as f:
            f.write(b"another vae, longer")
        self.host.stamps_checked = 0.0  # look now, not in 10 s
        want = hashlib.sha256(b"another vae, longer").hexdigest()
        h = wait_for(lambda: (lambda h: h if h["digests"] and h["digests"]["files"][name] == want else None)(
            self.call("/health")[2]), 5, "the new digest")
        self.assertEqual(h["digests"]["files"][files[0][0]], hashlib.sha256(b"unet weights").hexdigest())

    def test_an_unchanged_file_is_not_hashed_again(self):
        files = self.files(b"unet weights")
        self.make_with(files)
        first = wait_for(lambda: self.call("/health")[2]["digests"], 5, "the digests")
        self.host.stamps_checked = 0.0
        self.assertEqual(self.call("/health")[2]["digests"], first)
        self.assertFalse(self.host.hashing)

    def test_a_missing_file_means_none(self):
        self.make_with([("gone.safetensors", None)])
        time.sleep(0.2)
        status, _, h = self.call("/health")
        self.assertEqual(status, 200)
        self.assertIsNone(h["digests"])
        self.assertTrue(h["ok"])  # the host still draws; it only has no identity to give

    def test_a_file_put_in_place_later_is_hashed(self):
        d = tempfile.mkdtemp(prefix="image-host-files-")
        self.addCleanup(shutil.rmtree, d, True)
        path = os.path.join(d, "late.safetensors")
        self.make_with([("late.safetensors", path)])
        time.sleep(0.2)
        self.assertIsNone(self.call("/health")[2]["digests"])
        with open(path, "wb") as f:
            f.write(b"weights at last")
        self.host.stamps_checked = 0.0  # look now, not in 10 s
        h = wait_for(lambda: (lambda h: h if h["digests"] else None)(self.call("/health")[2]), 5, "the digests")
        self.assertEqual(h["digests"]["files"]["late.safetensors"], hashlib.sha256(b"weights at last").hexdigest())

    def test_comfyui_manifest_finds_files_in_its_folders(self):
        models = tempfile.mkdtemp(prefix="comfy-models-")
        self.addCleanup(shutil.rmtree, models, True)
        for sub, name in (("diffusion_models", "u.safetensors"), ("clip", "c.safetensors"), ("vae", "v.safetensors")):
            os.makedirs(os.path.join(models, sub))
            with open(os.path.join(models, sub, name), "wb") as f:
                f.write(name.encode())
        b = ComfyUIBackend("http://127.0.0.1:1", "u.safetensors", "c.safetensors", "v.safetensors", models_dir=models)
        files, workflow = b.manifest()
        self.assertEqual(files, [("u.safetensors", os.path.join(models, "diffusion_models", "u.safetensors")),
                                 ("c.safetensors", os.path.join(models, "clip", "c.safetensors")),
                                 ("v.safetensors", os.path.join(models, "vae", "v.safetensors"))])
        graphs = json.loads(workflow)
        self.assertEqual(set(graphs), {"generations", "edits"})
        self.assertEqual(graphs["generations"]["7"]["inputs"]["sampler_name"], "euler")
        self.assertEqual(workflow, b.manifest()[1])  # the same bytes every time
        self.assertEqual(ih.manifest_digests(b)["files"]["v.safetensors"],
                         hashlib.sha256(b"v.safetensors").hexdigest())
        # no models folder: no file is found, so no digests
        nowhere = ComfyUIBackend("http://127.0.0.1:1", "u.safetensors", "c.safetensors", "v.safetensors")
        self.assertEqual([p for _, p in nowhere.manifest()[0]], [None, None, None])
        with self.assertRaises(FileNotFoundError):
            ih.manifest_digests(nowhere)


class TestValidation(HostCase):
    def setUp(self):
        self.make()

    def test_prompt(self):
        self.assertRefused(self.call("/v1/tasks/generations", {"size": "auto"}), 400, "invalid_value", "prompt")
        self.assertRefused(self.gen(prompt="  "), 400, "invalid_value", "prompt")
        self.assertRefused(self.gen(prompt=5), 400, "invalid_value", "prompt")

    def test_type_is_openai(self):
        _, _, body = self.gen(prompt="")
        self.assertEqual(body["error"]["type"], "invalid_request_error")

    def test_size(self):
        for bad in ["1000x1000", "4096x4096", "128x128", "2048x4096", "big", "0x512"]:
            self.assertRefused(self.gen(size=bad), 400, "invalid_value", "size")
        _, _, body = self.gen(size="1000x1000")
        self.assertIn("nearest is 1008x1008", body["error"]["message"])
        _, _, body = self.gen(size="4096x2048")
        self.assertIn("nearest is 2048x1024", body["error"]["message"])
        self.assertEqual(self.gen(size="2048x2048")[0], 200)
        self.assertEqual(self.gen(size="256x2048")[0], 200)

    def test_other_fields(self):
        cases = [("quality", "ultra"), ("n", 2), ("n", True), ("output_format", "jpeg"),
                 ("background", "transparent"), ("seed", "abc"), ("seed", -1), ("seed", 2 ** 32),
                 ("seed", 1.5), ("seed", True)]
        for field, value in cases:
            with self.subTest(field=field, value=value):
                self.assertRefused(self.gen(**{field: value}), 400, "invalid_value", field)

    def test_accepted_values(self):
        for fields in [{"n": 1}, {"output_format": "png"}, {"background": "auto"},
                       {"background": "opaque"}, {"seed": 0}, {"quality": "low"}]:
            with self.subTest(**fields):
                self.assertEqual(self.gen(**fields)[0], 200)

    def test_bad_json(self):
        status, _, body = self.call("/v1/tasks/generations", b"{nope")
        self.assertEqual(status, 400)
        self.assertEqual(body["error"]["code"], "invalid_value")
        status, _, _ = self.call("/v1/tasks/generations", b"[1]")
        self.assertEqual(status, 400)


class TestEdits(HostCase):
    def setUp(self):
        self.make()

    def test_edit_keeps_target_size(self):
        status, _, r = self.edit([("image", encode_png(1000, 600))], seed="7", n="1")
        self.assertEqual(status, 200, r)
        self.assertEqual(r["size"], "1008x608")  # rounded to 16
        self.assertEqual(r["seed"], 7)
        job = self.backend.jobs[0]
        self.assertEqual((job["width"], job["height"]), (1008, 608))

    def test_edit_scales_down_inside_max_pixels(self):
        status, _, r = self.edit([("image", picture(4000, 3000))])
        self.assertEqual(status, 200, r)
        w, h = map(int, r["size"].split("x"))
        self.assertLessEqual(w * h, 4194304)
        self.assertEqual((w % 16, h % 16), (0, 0))
        self.assertAlmostEqual(w / h, 4 / 3, delta=0.02)

    def test_edit_explicit_size_and_references(self):
        files = [("image[]", encode_png(512, 512)), ("image[]", picture(300, 200)),
                 ("image[]", picture(300, 200, "WEBP"))]
        status, _, r = self.edit(files, size="768x512")
        self.assertEqual(status, 200, r)
        self.assertEqual(r["size"], "768x512")
        images = self.backend.jobs[0]["images"]
        self.assertEqual(len(images), 3)
        self.assertTrue(all(i.startswith(b"\x89PNG") for i in images))  # all re-encoded as PNG

    def test_exif_rotation_sets_the_auto_size(self):
        status, _, r = self.edit([("image", picture(800, 400, orientation=6))])
        self.assertEqual(status, 200, r)
        self.assertEqual(r["size"], "400x800")
        target = self.backend.jobs[0]["images"][0]
        self.assertEqual(png_dims(target), (400, 800))
        with Image.open(io.BytesIO(target)) as im:
            self.assertEqual(im.mode, "RGB")
            self.assertGreater(im.getpixel((200, 100))[0], 150)  # red half now on top
            self.assertLess(im.getpixel((200, 700))[0], 50)

    def test_references_scaled_to_about_1mp(self):
        files = [("image[]", picture(3000, 2000)), ("image[]", picture(2000, 2000)),
                 ("image[]", picture(500, 300))]
        status, _, r = self.edit(files)
        self.assertEqual(status, 200, r)
        target, big, small = (png_dims(i) for i in self.backend.jobs[0]["images"])
        self.assertLessEqual(target[0] * target[1], 4194304)
        self.assertGreater(target[0] * target[1], 4000000)
        self.assertLessEqual(big[0] * big[1], 1024 * 1024)
        self.assertGreater(big[0] * big[1], 1000000)
        self.assertEqual(small, (500, 300))

    def test_undecodable_images_are_400_without_unload(self):
        self.assertEqual(self.gen()[0], 200)  # loaded
        good = encode_png(300, 300)
        bad = [good[:len(good) // 2], b"RIFF\x00\x00\x00\x00WEBPVP8X\x00", picture(300, 200, "GIF"),
               b"\xff\xd8\xff\xe0 not really"]
        for data in bad:
            with self.subTest(data=data[:12]):
                self.assertRefused(self.edit([("image", good), ("image[]", data)]),
                                   400, "invalid_value", "image")
        self.assertEqual(len(self.backend.jobs), 1)
        self.assertEqual(self.backend.unloads, 0)
        self.assertTrue(self.host.loaded)

    def test_edit_refusals(self):
        self.assertRefused(self.edit([]), 400, "invalid_value", "image")
        self.assertRefused(self.edit([("image", encode_png(256, 256))] * 11), 400, "invalid_value", "image")
        self.assertRefused(self.edit([("image", b"not an image at all")]), 400, "invalid_value", "image")
        self.assertRefused(self.edit([("image", encode_png(256, 256))], size="100x100"),
                           400, "invalid_value", "size")
        self.assertRefused(self.edit([("image", encode_png(256, 256)), ("mask", encode_png(256, 256))]),
                           400, "invalid_value", "mask")
        self.assertRefused(self.edit([("image", encode_png(256, 256))], quality="best"),
                           400, "invalid_value", "quality")
        self.assertRefused(self.edit([("image", encode_png(256, 256))], prompt=""),
                           400, "invalid_value", "prompt")
        status, _, _ = self.call("/v1/tasks/edits", {"prompt": "x"})
        self.assertEqual(status, 400)
        self.assertEqual(self.backend.jobs, [])


class TestFailures(HostCase):
    def setUp(self):
        self.make()

    def test_backend_error_is_500_and_unloads(self):
        self.backend.fail = RuntimeError("out of memory")
        self.assertRefused(self.gen(), 500, "generation_failed", None)
        self.assertEqual(self.backend.unloads, 1)
        self.assertFalse(self.host.loaded)
        self.backend.fail = None
        self.assertEqual(self.gen()[0], 200)
        self.assertEqual(self.backend.loads, 2)

    def test_black_image_is_500(self):
        self.backend.black = True
        _, _, body = self.gen()
        self.assertRefused((500, None, body), 500, "generation_failed", None)
        self.assertIn("black", body["error"]["message"])

    def test_load_failure_is_500(self):
        def boom():
            raise RuntimeError("no weights")
        self.backend.load = boom
        self.assertRefused(self.gen(), 500, "generation_failed", None)
        self.assertFalse(self.host.loaded)




class Model:
    """Something big a backend holds; the tests watch it through a weakref."""


class HoldingBackend(FakeBackend):
    """A fake whose failures leave the model in their traceback, as a real backend's can."""

    def __init__(self, **kw):
        super().__init__(**kw)
        self.model = None
        self.freed_on_unload = []

    def load(self):
        super().load()
        self.model = Model()
        self.ref = weakref.ref(self.model)

    def generate(self, job, progress, should_stop=lambda: False):
        model = self.model  # noqa: F841  (a frame local the traceback pins)
        if self.fail:
            raise RuntimeError(str(self.fail))  # a fresh one, as a real failure is
        return super().generate(job, progress, should_stop)

    def unload(self):
        super().unload()
        self.model = None
        gc.collect()
        self.freed_on_unload.append(self.ref() is None)


class TestFailureFreesModel(HostCase):
    backend_class = HoldingBackend

    def setUp(self):
        self.make()

    def test_model_is_gone_when_unloaded_after_a_failure(self):
        self.backend.fail = RuntimeError("out of memory")
        self.assertRefused(self.gen(), 500, "generation_failed", None)
        self.assertEqual(self.backend.freed_on_unload, [True])


class TestTasks(HostCase):
    def setUp(self):
        self.make()

    def test_submit_poll_collect(self):
        task = self.submit(seed=9, size="512x256")
        self.assertIn(task["status"], ("PENDING", "RUNNING", "SUCCEEDED"))
        done = self.until(task["id"], "SUCCEEDED")
        self.assertEqual(done["output"], ["/v1/tasks/%s/output" % task["id"]])
        self.assertEqual((done["result"]["size"], done["result"]["seed"]), ("512x256", 9))
        status, ctype, png = self.fetch(done["output"][0])
        self.assertEqual((status, ctype), (200, "image/png"))
        self.assertEqual(png_dims(png), (512, 256))
        # a collected job is still shown out its hour
        self.assertEqual(self.task(task["id"])["status"], "SUCCEEDED")

    def test_a_failed_job_is_not_rejoined(self):
        self.backend.fail = RuntimeError("out of memory")
        jid = self.submit()["id"]
        failed = self.until(jid, "FAILED")
        self.assertEqual(failed["failureCode"], "generation_failed")
        self.assertIn("out of memory", failed["failure"])
        self.backend.fail = None
        self.assertNotEqual(self.submit()["id"], jid)

    def test_line_is_first_come_first_served_without_a_cap(self):
        self.hold()
        ids = [self.submit(prompt="p%d" % i)["id"] for i in range(6)]
        wait_for(self.backend.started.is_set, what="the first job to start")
        self.assertEqual(self.task(ids[0])["status"], "RUNNING")
        for i, jid in enumerate(ids[1:], start=1):
            t = self.task(jid)
            self.assertEqual((t["status"], t["position"], t["waiting_for"]), ("PENDING", i, "its turn"))
        self.assertEqual(self.call("/health")[2]["queue"], 6)
        self.release()
        for jid in ids:
            self.until(jid, "SUCCEEDED")
        self.assertEqual([j["prompt"] for j in self.backend.jobs], ["p%d" % i for i in range(6)])

    def test_progress_while_drawing(self):
        self.hold()
        jid = self.submit(quality="high")["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        t = self.until(jid, "RUNNING")
        self.assertEqual((t["phase"], t["step"], t["steps"]), ("sampling", 1, 3))
        self.assertEqual(set(t), {"id", "createdAt", "status", "phase", "step", "steps", "progress",
                                  "since_progress_s", "eta_s"})
        self.assertIsNotNone(t["eta_s"])  # from its own pace: two steps left

    def test_output_of_an_unfinished_job_is_404(self):
        self.hold()
        jid = self.submit()["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        status, _, _ = self.fetch("/v1/tasks/%s/output" % jid)
        self.assertEqual(status, 404)

    def test_bad_submissions_are_400(self):
        self.assertRefused(self.call("/v1/tasks/generations", {"prompt": ""}), 400, "invalid_value", "prompt")
        self.assertRefused(self.call("/v1/tasks/edits", {"prompt": "x"}), 400, "invalid_value", None)

    def test_finished_jobs_expire(self):
        self.host.cfg["keep_s"] = 0.2
        jid = self.submit()["id"]
        self.until(jid, "SUCCEEDED")
        self.assertTrue(os.path.exists(os.path.join(self.data, "jobs", jid + ".png")))
        time.sleep(0.3)
        self.assertEqual(self.call("/v1/tasks/" + jid)[0], 404)  # looking it up ends it
        self.assertEqual(os.listdir(os.path.join(self.data, "jobs")), [])
        self.assertNotEqual(self.submit()["id"], jid)  # its identity went with it

    def test_an_expired_job_is_not_rejoined_or_fetched(self):
        self.host.cfg["keep_s"] = 0.2
        self.host.cfg["rejoin_after_s"] = 0.1
        jid = self.submit()["id"]
        self.until(jid, "SUCCEEDED")
        time.sleep(0.3)
        self.assertNotEqual(self.submit()["id"], jid)  # drawn, uncollected, but past its hour
        self.assertEqual(self.fetch("/v1/tasks/%s/output" % jid)[0], 404)

    def test_a_file_windows_holds_is_removed_at_a_later_expiry(self):
        self.host.cfg["keep_s"] = 0.2
        jid = self.submit()["id"]
        self.until(jid, "SUCCEEDED")
        time.sleep(0.3)
        real = os.remove

        def held(path):
            if path.endswith(".png"):
                raise PermissionError(32, "The process cannot access the file because it is being used")
            real(path)
        with mock.patch.object(ih.os, "remove", held):
            self.assertEqual(self.call("/v1/tasks/" + jid)[0], 404)
        self.assertEqual(os.listdir(os.path.join(self.data, "jobs")), [jid + ".png"])
        self.host._expire()  # the next expiry pass, as the worker runs it
        self.assertEqual(os.listdir(os.path.join(self.data, "jobs")), [])


class TestRejoin(HostCase):
    """One rule: an identical request rejoins a job nobody has polled for rejoin_after_s."""

    def setUp(self):
        self.make(rejoin_after_s=0.3)

    def polled(self, jid):
        """Poll job jid every 0.05 s, as its caller would, until the test ends."""
        polling = threading.Event()
        polling.set()

        def poll():
            while polling.is_set():
                self.call("/v1/tasks/" + jid)
                time.sleep(0.05)
        poller = threading.Thread(target=poll, daemon=True)
        poller.start()

        def stop():
            polling.clear()
            poller.join()
        self.addCleanup(stop)
        return stop

    def test_identical_request_rejoins_a_running_job_its_caller_left(self):
        self.hold()
        first = self.submit(prompt="a fox")
        wait_for(self.backend.started.is_set, what="the job to start")
        again = self.submit(prompt="a fox")  # nobody polls the first: its caller left
        self.assertEqual(again["id"], first["id"])
        self.assertEqual(again["status"], "RUNNING")
        self.assertNotEqual(self.submit(prompt="a fox", seed=1)["id"], first["id"])  # another field: another job
        self.release()
        self.until(first["id"], "SUCCEEDED")

    def test_identical_edit_rejoins_and_another_image_does_not(self):
        self.hold()
        body, ctype = multipart({"prompt": "blue"}, [("image", encode_png(256, 256))])
        _, _, first = self.call("/v1/tasks/edits", body, ctype)
        _, _, again = self.call("/v1/tasks/edits", body, ctype)
        self.assertEqual(again["id"], first["id"])
        body2, ctype2 = multipart({"prompt": "blue"}, [("image", encode_png(256, 256, (9, 9, 9)))])
        _, _, other = self.call("/v1/tasks/edits", body2, ctype2)
        self.assertNotEqual(other["id"], first["id"])

    def test_a_job_its_caller_is_polling_is_not_shared(self):
        self.hold()
        first = self.submit(prompt="a fox")["id"]
        stop = self.polled(first)
        start = time.monotonic()
        second = self.submit(prompt="a fox")["id"]
        self.assertNotEqual(second, first)  # a second caller asking the same: its own picture
        self.assertLess(time.monotonic() - start, 0.3)  # known as soon as the first caller polls
        stop()
        self.release()
        self.until(first, "SUCCEEDED")
        self.until(second, "SUCCEEDED")
        self.assertEqual([j["prompt"] for j in self.backend.jobs], ["a fox", "a fox"])

    def test_a_drawn_job_its_caller_is_polling_is_not_shared(self):
        jid = self.submit(prompt="a cat")["id"]
        self.until(jid, "SUCCEEDED")
        self.polled(jid)  # its caller is about to fetch it
        again = self.submit(prompt="a cat")["id"]
        self.assertNotEqual(again, jid)
        self.until(again, "SUCCEEDED")
        self.assertEqual(len(self.backend.jobs), 2)

    def test_a_caller_that_dropped_rejoins_its_drawn_job(self):
        jid = self.submit(prompt="a cat")["id"]
        self.until(jid, "SUCCEEDED")
        self.assertEqual(self.submit(prompt="a cat")["id"], jid)  # nobody polls it: the same job
        self.assertEqual(len(self.backend.jobs), 1)
        self.assertEqual(self.fetch("/v1/tasks/%s/output" % jid)[0], 200)
        again = self.submit(prompt="a cat")["id"]  # collected: a new picture
        self.assertNotEqual(again, jid)
        self.until(again, "SUCCEEDED")
        self.assertEqual(len(self.backend.jobs), 2)

    def test_a_caller_that_stopped_polling_is_rejoined(self):
        self.hold()
        first = self.submit(prompt="a fox")["id"]
        for _ in range(3):
            self.task(first)
            time.sleep(0.05)
        # the connection dropped; the same caller asks again, and nobody polls the first job
        self.assertEqual(self.submit(prompt="a fox")["id"], first)
        self.release()
        self.until(first, "SUCCEEDED")
        self.assertEqual(len(self.backend.jobs), 1)


class TestAbandoned(HostCase):
    def test_a_queued_job_nobody_polls_is_skipped_at_the_front(self):
        self.make(rejoin_after_s=0.3)
        self.hold()
        running = self.submit(prompt="running")["id"]  # its caller leaves: it draws on
        wait_for(self.backend.started.is_set, what="the job to start")
        left = self.submit(prompt="left")["id"]
        kept = self.submit(prompt="kept")["id"]
        polling = threading.Event()
        polling.set()

        def poll():
            while polling.is_set():
                self.task(kept)
                time.sleep(0.05)
        poller = threading.Thread(target=poll, daemon=True)
        poller.start()
        self.addCleanup(polling.clear)
        time.sleep(0.5)
        self.release()
        wait_for(lambda: self.host.jobs[left].state == "failed", what="the job nobody polls to fail")  # unpolled
        t = self.task(left)
        self.assertEqual(t["failureCode"], "abandoned")
        self.assertIn("nobody had asked after this job", t["failure"])
        self.until(kept, "SUCCEEDED")
        self.assertEqual(self.task(running)["status"], "SUCCEEDED")
        self.assertEqual([j["prompt"] for j in self.backend.jobs], ["running", "kept"])


class TestLiveness(HostCase):
    """Stuck is ComfyUI showing no sign of life for no_sign_of_life_s, on a card no other
    program is using. Nothing about the job's size or images counts."""
    kind = "gpu"

    def setUp(self):
        self.make(no_sign_of_life_s=0.3, card_hold_s=0.05)

    def test_each_sign_alone_keeps_a_job_alive(self):
        for sign in ("events", "computing"):
            with self.subTest(sign):
                self.backend.interrupts = 0
                if sign == "events":  # the prompt's own events: a step every 0.1 s, 12 of them
                    self.backend.steps["high"], self.backend.delay_s = 12, 0.1
                    jid = self.submit(prompt=sign, quality="high")["id"]
                else:
                    self.hold()
                    self.probes.reading["gpu_percent"] = 60
                    jid = self.submit(prompt=sign)["id"]
                    wait_for(self.backend.started.is_set, what="the job to start")
                    time.sleep(1.0)  # over three times no_sign_of_life_s
                    self.assertEqual(self.task(jid)["status"], "RUNNING")
                    self.release()
                self.until(jid, "SUCCEEDED", timeout=5)
                self.assertEqual(self.backend.interrupts, 0)
                self.probes.quiet()
                self.backend.steps["high"], self.backend.delay_s = 3, 0.0

    def test_the_whole_card_alone_is_logged_as_no_proof(self):
        # the card computing is every program's: a ComfyUI that sends nothing, kept alive by it
        # alone, is in the log with the same note
        said = []
        with mock.patch.object(ih, "log", said.append), mock.patch.object(ih, "SIGN_LOG_S", 0.4):
            self.hold()
            self.backend.deaf = True
            jid = self.submit()["id"]
            wait_for(self.backend.started.is_set, what="the job to start")
            self.probes.reading["gpu_percent"] = 60
            time.sleep(1.5)
            self.assertEqual(self.task(jid)["status"], "RUNNING")
        lines = [m for m in said if "kept alive by the card computing" in m]
        self.assertTrue(lines, said)
        self.assertIn("the whole card's use: not proof that it draws", lines[0])
        self.probes.reading["gpu_percent"] = 0
        self.backend.deaf = False

    def test_no_sign_on_a_quiet_card_fails_the_job_and_wedges_the_host(self):
        self.hold()
        self.backend.deaf = True  # ComfyUI won't let the job go
        stuck = self.submit(prompt="stuck")["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        queued = self.submit(prompt="queued")["id"]
        t = self.until(stuck, "FAILED", timeout=2.0)  # without waiting on ComfyUI
        self.assertEqual(t["failureCode"], "stuck")
        self.assertIn("ComfyUI showed no sign of life for", t["failure"])
        self.assertTrue(self.backend.holds_prompt())
        h = self.call("/health")[2]
        self.assertFalse(h["ok"])
        self.assertIn("on job %s and was told to stop; no job is drawn until it lets go: a person has to look"
                      % stuck, h["problem"])
        t = self.until(queued, "FAILED")
        self.assertEqual(t["failureCode"], "host_not_ok")
        self.assertIn("a person has to look", t["failure"])
        self.assertEqual(len(self.backend.jobs), 1)
        # ComfyUI lets go at last: the host draws again, with nothing restarted
        self.backend.deaf = False
        self.release()
        wait_for(lambda: self.call("/health")[2]["ok"], what="health to be ok again")
        self.probes.reading["gpu_percent"] = 60  # a healthy job shows life
        self.assertEqual(self.gen(prompt="after")[0], 200)

    def test_a_stop_comfyui_honours_clears_at_once(self):
        self.hold()
        t = self.until(self.submit()["id"], "FAILED", timeout=2.0)
        self.assertEqual(t["failureCode"], "stuck")
        self.assertEqual((self.backend.interrupts, self.backend.unloads), (1, 1))
        wait_for(lambda: self.call("/health")[2]["ok"], what="health to be ok again")

    def test_no_sign_on_a_busy_card_is_not_stuck(self):
        self.hold()
        jid = self.submit()["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        self.host.cfg["card_hold_s"] = 60  # another program, but not for long enough to stop the job
        self.probes.other_program()
        time.sleep(1.0)
        self.assertEqual(self.task(jid)["status"], "RUNNING")
        self.assertEqual(self.backend.interrupts, 0)
        self.probes.reading["gpu_percent"] = 60  # alive, so the quiet card doesn't end it now
        self.release()
        self.until(jid, "SUCCEEDED")

    def test_the_check_is_the_same_for_every_shape(self):
        self.hold()
        start = time.monotonic()
        t = self.until(self.submit(size="512x512")["id"], "FAILED", timeout=2.0)
        small = time.monotonic() - start
        self.assertEqual(t["failureCode"], "stuck")
        self.backend.gate.set()
        wait_for(lambda: self.call("/health")[2]["ok"], what="health to be ok again")
        self.hold()
        body, ctype = multipart({"prompt": "x", "quality": "high"},
                                [("image", encode_png(1024, 768)), ("image", encode_png(256, 256))])
        start = time.monotonic()
        status, _, task = self.call("/v1/tasks/edits", body, ctype)
        t = self.until(task["id"], "FAILED", timeout=2.0)
        self.assertEqual(t["failureCode"], "stuck")
        self.assertLess(abs((time.monotonic() - start) - small), 0.5)


class TestCard(HostCase):
    kind = "gpu"

    def test_health_reads_the_card(self):
        self.make()
        h = wait_for(lambda: (lambda h: h if h["card"].get("quiet") else None)(self.call("/health")[2]),
                     what="a reading")
        self.assertEqual(h["card"], dict(AT_REST, quiet=True, words="other programs use 2881 MB of the card"))
        self.assertEqual((h["ok"], h["busy"]), (True, None))

    def test_health_says_busy_apart_from_ok(self):
        self.make()
        self.probes.other_program()
        h = wait_for(lambda: (lambda h: h if h["busy"] else None)(self.call("/health")[2]), what="busy")
        self.assertEqual((h["ok"], h["busy"]), (True, "other programs use 6881 MB of the card (over 3896)"))

    def test_health_busy_only_after_card_hold_s(self):
        # R4: one busy reading is not busy (the brain would close the host on it)
        self.make(card_hold_s=0.6)
        wait_for(lambda: self.probes.calls, what="a reading")
        self.probes.other_program()
        time.sleep(0.1)
        self.assertEqual(self.call("/health")[2]["busy"], None)
        h = wait_for(lambda: (lambda h: h if h["busy"] else None)(self.call("/health")[2]), what="busy")
        self.assertTrue(h["ok"])
        self.probes.quiet()
        wait_for(lambda: self.call("/health")[2]["busy"] is None, what="not busy")

    def test_alive_s_counts_from_the_last_sign(self):
        self.make()
        self.probes.reading["gpu_percent"] = 60
        wait_for(lambda: self.call("/health")[2]["alive_s"] is not None, what="a sign of life")
        self.probes.quiet()
        time.sleep(0.3)
        self.assertGreaterEqual(self.call("/health")[2]["alive_s"], 0.2)

    def test_health_reports_the_readers_sample_without_reading(self):
        self.make()
        wait_for(lambda: self.probes.calls, what="a reading")
        self.probes.stall = threading.Event()
        wait_for(self.probes.stalled.is_set, what="the reader to be stuck inside a reading")
        calls = self.probes.calls
        self.call("/health")
        self.assertEqual(self.probes.calls, calls)

    def test_a_card_not_read_lately_is_unreadable(self):
        self.make(card_stale_s=0.2)
        wait_for(lambda: self.probes.calls, what="a reading")
        self.probes.stall = threading.Event()
        h = wait_for(lambda: (lambda h: h if not h["ok"] else None)(self.call("/health")[2]),
                     what="health to say the card isn't read")
        self.assertIn("the PC's graphics card can't be read: the card has not been read for", h["problem"])
        self.probes.stall.set()
        wait_for(lambda: self.call("/health")[2]["ok"], what="health to be ok again")

    def test_a_reader_stalled_mid_job_fails_the_line(self):
        self.make(card_stale_s=0.3)
        self.hold()
        jid = self.submit(prompt="drawing")["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        queued = self.submit(prompt="queued")["id"]
        self.probes.stall = threading.Event()  # the reader never comes back with a reading
        t = self.until(queued, "FAILED")
        self.assertIn("the card has not been read for", t["failure"])
        self.assertEqual(self.task(jid)["status"], "RUNNING")
        self.release()
        self.probes.stall.set()
        self.until(jid, "SUCCEEDED")

    def test_jobs_wait_for_the_card_then_draw(self):
        self.make()
        self.probes.other_program(2000)
        ids = [self.submit(prompt="p%d" % i)["id"] for i in range(2)]
        t = self.until(ids[0], "THROTTLED")
        self.assertEqual((t["position"], t["waiting_for"]), (1, "the graphics card"))
        self.assertIn("other programs use 4881 MB", t["card"])
        self.assertEqual(self.task(ids[1])["position"], 2)
        self.assertIn("4881 MB", self.call("/health")[2]["waiting_for_card"])
        time.sleep(0.2)
        self.assertEqual(self.backend.jobs, [])  # waiting is not failing
        self.probes.quiet()
        for jid in ids:
            self.until(jid, "SUCCEEDED")
        self.assertIsNone(self.call("/health")[2]["waiting_for_card"])

    def test_unreadable_card_waits_then_fails_the_line(self):
        self.make(card_hold_s=0.4)
        self.probes.error = ih.CardUnreadable("no process listens on port 8188")
        jid = self.submit()["id"]
        t = wait_for(lambda: (lambda t: t if t["waiting_for"] == "the graphics card" else None)(self.task(jid)),
                     what="the job to wait for the card")
        self.assertEqual(t["status"], "PENDING")  # never THROTTLED: the proxy would walk as for a busy card
        seen = set()
        t = wait_for(lambda: (lambda t: seen.add(t["status"]) or (t if t["status"] == "FAILED" else None))(
            self.task(jid)), what="the job to fail")
        self.assertNotIn("THROTTLED", seen)
        self.assertEqual(t["failureCode"], "host_not_ok")
        self.assertIn("the PC's graphics card can't be read", t["failure"])
        h = self.call("/health")[2]
        self.assertFalse(h["ok"])
        self.assertIn("no process listens on port 8188", h["problem"])
        self.assertEqual(self.backend.jobs, [])
        self.probes.error = None
        wait_for(lambda: self.call("/health")[2]["ok"], what="health to be ok again")
        self.assertEqual(self.gen()[0], 200)

    def test_waits_for_a_quiet_spell(self):
        self.make(card_hold_s=0.4)
        start = time.monotonic()
        jid = self.submit()["id"]
        self.until(jid, "SUCCEEDED")
        self.assertGreaterEqual(time.monotonic() - start, 0.4)

    def test_another_program_taking_the_card_ends_the_job_when_comfyui_does(self):
        self.make()
        self.hold()
        self.backend.deaf = True  # ComfyUI takes its time to end the prompt
        jid = self.submit()["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        self.probes.other_program(3000)
        wait_for(lambda: self.backend.interrupts, what="the interrupt")
        time.sleep(0.3)
        self.assertEqual(self.task(jid)["status"], "RUNNING")  # ComfyUI has not ended it yet
        self.backend.deaf = False
        self.backend.interrupt()  # now it does
        t = self.until(jid, "FAILED")
        self.assertEqual(t["failureCode"], "card_taken")
        self.assertIn("other programs use 5881 MB of the card", t["failure"])
        self.assertGreaterEqual(self.backend.unloads, 1)
        self.assertFalse(self.host.loaded)
        self.assertTrue(self.call("/health")[2]["ok"])

    def test_a_job_stopped_for_the_card_is_still_watched(self):
        self.make(no_sign_of_life_s=0.3)
        self.hold()
        self.backend.deaf = True
        self.probes.reading["gpu_percent"] = 60
        jid = self.submit()["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        self.probes.other_program(3000)
        wait_for(lambda: self.backend.interrupts, what="the interrupt")
        self.probes.quiet()  # the other program leaves; ComfyUI never ends the prompt, nor shows life
        t = self.until(jid, "FAILED", timeout=2.0)
        self.assertEqual(t["failureCode"], "stuck")

    def test_a_short_busy_spell_mid_job_is_waited_out(self):
        self.make(card_hold_s=0.6)
        self.hold()
        jid = self.submit()["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        self.probes.other_program(3000)
        time.sleep(0.3)
        self.probes.quiet()
        time.sleep(0.4)
        self.release()
        self.until(jid, "SUCCEEDED")
        self.assertEqual(self.backend.interrupts, 0)

    def test_unreadable_card_mid_job_fails_the_line_at_once(self):
        self.make(card_hold_s=0.1)
        self.hold()
        jid = self.submit(prompt="drawing")["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        queued = self.submit(prompt="queued")["id"]
        self.probes.error = OSError("netstat timed out")
        t = self.until(queued, "FAILED")  # while the first still draws
        self.assertEqual(t["failureCode"], "host_not_ok")
        self.assertIn("the PC's graphics card can't be read", t["failure"])
        self.assertEqual(self.task(jid)["status"], "RUNNING")
        self.assertFalse(self.call("/health")[2]["ok"])
        self.assertEqual(self.backend.interrupts, 0)  # the drawing job is no reason to stop
        self.release()
        self.probes.error = None
        self.until(jid, "SUCCEEDED")
        self.assertEqual([j["prompt"] for j in self.backend.jobs], ["drawing"])

    def test_unreadable_card_mid_job_is_still_judged_for_stuck(self):
        # R1: ComfyUI hung on a card that turned unreadable: an unknown card counts as quiet
        self.make(no_sign_of_life_s=0.3)
        self.hold()
        self.backend.deaf = True
        a = self.submit(prompt="a")["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        b = self.submit(prompt="b")["id"]
        self.probes.error = ih.CardUnreadable("nvidia-smi timed out")
        self.assertEqual(self.until(a, "FAILED", timeout=2.0)["failureCode"], "stuck")
        self.assertEqual(self.until(b, "FAILED")["failureCode"], "host_not_ok")

    def test_only_events_count_on_an_unreadable_card(self):
        # the card computing kept a silent job alive; once the card can't be read, nothing does
        self.make(no_sign_of_life_s=0.3)
        self.probes.reading["gpu_percent"] = 60
        self.hold()
        self.backend.deaf = True
        jid = self.submit(prompt="silent")["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        time.sleep(0.6)
        self.assertEqual(self.task(jid)["status"], "RUNNING")
        self.probes.error = ih.CardUnreadable("nvidia-smi timed out")
        self.assertEqual(self.until(jid, "FAILED", timeout=2.0)["failureCode"], "stuck")
        self.assertEqual(self.call("/health")[2]["card"], {"error": "the card could not be read: nvidia-smi timed out"})
        self.backend.deaf = False
        self.release()
        self.probes.error = None
        self.probes.quiet()
        wait_for(lambda: self.call("/health")[2]["ok"], what="health to be ok again")
        # the prompt's own events still keep a job alive on an unreadable card
        self.backend.steps["high"], self.backend.delay_s = 12, 0.1  # a step every 0.1 s
        self.backend.started.clear()
        jid = self.submit(prompt="talking", quality="high")["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        self.probes.error = ih.CardUnreadable("nvidia-smi timed out")
        self.until(jid, "SUCCEEDED", timeout=5)
        self.probes.error = None
        self.backend.steps["high"], self.backend.delay_s = 3, 0.0

    def test_one_bad_reading_does_not_throttle_the_line(self):
        # R2: THROTTLED, on which the proxy walks, only once the card has been busy for card_hold_s
        self.make(card_hold_s=1.0)
        self.probes.other_program(3000)
        jid = self.submit()["id"]
        time.sleep(0.2)
        t = self.task(jid)
        self.assertEqual((t["status"], t["waiting_for"]), ("PENDING", "the graphics card"))
        self.assertIsNone(self.call("/health")[2]["busy"])
        t = self.until(jid, "THROTTLED", timeout=3)
        self.assertIn("other programs use 5881 MB", t["card"])
        self.probes.quiet()
        self.until(jid, "SUCCEEDED", timeout=5)

    def test_the_job_stopped_for_the_card_fails_on_what_ended_it(self):
        self.make()
        self.hold()
        self.backend.deaf = True
        jid = self.submit()["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        self.probes.other_program(3000)
        wait_for(lambda: self.backend.interrupts, what="the interrupt")
        self.backend.fail = RuntimeError("ComfyUI stopped answering: connection refused")
        self.release()  # ComfyUI never honoured the stop: it failed another way
        t = self.until(jid, "FAILED")
        self.assertEqual(t["failureCode"], "generation_failed")
        self.assertIn("ComfyUI stopped answering", t["failure"])

    def test_idle_model_unloads_when_another_program_starts(self):
        self.make()
        self.assertEqual(self.gen()[0], 200)
        self.assertTrue(self.host.loaded)
        self.probes.other_program()
        wait_for(lambda: not self.host.loaded, what="the unload")
        self.assertEqual(self.backend.unloads, 1)

    def test_a_slow_reading_holds_up_nothing(self):
        self.make()
        wait_for(lambda: self.probes.calls, what="a reading")
        self.probes.stall = threading.Event()  # a reading that takes seconds
        self.assertEqual(self.gen()[0], 200)
        self.assertTrue(self.call("/health")[2]["ok"])


class TestCardOwned(HostCase):
    """CARD_RULE=own: the card is for jobs. The host never judges it; stuck and the idle
    unload stay as they are."""
    kind = "gpu"

    def test_another_program_neither_holds_nor_throttles_nor_unloads(self):
        self.make(card_rule="own")
        self.probes.other_program()
        wait_for(lambda: self.probes.calls > 2, what="readings")
        self.assertEqual(self.gen()[0], 200)  # never THROTTLED: it drew with the card in use
        h = self.call("/health")[2]
        self.assertEqual((h["ok"], h["busy"], h["waiting_for_card"]), (True, None, None))
        self.assertNotIn("quiet", h["card"])  # the reading, judged by nothing
        time.sleep(0.2)
        self.assertTrue(self.host.loaded)  # the idle model is kept
        self.assertEqual(self.backend.unloads, 0)

    def test_another_program_mid_job_does_not_take_the_card(self):
        self.make(card_rule="own")
        self.hold()
        jid = self.submit()["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        self.probes.other_program()
        self.probes.reading["gpu_percent"] = 60  # alive
        time.sleep(0.3)
        self.assertEqual(self.backend.interrupts, 0)
        self.release()
        self.until(jid, "SUCCEEDED")

    def test_an_unreadable_card_is_not_a_problem(self):
        self.make(card_rule="own", card_stale_s=0.1)
        self.probes.error = ih.CardUnreadable("no process listens on port 8188")
        time.sleep(0.3)
        h = self.call("/health")[2]
        self.assertEqual((h["ok"], h["problem"], h["busy"]), (True, None, None))
        self.assertIn("no process listens", h["card"]["error"])
        self.assertEqual(self.gen()[0], 200)

    def test_stuck_is_still_judged(self):
        self.make(card_rule="own", no_sign_of_life_s=0.3)
        self.hold()
        self.probes.other_program()  # under share, a busy card would not be judged
        t = self.until(self.submit()["id"], "FAILED", timeout=2.0)
        self.assertEqual(t["failureCode"], "stuck")

    def test_the_idle_unload_stays(self):
        self.make(card_rule="own", idle_unload_s=0.2)
        self.assertEqual(self.gen()[0], 200)
        wait_for(lambda: not self.host.loaded, what="the idle unload")
        self.assertEqual(self.backend.unloads, 1)


class TestUnloadDoor(HostCase):
    """POST /unload: the machine connector frees the card for another backend's job."""

    def setUp(self):
        self.make()

    def test_nothing_loaded_is_a_no_op(self):
        self.assertEqual(self.call("/unload", b"")[:3:2], (200, {"unloaded": False, "loaded": False,
                                                              "why": "nothing is loaded"}))
        self.assertEqual(self.backend.unloads, 0)

    def test_an_idle_model_is_unloaded(self):
        self.assertEqual(self.gen()[0], 200)
        self.assertTrue(self.host.loaded)
        self.assertEqual(self.call("/unload", b"{}")[:3:2], (200, {"unloaded": True, "loaded": False, "why": None}))
        self.assertEqual(self.backend.unloads, 1)
        self.assertEqual(self.gen(prompt="again")[0], 200)  # loads again for the next job
        self.assertEqual(self.backend.loads, 2)

    def test_a_drawing_job_keeps_its_model(self):
        self.hold()
        jid = self.submit()["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        self.assertEqual(self.call("/unload", b"")[:3:2], (200, {"unloaded": False, "loaded": True,
                                                              "why": "a job is drawing"}))
        self.assertEqual(self.backend.unloads, 0)
        self.release()
        self.until(jid, "SUCCEEDED")


class TestWorker(HostCase):
    def test_the_worker_lives_through_a_failure_outside_any_job(self):
        self.make()
        real, failures = self.host._expire, []

        def expire():
            if not failures:
                failures.append(1)
                raise OSError("a sharing violation")
            real()
        self.host._expire = expire
        self.assertEqual(self.gen()[0], 200)  # its arrival wakes the worker, which fails, then draws it
        self.assertEqual(failures, [1])
        self.assertTrue(self.call("/health")[2]["ok"])

    def test_a_sharing_violation_at_expiry_leaves_the_worker_drawing(self):
        self.make(keep_s=0.2)
        a = self.submit(prompt="A")["id"]
        self.until(a, "SUCCEEDED")
        real = os.remove

        def held(path):
            if path.endswith(".png"):
                raise PermissionError(32, "being used by another process", path)
            real(path)
        time.sleep(0.3)
        with mock.patch.object(ih.os, "remove", held):
            self.assertEqual(self.gen(prompt="B")[0], 200)  # wakes the worker, which expires A first
        self.assertEqual(self.gen(prompt="C")[0], 200)  # its expiry pass removes A's picture
        self.assertTrue(self.host.worker.is_alive())
        self.assertTrue(self.call("/health")[2]["ok"])
        self.assertFalse(os.path.exists(os.path.join(self.data, "jobs", a + ".png")))

    def test_a_record_that_cannot_be_saved_keeps_the_picture(self):
        self.make()

        def full(path, obj, **kw):
            raise OSError(28, "No space left on device")
        with mock.patch.object(ih, "_write_synced", full):
            status, _, r = self.gen()
        self.assertEqual(status, 200)
        self.assertTrue(base64.b64decode(r["data"][0]["b64_json"]).startswith(b"\x89PNG"))

    def test_a_failure_finishing_a_job_fails_that_job_alone(self):
        self.make()
        real = self.host._finish
        calls = []

        def finish(job, state, **kw):
            if not calls:
                calls.append(1)
                raise OSError("disk full")
            return real(job, state, **kw)
        self.host._finish = finish
        t = self.until(self.submit(prompt="one")["id"], "FAILED")
        self.assertIn("disk full", t["failure"])
        self.assertEqual(self.gen(prompt="two")[0], 200)
        self.assertTrue(self.host.worker.is_alive())

    def test_health_says_when_the_worker_has_stopped(self):
        self.make()
        dead = threading.Thread(target=lambda: None)
        dead.start()
        dead.join()
        self.host.worker = dead
        h = self.call("/health")[2]
        self.assertEqual((h["ok"], h["problem"]), (False, "the image host's worker has stopped"))


class TestRestart(HostCase):
    def test_restart_fails_unfinished_jobs_and_keeps_uncollected_pictures(self):
        self.make()
        drawn = self.submit(prompt="drawn")["id"]
        self.until(drawn, "SUCCEEDED")
        self.hold()
        running = self.submit(prompt="running")["id"]
        queued = self.submit(prompt="queued")["id"]
        wait_for(self.backend.started.is_set, what="the job to start")
        old = os.path.join(self.data, "jobs", "00000000-0000-0000-0000-000000000000.json")
        with open(os.path.join(self.data, "jobs", drawn + ".json")) as f:
            record = json.load(f)
        with open(old, "w") as f:
            json.dump(dict(record, id="00000000-0000-0000-0000-000000000000", finished=time.time() - 7200), f)
        # The first host is left holding its job for good (as if it died); a second starts on
        # its folder. Cleanup releases only the second host's backend.
        self.make(data=self.data, rejoin_after_s=0.3)
        for jid in (running, queued):
            t = self.task(jid)
            self.assertEqual((t["status"], t["failureCode"]), ("FAILED", "host_restarted"))
        self.assertNotEqual(self.submit(prompt="running")["id"], running)
        self.assertEqual(self.submit(prompt="drawn")["id"], drawn)  # uncollected: rejoined
        self.assertEqual(self.fetch("/v1/tasks/%s/output" % drawn)[0], 200)
        self.assertFalse(os.path.exists(old))  # over its hour: gone


class TestBodies(HostCase):
    def setUp(self):
        self.make()

    def raw(self, request):
        port = self.server.server_address[1]
        with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
            sock.sendall(request)
            sock.shutdown(socket.SHUT_WR)
            data = b""
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                data += chunk
        head, _, body = data.partition(b"\r\n\r\n")
        return int(head.split()[1]), json.loads(body)

    def test_chunked_body(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_address[1], timeout=10)
        body = json.dumps({"prompt": "a bee", "seed": 3}).encode()
        conn.request("POST", "/v1/tasks/generations", body=iter([body[:7], body[7:]]),
                     headers={"Content-Type": "application/json"}, encode_chunked=True)
        r = conn.getresponse()
        reply = json.loads(r.read())
        conn.close()
        self.assertEqual(r.status, 200, reply)
        self.assertEqual(self.until(reply["id"], "SUCCEEDED")["result"]["seed"], 3)

    def test_bad_chunked_body(self):
        status, body = self.raw(b"POST /v1/tasks/generations HTTP/1.1\r\nHost: x\r\n"
                                b"Transfer-Encoding: chunked\r\n\r\nzz\r\nabc\r\n")
        self.assertEqual((status, body["error"]["code"]), (400, "invalid_value"))
        status, body = self.raw(b"POST /v1/tasks/generations HTTP/1.1\r\nHost: x\r\n"
                                b"Transfer-Encoding: chunked\r\n\r\n10\r\nabc")
        self.assertEqual((status, body["error"]["code"]), (400, "invalid_value"))

    def test_non_numeric_content_length(self):
        status, body = self.raw(b"POST /v1/tasks/generations HTTP/1.1\r\nHost: x\r\n"
                                b"Content-Length: lots\r\n\r\n{}")
        self.assertEqual((status, body["error"]["code"]), (400, "invalid_value"))

    def test_truncated_body(self):
        status, body = self.raw(b"POST /v1/tasks/generations HTTP/1.1\r\nHost: x\r\n"
                                b"Content-Length: 100\r\n\r\n{\"prompt\": \"x\"}")
        self.assertEqual((status, body["error"]["code"]), (400, "invalid_value"))
        self.assertIn("ended early", body["error"]["message"])


NETSTAT = """
Active Connections

  Proto  Local Address          Foreign Address        State           PID
  TCP    0.0.0.0:8190           0.0.0.0:0              LISTENING       1234
  TCP    127.0.0.1:8188         127.0.0.1:50000        ESTABLISHED     4242
  TCP    127.0.0.1:8188         0.0.0.0:0              LISTENING       4242
  TCP    [::]:8189              [::]:0                 LISTENING       5150
"""


class TestPieces(unittest.TestCase):
    def test_blank_tolerance(self):
        self.assertTrue(ih.png_size_and_blank(encode_png(64, 64, (4, 2, 0)))[2])   # within 2 of 2
        self.assertFalse(ih.png_size_and_blank(encode_png(64, 64, (5, 2, 0)))[2])
        self.assertTrue(ih.png_size_and_blank(encode_png(64, 64, (255, 255, 255)))[2])
        self.assertEqual(ih.png_size_and_blank(encode_png(64, 32)), (64, 32, False))
        rgba = io.BytesIO()
        Image.new("RGBA", (40, 20), (0, 0, 0, 0)).save(rgba, format="PNG")
        self.assertTrue(ih.png_size_and_blank(rgba.getvalue())[2])

    def test_fit_size(self):
        self.assertEqual(ih.fit_size(1000, 1000, 32), (992, 992))
        self.assertEqual(ih.fit_size(100, 100, 16), (256, 256))
        w, h = ih.fit_size(3000, 3000, 32)
        self.assertEqual((w, h), (2048, 2048))

    def test_identity(self):
        a = ih.identity("generations", {"prompt": "p", "seed": 1}, [])
        self.assertEqual(a, ih.identity("generations", {"seed": 1, "prompt": "p", "model": "m"}, []))
        self.assertNotEqual(a, ih.identity("generations", {"prompt": "p", "seed": "1"}, []))
        self.assertNotEqual(a, ih.identity("edits", {"prompt": "p", "seed": 1}, []))
        self.assertNotEqual(ih.identity("edits", {"prompt": "p"}, [b"a", b"b"]),
                            ih.identity("edits", {"prompt": "p"}, [b"b", b"a"]))

    def test_card_reading(self):
        self.assertEqual(ih.listening_pid(NETSTAT, 8188), 4242)
        self.assertEqual(ih.listening_pid(NETSTAT, 8190), 1234)
        self.assertEqual(ih.listening_pid(NETSTAT, 8189), 5150)  # IPv6, every address
        self.assertIsNone(ih.listening_pid(NETSTAT, 9999))
        card, other = "0x00000000_0x0000a1b2", "0x00000000_0x00010840"
        memory = [("pid_4242_luid_%s_phys_0" % card, 8165 * 2 ** 20), ("pid_77_luid_%s_phys_0" % card, 2485 * 2 ** 20),
                  ("pid_78_luid_%s_phys_0" % card, 396 * 2 ** 20), ("pid_4242_luid_%s_phys_0" % other, 0),
                  ("pid_79_luid_%s_phys_0" % other, 900 * 2 ** 20), ("_Total", 5)]
        self.assertEqual(ih.card_memory(memory, 4242), {"luid": card, "comfyui_mb": 8165, "others_mb": 2881})
        with self.assertRaises(ih.CardUnreadable):  # no figure for ComfyUI is no figure, never 0
            ih.card_memory(memory, 5150)
        self.assertEqual(ih.nvidia_smi("37, 9120\n"), (37, 9120))
        with self.assertRaises(ih.CardUnreadable):
            ih.nvidia_smi("NVIDIA-SMI has failed\n")

    def test_signs_of_life(self):
        c = cfg("/nowhere")
        self.assertEqual(ih.signs_of_life(AT_REST, c), [])
        self.assertEqual(ih.signs_of_life(dict(AT_REST, gpu_percent=5), c), [])
        self.assertEqual(ih.signs_of_life(dict(AT_REST, gpu_percent=6), c), [("computing", "the card computing (6%)")])

    def test_system_probes(self):
        class Pdh:
            def sample(self):
                return [("pid_4242_luid_0x0_0xA_phys_0", 230 * 2 ** 20), ("pid_77_luid_0x0_0xA_phys_0", 2881 * 2 ** 20)]
        smi = ["0, 763\n"]

        def run(cmd):
            return smi[0] if cmd[0] == "nvidia-smi" else NETSTAT
        with mock.patch.object(ih, "_run", run), mock.patch.object(ih, "PdhCounters", Pdh):
            self.assertEqual(ih.SystemProbes(8188).card(), dict(AT_REST, luid="0x0_0xA", comfyui_pid=4242))
            with self.assertRaises(ih.CardUnreadable):
                ih.SystemProbes(9999).card()
            with self.assertRaises(ih.CardUnreadable):
                ih.SystemProbes(8189).card()  # a listener Windows counts no memory for
            smi[0] = "NVIDIA-SMI has failed\n"
            with self.assertRaises(ih.CardUnreadable):
                ih.SystemProbes(8188).card()

    def test_the_card_reading_never_opens_comfyuis_process(self):
        # each scheduled task's process holds its own SID, so the host can't open ComfyUI's
        # (found in service): its share of the card comes from Windows' counters, by pid alone
        class Pdh:
            def sample(self):
                return [("pid_4242_luid_0x0_0xA_phys_0", 230 * 2 ** 20), ("pid_77_luid_0x0_0xA_phys_0", 2881 * 2 ** 20)]

        def run(cmd):
            return "0, 763\n" if cmd[0] == "nvidia-smi" else NETSTAT

        def no_dll(*a, **k):
            raise AssertionError("the card reading loaded %r" % (a,))
        self.assertFalse(hasattr(ih, "process_counters"))
        with mock.patch.object(ih, "_run", run), mock.patch.object(ih, "PdhCounters", Pdh), \
                mock.patch.object(ih.ctypes, "WinDLL", no_dll, create=True):
            r = ih.SystemProbes(8188).card()
        self.assertEqual((r["comfyui_mb"], r["others_mb"], r["comfyui_pid"]), (230, 2881, 4242))

    def test_card_rule(self):
        c = cfg("/nowhere")
        self.assertEqual(ih.card_quiet(AT_REST, c), (True, "other programs use 2881 MB of the card"))
        self.assertTrue(ih.card_quiet(dict(AT_REST, others_mb=3896), c)[0])
        self.assertFalse(ih.card_quiet(dict(AT_REST, others_mb=3897), c)[0])
        self.assertTrue(ih.card_quiet(dict(AT_REST, comfyui_mb=15000, gpu_percent=100), c)[0])  # memory only

    def test_config_from_env(self):
        c = ih.config_from_env({"IMAGE_HOST_BACKEND": "comfyui", "IDLE_UNLOAD_S": "30",
                                "IMAGE_HOST_DATA": r"C:\data", "CARD_OTHER_MB": "2048", "NO_SIGN_OF_LIFE_S": "45"})
        self.assertEqual((c["host"], c["port"], c["idle_unload_s"], c["data"], c["card_other_mb"],
                          c["no_sign_of_life_s"]), ("comfyui", 8190, 30.0, r"C:\data", 2048, 45.0))
        self.assertEqual(ih.config_from_env({"CARD_RULE": "own"})["card_rule"], "own")
        with self.assertRaises(SystemExit):
            ih.config_from_env({"CARD_RULE": "mine"})
        c = ih.config_from_env({})
        self.assertEqual(c["card_rule"], "share")
        self.assertEqual((c["host"], c["bind"], c["card_other_mb"], c["card_idle_percent"], c["no_sign_of_life_s"],
                          c["card_hold_s"], c["card_poll_s"], c["card_stale_s"], c["rejoin_after_s"]),
                         ("fake", "127.0.0.1", 3896, 5, 30.0, 10.0, 2.0, 10.0, 6.0))  # loopback unless told

    def test_comfyui_workflows(self):
        b = ComfyUIBackend("http://x", "u.safetensors", "c.safetensors", "v.safetensors")
        job = {"prompt": "p", "seed": 5, "steps": 25, "width": 1536, "height": 1024}
        wf = b.workflow(job, [])
        self.assertEqual(wf["6"]["inputs"], {"width": 1536, "height": 1024, "batch_size": 1})
        self.assertEqual(wf["7"]["inputs"]["latent_image"], ["6", 0])
        self.assertEqual((wf["7"]["inputs"]["seed"], wf["7"]["inputs"]["steps"]), (5, 25))
        wf = b.workflow(job, ["a.png", "b.jpg"])
        enc = wf["5"]["inputs"]
        self.assertEqual(enc["resolution"], 0)
        self.assertEqual(enc["images.image_1"], ["30", 0])
        self.assertEqual(enc["images.image_2"], ["12", 0])
        self.assertEqual(wf["30"]["inputs"]["image"], ["11", 0])
        self.assertEqual(wf["7"]["inputs"]["latent_image"], ["5", 2])
        self.assertNotIn("6", wf)


class FakeComfyUI:
    """Enough of ComfyUI's HTTP API and websocket for the backend, over aiohttp. Each prompt
    plays `script(pid)`: (type, data) messages for it, or ("close", None) to drop the
    websocket; `history` and `queue` answer as the test sets them."""

    def __init__(self):
        from aiohttp import web
        self.web = web
        self.prompts, self.posted, self.clients = [], [], []
        self.history, self.running = {}, []
        self.script = None
        self.tasks = []
        self.loop = asyncio.new_event_loop()
        ready = threading.Event()
        threading.Thread(target=self._run, args=(ready,), daemon=True).start()
        ready.wait(10)

    def _run(self, ready):
        web = self.web
        asyncio.set_event_loop(self.loop)
        app = web.Application()
        app.router.add_get("/ws", self.ws)
        app.router.add_post("/prompt", self.prompt)
        app.router.add_post("/upload/image", self.upload)
        app.router.add_post("/interrupt", self.note)
        app.router.add_post("/free", self.note)
        app.router.add_get("/history/{pid}", self.get_history)
        app.router.add_get("/queue", self.queue)
        app.router.add_get("/view", self.view)
        app.router.add_get("/system_stats", self.stats)
        self.runner = web.AppRunner(app)
        self.loop.run_until_complete(self.runner.setup())
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        self.loop.run_until_complete(self.site.start())
        self.port = self.site._server.sockets[0].getsockname()[1]
        ready.set()
        self.loop.run_forever()
        self.loop.close()

    def stop(self):
        try:
            asyncio.run_coroutine_threadsafe(self._stop(), self.loop).result(5)
        except Exception:  # already stopped by the test
            pass
        self.loop.call_soon_threadsafe(self.loop.stop)

    async def _stop(self):
        """As ComfyUI stopping: nothing listens, then the websockets close."""
        await self.site.stop()
        for task in self.tasks:
            if task is not asyncio.current_task():
                task.cancel()
        for _, ws in self.clients:
            await ws.close()
        await self.runner.cleanup()

    async def stats(self, request):
        return self.web.json_response({})

    async def ws(self, request):
        ws = self.web.WebSocketResponse()
        await ws.prepare(request)
        self.clients.append((request.query.get("clientId"), ws))
        await ws.send_str(json.dumps({"type": "status", "data": {"status": {}}}))
        async for _ in ws:
            pass
        return ws

    async def prompt(self, request):
        body = await request.json()
        self.prompts.append(body)
        self.tasks.append(asyncio.ensure_future(self.play(body["prompt_id"])))
        return self.web.json_response({"prompt_id": body["prompt_id"], "number": 1, "node_errors": {}})

    async def play(self, pid):
        await asyncio.sleep(0.05)
        for kind, data in self.script(pid):
            ws = self.clients[-1][1]
            if kind == "close":
                await ws.close()
                await asyncio.sleep(0.2)
                continue
            await ws.send_bytes(b"\x00\x00\x00\x01preview")  # previews come between messages
            await ws.send_str(json.dumps({"type": kind, "data": dict(data, prompt_id=pid)}))
            await asyncio.sleep(0.01)

    async def upload(self, request):
        await request.read()
        return self.web.json_response({"name": "ref.png", "subfolder": "", "type": "input"})

    async def note(self, request):
        body = await request.json()
        self.posted.append((request.path, body))
        if request.path == "/interrupt" and body.get("prompt_id"):  # as ComfyUI: the prompt ends interrupted
            await self.clients[-1][1].send_str(json.dumps(
                {"type": "execution_interrupted", "data": {"prompt_id": body["prompt_id"]}}))
        return self.web.Response()

    async def get_history(self, request):
        pid = request.match_info["pid"]
        return self.web.json_response({pid: self.history[pid]} if pid in self.history else {})

    async def queue(self, request):
        return self.web.json_response({"queue_running": [[0, p, {}, {}, []] for p in self.running],
                                       "queue_pending": []})

    async def view(self, request):
        return self.web.Response(body=encode_png(64, 32), content_type="image/png")


DONE = [("execution_start", {}), ("execution_cached", {"nodes": ["1"]}), ("executing", {"node": "5"}),
        ("progress_state", {"nodes": {}}), ("executing", {"node": "7"}),
        ("progress", {"value": 1, "max": 2, "node": "7"}), ("progress", {"value": 2, "max": 2, "node": "7"}),
        ("executing", {"node": "8"}), ("executing", {"node": "9"}),
        ("executed", {"node": "9", "output": {"images": [{"filename": "a.png", "subfolder": "", "type": "temp"}]}}),
        ("execution_success", {})]
OUTPUTS = {"outputs": {"9": {"images": [{"filename": "a.png", "subfolder": "", "type": "temp"}]}},
           "status": {"status_str": "success", "completed": True, "messages": []}}


class TestComfyUIBackend(unittest.TestCase):
    def setUp(self):
        self.comfy = FakeComfyUI()
        self.addCleanup(self.comfy.stop)
        self.b = ComfyUIBackend("http://127.0.0.1:%d" % self.comfy.port, "u", "c", "v", retry_s=0.05, check_s=0.05)
        self.b.start()
        self.job = {"prompt": "p", "seed": 1, "steps": 2, "width": 256, "height": 256, "images": []}
        self.seen = []

    def progress(self, *a):
        self.seen.append(a)

    def test_progress_from_the_websocket(self):
        self.comfy.script = lambda pid: DONE
        png = self.b.generate(dict(self.job, images=[encode_png(256, 256)]), self.progress)
        self.assertEqual(png_dims(png), (64, 32))
        self.assertEqual(self.comfy.clients[0][0], comfyui_backend.CLIENT_ID)
        self.assertEqual(self.comfy.prompts[0]["client_id"], comfyui_backend.CLIENT_ID)
        # every event of the prompt is a sign of life, those that say no phase as None
        self.assertEqual(self.seen, [("preparing",), (None,), (None,), ("preparing",), (None,), ("sampling",),
                                     ("sampling", 1, 2), ("sampling", 2, 2), ("decoding",), ("decoding",), (None,)])

    def test_execution_error(self):
        self.comfy.script = lambda pid: [("executing", {"node": "7"}),
                                         ("execution_error", {"node_type": "KSampler", "exception_message": "OOM"})]
        with self.assertRaisesRegex(RuntimeError, "execution_error in KSampler: OOM"):
            self.b.generate(self.job, self.progress)

    def test_interrupt_names_the_prompt(self):
        self.comfy.script = lambda pid: [("executing", {"node": "7"}), ("progress", {"value": 1, "max": 2, "node": "7"})]

        def progress(*a):
            if a == ("sampling", 1, 2):
                self.b.interrupt()
        with self.assertRaises(comfyui_backend.Interrupted):
            self.b.generate(self.job, progress)
        self.assertEqual(self.comfy.posted, [("/interrupt", {"prompt_id": self.comfy.prompts[0]["prompt_id"]})])

    def test_websocket_drop_then_finished(self):
        def script(pid):
            self.comfy.history[pid] = OUTPUTS
            return [("executing", {"node": "7"}), ("close", None)]
        self.comfy.script = script
        self.assertEqual(png_dims(self.b.generate(self.job, self.progress)), (64, 32))

    def test_websocket_drop_while_still_drawing(self):
        def script(pid):
            self.comfy.running.append(pid)
            return [("executing", {"node": "7"}), ("close", None)] + DONE
        self.comfy.script = script
        self.assertEqual(png_dims(self.b.generate(self.job, self.progress)), (64, 32))
        self.assertIn(("sampling", 2, 2), self.seen)

    def test_comfyui_lost_the_job(self):
        self.comfy.script = lambda pid: [("executing", {"node": "7"}), ("close", None)]
        with self.assertRaisesRegex(RuntimeError, "lost the job"):
            self.b.generate(self.job, self.progress)

    def test_comfyui_stopped(self):
        def script(pid):
            asyncio.ensure_future(self.comfy._stop())
            return []
        self.comfy.script = script
        with self.assertRaisesRegex(RuntimeError, "stopped answering"):
            self.b.generate(self.job, self.progress)

    def test_stopped_by_the_host_while_comfyui_holds_on(self):
        def script(pid):
            self.comfy.running.append(pid)  # it never finishes, and ignores no interrupt here
            return [("executing", {"node": "7"}), ("progress", {"value": 1, "max": 2, "node": "7"})]
        self.comfy.script = script
        stop = threading.Event()

        def progress(*a):
            if a == ("sampling", 1, 2):
                stop.set()
        start = time.monotonic()
        with self.assertRaisesRegex(RuntimeError, "stopped by the host"):
            self.b.generate(self.job, progress, stop.is_set)
        self.assertLess(time.monotonic() - start, 3)
        self.assertTrue(self.b.holds_prompt())  # ComfyUI still runs it
        self.comfy.running.clear()
        self.assertFalse(self.b.holds_prompt())

    def test_holds_nothing_before_a_prompt(self):
        self.assertFalse(self.b.holds_prompt())


if __name__ == "__main__":
    unittest.main()
