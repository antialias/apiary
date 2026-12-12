"""A fake backend for tests and for trying the API without a model.

It draws a gradient PNG (or a black one) of the asked size, telling the host each phase and
step as the ComfyUI backend does. Standard library only (and the ComfyUI backend's
Interrupted).
"""
import struct
import threading
import time
import zlib

from backends.comfyui_backend import Interrupted


def encode_png(width, height, rgb=None):
    """An 8-bit RGB PNG: a left-to-right gradient, or one colour `rgb` everywhere."""
    if rgb is None:
        line = b"".join(bytes((x * 255 // width, 64, 128)) for x in range(width))
    else:
        line = bytes(rgb) * width
    raw = (b"\x00" + line) * height

    def chunk(kind, body):
        return struct.pack(">I", len(body)) + kind + body + struct.pack(">I", zlib.crc32(kind + body) & 0xFFFFFFFF)
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b"")


class FakeBackend:
    def __init__(self, kind="none", model_id="fake", multiple=16, delay_s=0.0, files=()):
        self.kind, self.model_id, self.multiple = kind, model_id, multiple
        self.files = list(files)  # (name, path) of the model's files, for the digests
        self.delay_s = delay_s  # each step takes this long
        self.steps = {"low": 1, "medium": 2, "high": 3}
        self.loads = self.unloads = 0
        self.jobs = []
        self.fail = None     # an exception to raise from generate
        self.black = False   # draw a black image
        self.gate = None     # a threading.Event the first sampling step waits on, when set
        self.started = threading.Event()  # set when a job reaches its first sampling step
        self.interrupts = 0
        self.interrupted = False
        self.deaf = False    # ignore interrupts: the job holds on at its gate, as a wedged ComfyUI would
        self.holding = False  # a job is inside generate, as ComfyUI's queue_running shows it

    def interrupt(self):
        self.interrupts += 1
        if self.deaf:
            return
        self.interrupted = True
        if self.gate is not None:
            self.gate.set()

    def holds_prompt(self):
        return self.holding

    def manifest(self):
        return list(self.files), b"fake workflow"

    def load(self):
        self.loads += 1

    def unload(self):
        self.unloads += 1

    def generate(self, job, progress, should_stop=lambda: False):
        """Like ComfyUI's: the drawing runs on its own (a thread), and generate follows it,
        returning within a tick of should_stop() turning true while the drawing may hold on."""
        out = {}
        done = threading.Event()
        self.holding = True

        def draw():
            try:
                out["png"] = self._draw(job, progress)
            except Exception as e:
                out["error"] = e
            finally:
                self.holding = False
                done.set()
        threading.Thread(target=draw, daemon=True).start()
        while not done.wait(0.01):
            if should_stop():
                raise RuntimeError("stopped by the host")
        if "error" in out:
            raise out["error"]
        return out["png"]

    def _draw(self, job, progress):
        self.jobs.append(job)
        progress("preparing")
        for step in range(1, job["steps"] + 1):
            if self.delay_s:
                time.sleep(self.delay_s)
            progress("sampling", step, job["steps"])
            if step == 1:
                self.started.set()
                if self.gate is not None:
                    self.gate.wait()
            if self.interrupted:
                self.interrupted = False
                raise Interrupted("ComfyUI stopped the prompt when told to")
        progress("decoding")
        if self.fail:
            raise self.fail
        return encode_png(job["width"], job["height"], (1, 0, 2) if self.black else None)
