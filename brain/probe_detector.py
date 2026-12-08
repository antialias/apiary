"""Judgement-probe standing: whether a target's recent probe runs look like the model at its
normal setting or like a degraded one.

A probe run is a short scripted coding session scored by a rule as `good`, `poor` or `other`
(plus `error` and `skipped`, which are the harness's, not the model's). Each item has a
calibrated chance of a good verdict under three settings, carried on every run:

    p          the target's own model at its own effort (normal)
    q_effort   the same model, its effort cut two rungs (degraded: effort)
    q_model    the next weaker model at the same effort (degraded: model)

Each probability is P(good | good or poor): an `other` verdict carries no evidence. They come
from calibration counts through smooth(), so none is 0 or 1 and one run can never give an
infinite log-likelihood ratio.

Per target there is one CUSUM (Page's test) per degraded hypothesis, over runs in arrival
order: S <- max(0, S + llr), where a good run adds ln(q/p) and a poor one ln((1-q)/(1-p)).
A hypothesis goes `low` once S >= h. From then on a second statistic gathers the evidence the
other way, R <- max(0, R - llr): the record looking like normal rather than like the cut. The
hypothesis clears only when R >= h too, so a lucky run or two during a cut cannot clear it,
and a cut that has ended clears about as fast as one that began was found. Clearing resets S
and R. The standing is `low` while any hypothesis is, and says which; `unknown` when the
target has no calibrated evidence or fewer than one battery of calibrated runs within
MAX_AGE_S; `normal` otherwise.

A detector over several targets' runs together (a lane's pooled standing over N accounts)
sees N times the runs, so at the same h its false alarms come N times as often in days.
pooled_h(N) raises h by ln N, which keeps its time to a false alarm, in days, about the one
target's (the CUSUM's false-alarm run length grows about as e^h).

Item-free: an item is an id and its three numbers. The brain runs this module on what it is
posted; a probe runner imports it to judge a directory of runs the same way.
"""

from __future__ import annotations

import math
import random
from collections import deque

H = 7.0  # the CUSUM threshold: a likelihood ratio of about 1100 to 1
MAX_AGE_S = 86400  # standing is unknown with fewer than one battery of runs this recent
PRIOR = 0.5  # Beta(1/2, 1/2): smooth() keeps every probability inside (0, 1)
HYPOTHESES = ("effort", "model")
Q_KEY = {"effort": "q_effort", "model": "q_model"}
VERDICTS = ("good", "poor", "other", "error", "skipped")
EVIDENCE = ("good", "poor")
STATES = ("normal", "low", "unknown")


def smooth(good: int, poor: int, prior: float = PRIOR) -> float:
    """P(good | good or poor) from calibration counts, under a Beta(prior, prior) prior."""
    return (good + prior) / (good + poor + 2 * prior)


def llr(verdict: str, p: float, q: float) -> float:
    """The log-likelihood ratio of one verdict, degraded (q) against normal (p)."""
    if verdict == "good":
        return math.log(q / p)
    if verdict == "poor":
        return math.log((1 - q) / (1 - p))
    return 0.0


def _prob(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and 0 < x < 1


def calibration_problem(run: dict) -> str | None:
    """Why a run's p / q_effort / q_model cannot be used, or None (absent ones are allowed:
    a run without p is uncalibrated, and a hypothesis without its q has no evidence)."""
    for key in ("p", "q_effort", "q_model"):
        v = run.get(key)
        if v is not None and not _prob(v):
            return f"{key} must be a number strictly between 0 and 1, or absent"
    if run.get("p") is None and (run.get("q_effort") is not None or run.get("q_model") is not None):
        return "q_effort and q_model need p"
    return None


def pooled_h(n_targets: int, h: float = H) -> float:
    """The threshold for a detector over n targets' runs together: h + ln n (see above)."""
    return h + math.log(max(1, n_targets))


class Detector:
    """One target's CUSUMs. add() each run in arrival order; standing() reads the state.

    A run is a dict with `verdict`, `at` (epoch seconds), `battery` (how many items the runner
    cycles through) and, when calibrated, `p` and either q. Other keys are ignored. `h` may be
    changed between runs (a pooled detector's grows with its targets)."""

    def __init__(self, h: float = H):
        self.h = h
        self.s = {hyp: 0.0 for hyp in HYPOTHESES}  # evidence for the cut
        self.r = {hyp: 0.0 for hyp in HYPOTHESES}  # while low: evidence against it
        self.low = {hyp: False for hyp in HYPOTHESES}
        self.battery = 1
        self.recent = deque()  # (at, p, good) of calibrated evidence runs, newest last
        self.calibrated = 0  # calibrated evidence runs ever added
        self.last_at = None

    def add(self, run: dict) -> None:
        self.battery = max(1, int(run.get("battery") or self.battery))
        at = float(run.get("at") or 0)
        self.last_at = at if self.last_at is None else max(self.last_at, at)
        p, verdict = run.get("p"), run.get("verdict")
        if p is None or verdict not in EVIDENCE:
            return
        self.calibrated += 1
        for hyp in HYPOTHESES:
            q = run.get(Q_KEY[hyp])
            if q is None:
                continue
            x = llr(verdict, p, q)
            self.s[hyp] = max(0.0, self.s[hyp] + x)
            if not self.low[hyp]:
                if self.s[hyp] >= self.h:
                    self.low[hyp], self.r[hyp] = True, 0.0
                continue
            self.r[hyp] = max(0.0, self.r[hyp] - x)
            if self.r[hyp] >= self.h:
                self.low[hyp], self.s[hyp], self.r[hyp] = False, 0.0, 0.0
        self.recent.append((at, p, verdict == "good"))
        while len(self.recent) > self.battery * 4:
            self.recent.popleft()

    def window(self) -> dict:
        """The readable rule over the trailing battery of calibrated evidence runs: n runs, k
        good, and E, the good runs expected at normal (the sum of their p)."""
        trail = list(self.recent)[-self.battery:]
        return {"runs": len(trail), "good": sum(1 for *_, g in trail if g),
                "expected": round(sum(p for _, p, _ in trail), 3)}

    def standing(self, now: float, max_age: float = MAX_AGE_S) -> dict:
        """{state, by, why, threshold, cusum {hyp: S}, recovery {hyp: R}, battery, recent_runs}:
        `by` lists the hypotheses holding it low; `why` says what an unknown lacks."""
        recent = sum(1 for at, *_ in self.recent if at >= now - max_age)
        out = {"state": "normal", "by": [], "why": None, "threshold": round(self.h, 3),
               "cusum": {hyp: round(self.s[hyp], 3) for hyp in HYPOTHESES},
               "recovery": {hyp: round(self.r[hyp], 3) for hyp in HYPOTHESES},
               "battery": self.battery, "recent_runs": recent}
        if not self.calibrated:
            out.update(state="unknown", why="uncalibrated")
        elif recent < self.battery:
            out.update(state="unknown", why="too_few_recent_runs")
        elif any(self.low.values()):
            out.update(state="low", by=[hyp for hyp in HYPOTHESES if self.low[hyp]])
        return out


# ---- simulation: the detector above, fed runs as a runner makes them ----------------------

RUN_SPACING_S = 2880.0  # one target's runs at a runner's default rate, 30 a day


def runner(items: list[dict], truth: str, rng: random.Random, t0: float = 0.0,
           spacing: float = RUN_SPACING_S):
    """An endless stream of one target's runs, as a probe runner makes them: the items in a
    fresh random order each battery, one run every `spacing` seconds.

    Each item is {p, q_effort, q_model, other, true?}: the numbers a run carries, the share of
    its runs that end `other`, and optionally `true`, {rung: chance} that differ from the
    carried ones (the model's real chances, where calibration only estimated them). A run is
    good, among good-or-poor, with the chance its item has on the rung `truth` names."""
    n, at = len(items), t0
    while True:
        order = list(range(n))
        rng.shuffle(order)
        for i in order:
            it = items[i]
            chance = it.get("true", it)[truth]
            if rng.random() < it.get("other", 0.0):
                verdict = "other"
            else:
                verdict = "good" if rng.random() < chance else "poor"
            yield {"verdict": verdict, "at": at, "battery": n, "p": it["p"],
                   "q_effort": it.get("q_effort"), "q_model": it.get("q_model")}
            at += spacing


def merged(streams: list):
    """Several targets' run streams as one detector sees them: in time order."""
    heads = [next(s) for s in streams]
    while True:
        i = min(range(len(heads)), key=lambda k: heads[k]["at"])
        yield heads[i]
        heads[i] = next(streams[i])


def first_alarm(items: list[dict], truth: str, rng: random.Random, h: float = H, targets: int = 1,
                cap_days: float = 3650.0, spacing: float = RUN_SPACING_S) -> dict:
    """Days to each hypothesis's first `low`, for a Detector at threshold h fed `targets` runners'
    runs together (each at `spacing`), all with the model at `truth`. A hypothesis that has not
    gone low by cap_days reads cap_days. -> {"effort", "model", "either"}."""
    if targets > 1:
        stream = merged([runner(items, truth, rng, t0=k * spacing / targets, spacing=spacing)
                         for k in range(targets)])
    else:
        stream = runner(items, truth, rng, spacing=spacing)
    d = Detector(h)
    found = {}
    cap = cap_days * 86400
    for run in stream:
        if run["at"] >= cap:
            break
        d.add(run)
        for hyp in HYPOTHESES:
            if hyp not in found and d.low[hyp]:
                found[hyp] = run["at"] / 86400
        if len(found) == len(HYPOTHESES):
            break
    out = {hyp: found.get(hyp, cap_days) for hyp in HYPOTHESES}
    out["either"] = min(out.values())
    return out


def simulate_arl(items: list[dict], truth: str, h: float = H, trials: int = 200, seed: int = 1,
                 targets: int = 1, cap_days: float = 3650.0) -> dict:
    """The mean of first_alarm over `trials` runs of the simulation: the average run length to
    a `low`, in days, per hypothesis and for either. A mean at or near cap_days is a lower bound."""
    rng = random.Random(seed)
    tot = {"effort": 0.0, "model": 0.0, "either": 0.0}
    for _ in range(trials):
        for k, v in first_alarm(items, truth, rng, h=h, targets=targets, cap_days=cap_days).items():
            tot[k] += v
    return {k: v / trials for k, v in tot.items()}
