package main

// Busy: the owner of a machine comes first. The
// machine says busy, with one reason of four, and the proxy routes around it:
//
//	paused   the member paused it (apiary-machine pause)
//	hours    outside the serving hours the member set
//	card     another program holds the card: the image host's /health.busy
//	         for images; for text, the card itself (cardWatch): its total
//	         utilization, or its total memory over what the backends hold
//	         idle, or CUDA programs other than the backends, by nvidia-smi
//	backend  no declared backend answers
//
// In that order: the first that holds is the reason. card is judged only
// under config --card share, the default; under --card own (a machine whose
// card is for jobs) nothing is held for the card, and before each job the
// other backends drop their idle models instead (freeCard).
//
// What nvidia-smi can and can't see. Its compute-apps list names CUDA
// programs only: a game draws through Direct3D or Vulkan and is not in it,
// and under Windows' WDDM driver it gives no memory per program at all. So
// the per-program rule counts only numbers it is given, and the card's
// totals carry the rest: a game that is drawing shows as utilization, a game
// that holds memory shows as memory over the backends' idle baseline. What
// it can't see: a program that holds less memory than the threshold and
// draws little (a game paused in a menu); a program that was already on the
// card when the connector started, until it leaves (the baseline is the
// least the card has held while idle); and memory a program takes while a
// job of this machine's runs (taken for the backend's own).

import (
	"context"
	"encoding/csv"
	"fmt"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// parseHours reads serving hours, "22-08" or "22:30-08:00", local time, as
// minutes of the day; to may be before from (the hours wrap midnight).
func parseHours(s string) (from, to int, err error) {
	a, b, ok := strings.Cut(strings.TrimSpace(s), "-")
	if !ok {
		return 0, 0, fmt.Errorf("hours %q: want FROM-TO, e.g. 22-08 or 22:30-08:00", s)
	}
	if from, err = clock(a); err != nil {
		return 0, 0, err
	}
	if to, err = clock(b); err != nil {
		return 0, 0, err
	}
	if from == to {
		return 0, 0, fmt.Errorf("hours %q: FROM and TO are the same; leave hours unset to serve always", s)
	}
	return from, to, nil
}

func clock(s string) (int, error) {
	h, m, hasM := strings.Cut(s, ":")
	hh, err := strconv.Atoi(h)
	if err != nil || hh < 0 || hh > 24 {
		return 0, fmt.Errorf("%q is not an hour", s)
	}
	mm := 0
	if hasM {
		if mm, err = strconv.Atoi(m); err != nil || mm < 0 || mm > 59 || len(m) != 2 {
			return 0, fmt.Errorf("%q is not a time", s)
		}
	}
	if hh == 24 && mm != 0 {
		return 0, fmt.Errorf("%q is not a time", s)
	}
	return (hh*60 + mm) % (24 * 60), nil
}

// inHours says whether t is inside the serving hours; no hours is always.
func inHours(hours string, t time.Time) bool {
	if hours == "" {
		return true
	}
	from, to, err := parseHours(hours)
	if err != nil {
		return true // config refuses bad hours; an old file's are not a reason to stop
	}
	now := t.Hour()*60 + t.Minute()
	if from < to {
		return now >= from && now < to
	}
	return now >= from || now < to
}

// ---- nvidia-smi ----

// smi runs nvidia-smi; run is replaced in tests.
type smi struct {
	run func(ctx context.Context, args ...string) (string, error)
}

func systemSMI() smi {
	return smi{run: func(ctx context.Context, args ...string) (string, error) {
		path, err := exec.LookPath("nvidia-smi")
		if err != nil {
			return "", err
		}
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, path, args...)
		hideWindow(cmd)
		out, err := cmd.Output()
		return string(out), err
	}}
}

func (s smi) csv(ctx context.Context, args ...string) ([][]string, error) {
	out, err := s.run(ctx, args...)
	if err != nil {
		return nil, err
	}
	r := csv.NewReader(strings.NewReader(out))
	r.TrimLeadingSpace = true
	r.FieldsPerRecord = -1
	return r.ReadAll()
}

// GPU is one card, as the declaration's hardware carries it.
type GPU struct {
	Name     string `json:"name"`
	MemoryMB int    `json:"memory_mb,omitempty"`
	Driver   string `json:"driver,omitempty"`
}

func (s smi) gpus(ctx context.Context) []GPU {
	rows, err := s.csv(ctx, "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader,nounits")
	if err != nil {
		return nil
	}
	var out []GPU
	for _, r := range rows {
		if len(r) < 3 {
			continue
		}
		mb, _ := strconv.Atoi(strings.TrimSpace(r[1]))
		out = append(out, GPU{Name: strings.TrimSpace(r[0]), MemoryMB: mb, Driver: strings.TrimSpace(r[2])})
	}
	return out
}

// energyMJ is the cards' energy counter since the driver loaded, in mJ,
// summed; false where a card reports none.
func (s smi) energyMJ(ctx context.Context) (float64, bool) {
	rows, err := s.csv(ctx, "--query-gpu=total_energy_consumption", "--format=csv,noheader,nounits")
	if err != nil || len(rows) == 0 {
		return 0, false
	}
	total := 0.0
	for _, r := range rows {
		if len(r) == 0 {
			return 0, false
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(r[0]), 64)
		if err != nil {
			return 0, false // "[N/A]"
		}
		total += v
	}
	return total, true
}

// backendProcesses are the names (lowercase, no .exe) of the backends' own
// processes, which never make the card busy for text.
var backendProcesses = []string{"llama-server", "ollama", "ollama_llama_server", "lms", "lm studio", "llama-box"}

func isBackendProcess(name string) bool {
	base := strings.ToLower(filepath.Base(strings.ReplaceAll(name, `\`, "/")))
	base = strings.TrimSuffix(base, ".exe")
	for _, p := range backendProcesses {
		if base == p || strings.HasPrefix(base, p+" ") {
			return true
		}
	}
	return false
}

// computeUse is the cards' compute apps, split into the backends' own
// (and ComfyUI's, by its pid) and everyone else's.
type computeUse struct {
	otherMB, ownMB int
	// otherKnown: otherMB can be trusted (false with no card, or under
	// Windows' WDDM, which counts no memory per process). perProcess: every
	// app's memory was given, so ownMB is what the backends hold.
	otherKnown, perProcess bool
}

func (s smi) computeApps(ctx context.Context, skipPIDs map[int]bool) computeUse {
	rows, err := s.csv(ctx, "--query-compute-apps=pid,process_name,used_memory", "--format=csv,noheader,nounits")
	if err != nil {
		return computeUse{}
	}
	u := computeUse{perProcess: true}
	otherNA := false
	for _, r := range rows {
		if len(r) < 3 {
			continue
		}
		pid, _ := strconv.Atoi(strings.TrimSpace(r[0]))
		own := skipPIDs[pid] || isBackendProcess(r[1])
		mb, err := strconv.Atoi(strings.TrimSpace(r[2]))
		if err != nil {
			// "[N/A]": on the card, by how much it can't say.
			u.perProcess = false
			if !own {
				otherNA = true
			}
			continue
		}
		if own {
			u.ownMB += mb
		} else {
			u.otherMB += mb
		}
	}
	u.otherKnown = !otherNA || u.otherMB > 0
	if !u.perProcess {
		u.ownMB = 0
	}
	return u
}

// cardSample is the cards' totals: memory used, summed, and the busiest
// card's utilization; ownMB is what the backends' own processes hold, where
// the card says (0 where it can't).
type cardSample struct {
	usedMB, util, ownMB int
	ok                  bool
}

func (s smi) totals(ctx context.Context) cardSample {
	rows, err := s.csv(ctx, "--query-gpu=memory.used,utilization.gpu", "--format=csv,noheader,nounits")
	if err != nil || len(rows) == 0 {
		return cardSample{}
	}
	var c cardSample
	for _, r := range rows {
		if len(r) < 2 {
			return cardSample{}
		}
		mb, err1 := strconv.Atoi(strings.TrimSpace(r[0]))
		u, err2 := strconv.Atoi(strings.TrimSpace(r[1]))
		if err1 != nil || err2 != nil {
			return cardSample{} // "[N/A]"
		}
		c.usedMB += mb
		c.util = max(c.util, u)
	}
	c.ok = true
	return c
}

const (
	utilBusyPct = 25               // a card this busy with none of our jobs on it is someone's
	cardQuiet   = 10 * time.Second // after our last job, before the card is judged again
)

// cardWatch judges the card from its totals while no job of this machine
// runs; while one runs, its last verdict stands. It measures the memory
// beyond the backends' own processes where the card counts them (so a
// backend that loads a bigger model is never taken for a game), and the
// card's whole memory where it doesn't. A watch is made new whenever the
// declared backends or models change: what the backends hold idle is then
// measured again.
type cardWatch struct {
	baseline  int  // MB the card holds beyond the backends', idle
	have      bool // a baseline has been taken
	afterJobs bool // jobs ran since the last idle sample
	lastJobAt time.Time
	busy      bool
}

func (c *cardWatch) observe(now time.Time, s cardSample, inFlight, thresholdMB int) bool {
	if !s.ok {
		c.busy = false
		return false
	}
	if inFlight > 0 {
		c.afterJobs, c.lastJobAt = true, now
		return c.busy
	}
	used := s.usedMB - s.ownMB
	if c.afterJobs {
		// What the backends hold after a job (a model loaded for it) is
		// theirs, not another program's.
		c.afterJobs = false
		if !c.have || used > c.baseline {
			c.baseline, c.have = used, true
		}
	}
	if now.Sub(c.lastJobAt) < cardQuiet {
		return c.busy
	}
	if !c.have || used < c.baseline {
		c.baseline, c.have = used, true
	}
	c.busy = s.util >= utilBusyPct || used-c.baseline > thresholdMB
	return c.busy
}

// busyOf is the machine's busy and reason from what it knows now, and
// held: each declared model that can't take a job now, by its id, with its
// reason. A model not in held can take one. paused and hours hold every
// declared model. Otherwise each backend's models follow their backend:
// backend when the image host is up but can't draw; card when the image
// host says busy (its own card rule), or, for the text backends, when
// cardBusy (cardWatch, and CUDA programs other than the backends above the
// threshold); never card under --card own. The machine says busy when no
// declared model can take a job:
// with card if any was held by the card, else backend (and backend when
// nothing is declared).
func busyOf(cfg Config, now time.Time, backends []*Backend, cardBusy bool) (bool, string, map[string]string) {
	machine := ""
	switch {
	case cfg.Paused:
		machine = "paused"
	case !inHours(cfg.Hours, now):
		machine = "hours"
	}
	held := map[string]string{}
	free := false
	own := cfg.cardRule() == cardOwn
	for _, b := range backends {
		if !b.Up {
			continue // not declared
		}
		why := machine
		switch {
		case why != "":
		case b.Kind == kindImage && b.Busy != "" && !own:
			why = "card"
		case b.Kind == kindImage && !b.OK:
			why = "backend"
		case b.Kind != kindImage && cardBusy && !own:
			why = "card"
		}
		for _, m := range b.Models {
			if !m.declared() {
				continue
			}
			if why == "" {
				free = true
			} else {
				held[m.ID] = why
			}
		}
	}
	switch {
	case machine != "":
		return true, machine, held
	case free:
		return false, "", held
	}
	for _, why := range held {
		if why == "card" {
			return true, "card", held
		}
	}
	return true, "backend", held
}

// ---- a card the jobs own ----

// unloadWait bounds how long a job waits for one backend to let its models
// go; unloadPoll is how often it looks.
var (
	unloadWait = 30 * time.Second
	unloadPoll = 250 * time.Millisecond
)

// freeCard is config --card own's step before a job goes to backend t: every
// other declared backend is asked to drop its idle loaded models, so the job
// has the whole card. It runs only with one slot, where no other job of this
// machine can be on the card (with more, jobs share the card by design). A
// backend that can't is logged, and the job goes on.
func (r *Runner) freeCard(ctx context.Context, t target) {
	type other struct{ kind, url string }
	var others []other
	r.mu.Lock()
	cfg := r.cfg
	if cfg.cardRule() == cardOwn && cfg.slots() == 1 {
		for _, b := range r.backends {
			if !b.Up || b.URL == t.base {
				continue
			}
			for _, m := range b.Models {
				if m.declared() {
					others = append(others, other{b.Kind, b.URL})
					break
				}
			}
		}
	}
	r.mu.Unlock()
	if len(others) == 0 {
		return
	}
	d := newDiscoverer(r.dir, cfg, nil)
	d.client.Timeout = unloadWait // an unload answers when it is done
	for _, o := range others {
		dropped, err := dropIdle(ctx, d, o.kind, o.url)
		switch {
		case err != nil:
			r.logf("card: %s did not let its models go for a job on %s: %v; the job goes on", o.kind, t.kind, err)
		case len(dropped) > 0:
			r.logf("card: %s unloaded %s for a job on %s", o.kind, strings.Join(dropped, ", "), t.kind)
		}
	}
}

// dropIdle asks one backend to unload its idle loaded models and waits until
// they are gone: what it unloaded, by name.
func dropIdle(ctx context.Context, d *Discoverer, kind, base string) ([]string, error) {
	switch kind {
	case kindImage:
		// The image host's POST /unload unloads its model unless a job draws,
		// and answers once it has (API.md).
		var res struct {
			Unloaded bool `json:"unloaded"`
		}
		if _, err := d.postJSON(ctx, base+"/unload", struct{}{}, &res); err != nil {
			return nil, err
		}
		if res.Unloaded {
			return []string{"its model"}, nil
		}
		return nil, nil
	case kindLlama:
		// Router mode (llama.cpp tools/server, README "POST /models/unload"):
		// GET /models gives each model's status.value; POST /models/unload
		// {"model"} stops a loaded one and answers before it has exited, so
		// /models is read until it says so. A one-model llama-server's /models
		// carries no status, and its model can't be unloaded: nothing to do.
		loaded := func() ([]string, error) {
			var list struct {
				Data []struct {
					ID     string `json:"id"`
					Status *struct {
						Value string `json:"value"`
					} `json:"status"`
				} `json:"data"`
			}
			if _, err := d.getJSON(ctx, base+"/models", &list); err != nil {
				return nil, err
			}
			var out []string
			for _, e := range list.Data {
				if e.Status != nil && (e.Status.Value == "loaded" || e.Status.Value == "sleeping") {
					out = append(out, e.ID)
				}
			}
			return out, nil
		}
		return dropAndWait(ctx, loaded, func(name string) error {
			_, err := d.postJSON(ctx, base+"/models/unload", map[string]string{"model": name}, nil)
			return err
		})
	case kindOllama:
		// GET /api/ps lists the loaded models; a request with keep_alive 0
		// unloads one.
		loaded := func() ([]string, error) {
			var ps struct {
				Models []struct {
					Name string `json:"name"`
				} `json:"models"`
			}
			if _, err := d.getJSON(ctx, base+"/api/ps", &ps); err != nil {
				return nil, err
			}
			var out []string
			for _, m := range ps.Models {
				out = append(out, m.Name)
			}
			return out, nil
		}
		return dropAndWait(ctx, loaded, func(name string) error {
			_, err := d.postJSON(ctx, base+"/api/generate", map[string]any{"model": name, "keep_alive": 0}, nil)
			return err
		})
	}
	// LM Studio: its REST API (/api/v0) loads on demand but has no unload;
	// its models stay as LM Studio keeps them.
	return nil, nil
}

// dropAndWait unloads each loaded model and waits, up to unloadWait, until
// none of them is loaded.
func dropAndWait(ctx context.Context, loaded func() ([]string, error), unload func(string) error) ([]string, error) {
	names, err := loaded()
	if err != nil || len(names) == 0 {
		return nil, err
	}
	for _, n := range names {
		if err := unload(n); err != nil {
			return nil, fmt.Errorf("unloading %s: %w", n, err)
		}
	}
	deadline := time.Now().Add(unloadWait)
	for {
		left, err := loaded()
		if err != nil {
			return nil, err
		}
		still := 0
		for _, n := range left {
			for _, m := range names {
				if n == m {
					still++
				}
			}
		}
		if still == 0 {
			return names, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("%d of %d still loaded after %s", still, len(names), unloadWait)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(unloadPoll):
		}
	}
}
