package main

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type logLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *logLines) logf(format string, a ...any) {
	l.mu.Lock()
	l.lines = append(l.lines, strings.TrimSpace(fmt.Sprintf(format, a...)))
	l.mu.Unlock()
}

func (l *logLines) has(prefix string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.lines {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}

// startRunner runs a connector against the fake proxy until the test ends.
func startRunner(t *testing.T, p *fakeProxy, cfg Config, tune func(*Runner)) (*Runner, *logLines, string) {
	t.Helper()
	cfg.Proxy = p.URL
	cred := p.scry.credential(time.Now().Add(20 * time.Hour))
	dir := home(t, cfg, &cred)
	creds := credsFor(t, dir, p.URL)
	key, err := loadReceiptKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	logs := &logLines{}
	r, err := newRunner(dir, cfg, creds, key, logs.logf)
	if err != nil {
		t.Fatal(err)
	}
	r.smi = noGPU()
	r.minBackoff, r.maxBackoff = 20*time.Millisecond, 160*time.Millisecond
	r.jitter = func() float64 { return 0 }
	r.tick, r.stateEvery, r.discoverEvery = 20*time.Millisecond, 200*time.Millisecond, time.Hour
	if tune != nil {
		tune(r)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return r, logs, dir
}

func TestBackoff(t *testing.T) {
	r := &Runner{minBackoff: time.Second, maxBackoff: 60 * time.Second, jitter: func() float64 { return 0 }}
	want := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60}
	for i, w := range want {
		if got := r.backoff(i + 1); got != w*time.Second {
			t.Errorf("failure %d: %s, want %s", i+1, got, w*time.Second)
		}
	}
	r.jitter = func() float64 { return 0.999 }
	if got := r.backoff(1); got < time.Second || got >= 1500*time.Millisecond {
		t.Errorf("jittered first: %s", got)
	}
	if got := r.backoff(7); got != 60*time.Second {
		t.Errorf("jittered past the cap: %s", got)
	}
}

func TestAttach404BacksOff(t *testing.T) {
	p := newFakeProxy(t) // the attach answers 404, as a proxy without the machine doors does
	llama, _ := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	_, logs, dir := startRunner(t, p, serving(onlyBackends(map[string]string{kindLlama: llama.URL}), "m-Q8_0.gguf"), nil)

	time.Sleep(1200 * time.Millisecond)
	p.mu.Lock()
	at := append([]time.Time(nil), p.attaches...)
	p.mu.Unlock()
	// 20, 40, 80, 160, 160 … ms apart: about ten in 1.2 s, never a burst.
	if len(at) < 5 || len(at) > 14 {
		t.Fatalf("%d attaches in 1.2 s", len(at))
	}
	for i := 1; i < len(at); i++ {
		gap := at[i].Sub(at[i-1])
		want := 20 * time.Millisecond << (i - 1)
		if want > 160*time.Millisecond {
			want = 160 * time.Millisecond
		}
		if gap < want*9/10 || gap > want+150*time.Millisecond {
			t.Errorf("gap %d: %s, want about %s", i, gap, want)
		}
	}
	// Backing off is not reconnecting: one refresh, at start.
	if n, _, _, _ := p.scry.stats(); n != 1 {
		t.Errorf("%d refreshes", n)
	}
	// The state door is separate, and is posted to all the same.
	if p.stateCount() == 0 {
		t.Error("no state post")
	}
	if !logs.has("attach: the proxy does not serve machines yet (HTTP 404); retrying in") {
		t.Errorf("log: %v", logs.lines)
	}
	var st Status
	readJSON(statusPath(dir), &st)
	if st.Attached || !strings.Contains(st.AttachError, "HTTP 404") {
		t.Errorf("status %+v", st)
	}
}

func TestAttach401Refreshes(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 401
	llama, _ := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	// The start's refresh was over ten minutes ago when the 401 comes.
	var later atomic.Int64
	startRunner(t, p, serving(onlyBackends(map[string]string{kindLlama: llama.URL}), "m-Q8_0.gguf"), func(r *Runner) {
		r.creds.now = func() time.Time { return time.Now().Add(time.Duration(later.Load())) }
	})
	waitFor(t, "the start's refresh", 2*time.Second, func() bool { n, _, _, _ := p.scry.stats(); return n == 1 })
	later.Store(int64(11 * time.Minute))
	waitFor(t, "a refresh after the 401", 3*time.Second, func() bool {
		n, _, _, _ := p.scry.stats()
		return n >= 2
	})
	_, _, revoked, _ := p.scry.stats()
	if revoked {
		t.Fatal("revoked")
	}
}

func TestAttachPoolAndState(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 101
	p.offered = true
	llama, lrec := fakeLlama(t, modelFile(t, "Qwen2.5-7B-Instruct-Q4_K_M.gguf", "GGUF fake weights"))
	r, logs, dir := startRunner(t, p, serving(onlyBackends(map[string]string{kindLlama: llama.URL}), "Qwen2.5-7B-Instruct-Q4_K_M.gguf"), nil)

	// slots 1: two idle connections, each upgraded.
	waitFor(t, "two connections", 3*time.Second, func() bool { return len(p.conns) == 2 })
	time.Sleep(100 * time.Millisecond)
	if n := p.attachCount(); n != 2 {
		t.Fatalf("%d attaches for slots 1", n)
	}
	p.mu.Lock()
	for i, u := range p.upgrades {
		if u != "apiary-machine/1|Upgrade" || !strings.HasPrefix(p.auth[i], "Bearer ") {
			t.Errorf("attach %d: upgrade %q", i, u)
		}
	}
	p.mu.Unlock()
	waitFor(t, "the attached line", 2*time.Second, func() bool {
		return logs.has("attached 127.0.0.1 as desktop; 1 model; 2 connections; idle")
	})

	// The state: the declaration, the receipt key, busy null.
	waitFor(t, "a state post", 2*time.Second, func() bool { return p.stateCount() > 0 })
	p.mu.Lock()
	raw := string(p.stateRaw[0])
	p.mu.Unlock()
	st := p.lastState()
	d := st.Declaration
	if d.Name != "desktop" || d.Slots != 1 || len(d.Models) != 1 || d.Models[0].ID == "" || d.Platform == "" || st.Busy {
		t.Fatalf("state %s", raw)
	}
	if !strings.Contains(raw, `"reason":null`) || !strings.Contains(raw, `"in_flight":0`) {
		t.Errorf("state %s", raw)
	}
	keyBytes, err := base64.RawURLEncoding.DecodeString(d.ReceiptKey)
	if err != nil || len(keyBytes) != ed25519.PublicKeySize {
		t.Fatalf("receipt_key %q", d.ReceiptKey)
	}

	// The proxy sends a job on one connection; the pool replaces it at once.
	c := <-p.conns
	br := bufio.NewReader(c)
	body := `{"model":"` + d.Models[0].ID + `","max_tokens":5,"messages":[]}`
	req, _ := http.NewRequest("POST", "http://machine/v1/messages", strings.NewReader(body))
	req.Header.Set("X-Apiary-Model", d.Models[0].ID)
	req.Header.Set("X-Apiary-Job", "job_1")
	req.Header.Set("Content-Type", "application/json")
	resp, got, err := roundTrip(c, br, req)
	if err != nil || resp.StatusCode != 200 || string(got) != chatReply {
		t.Fatalf("%v %v %s", err, resp, got)
	}
	stmt, err := verifyStatement(ed25519.PublicKey(keyBytes), resp.Trailer.Get("X-Apiary-Receipt"))
	if err != nil || stmt.JobID != "job_1" || stmt.ResponseSHA256 != sha256Hex([]byte(chatReply)) {
		t.Fatalf("statement %+v %v", stmt, err)
	}
	if lrec.get("POST /v1/messages") != 1 {
		t.Errorf("backend saw %d chats", lrec.get("POST /v1/messages"))
	}
	waitFor(t, "a replacement for the used connection", 2*time.Second, func() bool { return p.attachCount() >= 3 })

	// An off-list request on the connection is refused there.
	req, _ = http.NewRequest("GET", "http://machine/slots", nil)
	req.Header.Set("X-Apiary-Model", d.Models[0].ID)
	if resp, _, err := roundTrip(c, br, req); err != nil || resp.StatusCode != 403 {
		t.Fatalf("/slots: %v %v", err, resp)
	}
	if lrec.get("GET /slots") != 0 {
		t.Error("/slots was dialled")
	}

	// The proxy drops connections: they are replaced up to slots+1 idle.
	n := p.attachCount()
	c.Close()
	(<-p.conns).Close()
	waitFor(t, "a replacement for the dropped connection", 2*time.Second, func() bool { return p.attachCount() > n })

	// Pausing is a change: posted at once, busy with reason paused.
	cfg, _ := loadConfig(dir)
	cfg.Paused = true
	saveConfig(dir, cfg)
	waitFor(t, "a paused state", 2*time.Second, func() bool {
		s := p.lastState()
		return s.Busy && s.Reason != nil && *s.Reason == "paused"
	})
	// And the status file says it, with the proxy's offered.
	waitFor(t, "status", 2*time.Second, func() bool {
		var s Status
		readJSON(statusPath(dir), &s)
		return s.Attached && s.Busy && s.Reason == "paused" && s.Served == 1 && s.Offered != nil && *s.Offered
	})
	// Every 30 s (here 200 ms) unchanged state is posted again.
	n = p.stateCount()
	time.Sleep(500 * time.Millisecond)
	if p.stateCount() < n+2 {
		t.Errorf("state posts: %d then %d", n, p.stateCount())
	}
	var all []stateBody
	p.mu.Lock()
	all = append(all, p.states...)
	p.mu.Unlock()
	for _, s := range all {
		if s.Busy && (s.Reason == nil || !validReason(*s.Reason)) {
			t.Errorf("busy with reason %v", s.Reason)
		}
	}
	_ = r
}

func validReason(s string) bool {
	switch s {
	case "card", "paused", "hours", "backend":
		return true
	}
	return false
}

func TestStateBodyShape(t *testing.T) {
	// The wire names the proxy reads (the README's contract).
	reason := "card"
	b, _ := json.Marshal(stateBody{Busy: true, Reason: &reason, InFlight: 1})
	var m map[string]any
	json.Unmarshal(b, &m)
	for _, k := range []string{"declaration", "busy", "reason", "in_flight"} {
		if _, ok := m[k]; !ok {
			t.Errorf("no %s in %s", k, b)
		}
	}
	d := m["declaration"].(map[string]any)
	for _, k := range []string{"name", "slots", "receipt_key", "hardware", "models", "version", "platform"} {
		if _, ok := d[k]; !ok {
			t.Errorf("no declaration.%s in %s", k, b)
		}
	}
}

// A proxy that upgrades and hangs up at once is not redialled in a loop:
// an unused connection's close counts as a failure and waits its backoff.
func TestEarlyCloseBacksOff(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 101
	p.closeAfter = true
	llama, _ := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	startRunner(t, p, serving(onlyBackends(map[string]string{kindLlama: llama.URL}), "m-Q8_0.gguf"), nil)
	time.Sleep(time.Second)
	// 20, 40, 80, 160, 160 … ms apart, as for a refused attach: about ten.
	// The bound is loose for a loaded machine; the storm it guards against
	// is thousands a second.
	if n := p.attachCount(); n > 40 {
		t.Fatalf("%d attaches in 1 s", n)
	}
}

// A proxy that keeps one connection and hangs up on every new one: the
// kept connection, however old, does not end the run of failures, so the
// connector keeps backing off instead of redialling without pause.
func TestOldConnectionDoesNotEndBackoff(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 101
	p.keepFirst = 1
	llama, _ := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	startRunner(t, p, serving(onlyBackends(map[string]string{kindLlama: llama.URL}), "m-Q8_0.gguf"), func(r *Runner) { r.minUp = 200 * time.Millisecond })
	time.Sleep(500 * time.Millisecond)
	a := p.attachCount()
	time.Sleep(time.Second)
	// The backoff (20 ms doubling to 160 ms) allows about seven. The bound
	// is loose for a loaded machine; the storm it guards against is
	// thousands a second.
	if n := p.attachCount() - a; n > 30 {
		t.Fatalf("%d attaches in the second after the kept connection passed minUp", n)
	}
}

// The proxy can't make the connector hold more than 2×slots+1 connections,
// whatever it does with them, nor take more than slots jobs at once.
func TestConnectionsCapped(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 101
	llama, lrec := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	r, _, _ := startRunner(t, p, serving(onlyBackends(map[string]string{kindLlama: llama.URL}), "m-Q8_0.gguf"), nil)
	waitFor(t, "a state post", 2*time.Second, func() bool { return p.stateCount() > 0 })
	id := p.lastState().Declaration.Models[0].ID
	peak := 0
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case c := <-p.conns:
			// A job whose body never finishes: the connection stays active.
			fmt.Fprintf(c, "POST /v1/messages HTTP/1.1\r\nHost: x\r\nX-Apiary-Model: %s\r\nContent-Length: 1000000\r\n\r\n{", id)
		case <-time.After(20 * time.Millisecond):
		}
		r.mu.Lock()
		peak = max(peak, len(r.conns)+r.dialing)
		r.mu.Unlock()
	}
	limit := 2*(Config{}).slots() + 1
	if peak > limit {
		t.Fatalf("held %d connections; the cap is %d", peak, limit)
	}
	if n := r.fwd.InFlight(); n > (Config{}).slots() {
		t.Fatalf("%d jobs in flight at slots %d", n, (Config{}).slots())
	}
	if lrec.get("POST /v1/messages") != 0 {
		t.Error("an unfinished body reached the backend")
	}
}

// Paused, a new job is refused at the connector with its reason.
func TestPausedRefusesNewJobs(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 101
	llama, lrec := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	r, _, dir := startRunner(t, p, serving(onlyBackends(map[string]string{kindLlama: llama.URL}), "m-Q8_0.gguf"), nil)
	waitFor(t, "a connection", 2*time.Second, func() bool { return len(p.conns) > 0 })
	cfg, _ := loadConfig(dir)
	cfg.Paused = true
	saveConfig(dir, cfg)
	id := p.lastState().Declaration.Models[0].ID
	waitFor(t, "the pause read", 2*time.Second, func() bool { return r.admit(id) == "paused" })
	c := <-p.conns
	req, _ := http.NewRequest("POST", "http://machine/v1/messages", strings.NewReader(`{"messages":[]}`))
	req.Header.Set("X-Apiary-Model", id)
	resp, body, err := roundTrip(c, bufio.NewReader(c), req)
	if err != nil || resp.StatusCode != 503 || !strings.Contains(string(body), `"code":"paused"`) {
		t.Fatalf("%v %v %s", err, resp, body)
	}
	if lrec.get("POST /v1/messages") != 0 {
		t.Error("the backend was asked")
	}
}

// Under WDDM (no memory per process), a backend restarted with a bigger
// model changes what is declared; the card is then measured afresh, so the
// backend's own memory does not leave the machine busy for good.
func TestNewModelRebaselinesTheCard(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 404
	path := modelFile(t, "m-Q8_0.gguf", "small weights")
	llama, _ := fakeLlama(t, path)
	var used atomic.Int32
	used.Store(9000)
	fake := smi{run: func(_ context.Context, args ...string) (string, error) {
		switch {
		case strings.HasPrefix(args[0], "--query-compute-apps"):
			return "100, llama-server.exe, [N/A]\n", nil
		case args[0] == "--query-gpu=memory.used,utilization.gpu":
			return fmt.Sprintf("%d, 0\n", used.Load()), nil
		}
		return "", fmt.Errorf("not asked here")
	}}
	r, _, _ := startRunner(t, p, serving(onlyBackends(map[string]string{kindLlama: llama.URL}), "m-Q8_0.gguf"),
		func(r *Runner) { r.smi = fake; r.discoverEvery = 100 * time.Millisecond })
	busyNow := func() (bool, string) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.busy, r.reason
	}
	id := func() string {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, b := range r.backends {
			for _, m := range b.Models {
				return m.ID
			}
		}
		return ""
	}
	waitFor(t, "the model declared", 2*time.Second, func() bool { return id() != "" })
	first := id()
	time.Sleep(100 * time.Millisecond) // the idle baseline: 9000
	// Something else takes 3 GB: busy.
	used.Store(12000)
	waitFor(t, "busy: card", 2*time.Second, func() bool { b, why := busyNow(); return b && why == "card" })
	// It leaves; the member restarts the backend with a model 12 GB bigger.
	os.WriteFile(path, []byte("much bigger weights"), 0o600)
	used.Store(21000)
	waitFor(t, "the new model declared", 3*time.Second, func() bool { return id() != first && id() != "" })
	waitFor(t, "busy: no", 2*time.Second, func() bool { b, _ := busyNow(); return !b })
	time.Sleep(300 * time.Millisecond)
	if b, why := busyNow(); b {
		t.Fatalf("busy: %s, with only the backend's new model on the card", why)
	}
}

// Stopped while the timer's refresh waits for its answer: Run returns only
// once the successor Apiary issued is written.
func TestShutdownWaitsForTheRefresh(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 404
	p.scry.mu.Lock()
	p.scry.now = func() time.Time { return time.Now().Add(-13 * time.Hour) } // every token is due at once
	p.scry.delay = 300 * time.Millisecond
	p.scry.mu.Unlock()
	llama, _ := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	cfg := serving(onlyBackends(map[string]string{kindLlama: llama.URL}), "m-Q8_0.gguf")
	cfg.Proxy = p.URL
	cred := p.scry.credential(time.Now().Add(2 * time.Hour))
	dir := home(t, cfg, &cred)
	key, _ := loadReceiptKey(dir)
	r, err := newRunner(dir, cfg, credsFor(t, dir, p.URL), key, (&logLines{}).logf)
	if err != nil {
		t.Fatal(err)
	}
	r.smi = noGPU()
	r.tick = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	// The start's refresh, then the timer's, sent and not yet answered.
	waitFor(t, "the timer's refresh sent", 3*time.Second, func() bool { n, _, _, _ := p.scry.stats(); return n >= 2 })
	cancel()
	<-done
	_, _, revoked, live := p.scry.stats()
	if d := diskCred(t, dir); revoked || d.Refresh != live || d.SentAt != 0 {
		t.Fatalf("after Run returned: disk holds the live one %v, in doubt %v, revoked %v", d.Refresh == live, d.SentAt != 0, revoked)
	}
}

// The state names each held model: the text model held by the card is in
// held while the image model is not, the machine is busy only when every
// declared model is held, and a change in held is posted at once.
func TestStateCarriesHeldModels(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 404
	llama, _ := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	image, ih := fakeImageHost(t)
	var used atomic.Int32
	used.Store(9000)
	fake := smi{run: func(_ context.Context, args ...string) (string, error) {
		switch {
		case strings.HasPrefix(args[0], "--query-compute-apps"):
			return "100, llama-server.exe, [N/A]\n", nil
		case args[0] == "--query-gpu=memory.used,utilization.gpu":
			return fmt.Sprintf("%d, 0\n", used.Load()), nil
		}
		return "", fmt.Errorf("not asked here")
	}}
	startRunner(t, p, serving(onlyBackends(map[string]string{kindLlama: llama.URL, kindImage: image.URL}), "m-Q8_0.gguf", "qwen-image-2.1"),
		func(r *Runner) { r.smi = fake; r.stateEvery = time.Hour })
	waitFor(t, "two models declared", 2*time.Second, func() bool {
		return p.stateCount() > 0 && len(p.lastState().Declaration.Models) == 2
	})
	var text, img string
	for _, m := range p.lastState().Declaration.Models {
		if m.Kind == "chat" {
			text = m.ID
		} else {
			img = m.ID
		}
	}
	time.Sleep(100 * time.Millisecond) // the idle baseline
	if st := p.lastState(); st.Busy || len(st.Held) != 0 {
		t.Fatalf("idle: busy %v, held %v", st.Busy, st.Held)
	}
	// Another program takes 3 GB: the text model is held, the image model
	// isn't, and the machine is not busy. Posted at once, not in an hour.
	used.Store(12000)
	waitFor(t, "the text model held", 2*time.Second, func() bool { return p.lastState().Held[text] == "card" })
	st := p.lastState()
	if _, ok := st.Held[img]; ok || st.Busy || st.Reason != nil || len(st.Held) != 1 {
		t.Fatalf("held %v, busy %v", st.Held, st.Busy)
	}
	// The image host says busy too: every declared model is held, and the
	// machine is.
	busy := "card in use by game.exe"
	ih.mu.Lock()
	ih.busy = &busy
	ih.mu.Unlock()
	waitFor(t, "the machine busy", 2*time.Second, func() bool { return p.lastState().Busy })
	st = p.lastState()
	if st.Held[img] != "card" || st.Held[text] != "card" || st.Reason == nil || *st.Reason != "card" {
		t.Fatalf("held %v, reason %v", st.Held, st.Reason)
	}
}

// fakeRouterLoaded is llama-server in router mode, b12110's shapes, with one
// model loaded: POST /models/unload stops it, and /models says unloaded only
// at its next read but one, as the router's stop is not at once.
func fakeRouterLoaded(t *testing.T, id, path string) (*httptest.Server, *recorder) {
	rec := &recorder{}
	var mu sync.Mutex
	status, reads := "loaded", 0
	s := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := rec.note(r)
		mu.Lock()
		defer mu.Unlock()
		switch r.Method + " " + r.URL.Path {
		case "GET /models":
			if status == "stopping" {
				if reads++; reads > 1 {
					status = "unloaded"
				}
			}
			value := status
			if value == "stopping" {
				value = "loaded"
			}
			writeJSONReply(w, 200, map[string]any{"object": "list", "data": []map[string]any{{"id": id,
				"status": map[string]any{"value": value, "args": []string{"llama-server", "--alias", id, "--model", path}}}}})
		case "GET /props":
			writeJSONReply(w, 200, map[string]any{"role": "router", "model_path": "none"})
		case "POST /models/unload":
			var q struct{ Model string }
			json.Unmarshal(body, &q)
			if q.Model != id || status != "loaded" {
				writeJSONReply(w, 400, map[string]any{"error": map[string]any{"code": 400, "message": "model is not running", "type": "invalid_request_error"}})
				return
			}
			status, reads = "stopping", 0
			writeJSONReply(w, 200, map[string]any{"success": true})
		case "POST /models/load":
			status = "loaded"
			writeJSONReply(w, 200, map[string]any{"success": true})
		case "POST /v1/messages":
			status = "loaded" // the router loads the model for the chat
			io.WriteString(w, chatReply)
		default:
			http.NotFound(w, r)
		}
	}))
	return s, rec
}

// --card own: before a job goes to one backend, the other drops its idle
// model; under share, nothing is unloaded.
func TestCardOwnFreesTheCardBeforeEachJob(t *testing.T) {
	for _, rule := range []string{cardOwn, cardShare} {
		t.Run(rule, func(t *testing.T) {
			p := newFakeProxy(t)
			p.mode = 101
			router, rrec := fakeRouterLoaded(t, "m", modelFile(t, "m-Q8_0.gguf", "weights"))
			image, ih := fakeImageHost(t)
			cfg := serving(onlyBackends(map[string]string{kindLlama: router.URL, kindImage: image.URL}), "m", "qwen-image-2.1")
			cfg.Card = rule
			_, logs, _ := startRunner(t, p, cfg, func(r *Runner) { r.stateEvery = time.Hour })
			defer func(w, p time.Duration) { unloadWait, unloadPoll = w, p }(unloadWait, unloadPoll)
			unloadWait, unloadPoll = 2*time.Second, 10*time.Millisecond
			waitFor(t, "two models declared", 2*time.Second, func() bool {
				return p.stateCount() > 0 && len(p.lastState().Declaration.Models) == 2
			})
			var text, img string
			for _, m := range p.lastState().Declaration.Models {
				if m.Kind == "chat" {
					text = m.ID
				} else {
					img = m.ID
				}
			}
			c := <-p.conns
			br := bufio.NewReader(c)
			send := func(path, model, body string) *http.Response {
				req, _ := http.NewRequest("POST", "http://machine"+path, strings.NewReader(body))
				req.Header.Set("X-Apiary-Model", model)
				req.Header.Set("Content-Type", "application/json")
				resp, b, err := roundTrip(c, br, req)
				if err != nil || resp.StatusCode != 200 {
					t.Fatalf("%s: %v %v %s", path, err, resp, b)
				}
				return resp
			}
			send("/v1/messages", text, `{"messages":[]}`)
			send("/v1/tasks/generations", img, `{"prompt":"a bee"}`)
			if rule == cardShare {
				if ih.get("POST /unload") != 0 || rrec.get("POST /models/unload") != 0 {
					t.Fatalf("share unloaded: image %d, router %d", ih.get("POST /unload"), rrec.get("POST /models/unload"))
				}
				return
			}
			// The chat asked the image host to unload; the image create, the
			// router, which unloaded the model the chat had loaded, and was
			// waited on until it said so.
			if ih.get("POST /unload") != 1 {
				t.Errorf("the image host was asked %d times", ih.get("POST /unload"))
			}
			if got := string(rrec.body("POST /models/unload")); got != `{"model":"m"}` {
				t.Errorf("router unload body %q", got)
			}
			if !logs.has("card: llama-server unloaded m for a job on image-host") || !logs.has("card: image-host unloaded its model for a job on llama-server") {
				t.Errorf("log: %v", logs.lines)
			}
			if rrec.get("GET /models") < 3 {
				t.Errorf("the router's stop was not waited on: %d reads", rrec.get("GET /models"))
			}
		})
	}
}

// An unload that fails is logged, and the job goes on.
func TestCardOwnUnloadFailureLetsTheJobGoOn(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 101
	llama, lrec := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	image, ih := fakeImageHost(t)
	ih.unloadStatus = 404 // a host without the door
	cfg := serving(onlyBackends(map[string]string{kindLlama: llama.URL, kindImage: image.URL}), "m-Q8_0.gguf", "qwen-image-2.1")
	cfg.Card = cardOwn
	_, logs, _ := startRunner(t, p, cfg, nil)
	waitFor(t, "two models declared", 2*time.Second, func() bool {
		return p.stateCount() > 0 && len(p.lastState().Declaration.Models) == 2
	})
	var text string
	for _, m := range p.lastState().Declaration.Models {
		if m.Kind == "chat" {
			text = m.ID
		}
	}
	c := <-p.conns
	req, _ := http.NewRequest("POST", "http://machine/v1/messages", strings.NewReader(`{"messages":[]}`))
	req.Header.Set("X-Apiary-Model", text)
	resp, body, err := roundTrip(c, bufio.NewReader(c), req)
	if err != nil || resp.StatusCode != 200 || lrec.get("POST /v1/messages") != 1 {
		t.Fatalf("%v %v %s", err, resp, body)
	}
	if !logs.has("card: image-host did not let its models go for a job on llama-server") {
		t.Errorf("log: %v", logs.lines)
	}
}

// A card the jobs own is never judged: another program's memory holds
// nothing, and the image host's busy is not taken.
func TestCardOwnHoldsNothingForTheCard(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 404
	llama, _ := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	image, ih := fakeImageHost(t)
	busy := "card in use by game.exe"
	ih.busy = &busy
	asked := atomic.Int32{}
	fake := smi{run: func(_ context.Context, args ...string) (string, error) {
		if !strings.HasPrefix(args[0], "--query-gpu=name") {
			asked.Add(1)
		}
		return "100, game.exe, 9000\n", nil
	}}
	cfg := serving(onlyBackends(map[string]string{kindLlama: llama.URL, kindImage: image.URL}), "m-Q8_0.gguf", "qwen-image-2.1")
	cfg.Card = cardOwn
	startRunner(t, p, cfg, func(r *Runner) { r.smi = fake })
	waitFor(t, "two models declared", 2*time.Second, func() bool {
		return p.stateCount() > 0 && len(p.lastState().Declaration.Models) == 2
	})
	time.Sleep(200 * time.Millisecond)
	if st := p.lastState(); st.Busy || len(st.Held) != 0 {
		t.Fatalf("busy %v, held %v", st.Busy, st.Held)
	}
	if n := asked.Load(); n != 0 {
		t.Errorf("the card was read %d times for busy", n)
	}
}
