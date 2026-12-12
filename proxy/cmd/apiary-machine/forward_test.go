package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// forwarding is a connector's forwarder over a llama-server, an Ollama
// without /v1/messages and an image host, all discovered, with ComfyUI on
// its own port beside them.
type forwarding struct {
	fwd     *Forwarder
	pub     ed25519.PublicKey
	llama   *recorder
	ollama  *recorder
	image   *fakeImage
	comfy   *hits
	comfyAt string
	models  map[string]*Model // by backend kind
}

func newForwarding(t *testing.T) *forwarding {
	gguf := modelFile(t, "Qwen2.5-7B-Instruct-Q4_K_M.gguf", "GGUF fake weights")
	ls, lrec := fakeLlama(t, gguf)
	olls, orec := fakeOllama(t)
	is, irec := fakeImageHost(t)
	cs, conns := fakeComfyUI(t)
	// The Ollama does not answer /v1/messages here: declared, never chat.
	cfg := onlyBackends(map[string]string{kindLlama: ls.URL, kindOllama: olls.URL, kindImage: is.URL})
	cfg.Serve = []string{"Qwen2.5-7B-Instruct-Q4_K_M.gguf", "llama3.1:8b", "qwen-image-2.1"}
	bs := discoverOnly(t, cfg)
	for _, b := range bs {
		if b.Kind == kindOllama {
			b.Chat = false
			for _, m := range b.Models {
				m.Why = "" // as if declared, to prove the route stays shut
			}
		}
	}
	pub, key, _ := ed25519.GenerateKey(rand.Reader)
	f := newForwarder(key)
	f.SetBackends(bs)
	fw := &forwarding{fwd: f, pub: pub, llama: lrec, ollama: orec, image: irec, comfy: conns, comfyAt: cs.URL, models: map[string]*Model{}}
	for _, b := range bs {
		fw.models[b.Kind] = b.Models[0]
	}
	return fw
}

func (fw *forwarding) do(t *testing.T, method, target, model string, body string, hdr ...string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if model != "" {
		req.Header.Set("X-Apiary-Model", model)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	w := httptest.NewRecorder()
	fw.fwd.ServeHTTP(w, req)
	return w
}

func TestForwardRefusesOffTheAllowList(t *testing.T) {
	fw := newForwarding(t)
	llamaID, imageID, ollamaID := fw.models[kindLlama].ID, fw.models[kindImage].ID, fw.models[kindOllama].ID
	before := map[string]int{"llama": fw.llama.total(), "ollama": fw.ollama.total(), "image": fw.image.total()}

	cases := []struct {
		name, method, target, model string
		status                      int
	}{
		{"llama-server's /slots", "GET", "/slots", llamaID, 403},
		{"llama-server's /props", "GET", "/props", llamaID, 403},
		{"llama-server's completion", "POST", "/completion", llamaID, 403},
		{"the image host's /admin", "GET", "/admin", imageID, 403},
		{"ComfyUI's /prompt through the image host's model", "POST", "/prompt", imageID, 403},
		{"ComfyUI's port, absolute", "POST", fw.comfyAt + "/prompt", imageID, 403},
		{"ComfyUI's port, by a model nobody declared", "GET", "/system_stats", "machine/comfyui-0123456789ab", 404},
		{"no model at all", "GET", "/health", "", 404},
		{"a model's 12 hex under another label", "GET", "/models", "machine/other-" + fw.models[kindLlama].Digest[:12], 404},
		{"a task path climbing out", "GET", "/v1/tasks/../admin", imageID, 403},
		{"a task path with a dot id", "GET", "/v1/tasks/x.y/output", imageID, 403},
		{"a query on an allowed route", "GET", "/health?admin=1", imageID, 403},
		{"Ollama's /v1/messages when it doesn't answer it", "POST", "/v1/messages", ollamaID, 403},
		{"Ollama's /api/show", "POST", "/api/show", ollamaID, 403},
		{"Ollama's /api/pull", "POST", "/api/pull", ollamaID, 403},
		{"a poll of a task Apiary never made", "GET", "/v1/tasks/6f1c0d2e-task", imageID, 404},
		{"the output of a task Apiary never made", "GET", "/v1/tasks/6f1c0d2e-task/output", imageID, 404},
		{"the right path, the wrong method", "DELETE", "/v1/tasks/6f1c0d2e-task", imageID, 403},
	}
	for _, c := range cases {
		w := fw.do(t, c.method, c.target, c.model, `{"model":"x"}`)
		if w.Code != c.status || !strings.Contains(w.Body.String(), "machine_refused") {
			t.Errorf("%s: %d %s, want %d machine_refused", c.name, w.Code, strings.TrimSpace(w.Body.String()), c.status)
		}
	}
	// A request with another Host is still only ever sent to its model's
	// backend: Host names nothing here.
	req := httptest.NewRequest("POST", "/prompt", strings.NewReader("{}"))
	req.Host = strings.TrimPrefix(fw.comfyAt, "http://")
	req.Header.Set("X-Apiary-Model", imageID)
	w := httptest.NewRecorder()
	fw.fwd.ServeHTTP(w, req)
	if w.Code != 403 {
		t.Errorf("Host to ComfyUI: %d", w.Code)
	}

	after := map[string]int{"llama": fw.llama.total(), "ollama": fw.ollama.total(), "image": fw.image.total()}
	for k := range before {
		if before[k] != after[k] {
			t.Errorf("%s was dialled by a refused request (%d hits, then %d)", k, before[k], after[k])
		}
	}
	if n := fw.comfy.get("conn"); n != 0 {
		t.Errorf("ComfyUI's port was dialled %d times", n)
	}
}

func TestForwardChatSignsTheStatement(t *testing.T) {
	fw := newForwarding(t)
	srv := httptest.NewServer(fw.fwd)
	defer srv.Close()
	m := fw.models[kindLlama]
	body := `{"model":"` + m.ID + `","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`
	req, _ := http.NewRequest("POST", srv.URL+"/v1/messages", strings.NewReader(body))
	req.Header.Set("X-Apiary-Model", m.ID)
	req.Header.Set("X-Apiary-Job", "job_123")
	req.Header.Set("X-Apiary-Drawer", "ten_drawer")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Anthropic-Version", "2023-06-01")
	req.Header.Set("Authorization", "Bearer secret-of-the-proxy")
	req.Header.Set("Cookie", "a=b")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(got) != chatReply {
		t.Fatalf("%d %s", resp.StatusCode, got)
	}
	// The backend saw its own model name, and none of the proxy's headers.
	var sent map[string]any
	json.Unmarshal(fw.llama.body("POST /v1/messages"), &sent)
	if sent["model"] != m.Name {
		t.Errorf("backend got model %v, want %s", sent["model"], m.Name)
	}
	h := fw.llama.hdr("POST /v1/messages")
	for _, k := range []string{"Authorization", "Cookie", "X-Apiary-Model", "X-Apiary-Job"} {
		if h.Get(k) != "" {
			t.Errorf("backend got %s", k)
		}
	}
	if h.Get("Anthropic-Version") != "2023-06-01" {
		t.Errorf("backend lost Anthropic-Version")
	}
	st, err := verifyStatement(fw.pub, resp.Trailer.Get("X-Apiary-Receipt"))
	if err != nil {
		t.Fatalf("receipt: %v (%q)", err, resp.Trailer.Get("X-Apiary-Receipt"))
	}
	if st.JobID != "job_123" || st.Drawer != "ten_drawer" || st.Model != m.ID ||
		st.RequestSHA256 != sha256Hex([]byte(body)) || st.ResponseSHA256 != sha256Hex([]byte(chatReply)) || st.GPUms == nil {
		t.Errorf("statement %+v", st)
	}
	if st.EnergyWh != nil {
		t.Errorf("energy reported with no card: %v", *st.EnergyWh)
	}
	if fw.fwd.served.Load() != 1 || fw.fwd.InFlight() != 0 {
		t.Errorf("served %d, in flight %d", fw.fwd.served.Load(), fw.fwd.InFlight())
	}
}

func TestForwardImageJob(t *testing.T) {
	fw := newForwarding(t)
	energy := 1_000_000.0
	fw.fwd.energy = func() (float64, bool) { energy += 3.6e6; return energy, true }
	srv := httptest.NewServer(fw.fwd)
	defer srv.Close()
	m := fw.models[kindImage]
	call := func(method, path, body string) (*http.Response, string) {
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		req.Header.Set("X-Apiary-Model", m.ID)
		req.Header.Set("X-Apiary-Job", "job_img")
		req.Header.Set("X-Apiary-Drawer", "ten_drawer")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp, string(b)
	}
	create := `{"prompt":"a cat","size":"1024x1024"}`
	if resp, b := call("POST", "/v1/tasks/generations", create); resp.StatusCode != 200 || !strings.Contains(b, "6f1c0d2e-task") {
		t.Fatalf("create: %d %s", resp.StatusCode, b)
	}
	if fw.fwd.InFlight() != 1 {
		t.Errorf("in flight %d after create", fw.fwd.InFlight())
	}
	marked := func(which string) func() bool {
		return func() bool {
			fw.fwd.jobsMu.Lock()
			defer fw.fwd.jobsMu.Unlock()
			j := fw.fwd.jobs["6f1c0d2e-task"]
			return j != nil && !j.marking && (which == "e0" && j.e0 != nil || which == "e1" && j.e1 != nil)
		}
	}
	call("GET", "/v1/tasks/6f1c0d2e-task", "") // RUNNING
	waitFor(t, "the energy at RUNNING, read beside the reply", time.Second, marked("e0"))
	call("GET", "/v1/tasks/6f1c0d2e-task", "") // SUCCEEDED
	waitFor(t, "the energy at SUCCEEDED", time.Second, marked("e1"))
	resp, b := call("GET", "/v1/tasks/6f1c0d2e-task/output", "")
	if resp.StatusCode != 200 || b != string(imagePNG) {
		t.Fatalf("output: %d", resp.StatusCode)
	}
	st, err := verifyStatement(fw.pub, resp.Trailer.Get("X-Apiary-Receipt"))
	if err != nil {
		t.Fatal(err)
	}
	if st.RequestSHA256 != sha256Hex([]byte(create)) || st.ResponseSHA256 != sha256Hex(imagePNG) ||
		st.GPUms == nil || *st.GPUms != 61250 || st.EnergyWh == nil || *st.EnergyWh != 1 || st.JobID != "job_img" {
		t.Errorf("statement %+v", st)
	}
	if fw.fwd.InFlight() != 0 || fw.fwd.served.Load() != 1 {
		t.Errorf("in flight %d, served %d", fw.fwd.InFlight(), fw.fwd.served.Load())
	}
	// A second fetch of the output gets the picture and no statement: a
	// job's statement is signed once, from its own record.
	resp, b = call("GET", "/v1/tasks/6f1c0d2e-task/output", "")
	if resp.StatusCode != 200 || b != string(imagePNG) || resp.Trailer.Get("X-Apiary-Receipt") != "" || resp.Header.Get("X-Apiary-Receipt") != "" {
		t.Errorf("second fetch: %d, receipt %q", resp.StatusCode, resp.Trailer.Get("X-Apiary-Receipt"))
	}
	if fw.fwd.served.Load() != 1 {
		t.Errorf("served counted twice")
	}
}

func TestForwardSetsModelWhenAbsent(t *testing.T) {
	fw := newForwarding(t)
	m := fw.models[kindLlama]
	w := fw.do(t, "POST", "/v1/messages", m.ID, `{"max_tokens":5,"messages":[]}`)
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	var sent map[string]any
	json.Unmarshal(fw.llama.body("POST /v1/messages"), &sent)
	if sent["model"] != m.Name {
		t.Errorf("backend got model %v", sent["model"])
	}
	if w := fw.do(t, "POST", "/v1/messages", m.ID, `["not an object"]`); w.Code != 400 {
		t.Errorf("a non-object body: %d", w.Code)
	}
}

func TestForwardAdmission(t *testing.T) {
	fw := newForwarding(t)
	m := fw.models[kindLlama]
	fw.fwd.slots = func() int { return 1 }
	// One job in flight fills one slot: the next is refused, not queued.
	fw.fwd.jobsMu.Lock()
	fw.fwd.chats = 1
	fw.fwd.jobsMu.Unlock()
	before := fw.llama.get("POST /v1/messages")
	w := fw.do(t, "POST", "/v1/messages", m.ID, `{"model":"x"}`)
	if w.Code != 503 || !strings.Contains(w.Body.String(), `"code":"full"`) {
		t.Errorf("over the slots: %d %s", w.Code, w.Body)
	}
	w = fw.do(t, "POST", "/v1/tasks/generations", fw.models[kindImage].ID, `{"prompt":"x"}`)
	if w.Code != 503 || fw.image.get("POST /v1/tasks/generations") != 0 {
		t.Errorf("an image job over the slots: %d", w.Code)
	}
	fw.fwd.jobsMu.Lock()
	fw.fwd.chats = 0
	fw.fwd.jobsMu.Unlock()
	// The machine's rules refuse a new job with their reason.
	for _, why := range []string{"paused", "hours", "card", "backend"} {
		fw.fwd.admit = func(string) string { return why }
		w := fw.do(t, "POST", "/v1/messages", m.ID, `{"model":"x"}`)
		if w.Code != 503 || !strings.Contains(w.Body.String(), `"code":"`+why+`"`) {
			t.Errorf("%s: %d %s", why, w.Code, w.Body)
		}
	}
	if fw.llama.get("POST /v1/messages") != before {
		t.Error("a refused job reached the backend")
	}
	// The text model held: the image model still takes its jobs.
	fw.fwd.admit = func(model string) string {
		if model == m.ID {
			return "card"
		}
		return ""
	}
	if w := fw.do(t, "POST", "/v1/messages", m.ID, `{"model":"x"}`); w.Code != 503 {
		t.Errorf("text while its kind is held: %d", w.Code)
	}
	if w := fw.do(t, "POST", "/v1/tasks/generations", fw.models[kindImage].ID, `{"prompt":"x"}`); w.Code != 200 {
		t.Errorf("an image while only text is held: %d %s", w.Code, w.Body)
	}
	fw.fwd.admit = func(string) string { return "paused" }
	// Reads are not jobs: a model list is served while paused.
	if w := fw.do(t, "GET", "/models", m.ID, ""); w.Code != 200 {
		t.Errorf("a read while paused: %d", w.Code)
	}
}

func TestForwardNoRedirects(t *testing.T) {
	away, hits := fakeComfyUI(t)
	back := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, away.URL+"/prompt", http.StatusTemporaryRedirect)
	}))
	f := newForwarder(nil)
	f.SetBackends([]*Backend{{Kind: kindLlama, URL: back.URL, Up: true, Chat: true,
		Models: []*Model{{ID: "machine/m-0123456789ab", Name: "m", Kind: "chat", Serving: true, Digest: "0123456789ab" + strings.Repeat("0", 52)}}}})
	req := httptest.NewRequest("GET", "/models", nil)
	req.Header.Set("X-Apiary-Model", "machine/m-0123456789ab")
	w := httptest.NewRecorder()
	f.ServeHTTP(w, req)
	if w.Code != http.StatusTemporaryRedirect || hits.get("conn") != 0 {
		t.Errorf("%d; the redirect's target was dialled %d times", w.Code, hits.get("conn"))
	}
}

func TestForwardImageBodyStreamedAndCapped(t *testing.T) {
	fw := newForwarding(t)
	srv := httptest.NewServer(fw.fwd)
	defer srv.Close()
	m := fw.models[kindImage]
	// Sent chunked (no length): streamed through, hashed on the way.
	body := strings.Repeat("x", 300<<10)
	req, _ := http.NewRequest("POST", srv.URL+"/v1/tasks/edits", io.NopCloser(strings.NewReader(body)))
	req.ContentLength = -1
	req.Header.Set("X-Apiary-Model", m.ID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("%v %v", err, resp)
	}
	resp.Body.Close()
	if string(fw.image.body("POST /v1/tasks/edits")) != body {
		t.Fatal("the image host did not get the body whole")
	}
	fw.fwd.jobsMu.Lock()
	j := fw.fwd.jobs["6f1c0d2e-task"]
	fw.fwd.jobsMu.Unlock()
	if j == nil || j.requestSHA != sha256Hex([]byte(body)) {
		t.Fatalf("job %+v", j)
	}
	// A declared length over the cap is refused before anything is sent.
	req = httptest.NewRequest("POST", "/v1/tasks/generations", strings.NewReader("{}"))
	req.ContentLength = imageBodyMax + 1
	req.Header.Set("X-Apiary-Model", m.ID)
	w := httptest.NewRecorder()
	fw.fwd.ServeHTTP(w, req)
	if w.Code != http.StatusRequestEntityTooLarge || fw.image.get("POST /v1/tasks/generations") != 0 {
		t.Errorf("over the cap: %d", w.Code)
	}
}

func TestEnergyNullWhenJobsOverlap(t *testing.T) {
	e0, e1 := 1.0, 3.6e6+1
	if energyWh(&e0, &e1, true) != nil {
		t.Error("energy given for overlapping jobs")
	}
	if v := energyWh(&e0, &e1, false); v == nil || *v != 1 {
		t.Errorf("energy %v", v)
	}
}

func TestStatementTamperFails(t *testing.T) {
	pub, key, _ := ed25519.GenerateKey(rand.Reader)
	v := signStatement(key, statement{JobID: "j", Model: "machine/x-0123456789ab"})
	if _, err := verifyStatement(pub, v); err != nil {
		t.Fatal(err)
	}
	other, _, _ := ed25519.GenerateKey(rand.Reader)
	if _, err := verifyStatement(other, v); err == nil {
		t.Error("verified under another key")
	}
	if _, err := verifyStatement(pub, "e30"+v); err == nil {
		t.Error("verified a changed statement")
	}
}

// Many chats at once on one slot: the check and the count are one step, so
// the backend never serves two at once.
func TestAdmissionReservesTheSlot(t *testing.T) {
	var cur, peak atomic.Int32
	slow := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := cur.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
		cur.Add(-1)
		w.Write([]byte(`{}`))
	}))
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	f := newForwarder(priv)
	f.slots = func() int { return 1 }
	dg := strings.Repeat("ab", 32)
	f.SetBackends([]*Backend{{Kind: kindLlama, URL: slow.URL, Up: true, Chat: true,
		Models: []*Model{{ID: "machine/m-" + dg[:12], Name: "m", Kind: "chat", Serving: true, Digest: dg}}}})
	srv := httptest.NewServer(f)
	defer srv.Close()
	var wg sync.WaitGroup
	var admitted atomic.Int32
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest("POST", srv.URL+"/v1/messages", strings.NewReader(`{"model":"x"}`))
			req.Header.Set("X-Apiary-Model", dg[:12])
			if resp, err := http.DefaultClient.Do(req); err == nil {
				if resp.StatusCode == 200 {
					admitted.Add(1)
				}
				resp.Body.Close()
			}
		}()
	}
	wg.Wait()
	if peak.Load() != 1 || admitted.Load() < 1 {
		t.Fatalf("slots 1: backend peak %d, admitted %d", peak.Load(), admitted.Load())
	}
	waitFor(t, "every slot given back", time.Second, func() bool { return f.InFlight() == 0 })
}

// take holds the slot it grants: with none given back, exactly slots of
// many concurrent takes are admitted.
func TestTakeHoldsTheSlot(t *testing.T) {
	f := newForwarder(nil)
	f.slots = func() int { return 2 }
	var wg sync.WaitGroup
	var admitted atomic.Int32
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, ok := f.take(httptest.NewRecorder(), kindLlama, &f.chats); ok {
				admitted.Add(1)
			}
		}()
	}
	wg.Wait()
	if admitted.Load() != 2 || f.InFlight() != 2 {
		t.Fatalf("admitted %d, in flight %d, at slots 2", admitted.Load(), f.InFlight())
	}
}

// An image create is one job in flight throughout: pending until the image
// host answers, then its job, never both.
func TestImageCreateCountsOnce(t *testing.T) {
	fw := newForwarding(t)
	var most atomic.Int32
	fw.fwd.onJob = func() {
		if n := int32(fw.fwd.InFlight()); n > most.Load() {
			most.Store(n)
		}
	}
	w := fw.do(t, "POST", "/v1/tasks/generations", fw.models[kindImage].ID, `{"prompt":"x"}`)
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	fw.fwd.jobsMu.Lock()
	pending, jobs := fw.fwd.pending, len(fw.fwd.jobs)
	fw.fwd.jobsMu.Unlock()
	if most.Load() != 1 || fw.fwd.InFlight() != 1 || pending != 0 || jobs != 1 {
		t.Fatalf("most %d, now %d, pending %d, jobs %d", most.Load(), fw.fwd.InFlight(), pending, jobs)
	}
	// A failed create gives its slot back.
	fw.image.mu.Lock()
	fw.image.createStatus = 500
	fw.image.mu.Unlock()
	fw.fwd.slots = func() int { return 2 }
	fw.do(t, "POST", "/v1/tasks/generations", fw.models[kindImage].ID, `{"prompt":"x"}`)
	if fw.fwd.InFlight() != 1 {
		t.Fatalf("after a failed create: %d in flight", fw.fwd.InFlight())
	}
}
