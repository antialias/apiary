package main

import (
	"strings"
	"testing"
	"time"
)

// A name on the serve list is the backend's own name for the model, or its
// id with or without "machine/", in any case; the label alone is neither.
func TestServeNameMatching(t *testing.T) {
	m := &Model{Name: "llama3.1:8b", ID: "machine/llama3.1-8b-094e04385aa3"}
	for name, want := range map[string]bool{
		"llama3.1:8b":                      true,
		"LLAMA3.1:8B":                      true,
		"llama3.1-8b-094e04385aa3":         true,
		"machine/llama3.1-8b-094e04385aa3": true,
		"MACHINE/LLAMA3.1-8B-094E04385AA3": true,
		"llama3.1-8b":                      false,
		"llama3.1":                         false,
		"094e04385aa3":                     false,
		"machine/llama3.1-8b-000000000000": false,
		"other:8b":                         false,
	} {
		if got := (Config{Serve: []string{name}}).serves(m); got != want {
			t.Errorf("%q: %v, want %v", name, got, want)
		}
	}
	if (Config{}).serves(m) {
		t.Error("an empty list serves a model")
	}
}

// Every backend kind's models are declared only when the list names them;
// with no list, nothing is, and the forwarder refuses them unasked.
func TestServeListFiltersEveryBackend(t *testing.T) {
	ls, lrec := fakeLlama(t, modelFile(t, "Qwen2.5-7B-Instruct-Q4_K_M.gguf", "GGUF fake weights"))
	olls, orec := fakeOllama(t)
	lms, _ := fakeLMStudio(t, true)
	is, _ := fakeImageHost(t)
	cfg := onlyBackends(map[string]string{kindLlama: ls.URL, kindOllama: olls.URL, kindLMStudio: lms.URL, kindImage: is.URL})
	cfg.ModelFiles = map[string][]string{"qwen2.5-7b-instruct": {modelFile(t, "qwen2.5-7b-instruct-q4_k_m.gguf", "lm studio weights")}}

	declared := func(bs []*Backend) map[string]bool {
		out := map[string]bool{}
		for _, b := range bs {
			for _, m := range b.Models {
				if m.declared() {
					out[b.Kind] = true
				}
			}
		}
		return out
	}

	bs := discoverOnly(t, cfg)
	if d := declared(bs); len(d) != 0 {
		t.Fatalf("no list, yet declared %v", d)
	}
	// Still discovered: every kind found its model and gave it an id.
	for _, b := range bs {
		if !b.Up || len(b.Models) == 0 || b.Models[0].ID == "" {
			t.Fatalf("%s not discovered: %+v", b.Kind, b)
		}
	}
	f := newForwarder(nil)
	f.SetBackends(bs)
	var ollamaID string
	for _, b := range bs {
		if b.Kind == kindOllama {
			ollamaID = b.Models[0].ID
		}
	}
	before := orec.get("POST /v1/messages")
	if w := (&forwarding{fwd: f}).do(t, "POST", "/v1/messages", ollamaID, `{"max_tokens":5,"messages":[]}`); w.Code != 404 ||
		!strings.Contains(w.Body.String(), `"code":"unknown_model"`) || orec.get("POST /v1/messages") != before {
		t.Errorf("a model off the list: %d %s", w.Code, w.Body)
	}

	// Two named: those two only.
	cfg.Serve = []string{"llama3.1:8b", "qwen-image-2.1"}
	bs = discoverOnly(t, cfg)
	if d := declared(bs); len(d) != 2 || !d[kindOllama] || !d[kindImage] {
		t.Errorf("declared %v, want ollama and image-host", d)
	}
	f.SetBackends(bs)
	var llamaID string
	for _, b := range bs {
		if b.Kind == kindLlama {
			llamaID = b.Models[0].ID
		}
	}
	before = lrec.get("POST /v1/messages")
	if w := (&forwarding{fwd: f}).do(t, "POST", "/v1/messages", llamaID, `{"max_tokens":5,"messages":[]}`); w.Code != 404 || lrec.get("POST /v1/messages") != before {
		t.Errorf("llama-server off the list: %d %s", w.Code, w.Body)
	}

	// All four, by name and by id.
	cfg.Serve = []string{"qwen2.5-7b-instruct-q4_k_m.gguf", "llama3.1:8b", "qwen2.5-7b-instruct-ff78659baab8", "machine/qwen-image-2.1-74ac8c3780e4"}
	bs = discoverOnly(t, cfg)
	if d := declared(bs); len(d) != 4 {
		t.Errorf("declared %v, want all four", d)
	}
	if nf := cfg.notFound(bs); len(nf) != 0 {
		t.Errorf("not found %v", nf)
	}
	cfg.Serve = append(cfg.Serve, "gemma3:27b")
	if nf := cfg.notFound(bs); len(nf) != 1 || nf[0] != "gemma3:27b" {
		t.Errorf("not found %v, want gemma3:27b", nf)
	}
}

func TestConfigServe(t *testing.T) {
	dir := home(t, Config{}, nil)
	code, out, _ := run(t, "config")
	if code != 0 || !strings.Contains(out, "serve: none (this machine serves nothing until you name models with 'apiary-machine config --serve NAME[,NAME…]')\n") ||
		strings.Contains(out, "within a minute") {
		t.Errorf("config, nothing named: %d %q", code, out)
	}
	code, out, _ = run(t, "config", "--serve", "llama3.1:8b, Qwen3:8B,LLAMA3.1:8b")
	if code != 0 || !strings.Contains(out, "serve: llama3.1:8b, Qwen3:8B\n") || !strings.Contains(out, "a running connector declares the new list within a minute") {
		t.Errorf("config --serve: %d %q", code, out)
	}
	if cfg, _ := loadConfig(dir); len(cfg.Serve) != 2 || cfg.Serve[0] != "llama3.1:8b" || cfg.Serve[1] != "Qwen3:8B" {
		t.Errorf("saved %q", cfg.Serve)
	}
	// It replaces the list.
	run(t, "config", "--serve", "machine/qwen-image-2.1-74ac8c3780e4")
	if cfg, _ := loadConfig(dir); len(cfg.Serve) != 1 || cfg.Serve[0] != "machine/qwen-image-2.1-74ac8c3780e4" {
		t.Errorf("replaced: %q", cfg.Serve)
	}
	// Another flag leaves it be.
	run(t, "config", "--slots", "2")
	if cfg, _ := loadConfig(dir); len(cfg.Serve) != 1 {
		t.Errorf("--slots changed the list: %q", cfg.Serve)
	}
	if code, _, errw := run(t, "config", "--serve", " , "); code != 2 || !strings.Contains(errw, "--serve wants") {
		t.Errorf("an empty --serve taken: %d %q", code, errw)
	}
	if code, out, _ := run(t, "config", "--serve", "none"); code != 0 || !strings.Contains(out, "serve: none (") {
		t.Errorf("--serve none: %d %q", code, out)
	}
	if cfg, _ := loadConfig(dir); len(cfg.Serve) != 0 {
		t.Errorf("none left %q", cfg.Serve)
	}
}

func TestStatusSaysWhatIsServed(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.Local)
	got := statusLines(Config{}, Credential{}, Status{Attached: true}, true, now)
	if !strings.Contains(got, "\nserve: none (this machine serves nothing until you name models with 'apiary-machine config --serve NAME[,NAME…]')\n") {
		t.Errorf("empty list:\n%s", got)
	}
	got = statusLines(Config{Serve: []string{"llama3.1:8b", "gemma3:27b"}}, Credential{}, Status{Attached: true, Models: 1, NotFound: []string{"gemma3:27b"}}, true, now)
	if !strings.Contains(got, "; 1 model declared\nserve: llama3.1:8b, gemma3:27b; named but not found: gemma3:27b\n") {
		t.Errorf("a list:\n%s", got)
	}
}

// With nothing named the connector still attaches and posts its state: an
// empty declaration, busy with backend.
func TestEmptyServeListPostsAnEmptyDeclaration(t *testing.T) {
	p := newFakeProxy(t)
	p.mode = 101
	llama, _ := fakeLlama(t, modelFile(t, "m-Q8_0.gguf", "weights"))
	_, logs, dir := startRunner(t, p, onlyBackends(map[string]string{kindLlama: llama.URL}), nil)
	waitFor(t, "a state post", 2*time.Second, func() bool { return p.stateCount() > 0 })
	waitFor(t, "an attach", 2*time.Second, func() bool { return p.attachCount() > 0 })
	p.mu.Lock()
	raw := string(p.stateRaw[0])
	p.mu.Unlock()
	if !strings.Contains(raw, `"models":[]`) || !strings.Contains(raw, `"busy":true`) || !strings.Contains(raw, `"reason":"backend"`) || !strings.Contains(raw, `"held":{}`) {
		t.Errorf("state %s", raw)
	}
	if !logs.has("declared 0 models; 1 not on the serve list") {
		t.Errorf("log: %v", logs.lines)
	}
	var st Status
	readJSON(statusPath(dir), &st)
	if st.Models != 0 {
		t.Errorf("status %+v", st)
	}
}
