package main

import (
	"bytes"
	"context"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var update = flag.Bool("update", false, "rewrite the discover goldens")

// golden compares discover's output, with the fake's port made PORT, to
// testdata/<name>.golden.
func golden(t *testing.T, name string, cfg Config, backends []*Backend, urls ...string) {
	t.Helper()
	var buf bytes.Buffer
	printDiscovery(&buf, backends, cfg)
	got := buf.String()
	for _, u := range urls {
		got = strings.ReplaceAll(got, strings.TrimPrefix(u, "http://"), "127.0.0.1:PORT")
	}
	path := filepath.Join("testdata", name+".golden")
	if *update {
		os.MkdirAll("testdata", 0o755)
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test -update once)", err)
	}
	if got != string(want) {
		t.Errorf("discover output differs from %s:\n--- got\n%s--- want\n%s", path, got, want)
	}
}

func discoverOnly(t *testing.T, cfg Config) []*Backend {
	t.Helper()
	return newDiscoverer(t.TempDir(), cfg, nil).Discover(context.Background())
}

func TestDiscoverLlamaServer(t *testing.T) {
	gguf := modelFile(t, "Qwen2.5-7B-Instruct-Q4_K_M.gguf", "GGUF fake weights")
	s, _ := fakeLlama(t, gguf)
	// Named as llama-server names it, in another case.
	cfg := onlyBackends(map[string]string{kindLlama: s.URL})
	cfg.Serve = []string{"qwen2.5-7b-instruct-q4_k_m.gguf"}
	bs := discoverOnly(t, cfg)
	golden(t, "discover_llama-server", cfg, bs, s.URL)
	m := bs[0].Models[0]
	if want := manifestDigest([]string{sha256Hex([]byte("GGUF fake weights"))}, ""); m.Digest != want {
		t.Errorf("digest %s, want %s", m.Digest, want)
	}
	if m.Context != 32768 || m.Quant != "Q4_K_M" || !bs[0].Chat {
		t.Errorf("model %+v, chat %v", m, bs[0].Chat)
	}
}

func TestDiscoverLlamaRouter(t *testing.T) {
	big := modelFile(t, "gemma-3-12b-it-Q4_K_M.gguf", "router weights 12b")
	small := modelFile(t, "gemma-3-4b-it-Q8_0.gguf", "router weights 4b")
	proj := modelFile(t, "mmproj-gemma-3-4b-it-F16.gguf", "router projector")
	s, rec := fakeLlamaRouter(t, []routerEntry{
		{"gemma-3-12b-it", []string{"--ctx-size", "65536", "--flash-attn", "on", "--jinja", "--model", big, "--parallel", "1"}},
		{"gemma-3-4b-vision", []string{"--jinja", "--model", small, "--mmproj", proj}},
		{"from-the-hub", []string{"--hf-repo", "example/model-GGUF:Q4_K_M", "--ctx-size", "8192"}},
	})
	// One served, one not, one named that has no digest, one named that
	// is not there.
	cfg := onlyBackends(map[string]string{kindLlama: s.URL})
	cfg.Serve = []string{"gemma-3-12b-it", "from-the-hub", "not-pulled-yet"}
	bs := discoverOnly(t, cfg)
	golden(t, "discover_llama-router", cfg, bs, s.URL)
	ms := bs[0].Models
	if len(ms) != 3 || !bs[0].Chat {
		t.Fatalf("models %d, chat %v", len(ms), bs[0].Chat)
	}
	if m := ms[0]; m.Context != 65536 || m.Quant != "Q4_K_M" || m.ID == "" ||
		m.Digest != manifestDigest([]string{sha256Hex([]byte("router weights 12b"))}, "") {
		t.Errorf("12b %+v", m)
	}
	// The projector is a component; no --ctx-size, so no context is declared.
	if m := ms[1]; m.Context != 0 || m.Quant != "Q8_0" || len(m.Components) != 2 ||
		m.Digest != manifestDigest([]string{sha256Hex([]byte("router weights 4b")), sha256Hex([]byte("router projector"))}, "") {
		t.Errorf("4b %+v", m)
	}
	if m := ms[2]; m.ID != "" || !strings.Contains(m.Why, "names no model file") {
		t.Errorf("a model with no file got %+v", m)
	}
	if n := rec.get("GET /props"); n != 1 {
		t.Errorf("/props read %d times", n)
	}
}

// A router with one model is still a router: its model_path "none" is never
// taken for a file.
func TestDiscoverLlamaRouterOfOne(t *testing.T) {
	gguf := modelFile(t, "qwen3-8b-Q5_K_M.gguf", "router of one")
	s, _ := fakeLlamaRouter(t, []routerEntry{{"qwen3-8b", []string{"--model", gguf, "--ctx-size", "32768"}}})
	// Nothing named: found, and not served.
	cfg := onlyBackends(map[string]string{kindLlama: s.URL})
	bs := discoverOnly(t, cfg)
	golden(t, "discover_llama-router-one", cfg, bs, s.URL)
	m := bs[0].Models[0]
	if m.ID == "" || m.Context != 32768 || m.Quant != "Q5_K_M" || m.Components[0].Name != "qwen3-8b-Q5_K_M.gguf" {
		t.Errorf("model %+v", m)
	}
}

// model_files still names what the router's args can't.
func TestDiscoverLlamaRouterModelFiles(t *testing.T) {
	part1 := modelFile(t, "big-Q4_K_M-00001-of-00002.gguf", "part one")
	part2 := modelFile(t, "big-Q4_K_M-00002-of-00002.gguf", "part two")
	s, _ := fakeLlamaRouter(t, []routerEntry{
		{"big", []string{"--model", part1, "--ctx-size", "16384"}},
		{"split", []string{"--model", part1}},
	})
	cfg := onlyBackends(map[string]string{kindLlama: s.URL})
	cfg.ModelFiles = map[string][]string{"big": {part1, part2}}
	bs := discoverOnly(t, cfg)
	if m := bs[0].Models[0]; m.ID == "" || len(m.Components) != 2 || m.Context != 16384 {
		t.Errorf("named %+v", m)
	}
	if m := bs[0].Models[1]; m.ID != "" || !strings.Contains(m.Why, "split across files") {
		t.Errorf("a split model named by its first part got %+v", m)
	}
}

func TestParseRouterArgs(t *testing.T) {
	for _, c := range []struct {
		args []string
		want routerArgs
	}{
		{[]string{"x", "--model", "a.gguf", "--ctx-size", "4096", "--mmproj", "p.gguf"}, routerArgs{"a.gguf", "p.gguf", 4096}},
		{[]string{"x", "-m", "a.gguf", "-c", "0", "-mm", "p.gguf"}, routerArgs{"a.gguf", "p.gguf", 0}},
		{[]string{"x", "--model=a.gguf", "--ctx-size=2048"}, routerArgs{"a.gguf", "", 2048}},
		{[]string{"x", "--jinja", "--log-colors", "off", "--model"}, routerArgs{}},
	} {
		if got := parseRouterArgs(c.args); got != c.want {
			t.Errorf("%q: %+v, want %+v", c.args, got, c.want)
		}
	}
}

func TestDiscoverOllama(t *testing.T) {
	s, _ := fakeOllama(t)
	// Ollama's name, with its colon, in another case.
	cfg := onlyBackends(map[string]string{kindOllama: s.URL})
	cfg.Serve = []string{"LLAMA3.1:8B"}
	bs := discoverOnly(t, cfg)
	golden(t, "discover_ollama", cfg, bs, s.URL)
	m := bs[0].Models[0]
	if m.Components[0].SHA256 != ollamaBlob || m.Context != 8192 || m.ID == "" {
		t.Errorf("model %+v", m)
	}
	if bs[0].Models[1].ID != "" {
		t.Errorf("a model /api/show doesn't know got an id: %+v", bs[0].Models[1])
	}
}

func TestDiscoverLMStudio(t *testing.T) {
	s, _ := fakeLMStudio(t, true)
	weights := modelFile(t, "qwen2.5-7b-instruct-q4_k_m.gguf", "lm studio weights")
	cfg := onlyBackends(map[string]string{kindLMStudio: s.URL})
	cfg.ModelFiles = map[string][]string{"qwen2.5-7b-instruct": {weights}}
	cfg.Serve = []string{"qwen2.5-7b-instruct-ff78659baab8"} // the id as discover prints it
	bs := discoverOnly(t, cfg)
	golden(t, "discover_lmstudio", cfg, bs, s.URL)

	// An LM Studio without /v1/messages serves nothing, digest or not.
	s2, _ := fakeLMStudio(t, false)
	cfg.Backends[kindLMStudio] = s2.URL
	bs = discoverOnly(t, cfg)
	if m := bs[0].Models[0]; m.Why != "this LM Studio does not answer /v1/messages" {
		t.Errorf("chatless LM Studio: %+v", m)
	}
}

func TestDiscoverImageHost(t *testing.T) {
	s, f := fakeImageHost(t)
	cfg := onlyBackends(map[string]string{kindImage: s.URL})
	cfg.Serve = []string{"MACHINE/qwen-image-2.1-74ac8c3780e4"} // the full id
	bs := discoverOnly(t, cfg)
	golden(t, "discover_image-host", cfg, bs, s.URL)
	m := bs[0].Models[0]
	var comps []string
	for _, d := range imageFiles {
		comps = append(comps, d)
	}
	if want := manifestDigest(comps, imageWorkflow); m.Digest != want || bs[0].ComfyPID != 4242 {
		t.Errorf("digest %s, want %s; comfy pid %d", m.Digest, want, bs[0].ComfyPID)
	}

	// Before the image host has hashed its files, it serves nothing.
	f.mu.Lock()
	f.digests = false
	f.mu.Unlock()
	cfg.Serve = []string{"qwen-image-2.1"}
	bs = discoverOnly(t, cfg)
	golden(t, "discover_image-host_nodigest", cfg, bs, s.URL)
}

func TestDiscoverNothingRunning(t *testing.T) {
	// Every default port, on an address nothing listens on.
	cfg := onlyBackends(map[string]string{kindLlama: "http://127.0.0.1:1", kindImage: "http://127.0.0.1:1"})
	bs := discoverOnly(t, cfg)
	if len(bs) != 2 || bs[0].Up || bs[1].Up || bs[0].Err == "" {
		t.Fatalf("backends %+v", bs)
	}
}

func TestManifestDigest(t *testing.T) {
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	want := sha256Hex([]byte(a + "\n" + b + "\nworkflow -\n"))
	if got := manifestDigest([]string{b, a}, ""); got != want {
		t.Errorf("text: %s, want %s", got, want)
	}
	w := strings.Repeat("c", 64)
	want = sha256Hex([]byte(a + "\n" + b + "\nworkflow " + w + "\n"))
	if got := manifestDigest([]string{a, strings.ToUpper(b)}, w); got != want {
		t.Errorf("image: %s, want %s", got, want)
	}
	if modelID("Qwen2.5-7B-Instruct-Q4_K_M.gguf", want) != "machine/qwen2.5-7b-instruct-q4_k_m-"+want[:12] {
		t.Errorf("id %s", modelID("Qwen2.5-7B-Instruct-Q4_K_M.gguf", want))
	}
}

func TestDigestCacheHashesOnce(t *testing.T) {
	dir := t.TempDir()
	path := modelFile(t, "m.gguf", "first")
	var notes []string
	note := func(s string) { notes = append(notes, s) }
	c := loadDigestCache(filepath.Join(dir, "digests.json"))
	sum, err := c.file(path, note)
	if err != nil || sum != sha256Hex([]byte("first")) {
		t.Fatalf("%s %v", sum, err)
	}
	// Another process, later: read from the cache file, not hashed again.
	c = loadDigestCache(filepath.Join(dir, "digests.json"))
	if sum2, _ := c.file(path, note); sum2 != sum || len(notes) != 1 {
		t.Fatalf("hashed again: %d notes", len(notes))
	}
	// A changed file (its mtime moves) is hashed again.
	os.WriteFile(path, []byte("second"), 0o600)
	os.Chtimes(path, time.Now().Add(time.Minute), time.Now().Add(time.Minute))
	if sum3, _ := c.file(path, note); sum3 != sha256Hex([]byte("second")) || len(notes) != 2 {
		t.Fatalf("changed file: %s, %d notes", sum3, len(notes))
	}
}
