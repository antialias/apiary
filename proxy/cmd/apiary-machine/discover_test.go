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
func golden(t *testing.T, name string, backends []*Backend, urls ...string) {
	t.Helper()
	var buf bytes.Buffer
	printDiscovery(&buf, backends)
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
	bs := discoverOnly(t, onlyBackends(map[string]string{kindLlama: s.URL}))
	golden(t, "discover_llama-server", bs, s.URL)
	m := bs[0].Models[0]
	if want := manifestDigest([]string{sha256Hex([]byte("GGUF fake weights"))}, ""); m.Digest != want {
		t.Errorf("digest %s, want %s", m.Digest, want)
	}
	if m.Context != 32768 || m.Quant != "Q4_K_M" || !bs[0].Chat {
		t.Errorf("model %+v, chat %v", m, bs[0].Chat)
	}
}

func TestDiscoverOllama(t *testing.T) {
	s, _ := fakeOllama(t)
	bs := discoverOnly(t, onlyBackends(map[string]string{kindOllama: s.URL}))
	golden(t, "discover_ollama", bs, s.URL)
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
	bs := discoverOnly(t, cfg)
	golden(t, "discover_lmstudio", bs, s.URL)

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
	bs := discoverOnly(t, onlyBackends(map[string]string{kindImage: s.URL}))
	golden(t, "discover_image-host", bs, s.URL)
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
	bs = discoverOnly(t, onlyBackends(map[string]string{kindImage: s.URL}))
	golden(t, "discover_image-host_nodigest", bs, s.URL)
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
