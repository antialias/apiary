package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// The state body as this connector posts it, from the fakes' image host and
// llama router, kept in testdata/state_body.golden. The proxy's test posts
// that file to its state door (TestMachineStateIsTheConnectorsOwn), so a
// field added here is seen there before a release carries it.
func TestStateBodyGolden(t *testing.T) {
	image, _ := fakeImageHost(t)
	big := modelFile(t, "gemma-3-12b-it-Q4_K_M.gguf", "router weights 12b")
	small := modelFile(t, "gemma-3-4b-it-Q8_0.gguf", "router weights 4b")
	proj := modelFile(t, "mmproj-gemma-3-4b-it-F16.gguf", "router projector")
	llama, _ := fakeLlamaRouter(t, []routerEntry{
		{"gemma-3-12b-it", []string{"--ctx-size", "65536", "--model", big}},
		{"gemma-3-4b-vision", []string{"--ctx-size", "32768", "--model", small, "--mmproj", proj}},
		{"from-the-hub", []string{"--hf-repo", "example/model-GGUF:Q4_K_M"}},
	})
	bs := discoverOnly(t, serving(onlyBackends(map[string]string{kindImage: image.URL, kindLlama: llama.URL}),
		"qwen-image-2.1", "gemma-3-12b-it", "gemma-3-4b-vision", "from-the-hub"))
	// declarationLocked's rule: a model with no id is not declared.
	var models []*Model
	for _, b := range bs {
		if !b.Up {
			continue
		}
		for _, m := range b.Models {
			if m.declared() {
				models = append(models, m)
			}
		}
	}
	if len(models) != 3 {
		t.Fatalf("declared %d models, want 3", len(models))
	}
	// A fixed key: the golden must not change from run to run.
	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))
	st := stateBody{
		Declaration: Declaration{
			Name: "golden", Version: version, Platform: "linux/amd64", Slots: 2,
			ReceiptKey: publicKeyText(priv),
			Hardware:   Hardware{OS: "linux", Arch: "amd64", GPUs: []GPU{{Name: "NVIDIA GeForce RTX 4090", MemoryMB: 24564, Driver: "560.35.03"}}},
			Models:     models,
		},
		Busy: false, Held: map[string]string{models[1].ID: "card"}, InFlight: 1,
	}
	got, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	path := filepath.Join("testdata", "state_body.golden")
	if *update {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test -update once)", err)
	}
	if string(got) != string(want) {
		t.Errorf("the state body differs from %s:\n--- got\n%s--- want\n%s", path, got, want)
	}
}
