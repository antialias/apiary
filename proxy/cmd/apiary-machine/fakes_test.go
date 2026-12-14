package main

// Fakes for the tests: a backend of each kind, ComfyUI's port, Scry behind
// the proxy's device relay (with Scry's rotation and its 120 s grace for a
// replaced credential), and the proxy's attach and state doors.

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type hits struct {
	mu sync.Mutex
	m  map[string]int
}

func (h *hits) add(k string) {
	h.mu.Lock()
	if h.m == nil {
		h.m = map[string]int{}
	}
	h.m[k]++
	h.mu.Unlock()
}

func (h *hits) get(k string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.m[k]
}

func (h *hits) total() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, v := range h.m {
		n += v
	}
	return n
}

func writeJSONReply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// recorder is a backend's record of what reached it.
type recorder struct {
	hits
	mu     sync.Mutex
	bodies map[string][]byte
	header map[string]http.Header
}

func (r *recorder) note(req *http.Request) []byte {
	body, _ := io.ReadAll(req.Body)
	r.add(req.Method + " " + req.URL.Path)
	r.mu.Lock()
	if r.bodies == nil {
		r.bodies, r.header = map[string][]byte{}, map[string]http.Header{}
	}
	r.bodies[req.Method+" "+req.URL.Path] = body
	r.header[req.Method+" "+req.URL.Path] = req.Header.Clone()
	r.mu.Unlock()
	return body
}

func (r *recorder) body(k string) []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.bodies[k]
}

func (r *recorder) hdr(k string) http.Header {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.header[k]
}

func serve(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s
}

// modelFile writes a file of the given bytes, named name, in a temp folder.
func modelFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

const chatReply = `{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"text","text":"hi"}],"usage":{"input_tokens":3,"output_tokens":1}}`

// fakeLlama is llama-server: /models, /props, /v1/messages, and /slots,
// which must never be reached through the connector.
func fakeLlama(t *testing.T, modelPath string) (*httptest.Server, *recorder) {
	rec := &recorder{}
	s := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := rec.note(r)
		switch r.Method + " " + r.URL.Path {
		case "GET /models":
			writeJSONReply(w, 200, map[string]any{"object": "list", "data": []map[string]any{{"id": filepath.Base(modelPath), "object": "model"}}})
		case "GET /props":
			writeJSONReply(w, 200, map[string]any{"model_path": modelPath, "total_slots": 1,
				"default_generation_settings": map[string]any{"n_ctx": 32768}})
		case "POST /v1/messages":
			if len(body) <= 2 {
				writeJSONReply(w, 400, map[string]any{"error": "bad body"})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Set-Cookie", "backend=1")
			io.WriteString(w, chatReply)
		case "GET /slots":
			writeJSONReply(w, 200, []any{map[string]any{"id": 0, "prompt": "someone else's prompt"}})
		default:
			http.NotFound(w, r)
		}
	}))
	return s, rec
}

// routerEntry is one model of a llama-server in router mode: its id and the
// command line the router starts its server with (status.args).
type routerEntry struct {
	id   string
	args []string
}

// fakeLlamaRouter is llama-server in router mode, in the shapes llama.cpp
// b12110 gives: /props says role router and model_path "none"; /models lists
// each preset with its status and args, the options in their long form.
func fakeLlamaRouter(t *testing.T, entries []routerEntry) (*httptest.Server, *recorder) {
	rec := &recorder{}
	s := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := rec.note(r)
		switch r.Method + " " + r.URL.Path {
		case "GET /models":
			var data []map[string]any
			for i, e := range entries {
				args := append([]string{`C:\llama.cpp\llama-server.exe`, "--host", "127.0.0.1", "--port", fmt.Sprint(51000 + i), "--alias", e.id}, e.args...)
				data = append(data, map[string]any{"id": e.id, "aliases": []string{}, "tags": []string{}, "object": "model",
					"owned_by": "llamacpp", "created": 1796938397, "source": "preset", "can_remove": false,
					"architecture": map[string]any{"input_modalities": []string{"text"}, "output_modalities": []string{"text"}},
					"status":       map[string]any{"value": "unloaded", "args": args}})
			}
			writeJSONReply(w, 200, map[string]any{"object": "list", "data": data})
		case "GET /props":
			writeJSONReply(w, 200, map[string]any{"role": "router", "max_instances": 1, "models_autoload": true,
				"model_alias": "llama-server", "model_path": "none",
				"default_generation_settings": map[string]any{"params": nil, "n_ctx": 0}, "build_info": "b12110-cd959bae9"})
		case "POST /v1/messages":
			if len(body) <= 2 {
				writeJSONReply(w, 400, map[string]any{"error": map[string]any{"code": 400, "message": "model name is missing from the request", "type": "invalid_request_error"}})
				return
			}
			io.WriteString(w, chatReply)
		default:
			http.NotFound(w, r)
		}
	}))
	return s, rec
}

const ollamaBlob = "4c2d9cbd4f5e1fdb7a8b0f13a3e05c8aa1b74b38b8c0d3a1e2f4a6b8c0d2e4f6"

func fakeOllama(t *testing.T) (*httptest.Server, *recorder) {
	rec := &recorder{}
	s := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := rec.note(r)
		switch r.Method + " " + r.URL.Path {
		case "GET /api/tags":
			writeJSONReply(w, 200, map[string]any{"models": []map[string]any{
				{"name": "llama3.1:8b", "model": "llama3.1:8b", "details": map[string]any{"quantization_level": "Q4_K_M"}},
				{"name": "gone:latest", "model": "gone:latest"},
			}})
		case "POST /api/show":
			var q struct{ Model string }
			json.Unmarshal(body, &q)
			if q.Model != "llama3.1:8b" {
				writeJSONReply(w, 404, map[string]any{"error": "model not found"})
				return
			}
			writeJSONReply(w, 200, map[string]any{
				"modelfile":  "# Modelfile\nFROM /usr/share/ollama/.ollama/models/blobs/sha256-" + ollamaBlob + "\nTEMPLATE {{ .Prompt }}\n",
				"parameters": "num_ctx                        8192\nstop                           \"<|eot_id|>\"",
				"details":    map[string]any{"quantization_level": "Q4_K_M"},
			})
		case "POST /v1/messages":
			if len(body) <= 2 {
				writeJSONReply(w, 400, map[string]any{"type": "error", "error": map[string]any{"message": "model is required"}})
				return
			}
			io.WriteString(w, chatReply)
		default:
			http.NotFound(w, r)
		}
	}))
	return s, rec
}

// fakeLMStudio is LM Studio; chat says whether it answers /v1/messages (an
// LM Studio that doesn't says "Unexpected endpoint" with a 200).
func fakeLMStudio(t *testing.T, chat bool) (*httptest.Server, *recorder) {
	rec := &recorder{}
	s := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.note(r)
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v0/models":
			writeJSONReply(w, 200, map[string]any{"object": "list", "data": []map[string]any{
				{"id": "qwen2.5-7b-instruct", "type": "llm", "quantization": "Q4_K_M", "loaded_context_length": 4096, "state": "loaded"},
				{"id": "text-embedding-nomic-embed-text-v1.5", "type": "embeddings"},
				{"id": "gemma-3-4b-it", "type": "vlm", "quantization": "Q8_0", "state": "not-loaded"},
			}})
		case "GET /v1/models":
			writeJSONReply(w, 200, map[string]any{"data": []map[string]any{{"id": "qwen2.5-7b-instruct"}}})
		case "POST /v1/messages":
			if !chat {
				writeJSONReply(w, 200, map[string]any{"error": "Unexpected endpoint or method. (POST /v1/messages)"})
				return
			}
			writeJSONReply(w, 400, map[string]any{"error": "model is required"})
		default:
			http.NotFound(w, r)
		}
	}))
	return s, rec
}

var (
	imageFiles = map[string]string{
		"qwen_image_2.1_int8_convrot.safetensors": sha256Hex([]byte("unet")),
		"qwen3vl_8b_int8_convrot.safetensors":     sha256Hex([]byte("clip")),
		"qwen_image_2.1_vae_bf16.safetensors":     sha256Hex([]byte("vae")),
	}
	imageWorkflow = sha256Hex([]byte("workflow"))
	imagePNG      = []byte("\x89PNG\r\n\x1a\nnot really a picture")
)

// fakeImageHost is the image host's job API, with
// /admin, which must never be reached through the connector.
type fakeImage struct {
	*recorder
	mu      sync.Mutex
	busy    *string
	digests bool
	polls   int
	// createStatus, when set, is the answer to a create.
	createStatus int
	// unloadStatus, when set, is the answer to POST /unload (an older host's 404).
	unloadStatus int
}

func fakeImageHost(t *testing.T) (*httptest.Server, *fakeImage) {
	f := &fakeImage{recorder: &recorder{}, digests: true}
	s := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.note(r)
		f.mu.Lock()
		defer f.mu.Unlock()
		switch {
		case r.Method == "GET" && r.URL.Path == "/health":
			h := map[string]any{"ok": true, "problem": nil, "busy": f.busy, "host": "fake", "backend": "comfyui",
				"model": "qwen-image-2.1", "loaded": false, "queue": 0,
				"card": map[string]any{"comfyui_pid": 4242, "others_mb": 100},
				"accepts": map[string]any{"sizes": map[string]any{"min_side": 256, "max_side": 2048, "max_pixels": 4194304, "multiple": 32},
					"references": 10, "mask": false, "background": []string{"auto", "opaque"}, "output_format": []string{"png"},
					"quality": []string{"auto", "low", "medium", "high"}},
				"digests": nil}
			if f.digests {
				h["digests"] = map[string]any{"files": imageFiles, "workflow": imageWorkflow}
			}
			writeJSONReply(w, 200, h)
		case r.Method == "POST" && (r.URL.Path == "/v1/tasks/generations" || r.URL.Path == "/v1/tasks/edits"):
			if f.createStatus != 0 {
				w.WriteHeader(f.createStatus)
				w.Write([]byte(`{"error":"no"}`))
				return
			}
			writeJSONReply(w, 200, map[string]any{"id": "6f1c0d2e-task", "status": "PENDING", "position": 1})
		case r.Method == "GET" && r.URL.Path == "/v1/tasks/6f1c0d2e-task":
			f.polls++
			if f.polls == 1 {
				writeJSONReply(w, 200, map[string]any{"id": "6f1c0d2e-task", "status": "RUNNING", "phase": "sampling", "step": 3, "steps": 25})
				return
			}
			writeJSONReply(w, 200, map[string]any{"id": "6f1c0d2e-task", "status": "SUCCEEDED",
				"output": []string{"/v1/tasks/6f1c0d2e-task/output"},
				"result": map[string]any{"seed": 7, "timings": map[string]any{"queue_s": 0.1, "load_s": 2.0, "run_s": 61.25}}})
		case r.Method == "GET" && r.URL.Path == "/v1/tasks/6f1c0d2e-task/output":
			w.Header().Set("Content-Type", "image/png")
			w.Write(imagePNG)
		case r.Method == "POST" && r.URL.Path == "/unload":
			if f.unloadStatus != 0 {
				http.Error(w, "no", f.unloadStatus)
				return
			}
			writeJSONReply(w, 200, map[string]any{"unloaded": true, "loaded": false, "why": nil})
		case r.URL.Path == "/admin":
			writeJSONReply(w, 200, map[string]any{"secret": "admin"})
		default:
			http.NotFound(w, r)
		}
	}))
	return s, f
}

// fakeComfyUI is ComfyUI's port: it counts every connection made to it.
func fakeComfyUI(t *testing.T) (*httptest.Server, *hits) {
	conns := &hits{}
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSONReply(w, 200, map[string]any{"prompt_id": "x"})
	}))
	s.Config.ConnState = func(c net.Conn, st http.ConnState) {
		if st == http.StateNew {
			conns.add("conn")
		}
	}
	s.Start()
	t.Cleanup(s.Close)
	return s, conns
}

// ---- Scry behind the relay ----

func randomCred() string {
	var b [16]byte
	rand.Read(b[:])
	return "scry_rt_" + hex.EncodeToString(b[:])
}

func fakeToken(claims map[string]any) string {
	h, _ := json.Marshal(map[string]string{"alg": "EdDSA", "typ": "JWT", "kid": "0123456789abcdef"})
	p, _ := json.Marshal(claims)
	return base64.RawURLEncoding.EncodeToString(h) + "." + base64.RawURLEncoding.EncodeToString(p) + "." + base64.RawURLEncoding.EncodeToString([]byte("sig"))
}

// fakeScry keeps one device's refresh chain the way Scry does: rotation on
// every use, a replaced credential answered inside 120 s and revoking the
// device after it.
type fakeScry struct {
	mu        sync.Mutex
	device    string
	live      string
	rotated   map[string]time.Time
	revoked   bool
	refreshes int // refresh requests that reached Scry
	rotations int
	delay     time.Duration // before answering a refresh
	drop      int           // the next N refreshes are done, and their answers lost
	kind      string
	now       func() time.Time
	// the device flow
	starts       []map[string]any
	waits        int
	approveAfter int
}

func newFakeScry() *fakeScry {
	return &fakeScry{device: "dev_abcdefghijklmnopqrstuvwxyz", live: randomCred(), rotated: map[string]time.Time{},
		kind: "machine", now: time.Now}
}

func (s *fakeScry) token() (string, int64) {
	exp := s.now().Add(24 * time.Hour).Unix()
	c := map[string]any{"iss": "scry", "aud": "claude-switch-proxy", "sub": s.device, "name": "desktop",
		"usr": "usr_abcdefghijklmnopqrstuvwxyz", "mem": "ten_abcdefghijklmnopqrstuvwxyz",
		"iat": s.now().Unix(), "exp": exp, "jti": randomCred()}
	if s.kind != "" {
		c["kind"] = s.kind
	}
	return fakeToken(c), exp
}

// credential is a credential.json for the live credential.
func (s *fakeScry) credential(accessExp time.Time) Credential {
	s.mu.Lock()
	defer s.mu.Unlock()
	tok, _ := s.token()
	return Credential{DeviceID: s.device, Name: "desktop", Tenant: "ten_abcdefghijklmnopqrstuvwxyz", Kind: "machine",
		Refresh: s.live, RefreshExp: s.now().Add(30 * 24 * time.Hour).Unix(), Access: tok, AccessExp: accessExp.Unix(),
		RefreshedAt: s.now().Add(-time.Hour).Unix()}
}

func (s *fakeScry) stats() (refreshes, rotations int, revoked bool, live string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.refreshes, s.rotations, s.revoked, s.live
}

func (s *fakeScry) rotate() {
	s.rotated[s.live] = s.now()
	s.live = randomCred()
	s.rotations++
}

func (s *fakeScry) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var q map[string]any
	if json.Unmarshal(body, &q) != nil {
		writeJSONReply(w, 400, map[string]string{"error": "bad_request"})
		return
	}
	switch r.URL.Path {
	case "/_switch/device/start":
		s.mu.Lock()
		s.starts = append(s.starts, q)
		s.mu.Unlock()
		writeJSONReply(w, 200, map[string]any{"device_code": "dc_secret", "user_code": "ABCD2345",
			"verification_uri": "https://apiary.wtf/devices", "expires_in": 600})
	case "/_switch/device/wait":
		s.mu.Lock()
		s.waits++
		if s.waits <= s.approveAfter {
			s.mu.Unlock()
			writeJSONReply(w, 200, map[string]string{"status": "pending"})
			return
		}
		tok, exp := s.token()
		reply := map[string]any{"status": "approved", "device_id": s.device, "name": "desktop", "access": tok,
			"access_exp": exp, "refresh": s.live, "refresh_exp": s.now().Add(30 * 24 * time.Hour).Unix()}
		s.mu.Unlock()
		writeJSONReply(w, 200, reply)
	case "/_switch/device/refresh":
		cred, _ := q["refresh"].(string)
		s.mu.Lock()
		s.refreshes++
		var reply map[string]any
		switch at, wasRotated := s.rotated[cred]; {
		case s.revoked:
			reply = map[string]any{"status": "revoked"}
		case cred == s.live:
			s.rotate()
		case wasRotated && s.now().Sub(at) > refreshGrace:
			s.revoked = true
			reply = map[string]any{"status": "revoked"}
		case wasRotated:
			s.rotate() // inside the grace: the chain's live credential rotates
		default:
			reply = map[string]any{"status": "invalid"}
		}
		if reply == nil {
			tok, exp := s.token()
			reply = map[string]any{"status": "ok", "device_id": s.device, "access": tok, "access_exp": exp,
				"refresh": s.live, "refresh_exp": s.now().Add(30 * 24 * time.Hour).Unix()}
		}
		delay, drop := s.delay, s.drop > 0
		if drop {
			s.drop--
		}
		s.mu.Unlock()
		time.Sleep(delay)
		if drop {
			// Done at Scry, and the answer never arrives.
			c, _, _ := w.(http.Hijacker).Hijack()
			c.Close()
			return
		}
		writeJSONReply(w, 200, reply)
	default:
		http.NotFound(w, r)
	}
}

// ---- the proxy's machine doors ----

// fakeProxy is the proxy's side of the README's contract: the device relay (to fakeScry),
// the attach door and the state door.
type fakeProxy struct {
	*httptest.Server
	scry *fakeScry

	mu       sync.Mutex
	mode     int // the attach's answer: 101, or a status
	attaches []time.Time
	auth     []string
	upgrades []string
	conns    chan net.Conn
	states   []stateBody
	stateRaw [][]byte
	offered  bool
	// closeAfter hangs up each connection as soon as it is upgraded.
	closeAfter bool
	// keepFirst, when set, keeps that many connections and hangs up on
	// every later one as soon as it is upgraded.
	keepFirst, kept int
}

func newFakeProxy(t *testing.T) *fakeProxy {
	p := &fakeProxy{scry: newFakeScry(), mode: 404, conns: make(chan net.Conn, 64)}
	p.Server = serve(t, p)
	t.Cleanup(func() {
		for {
			select {
			case c := <-p.conns:
				c.Close()
			default:
				return
			}
		}
	})
	return p
}

func (p *fakeProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case strings.HasPrefix(r.URL.Path, "/_switch/device/"):
		p.scry.ServeHTTP(w, r)
	case r.URL.Path == "/_switch/machine/attach" && r.Method == "POST":
		p.mu.Lock()
		p.attaches = append(p.attaches, time.Now())
		p.auth = append(p.auth, r.Header.Get("Authorization"))
		p.upgrades = append(p.upgrades, r.Header.Get("Upgrade")+"|"+r.Header.Get("Connection"))
		mode := p.mode
		p.mu.Unlock()
		if mode != 101 {
			writeJSONReply(w, mode, map[string]string{"error": "not_found"})
			return
		}
		c, brw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: apiary-machine/1\r\nConnection: Upgrade\r\n\r\n")
		brw.Flush()
		p.mu.Lock()
		closeAfter := p.closeAfter
		p.mu.Unlock()
		if closeAfter {
			c.Close()
			return
		}
		p.mu.Lock()
		kf := p.keepFirst
		p.kept++
		k := p.kept
		p.mu.Unlock()
		if kf > 0 && k > kf {
			c.Close()
			return
		}
		p.conns <- c
	case r.URL.Path == "/_switch/machine/state" && r.Method == "POST":
		body, _ := io.ReadAll(r.Body)
		var st stateBody
		json.Unmarshal(body, &st)
		p.mu.Lock()
		p.states = append(p.states, st)
		p.stateRaw = append(p.stateRaw, body)
		p.auth = append(p.auth, r.Header.Get("Authorization"))
		offered := p.offered
		p.mu.Unlock()
		writeJSONReply(w, 200, map[string]any{"ok": true, "offered": offered})
	default:
		http.NotFound(w, r)
	}
}

func (p *fakeProxy) attachCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.attaches)
}

func (p *fakeProxy) stateCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.states)
}

func (p *fakeProxy) lastState() stateBody {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.states[len(p.states)-1]
}

// roundTrip sends one request down an attached connection, as the proxy's
// transport does, and reads the reply with its trailer.
func roundTrip(c net.Conn, br *bufio.Reader, req *http.Request) (*http.Response, []byte, error) {
	if err := req.Write(c); err != nil {
		return nil, nil, err
	}
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		return nil, nil, err
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, body, err
}

func waitFor(t *testing.T, what string, within time.Duration, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// home makes a state folder with a config and, if cred is given, a
// credential and a receipt key.
func home(t *testing.T, cfg Config, cred *Credential) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("APIARY_MACHINE_HOME", dir)
	if err := saveConfig(dir, cfg); err != nil {
		t.Fatal(err)
	}
	if cred != nil {
		if err := writeJSON(credPath(dir), *cred); err != nil {
			t.Fatal(err)
		}
		if err := newReceiptKey(dir); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// serving is cfg with these names on its serve list.
func serving(cfg Config, names ...string) Config {
	cfg.Serve = names
	return cfg
}

// onlyBackends is a config with just these kinds on, at these URLs.
func onlyBackends(urls map[string]string) Config {
	c := Config{Backends: map[string]string{}}
	for _, k := range backendKinds {
		if u, ok := urls[k]; ok {
			c.Backends[k] = u
		} else {
			c.Backends[k] = "off"
		}
	}
	return c
}

func noGPU() smi {
	return smi{run: func(context.Context, ...string) (string, error) { return "", fmt.Errorf("no nvidia-smi") }}
}

func httpHandlerStatus(status int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSONReply(w, status, map[string]string{"error": http.StatusText(status)})
	})
}
