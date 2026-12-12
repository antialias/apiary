package main

// Discovery: which backends answer on this machine's loopback, what models
// they serve, and each model's identity.
//
// A model's identity is its manifest digest: sha256 over its component
// digests, sorted, and its workflow's. Exactly, as lowercase hex lines:
//
//	sha256( <component digest> "\n" ... (sorted)  "workflow " <workflow digest or "-"> "\n" )
//
// Its model id is machine/<label>-<first 12 hex of the digest>; the label is
// the backend's name for the model, a label only. A model whose files can't
// be named or read has no digest and serves nothing.
//
// Discovery's own reads (llama-server's /props, Ollama's /api/show, the chat
// probes) are the connector's: none of them is on any allow-list, so none
// can be asked for through the proxy.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Component is one file of a model, by name, with its sha256.
type Component struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
}

// Model is one model a backend serves, as the declaration carries it.
type Model struct {
	ID         string          `json:"id,omitempty"` // machine/<label>-<12 hex>; empty: serves nothing
	Name       string          `json:"name"`         // the backend's name for it
	Kind       string          `json:"kind"`         // chat | image
	Backend    string          `json:"backend"`      // the backend's kind
	Digest     string          `json:"digest,omitempty"`
	Components []Component     `json:"components,omitempty"`
	Workflow   string          `json:"workflow,omitempty"`
	Quant      string          `json:"quant,omitempty"`
	Context    int             `json:"context,omitempty"`
	Accepts    json.RawMessage `json:"accepts,omitempty"`
	Why        string          `json:"serves_nothing,omitempty"` // why it serves nothing
	Serving    bool            `json:"-"`                        // the member's serve list names it
}

// declared says whether the model is declared, so forwarded to and held:
// it has an id and the member's serve list names it.
func (m *Model) declared() bool { return m.ID != "" && m.Why == "" && m.Serving }

// Backend is one backend as discovery found it.
type Backend struct {
	Kind   string
	URL    string
	Up     bool
	Err    string
	Chat   bool // answers POST /v1/messages
	Models []*Model
	// The image host's /health.
	OK       bool
	Problem  string
	Busy     string
	ComfyPID int
}

// Discoverer finds backends and models. Its client never goes through a proxy
// from the environment: every backend is on loopback.
type Discoverer struct {
	cfg    Config
	client *http.Client
	cache  *digestCache
	note   func(string)
}

func newDiscoverer(dir string, cfg Config, note func(string)) *Discoverer {
	if note == nil {
		note = func(string) {}
	}
	return &Discoverer{
		cfg: cfg,
		client: &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		cache: loadDigestCache(filepath.Join(dir, "digests.json")),
		note:  note,
	}
}

func (d *Discoverer) Discover(ctx context.Context) []*Backend {
	var out []*Backend
	for _, a := range d.cfg.backends() {
		b := &Backend{Kind: a.Kind, URL: a.URL}
		if err := checkLoopback(a.URL); err != nil {
			b.Err = err.Error()
			out = append(out, b)
			continue
		}
		var err error
		switch a.Kind {
		case kindImage:
			err = d.imageHost(ctx, b)
		case kindLlama:
			err = d.llama(ctx, b)
		case kindOllama:
			err = d.ollama(ctx, b)
		case kindLMStudio:
			err = d.lmstudio(ctx, b)
		}
		if err != nil {
			b.Up, b.Err = false, err.Error()
		}
		for _, m := range b.Models {
			m.Backend = b.Kind
			d.identify(m)
			m.Serving = d.cfg.serves(m)
		}
		out = append(out, b)
	}
	return out
}

// identify gives a model its digest and id, or says why it serves nothing.
func (d *Discoverer) identify(m *Model) {
	if m.Why != "" {
		return
	}
	if len(m.Components) == 0 {
		m.Why = "no digest"
		return
	}
	digests := make([]string, len(m.Components))
	for i, c := range m.Components {
		digests[i] = c.SHA256
	}
	m.Digest = manifestDigest(digests, m.Workflow)
	m.ID = modelID(m.Name, m.Digest)
}

func manifestDigest(components []string, workflow string) string {
	sorted := make([]string, len(components))
	for i, c := range components {
		sorted[i] = strings.ToLower(c)
	}
	sort.Strings(sorted)
	h := sha256.New()
	for _, c := range sorted {
		io.WriteString(h, c+"\n")
	}
	if workflow == "" {
		workflow = "-"
	}
	io.WriteString(h, "workflow "+strings.ToLower(workflow)+"\n")
	return hex.EncodeToString(h.Sum(nil))
}

var labelBad = regexp.MustCompile(`[^a-z0-9._-]+`)

// label is a model's name as an id's first part.
func label(name string) string {
	s := strings.ToLower(name)
	if i := strings.LastIndexAny(s, `/\`); i >= 0 {
		s = s[i+1:]
	}
	s = strings.TrimSuffix(s, ".gguf")
	s = labelBad.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-._")
	if len(s) > 48 {
		s = strings.Trim(s[:48], "-._")
	}
	if s == "" {
		s = "model"
	}
	return s
}

func modelID(name, digest string) string {
	return "machine/" + label(name) + "-" + digest[:12]
}

var quantRe = regexp.MustCompile(`(?i)^(I?Q[0-9](_[A-Z0-9]+)*|BF16|F16|F32|FP16|FP8|MXFP4)$`)

// quantOf reads a quantisation from a GGUF file's name ("Qwen3-8B-Q4_K_M.gguf"):
// a label, like the name.
func quantOf(name string) string {
	base := name
	if i := strings.LastIndexAny(base, `/\`); i >= 0 {
		base = base[i+1:]
	}
	for _, tok := range strings.FieldsFunc(base, func(r rune) bool { return r == '-' || r == '.' }) {
		if quantRe.MatchString(tok) {
			return strings.ToUpper(tok)
		}
	}
	return ""
}

// ---- reads ----

func (d *Discoverer) getJSON(ctx context.Context, url string, v any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	return d.do(req, v)
}

func (d *Discoverer) postJSON(ctx context.Context, url string, body any, v any) (int, error) {
	data, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	return d.do(req, v)
}

func (d *Discoverer) do(req *http.Request, v any) (int, error) {
	resp, err := d.client.Do(req)
	if err != nil {
		return 0, errors.New("no answer")
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return resp.StatusCode, errors.New("answer cut off")
	}
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, fmt.Errorf("%s %s answered HTTP %d", req.Method, req.URL.Path, resp.StatusCode)
	}
	if v != nil {
		if err := json.Unmarshal(data, v); err != nil {
			return resp.StatusCode, fmt.Errorf("%s %s did not answer JSON", req.Method, req.URL.Path)
		}
	}
	return resp.StatusCode, nil
}

// answersMessages says whether a backend serves POST /v1/messages, by asking
// with an empty body: a refusal of the body means the route is there; a 404,
// a 405, or LM Studio's "Unexpected endpoint" means it is not.
func (d *Discoverer) answersMessages(ctx context.Context, base string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/messages", strings.NewReader("{}"))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	switch resp.StatusCode {
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return false
	}
	return !bytes.Contains(data, []byte("Unexpected endpoint"))
}

// filesFor are the model's files as the member named them in config, if so.
func (d *Discoverer) filesFor(name string) ([]Component, bool, error) {
	paths, ok := d.cfg.ModelFiles[name]
	if !ok {
		return nil, false, nil
	}
	comps, err := d.hashFiles(paths)
	return comps, true, err
}

func (d *Discoverer) hashFiles(paths []string) ([]Component, error) {
	var out []Component
	for _, p := range paths {
		sum, err := d.cache.file(p, d.note)
		if err != nil {
			return nil, err
		}
		out = append(out, Component{Name: filepath.Base(p), SHA256: sum})
	}
	return out, nil
}

// ---- the image host ----

type imageHealth struct {
	OK      bool            `json:"ok"`
	Problem *string         `json:"problem"`
	Busy    *string         `json:"busy"`
	Model   string          `json:"model"`
	Accepts json.RawMessage `json:"accepts"`
	Card    *struct {
		ComfyPID int `json:"comfyui_pid"`
	} `json:"card"`
	Digests *struct {
		Files    map[string]string `json:"files"`
		Workflow string            `json:"workflow"`
	} `json:"digests"`
}

func (d *Discoverer) readImageHealth(ctx context.Context, b *Backend) (imageHealth, error) {
	var h imageHealth
	if _, err := d.getJSON(ctx, b.URL+"/health", &h); err != nil {
		return h, err
	}
	b.Up, b.OK = true, h.OK
	if h.Problem != nil {
		b.Problem = *h.Problem
	}
	if h.Busy != nil {
		b.Busy = *h.Busy
	}
	if h.Card != nil {
		b.ComfyPID = h.Card.ComfyPID
	}
	return h, nil
}

func (d *Discoverer) imageHost(ctx context.Context, b *Backend) error {
	h, err := d.readImageHealth(ctx, b)
	if err != nil {
		return err
	}
	if h.Model == "" {
		return errors.New("/health names no model")
	}
	m := &Model{Name: h.Model, Kind: "image", Accepts: h.Accepts}
	if h.Digests == nil {
		m.Why = "no digest (the image host has not hashed its files, or can't find them)"
	} else {
		for _, name := range sortedKeys(h.Digests.Files) {
			m.Components = append(m.Components, Component{Name: name, SHA256: h.Digests.Files[name]})
		}
		m.Workflow = h.Digests.Workflow
		if !isHex64(m.Workflow) {
			m.Why = "no digest (the image host's workflow digest is malformed)"
		}
		for _, c := range m.Components {
			if !isHex64(c.SHA256) {
				m.Why = "no digest (the image host's file digests are malformed)"
			}
		}
	}
	b.Models = []*Model{m}
	return nil
}

var hex64 = regexp.MustCompile(`^[0-9a-f]{64}$`)

func isHex64(s string) bool { return hex64.MatchString(s) }

// ---- llama-server ----

// llamaModels is llama-server's GET /models. In router mode each entry's
// status.args is the command line the router starts that model's own server
// with (llama.cpp tools/server/server-models.cpp; common_preset::to_args, which
// writes each option by its long form and its value as the next argument).
type llamaModels struct {
	Data []struct {
		ID     string `json:"id"`
		Status *struct {
			Args []string `json:"args"`
		} `json:"status"`
	} `json:"data"`
	Models []struct {
		Name  string `json:"name"`
		Model string `json:"model"`
	} `json:"models"`
}

func (d *Discoverer) llama(ctx context.Context, b *Backend) error {
	var list llamaModels
	if _, err := d.getJSON(ctx, b.URL+"/models", &list); err != nil {
		return err
	}
	b.Up, b.Chat = true, true
	var props struct {
		Role      string `json:"role"`
		ModelPath string `json:"model_path"`
		Settings  struct {
			NCtx int `json:"n_ctx"`
		} `json:"default_generation_settings"`
	}
	if _, err := d.getJSON(ctx, b.URL+"/props", &props); err != nil {
		props.Role, props.ModelPath = "", ""
	}
	if props.Role == "router" {
		d.llamaRouter(b, list)
		return nil
	}
	var names []string
	for _, m := range list.Data {
		names = append(names, m.ID)
	}
	if len(names) == 0 {
		for _, m := range list.Models {
			n := m.Model
			if n == "" {
				n = m.Name
			}
			names = append(names, n)
		}
	}
	// One model's server names its file; a router (above) says "none".
	if len(names) != 1 || props.ModelPath == "none" {
		props.ModelPath = ""
	}
	for _, n := range names {
		m := &Model{Name: n, Kind: "chat"}
		comps, named, err := d.filesFor(n)
		switch {
		case err != nil:
			m.Why = "no digest (" + err.Error() + ")"
		case named:
			m.Components = comps
		case props.ModelPath != "":
			if comps, err := d.hashFiles([]string{props.ModelPath}); err != nil {
				m.Why = "no digest (" + err.Error() + ")"
			} else {
				m.Components = comps
			}
		default:
			m.Why = "no digest (llama-server names no model file for it; name it with 'apiary-machine config --model-file')"
		}
		m.Quant = quantOf(props.ModelPath)
		if m.Quant == "" {
			m.Quant = quantOf(n)
		}
		if len(names) == 1 {
			m.Context = props.Settings.NCtx
		}
		b.Models = append(b.Models, m)
	}
	return nil
}

// routerArgs is what a router's model entry says of its files and context.
type routerArgs struct {
	model, mmproj string
	ctx           int
}

// parseRouterArgs reads --model/-m, --mmproj/-mm and --ctx-size/-c from a
// router model's command line, as "--flag value" or "--flag=value".
func parseRouterArgs(args []string) routerArgs {
	var out routerArgs
	for i := 0; i < len(args); i++ {
		flag, val, hasVal := strings.Cut(args[i], "=")
		if !hasVal {
			if i+1 >= len(args) {
				break
			}
			val = args[i+1]
		}
		taken := true
		switch flag {
		case "-m", "--model":
			out.model = val
		case "-mm", "--mmproj":
			out.mmproj = val
		case "-c", "--ctx-size":
			if n, err := strconv.Atoi(val); err == nil {
				out.ctx = n
			}
		default:
			taken = false
		}
		if taken && !hasVal {
			i++
		}
	}
	return out
}

// splitGGUF matches a shard of a GGUF split across files: only the first is
// named on the command line, so its hash alone is not the model.
var splitGGUF = regexp.MustCompile(`(?i)-\d{5}-of-\d{5}\.gguf$`)

// llamaRouter declares a router's models, each as a one-model llama-server's
// would be: its files from its status.args (the model and any projector,
// unless config's model_files names them), its context from --ctx-size when
// set (unset or 0, the served context is the model's own, after llama.cpp's
// fit, which the connector can't read, and none is declared), its quant from
// the file's name.
func (d *Discoverer) llamaRouter(b *Backend, list llamaModels) {
	for _, e := range list.Data {
		m := &Model{Name: e.ID, Kind: "chat"}
		var ra routerArgs
		if e.Status != nil {
			ra = parseRouterArgs(e.Status.Args)
		}
		comps, named, err := d.filesFor(e.ID)
		switch {
		case err != nil:
			m.Why = "no digest (" + err.Error() + ")"
		case named:
			m.Components = comps
		case ra.model == "":
			m.Why = "no digest (the router's /models names no model file for it; name it with 'apiary-machine config --model-file')"
		case splitGGUF.MatchString(ra.model):
			m.Why = "no digest (its model is split across files and the router names the first only; name them all with 'apiary-machine config --model-file')"
		default:
			paths := []string{ra.model}
			if ra.mmproj != "" {
				paths = append(paths, ra.mmproj)
			}
			if comps, err := d.hashFiles(paths); err != nil {
				m.Why = "no digest (" + err.Error() + ")"
			} else {
				m.Components = comps
			}
		}
		m.Quant = quantOf(ra.model)
		if m.Quant == "" {
			m.Quant = quantOf(e.ID)
		}
		if ra.ctx > 0 {
			m.Context = ra.ctx
		}
		b.Models = append(b.Models, m)
	}
}

// ---- Ollama ----

var blobRe = regexp.MustCompile(`sha256[-:]([0-9a-f]{64})`)

func (d *Discoverer) ollama(ctx context.Context, b *Backend) error {
	var tags struct {
		Models []struct {
			Name    string `json:"name"`
			Details struct {
				Quant string `json:"quantization_level"`
			} `json:"details"`
		} `json:"models"`
	}
	if _, err := d.getJSON(ctx, b.URL+"/api/tags", &tags); err != nil {
		return err
	}
	b.Up = true
	b.Chat = d.answersMessages(ctx, b.URL)
	for _, t := range tags.Models {
		m := &Model{Name: t.Name, Kind: "chat", Quant: t.Details.Quant}
		var show struct {
			Modelfile  string `json:"modelfile"`
			Parameters string `json:"parameters"`
			Details    struct {
				Quant string `json:"quantization_level"`
			} `json:"details"`
		}
		_, showErr := d.postJSON(ctx, b.URL+"/api/show", map[string]string{"model": t.Name}, &show)
		if show.Details.Quant != "" {
			m.Quant = show.Details.Quant
		}
		m.Context = numCtx(show.Parameters)
		comps, named, err := d.filesFor(t.Name)
		switch {
		case err != nil:
			m.Why = "no digest (" + err.Error() + ")"
		case named:
			m.Components = comps
		case showErr != nil:
			m.Why = "no digest (" + showErr.Error() + ")"
		default:
			// Ollama's blobs are named by their sha256, which it checks as it
			// pulls them: the model's and an adapter's or projector's.
			for _, line := range strings.Split(show.Modelfile, "\n") {
				f := strings.Fields(line)
				if len(f) < 2 || (f[0] != "FROM" && f[0] != "ADAPTER") {
					continue
				}
				if s := blobRe.FindStringSubmatch(f[1]); s != nil {
					m.Components = append(m.Components, Component{Name: "sha256-" + s[1][:12], SHA256: s[1]})
				}
			}
			if len(m.Components) == 0 {
				m.Why = "no digest (Ollama's modelfile names no blob)"
			}
		}
		if !b.Chat && m.Why == "" {
			m.Why = "this Ollama does not answer /v1/messages"
		}
		b.Models = append(b.Models, m)
	}
	return nil
}

// numCtx is num_ctx from Ollama's parameters, or 0 when unset: then the
// served context is the server's default, which the connector can't read, and
// none is declared.
func numCtx(params string) int {
	for _, line := range strings.Split(params, "\n") {
		f := strings.Fields(line)
		if len(f) == 2 && f[0] == "num_ctx" {
			var n int
			fmt.Sscanf(f[1], "%d", &n)
			return n
		}
	}
	return 0
}

// ---- LM Studio ----

func (d *Discoverer) lmstudio(ctx context.Context, b *Backend) error {
	var list struct {
		Data []struct {
			ID            string `json:"id"`
			Type          string `json:"type"`
			Quant         string `json:"quantization"`
			LoadedContext int    `json:"loaded_context_length"`
		} `json:"data"`
	}
	if _, err := d.getJSON(ctx, b.URL+"/api/v0/models", &list); err != nil {
		return err
	}
	b.Up = true
	b.Chat = d.answersMessages(ctx, b.URL)
	for _, e := range list.Data {
		if e.Type != "" && e.Type != "llm" && e.Type != "vlm" {
			continue
		}
		m := &Model{Name: e.ID, Kind: "chat", Quant: e.Quant, Context: e.LoadedContext}
		comps, named, err := d.filesFor(e.ID)
		switch {
		case err != nil:
			m.Why = "no digest (" + err.Error() + ")"
		case named:
			m.Components = comps
		default:
			// LM Studio's API names no files: the member names them.
			m.Why = "no digest (LM Studio names no model files; name its .gguf with 'apiary-machine config --model-file \"" + e.ID + "=<path to the .gguf>\"')"
		}
		if !b.Chat && m.Why == "" {
			m.Why = "this LM Studio does not answer /v1/messages"
		}
		b.Models = append(b.Models, m)
	}
	return nil
}

// ---- the digest cache ----

// digestCache keeps each file's sha256 by path, with the size and mtime it
// was taken at: a file is hashed again only when either changes.
type digestCache struct {
	path    string
	mu      sync.Mutex
	Entries map[string]digestEntry `json:"files"`
}

type digestEntry struct {
	Size    int64  `json:"size"`
	MtimeNs int64  `json:"mtime_ns"`
	SHA256  string `json:"sha256"`
}

func loadDigestCache(path string) *digestCache {
	c := &digestCache{path: path, Entries: map[string]digestEntry{}}
	if _, err := readJSON(path, c); err != nil || c.Entries == nil {
		c.Entries = map[string]digestEntry{}
	}
	return c
}

func (c *digestCache) file(path string, note func(string)) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	st, err := os.Stat(abs)
	if err != nil {
		return "", fmt.Errorf("%s can't be read", filepath.Base(abs))
	}
	if !st.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a file", filepath.Base(abs))
	}
	c.mu.Lock()
	e, ok := c.Entries[abs]
	c.mu.Unlock()
	if ok && e.Size == st.Size() && e.MtimeNs == st.ModTime().UnixNano() {
		return e.SHA256, nil
	}
	note(fmt.Sprintf("hashing %s (%.1f GB), once; later runs read the cache", filepath.Base(abs), float64(st.Size())/1e9))
	f, err := os.Open(abs)
	if err != nil {
		return "", fmt.Errorf("%s can't be read", filepath.Base(abs))
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.CopyBuffer(h, f, make([]byte, 4<<20)); err != nil {
		return "", fmt.Errorf("%s can't be read", filepath.Base(abs))
	}
	sum := hex.EncodeToString(h.Sum(nil))
	c.mu.Lock()
	c.Entries[abs] = digestEntry{Size: st.Size(), MtimeNs: st.ModTime().UnixNano(), SHA256: sum}
	err = writeJSON(c.path, c)
	c.mu.Unlock()
	if err != nil {
		note("the digest cache could not be written: " + err.Error())
	}
	return sum, nil
}

// ---- printing ----

func printDiscovery(w io.Writer, backends []*Backend, cfg Config) {
	identified, serving, nothing := 0, 0, 0
	for _, b := range backends {
		addr := strings.TrimPrefix(b.URL, "http://")
		if !b.Up {
			fmt.Fprintf(w, "%s %s: %s\n", b.Kind, addr, b.Err)
			continue
		}
		state := ""
		switch {
		case b.Kind == kindImage && !b.OK:
			state = ": not ok: " + b.Problem
		case b.Busy != "":
			state = ": busy: " + b.Busy
		}
		fmt.Fprintf(w, "%s %s%s\n", b.Kind, addr, state)
		if len(b.Models) == 0 {
			fmt.Fprintln(w, "  no models")
		}
		for _, m := range b.Models {
			if m.ID == "" || m.Why != "" {
				nothing++
				fmt.Fprintf(w, "  %s  serves nothing: %s\n", m.Name, m.Why)
				continue
			}
			identified++
			mark := "serving"
			if m.declared() {
				serving++
			} else {
				// Quoted: PowerShell splits a bare a,b into two arguments.
				mark = "not serving (config --serve \"" + strings.Join(append(append([]string(nil), cfg.Serve...), m.Name), ",") + "\" to serve it)"
			}
			fmt.Fprintf(w, "  %s  %s\n", strings.TrimPrefix(m.ID, "machine/"), mark)
			fmt.Fprintf(w, "    model      %s\n", m.Name)
			fmt.Fprintf(w, "    manifest   sha256:%s\n", m.Digest)
			for _, c := range m.Components {
				fmt.Fprintf(w, "    component  %s sha256:%s\n", c.Name, c.SHA256)
			}
			if m.Workflow != "" {
				fmt.Fprintf(w, "    workflow   sha256:%s\n", m.Workflow)
			}
			if m.Quant != "" {
				fmt.Fprintf(w, "    quant      %s\n", m.Quant)
			}
			fmt.Fprintf(w, "    serves     %s\n", serves(m))
		}
	}
	fmt.Fprintf(w, "%d %s with an id, %d serving; %d %s nothing\n", identified, plural(identified, "model", "models"), serving, nothing, plural(nothing, "serves", "serve"))
	for _, n := range cfg.notFound(backends) {
		fmt.Fprintf(w, "named but not found: %s\n", n)
	}
	if len(cfg.Serve) == 0 {
		fmt.Fprintln(w, "the serve list is empty: this machine serves nothing until you name models with 'apiary-machine config --serve NAME[,NAME…]'")
	}
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

func serves(m *Model) string {
	if m.Kind == "image" {
		var a struct {
			Sizes struct {
				MinSide   int `json:"min_side"`
				MaxSide   int `json:"max_side"`
				MaxPixels int `json:"max_pixels"`
				Multiple  int `json:"multiple"`
			} `json:"sizes"`
			References int      `json:"references"`
			Quality    []string `json:"quality"`
		}
		_ = json.Unmarshal(m.Accepts, &a)
		return fmt.Sprintf("images: sides %d to %d px in steps of %d, at most %d px; up to %d images in an edit; quality %s",
			a.Sizes.MinSide, a.Sizes.MaxSide, a.Sizes.Multiple, a.Sizes.MaxPixels, a.References, strings.Join(a.Quality, ", "))
	}
	if m.Context > 0 {
		return fmt.Sprintf("chat (POST /v1/messages), context %d", m.Context)
	}
	return "chat (POST /v1/messages), context not declared"
}
