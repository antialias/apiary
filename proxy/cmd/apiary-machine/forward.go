package main

// Forwarding: what the proxy may ask of this machine, and nothing else.
// A request through an attached connection names
// the model it is for; the connector sends it to the one backend that
// declared that model, and only if its method and path are on that backend
// kind's allow-list. Anything else is refused here and never dialled: another
// port (ComfyUI's API on :8188 can install custom nodes), another path (the
// image host's /admin, llama-server's /slots), an absolute target, a query,
// an escaped path, CONNECT. The request's Host is never read.
//
// What the proxy sends with each request (it is the proxy's to set):
//
//	X-Apiary-Model   the model id (machine/<label>-<12 hex>, or the 12 hex)
//	X-Apiary-Job     the proxy's job id, for the statement
//	X-Apiary-Drawer  the drawer's tenant, for the statement
//
// None of them, and no Authorization or Cookie, reaches a backend.
//
// The response that ends a job (a chat reply; an image job's output) carries
// the machine's signed statement (receipt.go) as the trailer
// X-Apiary-Receipt: the response's digest is known only once its body is.

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type route struct {
	method, path string
	chatOnly     bool // only when discovery found the backend answers /v1/messages
}

// allowList is every route the proxy may reach, per backend kind
// (exactly these). {id} is one path segment of an image
// host task id.
var allowList = map[string][]route{
	kindImage: {
		{method: "GET", path: "/health"},
		{method: "POST", path: "/v1/tasks/generations"},
		{method: "POST", path: "/v1/tasks/edits"},
		{method: "GET", path: "/v1/tasks/{id}"},
		{method: "GET", path: "/v1/tasks/{id}/output"},
	},
	kindLlama: {
		{method: "POST", path: "/v1/messages"},
		{method: "GET", path: "/models"},
	},
	kindOllama: {
		{method: "POST", path: "/v1/messages", chatOnly: true},
		{method: "GET", path: "/api/tags"},
	},
	kindLMStudio: {
		{method: "POST", path: "/v1/messages", chatOnly: true},
		{method: "GET", path: "/v1/models"},
	},
}

var taskIDRe = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)

func pathMatches(pattern, path string) bool {
	p := strings.Split(pattern, "/")
	q := strings.Split(path, "/")
	if len(p) != len(q) {
		return false
	}
	for i := range p {
		if p[i] == "{id}" {
			if !taskIDRe.MatchString(q[i]) {
				return false
			}
			continue
		}
		if p[i] != q[i] {
			return false
		}
	}
	return true
}

// allowed reports whether a backend of kind may be asked method path.
func allowed(kind string, chat bool, method, path string) bool {
	for _, r := range allowList[kind] {
		if r.method == method && pathMatches(r.path, path) && (!r.chatOnly || chat) {
			return true
		}
	}
	return false
}

// target is a declared model and the backend that serves it.
type target struct {
	model *Model
	kind  string
	base  string
	chat  bool
}

const (
	chatBodyMax  = 32 << 20
	imageBodyMax = 210 << 20 // the image host takes 200 MB, and a multipart's framing
	smallBodyMax = 4 << 20   // a task's JSON
	imageJobIdle = 60 * time.Second
	imageJobKeep = time.Hour
)

// Forwarder serves the proxy's requests on attached connections.
type Forwarder struct {
	client *http.Client
	key    ed25519.PrivateKey
	energy func() (float64, bool) // the cards' energy counter, mJ
	now    func() time.Time
	// admit says why a new job is refused now ("" to take it): paused,
	// hours, card, backend. Jobs already running are not stopped.
	admit func(model string) string
	slots func() int
	// freeCard readies the card for a job about to go to t (config --card
	// own: the other backends drop their idle models).
	freeCard func(ctx context.Context, t target)

	mu      sync.RWMutex
	targets map[string]target // by the model id's 12 hex

	jobsMu  sync.Mutex
	chats   int                  // chats being served
	pending int                  // image creates admitted, not yet answered
	jobs    map[string]*imageJob // by the image host's task id
	// known are the image host tasks made through this connector, kept an
	// hour: a poll or an output of any other task (the member's own work on
	// the image host) is refused.
	known map[string]time.Time
	seq   uint64 // jobs started, to tell whether jobs overlapped

	served atomic.Int64
	onJob  func() // a job started or ended: in_flight changed
}

// imageJob follows one image host task from its creation to its output, so
// the output's statement can name the request and the card time.
type imageJob struct {
	jobID, drawer, model, requestSHA string
	created, seen                    time.Time
	seq                              uint64
	overlapped                       bool
	runS                             *float64
	e0, e1                           *float64
	marking                          bool
}

func newForwarder(key ed25519.PrivateKey) *Forwarder {
	return &Forwarder{
		client: &http.Client{
			Transport: &http.Transport{
				Proxy:               nil,
				DisableCompression:  true, // the bytes go on as the backend sent them
				MaxIdleConnsPerHost: 8,
			},
			// A backend's redirect goes back to the proxy as it is; it is
			// never followed to another address.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		key:      key,
		energy:   func() (float64, bool) { return 0, false },
		now:      time.Now,
		admit:    func(string) string { return "" },
		slots:    func() int { return defaultSlots },
		freeCard: func(context.Context, target) {},
		targets:  map[string]target{},
		jobs:     map[string]*imageJob{},
		known:    map[string]time.Time{},
		onJob:    func() {},
	}
}

// SetBackends declares what discovery found: each model with an id, on a
// backend that answered.
func (f *Forwarder) SetBackends(backends []*Backend) {
	t := map[string]target{}
	for _, b := range backends {
		if !b.Up {
			continue
		}
		for _, m := range b.Models {
			if !m.declared() {
				continue
			}
			t[m.Digest[:12]] = target{model: m, kind: b.Kind, base: b.URL, chat: b.Chat}
		}
	}
	f.mu.Lock()
	f.targets = t
	f.mu.Unlock()
}

// inFlightLocked is the chats being served, the image creates waiting on
// the image host, and the image jobs polled lately and not yet fetched.
func (f *Forwarder) inFlightLocked() int {
	n := f.chats + f.pending
	now := f.now()
	for _, j := range f.jobs {
		if now.Sub(j.seen) < imageJobIdle {
			n++
		}
	}
	return n
}

// InFlight is the jobs this machine is serving now.
func (f *Forwarder) InFlight() int {
	f.jobsMu.Lock()
	defer f.jobsMu.Unlock()
	return f.inFlightLocked()
}

// take admits a new job, or says why not: the machine's rules first, then
// its slots. A job over the slots is refused, never queued. An admitted job
// holds its slot from here: take counts it in *count, under the same lock as
// the check, and the caller gives it back on every way out.
func (f *Forwarder) take(w http.ResponseWriter, model string, count *int) (seq uint64, overlapped bool, ok bool) {
	if why := f.admit(model); why != "" {
		refuse(w, http.StatusServiceUnavailable, why, "this machine takes no new job now: "+why)
		return 0, false, false
	}
	slots := f.slots() // before jobsMu: the runner's lock is taken first everywhere
	f.jobsMu.Lock()
	n := f.inFlightLocked()
	if n >= slots {
		f.jobsMu.Unlock()
		refuse(w, http.StatusServiceUnavailable, "full", fmt.Sprintf("this machine is serving %d jobs, its slots", n))
		return 0, false, false
	}
	*count++
	f.seq++
	seq = f.seq
	f.jobsMu.Unlock()
	f.onJob()
	return seq, n > 0, true
}

// overlappedSince says whether another job started after seq.
func (f *Forwarder) overlappedSince(seq uint64) bool {
	f.jobsMu.Lock()
	defer f.jobsMu.Unlock()
	return f.seq != seq
}

func (f *Forwarder) lookup(header string) (target, bool) {
	h := header
	if i := strings.LastIndexByte(h, '-'); i >= 0 {
		h = h[i+1:]
	}
	if len(h) != 12 {
		return target{}, false
	}
	f.mu.RLock()
	t, ok := f.targets[h]
	f.mu.RUnlock()
	if ok && header != h && header != t.model.ID && header != strings.TrimPrefix(t.model.ID, "machine/") {
		// The label part is a label, but a wrong one is not this model.
		return target{}, false
	}
	return t, ok
}

func refuse(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"type": "machine_refused", "code": code, "message": msg}})
}

func (f *Forwarder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect || r.URL.IsAbs() || r.URL.Host != "" || r.URL.Opaque != "" {
		refuse(w, http.StatusForbidden, "off_list", "this machine forwards only its declared models' routes")
		return
	}
	if r.URL.RawQuery != "" || r.URL.RawPath != "" || r.URL.ForceQuery {
		refuse(w, http.StatusForbidden, "off_list", "no query or escaped path is forwarded")
		return
	}
	t, ok := f.lookup(r.Header.Get("X-Apiary-Model"))
	if !ok {
		refuse(w, http.StatusNotFound, "unknown_model", "this machine declares no such model")
		return
	}
	if !allowed(t.kind, t.chat, r.Method, r.URL.Path) {
		refuse(w, http.StatusForbidden, "off_list", fmt.Sprintf("%s %s is not a route this machine forwards to its %s", r.Method, r.URL.Path, t.kind))
		return
	}
	if t.kind == kindImage && strings.HasPrefix(r.URL.Path, "/v1/tasks/") && r.Method == "GET" && !f.knownTask(taskOf(r.URL.Path)) {
		refuse(w, http.StatusNotFound, "unknown_task", "this machine made no such task for Apiary")
		return
	}
	switch {
	case r.Method == "POST" && r.URL.Path == "/v1/messages":
		f.chat(w, r, t)
	case t.kind == kindImage && r.Method == "POST":
		f.imageCreate(w, r, t)
	case t.kind == kindImage && strings.HasSuffix(r.URL.Path, "/output"):
		f.imageOutput(w, r, t)
	case t.kind == kindImage && strings.HasPrefix(r.URL.Path, "/v1/tasks/"):
		f.imagePoll(w, r, t)
	default:
		f.plain(w, r, t)
	}
}

var (
	jobIDRe  = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	drawerRe = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`)
)

// jobOf is the proxy's job id and drawer for a request; a job id the proxy
// did not give is made here.
func jobOf(r *http.Request) (string, string) {
	id := r.Header.Get("X-Apiary-Job")
	if !jobIDRe.MatchString(id) {
		var b [12]byte
		rand.Read(b[:])
		id = "mj_" + hex.EncodeToString(b[:])
	}
	drawer := r.Header.Get("X-Apiary-Drawer")
	if !drawerRe.MatchString(drawer) {
		drawer = ""
	}
	return id, drawer
}

// forwardedHeaders are the only request headers a backend sees.
var forwardedHeaders = []string{"Content-Type", "Accept", "Anthropic-Version", "Anthropic-Beta"}

func (f *Forwarder) send(ctx context.Context, t target, r *http.Request, body io.Reader, length int64) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, r.Method, t.base+r.URL.Path, body)
	if err != nil {
		return nil, err
	}
	for _, h := range forwardedHeaders {
		for _, v := range r.Header.Values(h) {
			req.Header.Add(h, v)
		}
	}
	req.Header.Set("User-Agent", userAgent())
	if body != nil {
		req.ContentLength = length
		if length == 0 {
			req.Body = http.NoBody
		}
	}
	return f.client.Do(req)
}

// hopHeaders never pass from a backend to the proxy.
var hopHeaders = map[string]bool{
	"Connection": true, "Keep-Alive": true, "Proxy-Authenticate": true, "Proxy-Authorization": true,
	"Te": true, "Trailer": true, "Transfer-Encoding": true, "Upgrade": true, "X-Apiary-Receipt": true,
}

func copyHeaders(dst, src http.Header, withLength bool) {
	for k, vs := range src {
		if hopHeaders[http.CanonicalHeaderKey(k)] || (!withLength && http.CanonicalHeaderKey(k) == "Content-Length") {
			continue
		}
		for _, v := range vs {
			dst.Add(k, v)
		}
	}
}

func readBody(w http.ResponseWriter, r *http.Request, max int64) ([]byte, bool) {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, max))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			refuse(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("a request to this machine is at most %d bytes", max))
		} else {
			refuse(w, http.StatusBadRequest, "body", "the request body could not be read")
		}
		return nil, false
	}
	return data, true
}

func backendDown(w http.ResponseWriter, t target, err error) {
	if errors.Is(err, context.Canceled) {
		return
	}
	refuse(w, http.StatusBadGateway, "backend", fmt.Sprintf("this machine's %s did not answer", t.kind))
}

// stream copies a backend's body to the proxy as it comes, flushing each
// read (chat streams), and returns its sha256.
func stream(w http.ResponseWriter, body io.Reader) (string, error) {
	h := sha256.New()
	fl, _ := w.(http.Flusher)
	buf := make([]byte, 32<<10)
	var werr error
	for {
		n, err := body.Read(buf)
		if n > 0 {
			h.Write(buf[:n])
			if werr == nil {
				if _, werr = w.Write(buf[:n]); werr == nil && fl != nil {
					fl.Flush()
				}
			}
		}
		if err == io.EOF {
			return hex.EncodeToString(h.Sum(nil)), werr
		}
		if err != nil {
			return hex.EncodeToString(h.Sum(nil)), err
		}
	}
}

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// rewriteModel puts the backend's own name for the model in a chat body,
// whether the body named one or not: the drawer's request names the
// machine's id. A body that is not a JSON object is refused.
func rewriteModel(body []byte, name string) ([]byte, bool) {
	var obj map[string]json.RawMessage
	if json.Unmarshal(body, &obj) != nil || obj == nil {
		return nil, false
	}
	obj["model"], _ = json.Marshal(name)
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, false
	}
	return out, true
}

// energyRead is the cards' energy counter, read at most energyWait: a slow
// nvidia-smi costs the statement its energy, never the reply its time.
const energyWait = 500 * time.Millisecond

func (f *Forwarder) energyMark() <-chan *float64 {
	ch := make(chan *float64, 1)
	go func() {
		if v, ok := f.energy(); ok {
			ch <- &v
			return
		}
		ch <- nil
	}()
	return ch
}

func waitEnergy(ch <-chan *float64) *float64 {
	select {
	case v := <-ch:
		return v
	case <-time.After(energyWait):
		return nil
	}
}

// energyWh is the card's energy across a job, or nil when it is not this
// job's alone: the counter is card-wide, so overlapping jobs share it.
func energyWh(e0, e1 *float64, overlapped bool) *float64 {
	if overlapped || e0 == nil || e1 == nil || *e1 < *e0 {
		return nil
	}
	wh := (*e1 - *e0) / 3.6e6 // mJ to Wh
	return &wh
}

func (f *Forwarder) chat(w http.ResponseWriter, r *http.Request, t target) {
	seq, overlapped, ok := f.take(w, t.model.ID, &f.chats)
	if !ok {
		return
	}
	defer func() {
		f.jobsMu.Lock()
		f.chats--
		f.jobsMu.Unlock()
		f.onJob()
	}()
	// Buffered, to put the backend's model name in it: at most slots of
	// these at once, each at most chatBodyMax.
	body, ok := readBody(w, r, chatBodyMax)
	if !ok {
		return
	}
	jobID, drawer := jobOf(r)
	requestSHA := sha256Hex(body)
	sent, ok := rewriteModel(body, t.model.Name)
	if !ok {
		refuse(w, http.StatusBadRequest, "body", "a chat body is a JSON object")
		return
	}
	f.freeCard(r.Context(), t)
	mark0 := f.energyMark()
	start := f.now()
	resp, err := f.send(r.Context(), t, r, bytes.NewReader(sent), int64(len(sent)))
	if err != nil {
		backendDown(w, t, err)
		return
	}
	defer resp.Body.Close()
	copyHeaders(w.Header(), resp.Header, false)
	w.Header().Set("Trailer", "X-Apiary-Receipt")
	w.WriteHeader(resp.StatusCode)
	responseSHA, err := stream(w, resp.Body)
	gpu := f.now().Sub(start).Milliseconds()
	if err != nil || r.Context().Err() != nil {
		return // the drawer left, or the backend broke off: no statement
	}
	e0 := waitEnergy(mark0)
	e1 := waitEnergy(f.energyMark())
	st := statement{JobID: jobID, RequestSHA256: requestSHA, Model: t.model.ID, Drawer: drawer,
		GPUms: &gpu, ResponseSHA256: responseSHA, EnergyWh: energyWh(e0, e1, overlapped || f.overlappedSince(seq))}
	w.Header().Set("X-Apiary-Receipt", signStatement(f.key, st))
	if resp.StatusCode/100 == 2 {
		f.served.Add(1)
	}
}

// limitedHash streams a request body to the backend, hashing it and
// counting it against a limit.
type limitedHash struct {
	r      io.Reader
	h      hash.Hash
	left   int64
	tooBig bool
}

func (l *limitedHash) Read(p []byte) (int, error) {
	if l.left <= 0 {
		// One byte past the limit says the body is longer than it may be.
		var one [1]byte
		if n, _ := l.r.Read(one[:]); n > 0 {
			l.tooBig = true
			return 0, errors.New("request body too large")
		}
		return 0, io.EOF
	}
	if int64(len(p)) > l.left {
		p = p[:l.left]
	}
	n, err := l.r.Read(p)
	l.h.Write(p[:n])
	l.left -= int64(n)
	return n, err
}

func (f *Forwarder) imageCreate(w http.ResponseWriter, r *http.Request, t target) {
	if r.ContentLength > imageBodyMax {
		refuse(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("a request to this machine is at most %d bytes", imageBodyMax))
		return
	}
	seq, overlapped, ok := f.take(w, t.model.ID, &f.pending)
	if !ok {
		return
	}
	// The create is counted once throughout: as pending until the image
	// host answers, then as its job, moved under one lock.
	moved := false
	defer func() {
		f.jobsMu.Lock()
		if !moved {
			f.pending--
		}
		f.jobsMu.Unlock()
		f.onJob()
	}()
	jobID, drawer := jobOf(r)
	f.freeCard(r.Context(), t)
	// Streamed to the image host as it comes, hashed on the way: an edit's
	// pictures are never held whole here.
	body := &limitedHash{r: r.Body, h: sha256.New(), left: imageBodyMax}
	length := r.ContentLength
	if length < 0 {
		length = -1
	}
	resp, err := f.send(r.Context(), t, r, body, length)
	if body.tooBig {
		if resp != nil {
			resp.Body.Close()
		}
		refuse(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("a request to this machine is at most %d bytes", imageBodyMax))
		return
	}
	if err != nil {
		backendDown(w, t, err)
		return
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, smallBodyMax))
	if err != nil {
		backendDown(w, t, err)
		return
	}
	// The job is recorded before the drawer hears of it: a poll that comes
	// at once finds it.
	var task struct {
		ID string `json:"id"`
	}
	if resp.StatusCode == http.StatusOK && json.Unmarshal(data, &task) == nil && taskIDRe.MatchString(task.ID) {
		f.recordJob(task.ID, imageJob{jobID: jobID, drawer: drawer, model: t.model.ID,
			requestSHA: hex.EncodeToString(body.h.Sum(nil)), seq: seq, overlapped: overlapped}, &moved)
	}
	copyHeaders(w.Header(), resp.Header, false)
	w.Header().Set("Content-Length", fmt.Sprint(len(data)))
	w.WriteHeader(resp.StatusCode)
	w.Write(data)
}

// recordJob keeps a created task as a job, and moves its count from
// pending to the job in the same step.
func (f *Forwarder) recordJob(id string, j imageJob, moved *bool) {
	now := f.now()
	f.jobsMu.Lock()
	defer f.jobsMu.Unlock()
	for id, j := range f.jobs {
		if now.Sub(j.seen) > imageJobKeep {
			delete(f.jobs, id)
		}
	}
	for id, at := range f.known {
		if now.Sub(at) > imageJobKeep {
			delete(f.known, id)
		}
	}
	if _, seen := f.known[id]; !seen {
		f.known[id] = now
		j.created, j.seen = now, now
		f.jobs[id] = &j
		f.pending--
		*moved = true
	}
}

func (f *Forwarder) knownTask(id string) bool {
	f.jobsMu.Lock()
	defer f.jobsMu.Unlock()
	at, ok := f.known[id]
	return ok && f.now().Sub(at) <= imageJobKeep
}

func taskOf(path string) string {
	parts := strings.Split(path, "/") // "", v1, tasks, id[, output]
	if len(parts) < 4 {
		return ""
	}
	return parts[3]
}

// small forwards a request whose answer is a small JSON and returns it.
func (f *Forwarder) small(w http.ResponseWriter, r *http.Request, t target) (*http.Response, []byte, bool) {
	resp, err := f.send(r.Context(), t, r, nil, 0)
	if err != nil {
		backendDown(w, t, err)
		return nil, nil, false
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, smallBodyMax))
	if err != nil {
		backendDown(w, t, err)
		return nil, nil, false
	}
	copyHeaders(w.Header(), resp.Header, false)
	w.Header().Set("Content-Length", fmt.Sprint(len(data)))
	w.WriteHeader(resp.StatusCode)
	w.Write(data)
	return resp, data, true
}

func (f *Forwarder) imagePoll(w http.ResponseWriter, r *http.Request, t target) {
	resp, data, ok := f.small(w, r, t)
	if !ok || resp.StatusCode != http.StatusOK {
		return
	}
	var task struct {
		Status string `json:"status"`
		Result struct {
			Timings struct {
				RunS *float64 `json:"run_s"`
			} `json:"timings"`
		} `json:"result"`
	}
	if json.Unmarshal(data, &task) != nil {
		return
	}
	id := taskOf(r.URL.Path)
	var mark *imageJob
	first, ended := false, false
	f.jobsMu.Lock()
	if j := f.jobs[id]; j != nil {
		j.seen = f.now()
		switch task.Status {
		case "RUNNING":
			if j.e0 == nil && !j.marking {
				j.marking = true
				mark, first = j, true
			}
		case "SUCCEEDED":
			j.runS = task.Result.Timings.RunS
			if j.e0 != nil && j.e1 == nil && !j.marking {
				j.marking = true
				mark = j
			}
		case "FAILED":
			delete(f.jobs, id)
			ended = true
		}
	}
	f.jobsMu.Unlock()
	if mark != nil {
		// The card's counter around the drawing, from the first poll that
		// saw it running to the one that saw it done (each within a poll's
		// 2 s); read beside the reply, never before it.
		go func() {
			e := <-f.energyMark()
			f.jobsMu.Lock()
			if first {
				mark.e0 = e
			} else {
				mark.e1 = e
			}
			mark.marking = false
			f.jobsMu.Unlock()
		}()
	}
	if ended {
		f.onJob()
	}
}

func (f *Forwarder) imageOutput(w http.ResponseWriter, r *http.Request, t target) {
	resp, err := f.send(r.Context(), t, r, nil, 0)
	if err != nil {
		backendDown(w, t, err)
		return
	}
	defer resp.Body.Close()
	id := taskOf(r.URL.Path)
	f.jobsMu.Lock()
	j := f.jobs[id]
	f.jobsMu.Unlock()
	if resp.StatusCode != http.StatusOK || j == nil {
		// Not done, or fetched before: the body, with no statement. A job's
		// statement is signed once, from its own record.
		copyHeaders(w.Header(), resp.Header, true)
		w.WriteHeader(resp.StatusCode)
		stream(w, resp.Body)
		return
	}
	copyHeaders(w.Header(), resp.Header, false)
	w.Header().Set("Trailer", "X-Apiary-Receipt")
	w.WriteHeader(resp.StatusCode)
	responseSHA, err := stream(w, resp.Body)
	if err != nil || r.Context().Err() != nil {
		return
	}
	f.jobsMu.Lock()
	if f.jobs[id] != j {
		f.jobsMu.Unlock()
		return // another fetch signed it first
	}
	delete(f.jobs, id)
	overlapped := j.overlapped || f.seq != j.seq
	st := statement{JobID: j.jobID, Model: j.model, Drawer: j.drawer, RequestSHA256: j.requestSHA,
		ResponseSHA256: responseSHA, EnergyWh: energyWh(j.e0, j.e1, overlapped)}
	if j.runS != nil {
		ms := int64(*j.runS * 1000)
		st.GPUms = &ms
	}
	f.jobsMu.Unlock()
	f.onJob()
	w.Header().Set("X-Apiary-Receipt", signStatement(f.key, st))
	f.served.Add(1)
}

// plain forwards a read (a model list, the image host's /health) as it is.
func (f *Forwarder) plain(w http.ResponseWriter, r *http.Request, t target) {
	resp, err := f.send(r.Context(), t, r, nil, 0)
	if err != nil {
		backendDown(w, t, err)
		return
	}
	defer resp.Body.Close()
	copyHeaders(w.Header(), resp.Header, true)
	w.WriteHeader(resp.StatusCode)
	stream(w, resp.Body)
}
