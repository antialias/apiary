package main

// run: the connector's life.
//
// It dials the proxy and asks POST /_switch/machine/attach with the device
// token and "Upgrade: apiary-machine/1"; on 101 the connection is the
// proxy's to send requests on, and this side serves it with http.Server over
// a listener that yields that one connection. It keeps slots+1 such
// connections idle; one the proxy starts using is replaced at once. A proxy
// that does not serve the attach answers 404 (or anything but 101) and the
// connector backs off with jitter, from 1 s to 60 s.
//
// Beside the pool, POST /_switch/machine/state (same token) carries the
// declaration and {busy, reason, in_flight}: at start, on every change, and
// every 30 s.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

const upgradeProto = "apiary-machine/1"

// Declaration is what the machine says it is, in every state post.
type Declaration struct {
	Name       string   `json:"name"`
	Version    string   `json:"version"`
	Platform   string   `json:"platform"`
	Slots      int      `json:"slots"`
	ReceiptKey string   `json:"receipt_key"`
	Hardware   Hardware `json:"hardware"`
	Models     []*Model `json:"models"`
}

// Hardware is the machine's, as far as it can tell.
type Hardware struct {
	OS   string `json:"os"`
	Arch string `json:"arch"`
	GPUs []GPU  `json:"gpus"`
}

type stateBody struct {
	Declaration Declaration `json:"declaration"`
	Busy        bool        `json:"busy"`
	Reason      *string     `json:"reason"` // card | paused | hours | backend; null when not busy
	// Held is each declared model that can't take a job now, by its id,
	// with its reason (the same four). A declared model not in it can.
	Held     map[string]string `json:"held"`
	InFlight int               `json:"in_flight"`
}

// Status is status.json: what the running connector last said.
type Status struct {
	PID         int    `json:"pid"`
	UpdatedAt   int64  `json:"updated_at"`
	Proxy       string `json:"proxy"`
	Attached    bool   `json:"attached"`
	Connections int    `json:"connections"`
	AttachError string `json:"attach_error,omitempty"`
	Busy        bool   `json:"busy"`
	Reason      string `json:"reason,omitempty"`
	// Held: each declared model that takes no job now, and why.
	Held       map[string]string `json:"held,omitempty"`
	InFlight   int               `json:"in_flight"`
	Served     int64             `json:"served"`
	Offered    *bool             `json:"offered,omitempty"`
	Models     int               `json:"models"`
	NotFound   []string          `json:"not_found,omitempty"` // names on the serve list no backend has
	StateError string            `json:"state_error,omitempty"`
	TokenError string            `json:"token_error,omitempty"`
}

func statusPath(dir string) string { return filepath.Join(dir, "status.json") }

// Runner is one running connector.
type Runner struct {
	dir   string
	logf  func(format string, args ...any)
	creds *Creds
	proxy *url.URL
	fwd   *Forwarder
	smi   smi
	key   ed25519.PrivateKey

	minBackoff, maxBackoff          time.Duration
	minUp                           time.Duration // a connection up this long, or used, ends a run of failures
	tick, stateEvery, discoverEvery time.Duration
	jitter                          func() float64
	tlsConfig                       *tls.Config

	srv       *http.Server
	client    *http.Client
	poolKick  chan struct{} // a connection came, went or was used
	stateKick chan struct{} // the state may have changed

	mu           sync.Mutex
	cfg          Config
	conns        map[net.Conn]*connInfo
	dialing      int
	fails        int
	failGen      uint64 // counts failures; a connection carries the count it was attached under
	nextDial     time.Time
	attachErr    string
	lastLogged   string
	lastLogAt    time.Time
	attached     bool // the pool reached its idle target since it was last empty
	lost         bool // the pool emptied after being attached: refresh on reconnect
	needRefresh  bool // the proxy refused the token
	backends     []*Backend
	backendsGen  int       // discovery's count: a busy check writes back only over what it read
	card         cardWatch // only checkBusy, on the main loop, touches it
	gpus         []GPU
	busy         bool
	reason       string
	offered      *bool
	sentBody     []byte
	sentAt       time.Time
	stateErr     string
	tokenErr     string
	discovering  bool
	refreshing   bool
	stopping     bool
	refreshWG    sync.WaitGroup
	held         map[string]string // each declared model that can't take a job now, and why (busyOf)
	cardSig      string            // the declaration cardWatch measured under (declaredSig)
	lastDiscover time.Time
	served0      int64
}

func newRunner(dir string, cfg Config, creds *Creds, key ed25519.PrivateKey, logf func(string, ...any)) (*Runner, error) {
	origin, err := normalizeProxy(cfg.proxy())
	if err != nil {
		return nil, err
	}
	u, _ := url.Parse(origin)
	r := &Runner{
		dir: dir, logf: logf, creds: creds, proxy: u, key: key,
		fwd:        newForwarder(key),
		smi:        systemSMI(),
		minBackoff: time.Second, maxBackoff: 60 * time.Second,
		tick: 5 * time.Second, stateEvery: 30 * time.Second, discoverEvery: 30 * time.Second,
		jitter:    rand.Float64,
		tlsConfig: &tls.Config{MinVersion: tls.VersionTLS12},
		client:    newRelayClient(),
		poolKick:  make(chan struct{}, 1),
		stateKick: make(chan struct{}, 1),
		cfg:       cfg,
		conns:     map[net.Conn]*connInfo{},
		minUp:     30 * time.Second,
	}
	r.fwd.energy = func() (float64, bool) { return r.smi.energyMJ(context.Background()) }
	r.fwd.onJob = r.poke
	r.fwd.admit = r.admit
	r.fwd.freeCard = r.freeCard
	r.fwd.slots = func() int {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.cfg.slots()
	}
	r.srv = &http.Server{
		Handler:   r.fwd,
		ConnState: r.connState,
		// No read-header or idle timeout: an attached connection waits idle
		// for the proxy's next request as long as the proxy keeps it.
	}
	var prev Status
	if found, _ := readJSON(statusPath(dir), &prev); found {
		r.served0 = prev.Served
	}
	return r, nil
}

// admit says why a new job for a model is refused now, or "": paused and hours from
// the config as last read, card and backend from the last busy check. A
// job already running is never stopped.
func (r *Runner) admit(model string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.cfg.Paused:
		return "paused"
	case !inHours(r.cfg.Hours, time.Now()):
		return "hours"
	case r.busy:
		return r.reason
	}
	return r.held[model]
}

func (r *Runner) poke() {
	for _, ch := range []chan struct{}{r.poolKick, r.stateKick} {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// backoff is the pause after the n-th failure in a row: 1 s doubling to 60 s,
// each stretched by up to half again at random, never past 60 s.
func (r *Runner) backoff(n int) time.Duration {
	d := r.minBackoff
	for i := 1; i < n && d < r.maxBackoff; i++ {
		d *= 2
	}
	d += time.Duration(r.jitter() * float64(d) / 2)
	if d > r.maxBackoff {
		d = r.maxBackoff
	}
	return d
}

// ---- the attach ----

type attachError struct {
	status int
	msg    string
}

func (e attachError) Error() string {
	switch e.status {
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return fmt.Sprintf("the proxy does not serve machines yet (HTTP %d)", e.status)
	case http.StatusUnauthorized:
		return "the proxy refused this machine's token (HTTP 401)"
	case http.StatusForbidden:
		return "the proxy refused this machine (HTTP 403" + msgSuffix(e.msg) + ")"
	}
	return fmt.Sprintf("attach answered HTTP %d%s", e.status, msgSuffix(e.msg))
}

func msgSuffix(m string) string {
	if m == "" {
		return ""
	}
	return ": " + m
}

// bufConn is a connection whose first bytes were read into a bufio.Reader
// while the upgrade's reply was read.
type bufConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufConn) Read(p []byte) (int, error) { return c.r.Read(p) }

func (r *Runner) attach(ctx context.Context) (net.Conn, error) {
	host := r.proxy.Host
	if r.proxy.Port() == "" {
		if r.proxy.Scheme == "https" {
			host = net.JoinHostPort(r.proxy.Hostname(), "443")
		} else {
			host = net.JoinHostPort(r.proxy.Hostname(), "80")
		}
	}
	d := &net.Dialer{
		Timeout: 15 * time.Second,
		// Keepalive holds the home router's NAT entry, and finds a dead
		// idle connection in about a minute.
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 30 * time.Second, Interval: 15 * time.Second, Count: 4},
	}
	raw, err := d.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, fmt.Errorf("can't reach %s: %w", host, err)
	}
	c := raw
	if r.proxy.Scheme == "https" {
		cfg := r.tlsConfig.Clone()
		cfg.ServerName = r.proxy.Hostname()
		cfg.NextProtos = []string{"http/1.1"}
		tc := tls.Client(raw, cfg)
		hctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		err := tc.HandshakeContext(hctx)
		cancel()
		if err != nil {
			raw.Close()
			return nil, fmt.Errorf("TLS with %s: %w", r.proxy.Hostname(), err)
		}
		c = tc
	}
	c.SetDeadline(time.Now().Add(30 * time.Second))
	req, _ := http.NewRequest(http.MethodPost, r.proxy.String()+"/_switch/machine/attach", nil)
	req.Header.Set("Authorization", "Bearer "+r.creds.Token())
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", upgradeProto)
	req.Header.Set("User-Agent", userAgent())
	if err := req.Write(c); err != nil {
		c.Close()
		return nil, fmt.Errorf("attach: %w", err)
	}
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		c.Close()
		return nil, fmt.Errorf("attach: no answer: %w", err)
	}
	if resp.StatusCode == http.StatusSwitchingProtocols && strings.EqualFold(resp.Header.Get("Upgrade"), upgradeProto) {
		c.SetDeadline(time.Time{})
		return &bufConn{Conn: c, r: br}, nil
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	c.Close()
	if resp.StatusCode == http.StatusSwitchingProtocols {
		return nil, errors.New("attach: the proxy upgraded to another protocol")
	}
	return nil, attachError{status: resp.StatusCode, msg: oneLine(string(msg))}
}

func oneLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return clean(s)
}

// ---- the pool ----

// oneConnListener yields one connection, then waits until it is closed.
type oneConnListener struct {
	c        net.Conn
	mu       sync.Mutex
	accepted bool
	done     chan struct{}
	once     sync.Once
}

// notifyConn closes its listener's wait when it is closed.
type notifyConn struct {
	net.Conn
	l *oneConnListener
}

func (c *notifyConn) Close() error {
	err := c.Conn.Close()
	c.l.Close()
	return err
}

func newOneConnListener(c net.Conn) (*oneConnListener, net.Conn) {
	l := &oneConnListener{done: make(chan struct{})}
	nc := &notifyConn{Conn: c, l: l}
	l.c = nc
	return l, nc
}

func (l *oneConnListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if !l.accepted {
		l.accepted = true
		l.mu.Unlock()
		return l.c, nil
	}
	l.mu.Unlock()
	<-l.done
	return nil, net.ErrClosed
}

func (l *oneConnListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *oneConnListener) Addr() net.Addr { return l.c.LocalAddr() }

// connInfo is one attached connection.
type connInfo struct {
	state http.ConnState
	since time.Time
	used  bool // it carried a request
	gen   uint64
}

// failLocked records one failure: the next dial waits its backoff, and
// no connection attached before it can end the run (recoverLocked).
func (r *Runner) failLocked() time.Duration {
	r.fails++
	r.failGen++
	wait := r.backoff(r.fails)
	r.nextDial = time.Now().Add(wait)
	return wait
}

// recoverLocked ends a run of failures on the word of a connection
// attached after the latest one that has carried a request or stayed up
// minUp. An older connection proves nothing about the proxy now: a proxy
// that keeps one connection and hangs up on every new one would otherwise
// be redialled without pause.
func (r *Runner) recoverLocked(info *connInfo) {
	if info.gen == r.failGen {
		r.fails, r.nextDial = 0, time.Time{}
	}
}

func (r *Runner) connState(c net.Conn, s http.ConnState) {
	r.mu.Lock()
	info, ok := r.conns[c]
	switch {
	case !ok:
		// Closed already (the server's hook and the serving goroutine both
		// say so), or never ours.
	case s == http.StateClosed || s == http.StateHijacked:
		delete(r.conns, c)
		now := time.Now()
		if info.used || now.Sub(info.since) >= r.minUp {
			// A connection that served, or stayed up: the proxy is there.
			r.recoverLocked(info)
		} else {
			// Closed before it was used or had stayed up: as good as a
			// refused attach, so the next dial waits its backoff. A proxy
			// that upgrades and hangs up at once is not redialled in a loop.
			wait := r.failLocked()
			r.attachErr = "the proxy closed a new connection before using it"
			r.logRateLocked(r.attachErr, "attach: %s; next in %s", r.attachErr, wait.Round(100*time.Millisecond))
		}
		if len(r.conns) == 0 && r.attached {
			r.attached, r.lost = false, true
			r.logLocked("detached from %s; reconnecting", r.proxy.Hostname())
		}
	default:
		info.state = s
		if s == http.StateActive && !info.used {
			info.used = true
			r.recoverLocked(info)
		}
	}
	r.mu.Unlock()
	r.poke()
}

func (r *Runner) idleLocked() int {
	n := 0
	for _, i := range r.conns {
		if i.state == http.StateNew || i.state == http.StateIdle {
			n++
		}
	}
	return n
}

// maxConns caps the connections the proxy may hold: slots busy, slots+1
// idle. Beyond it no attach is made, whatever the proxy does with them.
func (r *Runner) maxConnsLocked() int { return 2*r.cfg.slots() + 1 }

func (r *Runner) pool(ctx context.Context) {
	for {
		r.mu.Lock()
		target := r.cfg.slots() + 1
		idle := r.idleLocked()
		if !r.attached && idle >= target {
			r.attached = true
			r.announceLocked()
		}
		need := target - idle - r.dialing
		if room := r.maxConnsLocked() - len(r.conns) - r.dialing; need > room {
			need = room
		}
		wait := time.Hour
		now := time.Now()
		if r.fails > 0 {
			// A connection attached since the latest failure that reaches
			// minUp ends the run of failures.
			for _, i := range r.conns {
				if i.gen != r.failGen {
					continue
				}
				if up := now.Sub(i.since); up >= r.minUp {
					r.recoverLocked(i)
				} else if d := r.minUp - up; d < wait {
					wait = d
				}
			}
		}
		if need > 0 && (r.fails > 0 || len(r.conns) == 0) {
			// Until one attach succeeds, and after a failure, one dial at a
			// time, at the backoff.
			switch {
			case r.dialing > 0:
				need = 0
			case now.Before(r.nextDial):
				if d := r.nextDial.Sub(now); d < wait {
					wait = d
				}
				need = 0
			default:
				need = 1
			}
		}
		if need > 0 {
			for i := 0; i < need; i++ {
				r.dialing++
				go r.dial(ctx)
			}
		}
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-r.poolKick:
		case <-time.After(wait):
		}
	}
}

func (r *Runner) dial(ctx context.Context) {
	r.mu.Lock()
	refresh := r.lost || r.needRefresh
	r.lost, r.needRefresh = false, false
	r.mu.Unlock()
	if refresh {
		r.refresh(ctx, r.creds.RefreshOnReconnect)
	}
	c, err := r.attach(ctx)
	r.mu.Lock()
	r.dialing--
	if err != nil {
		wait := r.failLocked()
		var ae attachError
		if errors.As(err, &ae) && ae.status == http.StatusUnauthorized {
			r.needRefresh = true
		}
		r.attachErr = err.Error()
		if ctx.Err() == nil {
			r.logRateLocked(err.Error(), "attach: %v; retrying in %s", err, wait.Round(100*time.Millisecond))
		}
		r.mu.Unlock()
		r.poke()
		return
	}
	// A successful attach does not end a run of failures: a connection
	// that is used, or stays up, does (connState).
	r.attachErr = ""
	l, nc := newOneConnListener(c)
	r.conns[nc] = &connInfo{state: http.StateNew, since: time.Now(), gen: r.failGen}
	r.mu.Unlock()
	r.poke()
	go func() {
		r.srv.Serve(l)
		nc.Close()
		r.connState(nc, http.StateClosed)
	}()
}

// ---- logging ----

func (r *Runner) logLocked(format string, args ...any) { r.logf(format, args...) }

// logRateLocked logs a repeating failure when it changes, and otherwise at
// most every ten minutes.
func (r *Runner) logRateLocked(key, format string, args ...any) {
	if key == r.lastLogged && time.Since(r.lastLogAt) < 10*time.Minute {
		return
	}
	r.lastLogged, r.lastLogAt = key, time.Now()
	r.logf(format, args...)
}

func (r *Runner) announceLocked() {
	n := countModels(r.backends)
	r.logf("attached %s as %s; %d %s; %d %s; %s", r.proxy.Hostname(), r.creds.Current().Name,
		n, plural(n, "model", "models"), len(r.conns), plural(len(r.conns), "connection", "connections"), r.doingLocked())
	r.lastLogged = ""
}

func (r *Runner) doingLocked() string {
	if r.busy {
		return "busy: " + r.reason
	}
	if n := r.fwd.InFlight(); n > 0 {
		return fmt.Sprintf("serving %d", n)
	}
	return "idle"
}

func countModels(backends []*Backend) int {
	n := 0
	for _, b := range backends {
		if !b.Up {
			continue
		}
		for _, m := range b.Models {
			if m.declared() {
				n++
			}
		}
	}
	return n
}

// ---- the sign-in ----

func (r *Runner) refresh(ctx context.Context, f func(context.Context) (bool, error)) {
	// Run waits for a refresh under way before it returns, so that a
	// successor Apiary has issued is written; none starts once it stops.
	r.mu.Lock()
	if r.stopping {
		r.mu.Unlock()
		return
	}
	r.refreshWG.Add(1)
	r.mu.Unlock()
	defer r.refreshWG.Done()
	done, err := f(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.tokenErr = err.Error()
		r.logRateLocked("token:"+err.Error(), "token: %v", err)
		return
	}
	r.tokenErr = ""
	if done {
		cur := r.creds.Current()
		r.logf("token refreshed; it lasts until %s", time.Unix(cur.AccessExp, 0).Format("2006-01-02 15:04"))
	}
}

// ---- state ----

func (r *Runner) declarationLocked() Declaration {
	var models []*Model
	for _, b := range r.backends {
		if !b.Up {
			continue
		}
		for _, m := range b.Models {
			// A model with no id serves nothing, and is not declared.
			if m.declared() {
				models = append(models, m)
			}
		}
	}
	if models == nil {
		models = []*Model{}
	}
	return Declaration{
		Name:       r.creds.Current().Name,
		Version:    version,
		Platform:   runtime.GOOS + "/" + runtime.GOARCH,
		Slots:      r.cfg.slots(),
		ReceiptKey: publicKeyText(r.key),
		Hardware:   Hardware{OS: runtime.GOOS, Arch: runtime.GOARCH, GPUs: r.gpus},
		Models:     models,
	}
}

func (r *Runner) stateLocked() stateBody {
	st := stateBody{Declaration: r.declarationLocked(), Busy: r.busy, Held: map[string]string{}, InFlight: r.fwd.InFlight()}
	// Only what is declared: a model of a backend that went down since the
	// busy check is in neither.
	for _, m := range st.Declaration.Models {
		if why, ok := r.held[m.ID]; ok {
			st.Held[m.ID] = why
		}
	}
	if r.busy {
		reason := r.reason
		st.Reason = &reason
	}
	return st
}

func (r *Runner) postState(ctx context.Context, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.proxy.String()+"/_switch/machine/state", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+r.creds.Token())
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent())
	resp, err := r.client.Do(req)
	if err != nil {
		return fmt.Errorf("state: no answer")
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode == http.StatusUnauthorized {
		r.mu.Lock()
		r.needRefresh = true
		r.mu.Unlock()
	}
	if resp.StatusCode != http.StatusOK {
		return attachError{status: resp.StatusCode, msg: oneLine(string(data))}
	}
	// The proxy may say whether the member offers this machine to the pool.
	var reply struct {
		Offered *bool `json:"offered"`
	}
	if json.Unmarshal(data, &reply) == nil && reply.Offered != nil {
		r.mu.Lock()
		r.offered = reply.Offered
		r.mu.Unlock()
	}
	return nil
}

// ---- the loop ----

func (r *Runner) discover(ctx context.Context) {
	r.mu.Lock()
	cfg := r.cfg
	r.mu.Unlock()
	d := newDiscoverer(r.dir, cfg, func(s string) { r.logf("%s", s) })
	backends := d.Discover(ctx)
	gpus := r.smi.gpus(ctx)
	r.fwd.SetBackends(backends)
	r.mu.Lock()
	before := describe(r.backends) + notFoundText(r.cfg.notFound(r.backends))
	r.backends, r.gpus = backends, gpus
	r.backendsGen++
	if now := describe(backends) + notFoundText(r.cfg.notFound(backends)); now != before {
		r.logf("%s", now)
	}
	r.discovering, r.lastDiscover = false, time.Now()
	r.mu.Unlock()
}

func notFoundText(names []string) string {
	if len(names) == 0 {
		return ""
	}
	return "; named but not found: " + strings.Join(names, ", ")
}

// describe is one line of what is declared, for the log.
func describe(backends []*Backend) string {
	var ids, nothing []string
	unlisted := 0
	for _, b := range backends {
		if !b.Up {
			continue
		}
		for _, m := range b.Models {
			switch {
			case m.declared():
				ids = append(ids, strings.TrimPrefix(m.ID, "machine/"))
			case m.ID != "" && m.Why == "":
				unlisted++
			default:
				nothing = append(nothing, m.Name)
			}
		}
	}
	s := fmt.Sprintf("declared %d %s", len(ids), plural(len(ids), "model", "models"))
	if len(ids) > 0 {
		s += ": " + strings.Join(ids, ", ")
	}
	if unlisted > 0 {
		s += fmt.Sprintf("; %d not on the serve list", unlisted)
	}
	if len(nothing) > 0 {
		s += fmt.Sprintf("; %d %s nothing (%s)", len(nothing), plural(len(nothing), "serves", "serve"), strings.Join(nothing, ", "))
	}
	return s
}

// checkBusy reads what busy rests on now: the config, the image host's
// /health, the card's other compute.
func (r *Runner) checkBusy(ctx context.Context) {
	cfg, err := loadConfig(r.dir)
	r.mu.Lock()
	if err == nil {
		r.cfg = cfg
	}
	cfg = r.cfg
	gen := r.backendsGen
	backends := make([]*Backend, len(r.backends))
	for i, b := range r.backends {
		c := *b // read fresh into a copy; Models are shared and never written
		backends[i] = &c
	}
	r.mu.Unlock()

	skip := map[int]bool{}
	text := false
	for _, b := range backends {
		if b.Kind == kindImage && len(b.Models) > 0 {
			// The image host says busy itself; read it fresh.
			d := newDiscoverer(r.dir, cfg, nil)
			b.Busy, b.Problem = "", ""
			if _, err := d.readImageHealth(ctx, b); err != nil {
				b.Up, b.Err = false, err.Error()
			}
		}
		if b.ComfyPID > 0 {
			skip[b.ComfyPID] = true
		}
		for _, m := range b.Models {
			if b.Up && m.Kind == "chat" && m.declared() {
				text = true
			}
		}
	}
	// A change in what is declared (a backend restarted with another
	// model) is measured afresh: what the backends hold idle may be new.
	if sig := declaredSig(backends); sig != r.cardSig {
		r.cardSig, r.card = sig, cardWatch{}
	}
	cardBusy := false
	if text && cfg.cardRule() != cardOwn { // a card the jobs own is never judged
		use := r.smi.computeApps(ctx, skip)
		sample := r.smi.totals(ctx)
		sample.ownMB = use.ownMB
		watched := r.card.observe(time.Now(), sample, r.fwd.InFlight(), cfg.gpuBusyMB())
		cardBusy = watched || (use.otherKnown && use.otherMB > cfg.gpuBusyMB())
	}
	busy, reason, held := busyOf(cfg, time.Now(), backends, cardBusy)
	r.mu.Lock()
	if busy != r.busy || reason != r.reason || heldText(held) != heldText(r.held) {
		switch {
		case busy:
			r.logf("busy: %s", reason)
		case len(held) > 0:
			r.logf("busy: no (held: %s)", heldText(held))
		default:
			r.logf("busy: no")
		}
	}
	r.busy, r.reason, r.held = busy, reason, held
	if r.backendsGen == gen {
		r.backends = backends
	}
	r.mu.Unlock()
}

func (r *Runner) maybePostState(ctx context.Context) {
	r.mu.Lock()
	st := r.stateLocked()
	body, _ := json.Marshal(st)
	due := !bytes.Equal(body, r.sentBody) || time.Since(r.sentAt) >= r.stateEvery
	r.mu.Unlock()
	if !due {
		return
	}
	err := r.postState(ctx, body)
	r.mu.Lock()
	r.sentBody, r.sentAt = body, time.Now()
	if err != nil {
		r.stateErr = err.Error()
		r.logRateLocked("state:"+err.Error(), "state: %v", err)
	} else {
		r.stateErr = ""
	}
	r.mu.Unlock()
}

func (r *Runner) writeStatus() {
	r.mu.Lock()
	st := Status{
		PID: os.Getpid(), UpdatedAt: time.Now().Unix(), Proxy: r.proxy.Hostname(),
		Attached: len(r.conns) > 0, Connections: len(r.conns), AttachError: r.attachErr,
		Busy: r.busy, Reason: r.reason, Held: r.held, InFlight: r.fwd.InFlight(),
		Served: r.served0 + r.fwd.served.Load(), Offered: r.offered,
		Models: countModels(r.backends), NotFound: r.cfg.notFound(r.backends), StateError: r.stateErr, TokenError: r.tokenErr,
	}
	r.mu.Unlock()
	_ = writeJSON(statusPath(r.dir), st)
}

// Run serves until ctx ends.
func (r *Runner) Run(ctx context.Context) error {
	cur := r.creds.Current()
	r.logf("apiary-machine %s %s/%s, machine %s (%s), to %s", version, runtime.GOOS, runtime.GOARCH, cur.Name, cur.DeviceID, r.proxy.Host)
	// Every start refreshes: a restart is a reconnect.
	r.refresh(ctx, r.creds.RefreshNow)
	r.discover(ctx)
	r.checkBusy(ctx)
	r.maybePostState(ctx)
	r.writeStatus()

	go r.pool(ctx)
	tick := time.NewTicker(r.tick)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			r.srv.Close()
			r.mu.Lock()
			r.stopping = true
			r.mu.Unlock()
			r.refreshWG.Wait()
			r.writeStatus()
			return nil
		case <-tick.C:
		case <-r.stateKick:
			// A job started or ended, or a connection came or went.
			r.maybePostState(ctx)
			r.writeStatus()
			continue
		}
		r.mu.Lock()
		rediscover := !r.discovering && time.Since(r.lastDiscover) >= r.discoverEvery
		if rediscover {
			r.discovering = true
		}
		r.mu.Unlock()
		if rediscover {
			// Hashing a new model file takes minutes; the loop goes on.
			go r.discover(ctx)
		}
		r.checkBusy(ctx)
		r.maybePostState(ctx)
		r.refreshInBackground(ctx)
		r.writeStatus()
	}
}

// refreshInBackground runs the timer's refresh beside the loop, one at a
// time: a refresh retrying a lost reply holds for up to the grace, and the
// busy checks and state posts go on meanwhile. Nothing is due most ticks,
// and that is known without a lock.
func (r *Runner) refreshInBackground(ctx context.Context) {
	if r.creds.quiet(false) {
		return
	}
	r.mu.Lock()
	if r.refreshing {
		r.mu.Unlock()
		return
	}
	r.refreshing = true
	r.mu.Unlock()
	go func() {
		r.refresh(ctx, r.creds.RefreshIfDue)
		r.mu.Lock()
		r.refreshing = false
		r.mu.Unlock()
	}()
}

// declaredSig names what is declared: each backend's address and its
// models' ids, in order.
func declaredSig(backends []*Backend) string {
	var b strings.Builder
	for _, be := range backends {
		b.WriteString(be.Kind + " " + be.URL)
		for _, m := range be.Models {
			if m.declared() {
				b.WriteString(" " + m.ID)
			}
		}
		b.WriteString("\n")
	}
	return b.String()
}
