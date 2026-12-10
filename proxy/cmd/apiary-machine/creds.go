package main

// The machine's sign-in: the device flow's refresh credential and access
// token, refreshed the way Apiary's device sign-in (Scry) asks:
//
//   - The access token lives 24 h; it is refreshed once under 12 h remains,
//     on a timer while the connector runs, and on every reconnect.
//   - The refresh credential rotates on every use. One process at a time
//     refreshes: it holds refresh.lock and, holding it, re-reads the
//     credential; if another process rotated it meanwhile, it takes that one
//     and sends nothing (sending the old one would read as theft).
//   - The successor is written (one file, atomically) before it is used. If
//     that write fails, the successor lives in memory only: the write is
//     tried again on every tick, and the disk's spent copy is never read
//     over it.
//   - A refresh whose reply is lost may be sent again with the same
//     credential only inside Scry's 120 s grace. The time it first went out
//     is written once the connection is up and the request is about to be
//     written (a kill while dialling leaves the credential as good as it
//     was), so a restart knows too. Each send has a deadline of that time
//     plus the grace less a margin: nothing is written to Scry after it.
//     Past it the credential is in doubt and is never sent again: sending it
//     would revoke the device if Scry had rotated it. The machine enrols
//     again.

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	refreshBelow = 12 * time.Hour    // Scry refreshes a 24 h token once under 12 h remain
	refreshGrace = 120 * time.Second // Scry answers a replaced credential again for 120 s
	// graceMargin keeps the last retry this far inside the grace, for the
	// clocks and the trip.
	graceMargin = 15 * time.Second
	// reconnectRefreshEvery is how often a reconnect refreshes at most: a
	// connection that drops and comes back every minute must not rotate the
	// credential every minute.
	reconnectRefreshEvery = 10 * time.Minute
)

// Credential is credential.json: everything the device flow gave, in one
// file so that one rename replaces all of it.
type Credential struct {
	DeviceID    string `json:"device_id"`
	Name        string `json:"name"`
	Tenant      string `json:"tenant,omitempty"` // the token's mem
	Kind        string `json:"kind,omitempty"`   // the token's kind
	Refresh     string `json:"refresh"`
	RefreshExp  int64  `json:"refresh_exp"`
	Access      string `json:"access"`
	AccessExp   int64  `json:"access_exp"`
	RefreshedAt int64  `json:"refreshed_at,omitempty"`
	// SentAt is when a refresh with Refresh went out and got no answer: the
	// credential is in doubt from then on (see the file's header).
	SentAt int64 `json:"refresh_sent_at,omitempty"`
	// Dead is Apiary's word when it refused the credential (invalid,
	// expired, revoked): the machine must enrol again.
	Dead string `json:"dead,omitempty"`
}

var (
	errNotEnrolled = errors.New("this machine is not enrolled: run 'apiary-machine enrol --name <name>'")
	errInDoubt     = errors.New("a refresh got no answer for 120 s, so this machine's sign-in may have rotated without it; sending it again could revoke the machine: run 'apiary-machine enrol --name <name>'")
)

// deadError is Apiary refusing the credential.
type deadError struct{ status string }

func (e deadError) Error() string {
	return fmt.Sprintf("Apiary refused this machine's sign-in (%s): run 'apiary-machine enrol --name <name>'", e.status)
}

// Creds holds the credential in memory and refreshes it.
type Creds struct {
	dir    string
	relay  string // the proxy's /_switch/device
	client *http.Client
	now    func() time.Time
	// retryWaits are the pauses between sends of one in-doubt credential,
	// all inside the grace.
	retryWaits []time.Duration

	mu          sync.Mutex
	cur         Credential
	unwritten   bool // cur is a successor the disk does not hold yet
	lastAttempt time.Time
}

func credPath(dir string) string { return filepath.Join(dir, "credential.json") }

func newRelayClient() *http.Client {
	return &http.Client{
		Timeout: 30 * time.Second,
		// A redirect would carry the credential elsewhere: never followed.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			Proxy:               nil, // never through a proxy in the environment
			DialContext:         (&net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
			TLSHandshakeTimeout: 15 * time.Second,
			ForceAttemptHTTP2:   false,
		},
	}
}

func loadCreds(dir, proxy string) (*Creds, error) {
	c := &Creds{
		dir:        dir,
		relay:      proxy + "/_switch/device",
		client:     newRelayClient(),
		now:        time.Now,
		retryWaits: []time.Duration{2 * time.Second, 5 * time.Second, 10 * time.Second, 20 * time.Second, 30 * time.Second},
	}
	found, err := readJSON(credPath(dir), &c.cur)
	if err != nil {
		return nil, err
	}
	if !found || c.cur.Refresh == "" {
		return nil, errNotEnrolled
	}
	return c, nil
}

// Current is the credential as this process last knew it.
func (c *Creds) Current() Credential {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

// Token is the access token to present.
func (c *Creds) Token() string { return c.Current().Access }

func (c *Creds) set(cr Credential) {
	c.mu.Lock()
	c.cur = cr
	c.mu.Unlock()
}

func (c *Creds) due(cr Credential) bool {
	return time.Unix(cr.AccessExp, 0).Sub(c.now()) < refreshBelow
}

// RefreshIfDue refreshes when under 12 h of the token remains: the timer.
func (c *Creds) RefreshIfDue(ctx context.Context) (bool, error) {
	return c.refresh(ctx, false)
}

// RefreshNow refreshes whatever the clock says: at start and on a reconnect.
func (c *Creds) RefreshNow(ctx context.Context) (bool, error) {
	return c.refresh(ctx, true)
}

// RefreshOnReconnect is RefreshNow at most once per reconnectRefreshEvery,
// and whenever the token is due.
func (c *Creds) RefreshOnReconnect(ctx context.Context) (bool, error) {
	c.mu.Lock()
	recent := !c.lastAttempt.IsZero() && c.now().Sub(c.lastAttempt) < reconnectRefreshEvery
	c.mu.Unlock()
	if recent {
		return c.RefreshIfDue(ctx)
	}
	return c.RefreshNow(ctx)
}

// quiet says, from memory, that a refresh has nothing to do: not forced,
// not due, nothing unwritten, not refused. It takes no lock.
func (c *Creds) quiet(force bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !force && !c.unwritten && c.cur.Dead == "" && !c.due(c.cur)
}

func (c *Creds) refresh(ctx context.Context, force bool) (bool, error) {
	if c.quiet(force) {
		return false, nil
	}
	l, err := lockFileCtx(ctx, filepath.Join(c.dir, "refresh.lock"))
	if err != nil {
		return false, fmt.Errorf("refresh lock: %w", err)
	}
	defer l.unlock()

	c.mu.Lock()
	unwritten, mine := c.unwritten, c.cur
	c.mu.Unlock()
	if unwritten {
		// This process holds the live successor and the disk the spent one:
		// write it before anything, and never read the disk over it.
		if err := writeJSON(credPath(c.dir), mine); err != nil {
			return false, fmt.Errorf("the refreshed sign-in is still unwritten (%v); it holds in memory and is written again on the next try", err)
		}
		c.mu.Lock()
		c.unwritten = false
		c.mu.Unlock()
	}

	var disk Credential
	found, err := readJSON(credPath(c.dir), &disk)
	if err != nil {
		return false, err
	}
	if !found || disk.Refresh == "" {
		return false, errNotEnrolled
	}
	if disk.Refresh != mine.Refresh {
		// Another process rotated it while this one waited: use theirs.
		c.set(disk)
		if disk.Dead == "" && !c.due(disk) {
			return false, nil
		}
	}
	if disk.Dead != "" {
		c.set(disk)
		return false, deadError{disk.Dead}
	}
	if !force && !c.due(disk) {
		c.set(disk)
		return false, nil
	}
	c.mu.Lock()
	c.lastAttempt = c.now()
	c.mu.Unlock()

	if disk.SentAt != 0 && c.now().Sub(time.Unix(disk.SentAt, 0)) >= refreshGrace-graceMargin {
		c.set(disk)
		return false, errInDoubt
	}
	c.set(disk)
	// everSent: a request with this credential has gone out unanswered,
	// before this call or in it.
	everSent := disk.SentAt != 0
	// mark records the send, once, as the request is about to be written.
	mark := func() error {
		if disk.SentAt != 0 {
			return nil
		}
		marked := disk
		marked.SentAt = c.now().Unix()
		if err := writeJSON(credPath(c.dir), marked); err != nil {
			return err
		}
		disk = marked
		return nil
	}

	for attempt := 0; ; attempt++ {
		start := c.now()
		if disk.SentAt != 0 {
			start = time.Unix(disk.SentAt, 0)
		}
		// A send under way finishes even when the caller stops (a shutdown):
		// cut off, its answer would be lost and the credential left in
		// doubt. It is bounded by its deadline and the client's timeout;
		// waiting to retry is not, and ends with ctx.
		actx, cancel := context.WithDeadline(context.WithoutCancel(ctx), start.Add(refreshGrace-graceMargin))
		out, err := c.post(actx, disk, mark)
		cancel()
		if out.sent {
			everSent = true
		}
		switch {
		case err == nil && out.status == "ok":
			next := disk
			next.Refresh, next.RefreshExp = out.Refresh, out.RefreshExp
			next.Access, next.AccessExp = out.Access, out.AccessExp
			if out.DeviceID != "" {
				next.DeviceID = out.DeviceID
			}
			claims := tokenClaims(out.Access)
			if claims.Mem != "" {
				next.Tenant = claims.Mem
			}
			next.Kind = claims.Kind
			next.RefreshedAt = c.now().Unix()
			next.SentAt = 0
			next.Dead = ""
			werr := writeJSON(credPath(c.dir), next)
			c.mu.Lock()
			c.cur, c.unwritten = next, werr != nil
			c.mu.Unlock()
			if werr != nil {
				// The old credential is spent; the new one is in memory and
				// is written again on the next tick.
				return true, fmt.Errorf("the refreshed sign-in could not be written (%v); it holds in memory and is written again on the next try", werr)
			}
			return true, nil
		case err == nil && out.refused():
			disk.Dead, disk.SentAt = out.status, 0
			_ = writeJSON(credPath(c.dir), disk)
			c.set(disk)
			return false, deadError{out.status}
		case (err == nil || !out.sent) && !everSent:
			// Answered without spending (429, 400, an unknown body), or never
			// sent, and nothing went out before: as good as before.
			if disk.SentAt != 0 {
				disk.SentAt = 0
				_ = writeJSON(credPath(c.dir), disk)
			}
			c.set(disk)
			if err == nil {
				err = fmt.Errorf("refresh answered %s", out.what)
			}
			return false, err
		}
		c.set(disk)
		if err == nil {
			err = fmt.Errorf("refresh answered %s", out.what)
		}
		// Sent, and the answer was lost: the same credential again, only
		// inside the grace.
		if attempt >= len(c.retryWaits) {
			return false, fmt.Errorf("refresh: no answer (%v); the next try is inside the grace or never", err)
		}
		wait := c.retryWaits[attempt]
		if c.now().Add(wait).Sub(time.Unix(disk.SentAt, 0)) >= refreshGrace-graceMargin {
			return false, fmt.Errorf("refresh: no answer (%v), and the grace is spent", err)
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(wait):
		}
	}
}

// refreshOut is what one refresh request came to.
type refreshOut struct {
	sent   bool   // the request's bytes left this machine
	status string // Scry's status, when it answered one
	what   string // the answer in words, for a log
	refreshReply
}

func (o refreshOut) refused() bool {
	switch o.status {
	case "invalid", "expired", "revoked":
		return true
	}
	return false
}

type refreshReply struct {
	Status     string `json:"status"`
	DeviceID   string `json:"device_id"`
	Name       string `json:"name"`
	Access     string `json:"access"`
	AccessExp  int64  `json:"access_exp"`
	Refresh    string `json:"refresh"`
	RefreshExp int64  `json:"refresh_exp"`
	Error      string `json:"error"`
}

// post sends one refresh. err is non-nil when the answer was lost or is not
// one Scry gives; out.sent says whether the request had left by then.
func (c *Creds) post(ctx context.Context, cr Credential, mark func() error) (refreshOut, error) {
	var out refreshOut
	// The access token goes with it, expired or not: the relay charges the
	// refresh to this device by it, and never forwards it.
	data, _ := json.Marshal(map[string]string{"refresh": cr.Refresh, "access": cr.Access})
	body := &markedBody{data: data, mark: mark}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.relay+"/refresh", body)
	if err != nil {
		return out, err
	}
	req.ContentLength = int64(len(data)) // no GetBody: the transport never replays it
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent())
	resp, err := c.client.Do(req)
	out.sent = body.sent()
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	data, err = io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return out, fmt.Errorf("refresh reply cut off: %w", err)
	}
	switch {
	case resp.StatusCode == http.StatusOK:
		if err := json.Unmarshal(data, &out.refreshReply); err != nil {
			return out, fmt.Errorf("refresh reply is not JSON")
		}
		out.status = out.Status
		switch out.status {
		case "ok":
			if out.Refresh == "" || out.Access == "" || out.AccessExp == 0 {
				return out, fmt.Errorf("refresh reply carries no credential")
			}
			return out, nil
		case "invalid", "expired", "revoked":
			return out, nil
		}
		out.what = fmt.Sprintf("status %q", out.status)
		return out, nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusBadRequest:
		// The relay's limiter and a malformed body never reach Scry.
		out.sent = false
		out.what = fmt.Sprintf("HTTP %d", resp.StatusCode)
		return out, nil
	default:
		// A 5xx (the relay's scry_unavailable included) can come after Scry
		// spent the credential: in doubt.
		return out, fmt.Errorf("refresh answered HTTP %d", resp.StatusCode)
	}
}

// markedBody is a refresh's body. Its first read, made once the connection
// is up and the request is being written, records the send (mark); if that
// can't be recorded, the read fails and the request goes out incomplete,
// which the relay never passes on.
type markedBody struct {
	data   []byte
	mark   func() error
	mu     sync.Mutex
	marked bool
	closed bool // the request is over: a late read marks nothing
	off    int
}

func (b *markedBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, errors.New("the refresh is over")
	}
	if !b.marked {
		if err := b.mark(); err != nil {
			return 0, fmt.Errorf("could not record the refresh before sending it: %w", err)
		}
		b.marked = true
	}
	if b.off >= len(b.data) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.off:])
	b.off += n
	return n, nil
}

// sent ends the body and says whether the send was recorded.
func (b *markedBody) sent() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return b.marked
}

// claims are the access token's claims the connector shows; the proxy
// verifies the token, this only reads it.
type claims struct {
	Sub  string `json:"sub"`
	Name string `json:"name"`
	Mem  string `json:"mem"`
	Kind string `json:"kind"`
	Exp  int64  `json:"exp"`
}

func tokenClaims(tok string) claims {
	var c claims
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return c
	}
	data, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return c
	}
	_ = json.Unmarshal(data, &c)
	return c
}
