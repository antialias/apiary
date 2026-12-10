package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func credsFor(t *testing.T, dir, proxy string) *Creds {
	t.Helper()
	c, err := loadCreds(dir, proxy)
	if err != nil {
		t.Fatal(err)
	}
	c.retryWaits = []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond}
	return c
}

func diskCred(t *testing.T, dir string) Credential {
	t.Helper()
	var c Credential
	if _, err := readJSON(credPath(dir), &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestRefreshRotatesAndWritesFirst(t *testing.T) {
	p := newFakeProxy(t)
	cred := p.scry.credential(time.Now().Add(20 * time.Hour))
	dir := home(t, Config{Proxy: p.URL}, &cred)
	c := credsFor(t, dir, p.URL)

	// Not due: the timer sends nothing.
	if did, err := c.RefreshIfDue(context.Background()); did || err != nil {
		t.Fatalf("not due: %v %v", did, err)
	}
	if n, _, _, _ := p.scry.stats(); n != 0 {
		t.Fatalf("%d refreshes when not due", n)
	}
	// A reconnect refreshes whatever the clock says.
	if did, err := c.RefreshOnReconnect(context.Background()); !did || err != nil {
		t.Fatalf("reconnect: %v %v", did, err)
	}
	_, rotations, revoked, live := p.scry.stats()
	disk := diskCred(t, dir)
	if rotations != 1 || revoked || disk.Refresh != live || c.Current().Refresh != live || disk.SentAt != 0 || disk.Kind != "machine" {
		t.Fatalf("rotations %d revoked %v, disk %+v", rotations, revoked, disk)
	}
	// A second reconnect inside ten minutes sends nothing: the token is fresh.
	c.RefreshOnReconnect(context.Background())
	if n, _, _, _ := p.scry.stats(); n != 1 {
		t.Errorf("a quick reconnect refreshed again (%d)", n)
	}
}

func TestRefreshAfterRestartRotates(t *testing.T) {
	p := newFakeProxy(t)
	cred := p.scry.credential(time.Now().Add(20 * time.Hour))
	dir := home(t, Config{Proxy: p.URL}, &cred)
	if _, err := credsFor(t, dir, p.URL).RefreshNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The process ends; the next one starts from what was written.
	c := credsFor(t, dir, p.URL)
	if did, err := c.RefreshNow(context.Background()); !did || err != nil {
		t.Fatalf("after restart: %v %v", did, err)
	}
	_, rotations, revoked, live := p.scry.stats()
	if rotations != 2 || revoked || diskCred(t, dir).Refresh != live {
		t.Fatalf("rotations %d, revoked %v", rotations, revoked)
	}
}

func TestRefreshAfterCrashInsideGraceRotates(t *testing.T) {
	// The last process sent a refresh 30 s ago and died before the answer:
	// Scry rotated, and the file still holds the spent credential, marked.
	p := newFakeProxy(t)
	cred := p.scry.credential(time.Now().Add(20 * time.Hour))
	p.scry.mu.Lock()
	p.scry.rotate()
	p.scry.rotated[cred.Refresh] = time.Now().Add(-30 * time.Second)
	p.scry.mu.Unlock()
	cred.SentAt = time.Now().Add(-30 * time.Second).Unix()
	dir := home(t, Config{Proxy: p.URL}, &cred)
	c := credsFor(t, dir, p.URL)
	if did, err := c.RefreshNow(context.Background()); !did || err != nil {
		t.Fatalf("%v %v", did, err)
	}
	_, _, revoked, live := p.scry.stats()
	if revoked || diskCred(t, dir).Refresh != live || diskCred(t, dir).SentAt != 0 {
		t.Fatalf("revoked %v; disk %+v", revoked, diskCred(t, dir))
	}
}

func TestLostReplyRetriedInsideGraceRotates(t *testing.T) {
	p := newFakeProxy(t)
	cred := p.scry.credential(time.Now().Add(2 * time.Hour))
	p.scry.mu.Lock()
	p.scry.drop = 1 // Scry rotates, and its answer is lost on the way
	p.scry.mu.Unlock()
	dir := home(t, Config{Proxy: p.URL}, &cred)
	c := credsFor(t, dir, p.URL)
	if did, err := c.RefreshIfDue(context.Background()); !did || err != nil {
		t.Fatalf("%v %v", did, err)
	}
	refreshes, rotations, revoked, live := p.scry.stats()
	if refreshes != 2 || rotations != 2 || revoked || diskCred(t, dir).Refresh != live {
		t.Fatalf("refreshes %d rotations %d revoked %v", refreshes, rotations, revoked)
	}
}

func TestPastTheGraceNothingIsSent(t *testing.T) {
	p := newFakeProxy(t)
	cred := p.scry.credential(time.Now().Add(2 * time.Hour))
	cred.SentAt = time.Now().Add(-110 * time.Second).Unix()
	dir := home(t, Config{Proxy: p.URL}, &cred)
	_, err := credsFor(t, dir, p.URL).RefreshNow(context.Background())
	if !errors.Is(err, errInDoubt) {
		t.Fatalf("err %v", err)
	}
	if n, _, revoked, _ := p.scry.stats(); n != 0 || revoked {
		t.Fatalf("%d refreshes sent, revoked %v", n, revoked)
	}
}

func TestRefreshRefusedMarksDead(t *testing.T) {
	p := newFakeProxy(t)
	cred := p.scry.credential(time.Now().Add(2 * time.Hour))
	cred.Refresh = randomCred() // one Scry never issued
	dir := home(t, Config{Proxy: p.URL}, &cred)
	c := credsFor(t, dir, p.URL)
	var dead deadError
	if _, err := c.RefreshNow(context.Background()); !errors.As(err, &dead) || dead.status != "invalid" {
		t.Fatalf("err %v", err)
	}
	if diskCred(t, dir).Dead != "invalid" {
		t.Fatalf("not marked dead")
	}
	// Never sent again.
	c.RefreshNow(context.Background())
	if n, _, _, _ := p.scry.stats(); n != 1 {
		t.Errorf("a dead credential was sent again (%d)", n)
	}
}

func TestRateLimitedRefreshIsNotInDoubt(t *testing.T) {
	limited := serve(t, httpHandlerStatus(429))
	p := newFakeProxy(t)
	cred := p.scry.credential(time.Now().Add(2 * time.Hour))
	dir := home(t, Config{Proxy: limited.URL}, &cred)
	if _, err := credsFor(t, dir, limited.URL).RefreshNow(context.Background()); err == nil {
		t.Fatal("no error")
	}
	if d := diskCred(t, dir); d.SentAt != 0 || d.Dead != "" {
		t.Fatalf("a 429 left the credential in doubt: %+v", d)
	}
}

// Two connector processes on one credential: both start a refresh at once
// and only one reaches Scry; the other takes the successor from the file.
func TestTwoProcessesRefreshOnce(t *testing.T) {
	p := newFakeProxy(t)
	p.scry.mu.Lock()
	p.scry.delay = 300 * time.Millisecond // both are waiting while one is out
	p.scry.mu.Unlock()
	cred := p.scry.credential(time.Now().Add(20 * time.Hour))
	dir := home(t, Config{Proxy: p.URL}, &cred)
	gate := t.TempDir()

	var cmds []*exec.Cmd
	for i := 0; i < 2; i++ {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRefreshChild$")
		cmd.Env = append(os.Environ(), "APIARY_TEST_CHILD="+fmt.Sprint(i), "APIARY_TEST_DIR="+dir,
			"APIARY_TEST_PROXY="+p.URL, "APIARY_TEST_GATE="+gate)
		out, _ := os.Create(filepath.Join(gate, fmt.Sprintf("out%d", i)))
		cmd.Stdout, cmd.Stderr = out, out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		cmds = append(cmds, cmd)
	}
	waitFor(t, "both children loaded the credential", 20*time.Second, func() bool {
		_, e0 := os.Stat(filepath.Join(gate, "ready0"))
		_, e1 := os.Stat(filepath.Join(gate, "ready1"))
		return e0 == nil && e1 == nil
	})
	os.WriteFile(filepath.Join(gate, "go"), nil, 0o600)
	for i, cmd := range cmds {
		if err := cmd.Wait(); err != nil {
			out, _ := os.ReadFile(filepath.Join(gate, fmt.Sprintf("out%d", i)))
			t.Fatalf("child %d: %v\n%s", i, err, out)
		}
	}
	refreshes, rotations, revoked, live := p.scry.stats()
	if refreshes != 1 || rotations != 1 || revoked {
		t.Fatalf("refreshes %d rotations %d revoked %v", refreshes, rotations, revoked)
	}
	for i := 0; i < 2; i++ {
		got, _ := os.ReadFile(filepath.Join(gate, fmt.Sprintf("cred%d", i)))
		if string(got) != live {
			t.Errorf("child %d holds %q, the live one is %q", i, got, live)
		}
	}
}

// TestRefreshChild is one process of TestTwoProcessesRefreshOnce.
func TestRefreshChild(t *testing.T) {
	i := os.Getenv("APIARY_TEST_CHILD")
	if i == "" {
		t.Skip("a child of TestTwoProcessesRefreshOnce")
	}
	dir, gate := os.Getenv("APIARY_TEST_DIR"), os.Getenv("APIARY_TEST_GATE")
	c, err := loadCreds(dir, os.Getenv("APIARY_TEST_PROXY"))
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(gate, "ready"+i), nil, 0o600)
	for {
		if _, err := os.Stat(filepath.Join(gate, "go")); err == nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	// A reconnect: the refresh that would rotate the credential twice if
	// the lock and the re-read were not there.
	if _, err := c.RefreshNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(gate, "cred"+i), []byte(c.Current().Refresh), 0o600)
}

// The successor could not be written: the process keeps the live one,
// never takes the disk's spent one back, and writes it on the next try.
func TestSuccessorWriteFailsKeepsTheLiveOne(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root writes through 0500")
	}
	s := newFakeScry()
	var dir string
	failed := false
	srv := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_switch/device/refresh" && !failed {
			// Scry rotates; then the successor's rename will fail, once.
			failed = true
			w = chmodOnReply{w, dir}
		}
		s.ServeHTTP(w, r)
	}))
	cred := s.credential(time.Now().Add(20 * time.Hour)) // not due
	dir = home(t, Config{Proxy: srv.URL}, &cred)
	c := credsFor(t, dir, srv.URL)
	did, err := c.RefreshNow(context.Background())
	os.Chmod(dir, 0o700)
	_, _, _, live := s.stats()
	if !did || err == nil || c.Current().Refresh != live {
		t.Fatalf("refresh: %v %v; holds live %v", did, err, c.Current().Refresh == live)
	}
	if diskCred(t, dir).Refresh == live {
		t.Fatal("the write was meant to fail")
	}
	// The next tick, not due: the live one is written, not replaced.
	if _, err := c.RefreshIfDue(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c.Current().Refresh != live || diskCred(t, dir).Refresh != live {
		t.Fatalf("after the next tick: memory live %v, disk live %v", c.Current().Refresh == live, diskCred(t, dir).Refresh == live)
	}
	// And when due, it refreshes with the live one: no revocation.
	later := time.Now().Add(13 * time.Hour)
	c.now = func() time.Time { return later }
	s.mu.Lock()
	s.now = func() time.Time { return later }
	s.mu.Unlock()
	if did, err := c.RefreshIfDue(context.Background()); !did || err != nil {
		t.Fatalf("13 h later: %v %v", did, err)
	}
	if _, _, revoked, _ := s.stats(); revoked {
		t.Fatal("revoked")
	}
}

// A refresh that never got a connection leaves the credential as it was:
// the send is recorded only once the request is about to be written.
func TestUnreachableRelayRecordsNoSend(t *testing.T) {
	p := newFakeProxy(t)
	cred := p.scry.credential(time.Now().Add(2 * time.Hour))
	dead := "http://127.0.0.1:1"
	dir := home(t, Config{Proxy: dead}, &cred)
	if _, err := credsFor(t, dir, dead).RefreshNow(context.Background()); err == nil {
		t.Fatal("no error")
	}
	if d := diskCred(t, dir); d.SentAt != 0 {
		t.Fatalf("a refresh that never connected left the credential in doubt: %+v", d)
	}
}

// A retry's attempt ends at the first send plus the grace less the margin:
// nothing is written to Scry after it.
func TestRefreshAttemptEndsAtTheGrace(t *testing.T) {
	p := newFakeProxy(t)
	p.scry.mu.Lock()
	p.scry.delay = 3 * time.Second // the answer would come after the deadline
	p.scry.mu.Unlock()
	cred := p.scry.credential(time.Now().Add(2 * time.Hour))
	// Sent 103 s ago and unanswered: 2 s of the grace (less the margin) left.
	p.scry.mu.Lock()
	p.scry.rotate()
	p.scry.rotated[cred.Refresh] = time.Now().Add(-103 * time.Second)
	p.scry.mu.Unlock()
	cred.SentAt = time.Now().Add(-103 * time.Second).Unix()
	dir := home(t, Config{Proxy: p.URL}, &cred)
	start := time.Now()
	_, err := credsFor(t, dir, p.URL).RefreshNow(context.Background())
	if err == nil {
		t.Fatal("no error")
	}
	if d := time.Since(start); d > 2800*time.Millisecond {
		t.Errorf("the attempt ran %s, past its deadline", d)
	}
	if n, _, _, _ := p.scry.stats(); n != 1 {
		t.Errorf("%d sends; one, inside the grace, and none after", n)
	}
}

// Nothing due: no lock is taken, so a held lock costs nothing.
func TestNotDueTakesNoLock(t *testing.T) {
	p := newFakeProxy(t)
	cred := p.scry.credential(time.Now().Add(20 * time.Hour))
	dir := home(t, Config{Proxy: p.URL}, &cred)
	c := credsFor(t, dir, p.URL)
	l, err := lockFile(filepath.Join(dir, "refresh.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer l.unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if did, err := c.RefreshIfDue(ctx); did || err != nil {
		t.Fatalf("%v %v", did, err)
	}
	// Forced, it waits for the lock, and gives up with the context.
	if _, err := c.RefreshNow(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("forced under a held lock: %v", err)
	}
}

type chmodOnReply struct {
	http.ResponseWriter
	dir string
}

func (c chmodOnReply) WriteHeader(code int) {
	os.Chmod(c.dir, 0o500)
	c.ResponseWriter.WriteHeader(code)
}
