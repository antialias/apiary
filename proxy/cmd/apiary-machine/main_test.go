package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf16"
)

func TestEnrol(t *testing.T) {
	p := newFakeProxy(t)
	p.scry.approveAfter = 2
	dir := t.TempDir()
	var out bytes.Buffer
	e := &enrolment{dir: dir, proxy: p.URL, name: "desktop", out: &out, client: newRelayClient(), pause: time.Millisecond, now: time.Now}
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := p.scry.starts[0]; got["kind"] != "machine" || got["name"] != "desktop" {
		t.Errorf("start body %v", got)
	}
	if !strings.Contains(out.String(), "enter  ABCD2345") ||
		!strings.HasSuffix(out.String(), "enrolled: desktop (dev_abcdefghijklmnopqrstuvwxyz) in ten_abcdefghijklmnopqrstuvwxyz\n") {
		t.Errorf("printed:\n%s", out.String())
	}
	cred := diskCred(t, dir)
	if cred.Kind != "machine" || cred.Refresh == "" || cred.Tenant != "ten_abcdefghijklmnopqrstuvwxyz" {
		t.Errorf("credential %+v", cred)
	}
	if _, err := loadReceiptKey(dir); err != nil {
		t.Errorf("receipt key: %v", err)
	}
	if st, _ := os.Stat(credPath(dir)); runtime.GOOS != "windows" && st.Mode().Perm()&0o077 != 0 {
		t.Errorf("credential mode %v", st.Mode())
	}

	// A token minted without kind: enrolled, and told so.
	p.scry.kind = ""
	out.Reset()
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "note: Apiary signed this device in as a client") {
		t.Errorf("printed:\n%s", out.String())
	}

	e.name = "two words"
	if err := e.run(context.Background()); err == nil {
		t.Error("a name with a space was sent")
	}
}

func TestHours(t *testing.T) {
	at := func(h, m int) time.Time { return time.Date(2026, 12, 10, h, m, 0, 0, time.Local) }
	cases := []struct {
		hours string
		t     time.Time
		in    bool
	}{
		{"", at(12, 0), true},
		{"22-08", at(23, 0), true},
		{"22-08", at(3, 0), true},
		{"22-08", at(8, 0), false},
		{"22-08", at(12, 0), false},
		{"22:30-08:00", at(22, 15), false},
		{"22:30-08:00", at(22, 30), true},
		{"09-17", at(9, 0), true},
		{"09-17", at(17, 0), false},
	}
	for _, c := range cases {
		if got := inHours(c.hours, c.t); got != c.in {
			t.Errorf("%q at %s: %v", c.hours, c.t.Format("15:04"), got)
		}
	}
	for _, bad := range []string{"8", "22-22", "25-01", "aa-bb", "22-08-01"} {
		if _, _, err := parseHours(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestBusy(t *testing.T) {
	chat := &Backend{Kind: kindLlama, Up: true, Chat: true, Models: []*Model{{ID: "machine/m-0123456789ab", Kind: "chat", Serving: true}}}
	image := func(busy string, ok bool) *Backend {
		return &Backend{Kind: kindImage, Up: true, OK: ok, Busy: busy, Models: []*Model{{ID: "machine/q-0123456789ab", Kind: "image", Serving: true}}}
	}
	noon := time.Date(2026, 12, 10, 12, 0, 0, 0, time.Local)
	cases := []struct {
		name     string
		cfg      Config
		backends []*Backend
		card     bool
		busy     bool
		reason   string
		held     string
	}{
		{"idle", Config{}, []*Backend{chat}, false, false, "", ""},
		{"paused", Config{Paused: true}, []*Backend{chat}, false, true, "paused", "machine/m-0123456789ab: paused"},
		{"outside hours", Config{Hours: "22-08"}, []*Backend{chat}, false, true, "hours", "machine/m-0123456789ab: hours"},
		{"the card is someone's", Config{}, []*Backend{chat}, true, true, "card", "machine/m-0123456789ab: card"},
		{"the image host says busy", Config{}, []*Backend{image("card in use by game.exe", true)}, false, true, "card", "machine/q-0123456789ab: card"},
		{"the image host can't draw", Config{}, []*Backend{image("", false)}, false, true, "backend", "machine/q-0123456789ab: backend"},
		{"image only: the text rule doesn't apply", Config{}, []*Backend{image("", true)}, true, false, "", ""},
		{"nothing up", Config{}, []*Backend{{Kind: kindLlama}}, false, true, "backend", ""},
		{"a backend down is not declared, so not held", Config{}, []*Backend{{Kind: kindLlama, Models: chat.Models}, image("", true)}, true, false, "", ""},
		{"paused holds every model", Config{Paused: true}, []*Backend{chat, image("", true)}, false, true, "paused", "machine/m-0123456789ab: paused, machine/q-0123456789ab: paused"},
		{"text held by the card, images serve", Config{}, []*Backend{chat, image("", true)}, true, false, "", "machine/m-0123456789ab: card"},
		{"text held, the image host busy too", Config{}, []*Backend{chat, image("game.exe", true)}, true, true, "card", "machine/m-0123456789ab: card, machine/q-0123456789ab: card"},
		{"the image host busy, text serves", Config{}, []*Backend{chat, image("game.exe", true)}, false, false, "", "machine/q-0123456789ab: card"},
		{"a card the jobs own is never someone's", Config{Card: cardOwn}, []*Backend{chat, image("game.exe", true)}, true, false, "", ""},
		{"a card the jobs own: the image host still can't draw", Config{Card: cardOwn}, []*Backend{image("", false)}, false, true, "backend", "machine/q-0123456789ab: backend"},
		{"a card the jobs own: paused still holds", Config{Card: cardOwn, Paused: true}, []*Backend{chat}, true, true, "paused", "machine/m-0123456789ab: paused"},
	}
	for _, c := range cases {
		busy, reason, held := busyOf(c.cfg, noon, c.backends, c.card)
		if held := heldText(held); held != c.held {
			t.Errorf("%s: held %q", c.name, held)
		}
		if busy != c.busy || reason != c.reason {
			t.Errorf("%s: %v %q", c.name, busy, reason)
		}
	}
}

func TestOtherCompute(t *testing.T) {
	s := smi{run: func(context.Context, ...string) (string, error) {
		return "100, C:\\llama\\llama-server.exe, 9000\n200, /usr/bin/python3, 3000\n300, game.exe, 1200\n", nil
	}}
	if u := s.computeApps(context.Background(), map[int]bool{200: true}); u.otherMB != 1200 || !u.otherKnown || u.ownMB != 12000 || !u.perProcess {
		t.Errorf("%+v", u)
	}
	s.run = func(context.Context, ...string) (string, error) { return "300, game.exe, [N/A]\n", nil }
	if u := s.computeApps(context.Background(), nil); u.otherKnown || u.perProcess {
		t.Errorf("N/A memory taken as known: %+v", u)
	}
	s.run = func(context.Context, ...string) (string, error) { return "100, ollama, 5000\n", nil }
	if u := s.computeApps(context.Background(), nil); u.otherMB != 0 || !u.otherKnown || u.ownMB != 5000 {
		t.Errorf("only a backend: %+v", u)
	}
	// WDDM: no app's memory; the backends' own is not taken as 0.
	s.run = func(context.Context, ...string) (string, error) { return "100, llama-server.exe, [N/A]\n", nil }
	if u := s.computeApps(context.Background(), nil); u.perProcess || u.ownMB != 0 || !u.otherKnown {
		t.Errorf("WDDM: %+v", u)
	}
	s.run = func(context.Context, ...string) (string, error) { return "123456.5\n200000\n", nil }
	if e, ok := s.energyMJ(context.Background()); !ok || e != 323456.5 {
		t.Errorf("energy %v %v", e, ok)
	}
}

func TestServiceDefinitions(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "apiary machine")
	downloads := filepath.Join(t.TempDir(), "Downloads")
	os.MkdirAll(downloads, 0o700)
	exe := filepath.Join(downloads, "apiary-machine")
	os.WriteFile(exe, []byte("the program"), 0o755)
	for _, goos := range []string{"windows", "darwin", "linux"} {
		var ran []string
		s := service{goos: goos, home: t.TempDir(), user: `DESK\member`, uid: 501, exe: exe, dir: dir,
			run: func(name string, args ...string) (string, error) {
				ran = append(ran, name+" "+strings.Join(args, " "))
				return "", nil
			},
			runFree: func() bool { return true }}
		lines, err := s.install()
		if err != nil || len(lines) == 0 {
			t.Fatalf("%s install: %v", goos, err)
		}
		// The service runs a copy in the state folder, not the download.
		installed := s.installedExe()
		if got, err := os.ReadFile(installed); err != nil || string(got) != "the program" {
			t.Fatalf("%s: no copy at %s: %v", goos, installed, err)
		}
		s.exe = installed
		path, _ := s.definition()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		text := string(data)
		switch goos {
		case "windows":
			if data[0] != 0xFF || data[1] != 0xFE {
				t.Fatal("task XML has no UTF-16 byte-order mark")
			}
			u := make([]uint16, (len(data)-2)/2)
			for i := range u {
				u[i] = uint16(data[2+2*i]) | uint16(data[3+2*i])<<8
			}
			text = string(utf16.Decode(u))
			for _, want := range []string{"<LogonTrigger>", `DESK\member`, "<ExecutionTimeLimit>PT0S</ExecutionTimeLimit>", "<Command>" + installed + "</Command>",
				"<MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>", xmlText(`run --service --home "` + dir + `"`)} {
				if !strings.Contains(text, want) {
					t.Errorf("task XML lacks %q", want)
				}
			}
			// The running task is stopped before its exe is replaced.
			if ran[0] != "schtasks /End /TN apiary-machine" || ran[1] != "schtasks /Create /TN apiary-machine /XML "+path+" /F" || ran[2] != "schtasks /Run /TN apiary-machine" {
				t.Errorf("ran %q", ran)
			}
		case "darwin":
			if !strings.HasSuffix(path, "Library/LaunchAgents/wtf.apiary.machine.plist") ||
				!strings.Contains(text, "<string>"+installed+"</string>") || !strings.Contains(text, "<key>KeepAlive</key>") {
				t.Errorf("plist %s:\n%s", path, text)
			}
			if ran[len(ran)-1] != "launchctl bootstrap gui/501 "+path {
				t.Errorf("ran %q", ran)
			}
		case "linux":
			if !strings.HasSuffix(path, ".config/systemd/user/apiary-machine.service") ||
				!strings.Contains(text, `ExecStart="`+installed+`" "run" "--service" "--home"`) {
				t.Errorf("unit %s:\n%s", path, text)
			}
			if ran[1] != "systemctl --user enable --now apiary-machine.service" {
				t.Errorf("ran %q", ran)
			}
		}
		ran = nil
		if _, err := s.restart(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.remove(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s: definition left behind", goos)
		}
	}
}

func run(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errw bytes.Buffer
	code := realMain(args, &out, &errw)
	return code, out.String(), errw.String()
}

func TestCommands(t *testing.T) {
	dir := home(t, Config{}, nil)
	if code, out, _ := run(t, "version"); code != 0 || out != "apiary-machine "+version+" "+runtime.GOOS+"/"+runtime.GOARCH+"\n" {
		t.Errorf("version: %d %q", code, out)
	}
	if code, out, _ := run(t, "status"); code != 0 || !strings.HasPrefix(out, "not enrolled") {
		t.Errorf("status: %d %q", code, out)
	}
	if code, out, errw := run(t, "config", "--hours", "22-08", "--gpu-busy-mb", "2000", "--slots", "1"); code != 0 ||
		!strings.Contains(out, "hours: 22-08\ncard: share\ngpu-busy-mb: 2000\nslots: 1\n") {
		t.Errorf("config: %d %q %q", code, out, errw)
	}
	if code, out, _ := run(t, "config", "--card", "own"); code != 0 || !strings.Contains(out, "card: own\n") {
		t.Errorf("card own: %d %q", code, out)
	}
	if code, out, _ := run(t, "config", "--card", "share"); code != 0 || !strings.Contains(out, "card: share\n") {
		t.Errorf("card share: %d %q", code, out)
	}
	if code, _, _ := run(t, "config", "--card", "mine"); code != 2 {
		t.Errorf("card mine taken: %d", code)
	}
	if code, _, _ := run(t, "config", "--slots", "9"); code != 2 {
		t.Errorf("slots 9 taken: %d", code)
	}
	if code, _, _ := run(t, "config", "--backend", "ollama=http://203.0.113.5:11434"); code != 2 {
		t.Errorf("a backend off loopback taken: %d", code)
	}
	if code, out, _ := run(t, "config", "--backend", "ollama=off"); code != 0 || !strings.Contains(out, "backend ollama: off") {
		t.Errorf("backend off: %q", out)
	}
	if code, out, _ := run(t, "pause"); code != 0 || !strings.HasPrefix(out, "paused:") {
		t.Errorf("pause: %q", out)
	}
	cfg, _ := loadConfig(dir)
	if !cfg.Paused || cfg.Hours != "22-08" || cfg.Backends[kindOllama] != "off" {
		t.Errorf("config %+v", cfg)
	}
	run(t, "resume")
	if cfg, _ = loadConfig(dir); cfg.Paused {
		t.Error("still paused")
	}
	if code, _, _ := run(t, "service", "install"); code != 1 {
		t.Errorf("service install before enrol: %d", code)
	}
	if code, _, _ := run(t, "nonsense"); code != 2 {
		t.Errorf("unknown command: %d", code)
	}
}

func TestStatusLines(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.Local)
	cred := Credential{DeviceID: "dev_x", Name: "desktop", Tenant: "ten_y",
		RefreshedAt: now.Add(-time.Hour).Unix(), RefreshExp: now.Add(30 * 24 * time.Hour).Unix()}
	yes := true
	got := statusLines(Config{}, cred, Status{Attached: true, Offered: &yes, Models: 1}, true, now)
	want := "service: running; attached; busy: no; served: 0; token: refreshed 2026-12-10 11:00; sign-in lapses 2027-01-09 if off"
	if first := strings.SplitN(got, "\n", 2)[0]; first != want {
		t.Errorf("got  %q\nwant %q", first, want)
	}
	if !strings.Contains(got, "\noffered: yes\n") {
		t.Errorf("no offered line:\n%s", got)
	}
}

func TestRunRefusesASecondInstance(t *testing.T) {
	dir := home(t, Config{}, nil)
	l, ok, err := tryLockFile(filepath.Join(dir, "run.lock"))
	if err != nil || !ok {
		t.Fatal(err)
	}
	defer l.unlock()
	if code, _, errw := run(t, "run"); code != 1 || !strings.Contains(errw, "already running") {
		t.Errorf("%d %q", code, errw)
	}
}

func TestCardWatch(t *testing.T) {
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.Local)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	var c cardWatch
	idle := func(mb, util int) cardSample { return cardSample{usedMB: mb, util: util, ok: true} }
	steps := []struct {
		name     string
		t        time.Time
		s        cardSample
		inFlight int
		want     bool
	}{
		{"start: the backend's model loaded", at(0), idle(6000, 0), 0, false},
		{"a game starts drawing", at(5), idle(6500, 90), 0, true},
		{"the game holds memory in a menu", at(10), idle(10000, 3), 0, true},
		{"the game leaves", at(15), idle(6000, 0), 0, false},
		{"our job: utilization is ours", at(20), idle(9000, 99), 1, false},
		{"just after: still quiet", at(22), idle(9000, 5), 0, false},
		{"after the quiet: the job's model stays loaded, and is the backend's", at(40), idle(9000, 0), 0, false},
		{"the backend unloads: the baseline follows it down", at(45), idle(5000, 0), 0, false},
		{"another program takes 2.5 GB", at(50), idle(7500, 0), 0, true},
		{"no card", at(55), cardSample{}, 0, false},
	}
	for _, st := range steps {
		if got := c.observe(st.t, st.s, st.inFlight, 2000); got != st.want {
			t.Errorf("%s: %v", st.name, got)
		}
	}
}

func TestCardTotals(t *testing.T) {
	s := smi{run: func(context.Context, ...string) (string, error) { return "6000, 12\n1000, 40\n", nil }}
	if c := s.totals(context.Background()); !c.ok || c.usedMB != 7000 || c.util != 40 {
		t.Errorf("%+v", c)
	}
	s.run = func(context.Context, ...string) (string, error) { return "[N/A], 12\n", nil }
	if c := s.totals(context.Background()); c.ok {
		t.Errorf("N/A taken: %+v", c)
	}
}

func TestNormalizeProxy(t *testing.T) {
	good := map[string]string{
		"https://switch.example/":          "https://switch.example",
		"https://Switch.Example:8443/x/y?": "https://switch.example:8443",
		"http://127.0.0.1:8080/":           "http://127.0.0.1:8080",
		"http://localhost:9":               "http://localhost:9",
		"http://[::1]:9":                   "http://[::1]:9",
	}
	for in, want := range good {
		if got, err := normalizeProxy(in); err != nil || got != want {
			t.Errorf("%q: %q %v", in, got, err)
		}
	}
	for _, bad := range []string{"http://switch.example", "http://203.0.113.5:8080", "ftp://x", "switch.example", "https://u:p@switch.example"} {
		if _, err := normalizeProxy(bad); err == nil {
			t.Errorf("%q taken", bad)
		}
	}
	home(t, Config{}, nil)
	if code, _, _ := run(t, "config", "--proxy", "http://switch.example"); code != 2 {
		t.Errorf("config took an http proxy off loopback: %d", code)
	}
}

func TestEnrolWhileRunningRefused(t *testing.T) {
	dir := home(t, Config{Proxy: "http://127.0.0.1:1"}, nil)
	l, ok, err := tryLockFile(filepath.Join(dir, "run.lock"))
	if err != nil || !ok {
		t.Fatal(err)
	}
	defer l.unlock()
	if code, _, errw := run(t, "enrol", "--name", "desktop"); code != 1 || !strings.Contains(errw, "a connector is running") {
		t.Errorf("%d %q", code, errw)
	}
}

func TestIcaclsArgs(t *testing.T) {
	got := strings.Join(icaclsArgs(`C:\Users\m\apiary`, "S-1-5-21-1-2-3-1001"), " ")
	if got != `C:\Users\m\apiary /inheritance:r /grant:r *S-1-5-21-1-2-3-1001:(OI)(CI)F` {
		t.Errorf("%s", got)
	}
}

func TestPrivateHome(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("an access list, not a mode")
	}
	mode := func(dir string) os.FileMode { st, _ := os.Stat(dir); return st.Mode().Perm() }
	// Made new.
	dir := filepath.Join(t.TempDir(), "home")
	if err := ensureDir(dir); err != nil || mode(dir) != 0o700 {
		t.Fatalf("new: %v %v", err, mode(dir))
	}
	// There already, empty, as the member made it.
	dir = filepath.Join(t.TempDir(), "made")
	os.Mkdir(dir, 0o755)
	if err := ensureDir(dir); err != nil || mode(dir) != 0o700 {
		t.Fatalf("empty: %v %v", err, mode(dir))
	}
	// There already, ours, from before.
	dir = filepath.Join(t.TempDir(), "older")
	os.Mkdir(dir, 0o755)
	os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600)
	if err := ensureDir(dir); err != nil || mode(dir) != 0o700 {
		t.Fatalf("ours: %v %v", err, mode(dir))
	}
	// Someone else's folder is left alone, and refused.
	dir = filepath.Join(t.TempDir(), "documents")
	os.Mkdir(dir, 0o755)
	os.WriteFile(filepath.Join(dir, "letter.txt"), []byte("x"), 0o644)
	if err := ensureDir(dir); err == nil || mode(dir) != 0o755 {
		t.Fatalf("someone's folder: %v %v", err, mode(dir))
	}
}

func TestManagedAccess(t *testing.T) {
	t.Setenv("APIARY_MACHINE_ACCESS", "managed")
	mode := func(dir string) os.FileMode { st, _ := os.Stat(dir); return st.Mode().Perm() }
	// The installer's folder: used, its access left as the installer set it.
	dir := filepath.Join(t.TempDir(), "home")
	os.Mkdir(dir, 0o750)
	os.Chmod(dir, 0o750)
	os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600)
	if err := ensureDir(dir); err != nil {
		t.Fatalf("managed: %v", err)
	}
	if runtime.GOOS != "windows" && mode(dir) != 0o750 {
		t.Errorf("managed folder's mode changed to %v", mode(dir))
	}
	// Still refused unless it is the connector's own.
	other := filepath.Join(t.TempDir(), "documents")
	os.Mkdir(other, 0o755)
	os.WriteFile(filepath.Join(other, "letter.txt"), []byte("x"), 0o644)
	if err := ensureDir(other); err == nil || !strings.Contains(err.Error(), "holds other files") {
		t.Errorf("someone's folder: %v", err)
	}
	// Never made: made here it would take its parent's access.
	missing := filepath.Join(t.TempDir(), "missing")
	if err := ensureDir(missing); err == nil || !strings.Contains(err.Error(), "the installer makes it") {
		t.Errorf("missing: %v", err)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Errorf("missing folder was made: %v", err)
	}
	// Any other value is refused, not taken as unset.
	t.Setenv("APIARY_MACHINE_ACCESS", "shared")
	if err := ensureDir(filepath.Join(t.TempDir(), "x")); err == nil || !strings.Contains(err.Error(), "APIARY_MACHINE_ACCESS") {
		t.Errorf("unknown value: %v", err)
	}
}

func TestRotatedLogIsOurs(t *testing.T) {
	dir := t.TempDir()
	for _, f := range []string{"config.json", "apiary-machine.log", "apiary-machine.log.1"} {
		os.WriteFile(filepath.Join(dir, f), []byte("x"), 0o600)
	}
	if ours, err := ownFolder(dir); err != nil || !ours {
		t.Errorf("a folder with the set-aside log: %v %v", ours, err)
	}
}

func TestIcaclsByFullPath(t *testing.T) {
	if got := icaclsExe(`D:\Win`); got != `D:\Win\System32\icacls.exe` {
		t.Errorf("%s", got)
	}
	if got := icaclsExe(""); got != `C:\Windows\System32\icacls.exe` {
		t.Errorf("%s", got)
	}
}

func TestStatusSaysWhatIsHeld(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.Local)
	got := statusLines(Config{}, Credential{}, Status{Attached: true, Held: map[string]string{"machine/m-0123456789ab": "card"}}, true, now)
	if !strings.HasPrefix(got, "service: running; attached; busy: no (held: machine/m-0123456789ab: card)") {
		t.Errorf("%s", got)
	}
}

func TestStatusSaysJobsFinish(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.Local)
	got := statusLines(Config{Paused: true}, Credential{}, Status{Attached: true, Busy: true, Reason: "paused", InFlight: 1}, true, now)
	if !strings.HasPrefix(got, "service: running; attached; busy: paused (1 job finishing)") {
		t.Errorf("%s", got)
	}
}

// A backend restarted with a bigger model, on an idle card: where the card
// counts per-process memory, the backend's own is never someone else's.
func TestCardWatchBackendsOwnMemory(t *testing.T) {
	var c cardWatch
	t0 := time.Now()
	c.observe(t0, cardSample{usedMB: 9000, ownMB: 8000, ok: true}, 0, 2000)
	for i := 1; i <= 5; i++ {
		if c.observe(t0.Add(time.Duration(i)*time.Hour), cardSample{usedMB: 21000, ownMB: 20000, ok: true}, 0, 2000) {
			t.Fatalf("hour %d: an idle card holding only the backend's new model is busy", i)
		}
	}
	// A game beside it still is.
	if !c.observe(t0.Add(6*time.Hour), cardSample{usedMB: 25000, ownMB: 20000, ok: true}, 0, 2000) {
		t.Error("a game holding 4 GB not seen")
	}
}
