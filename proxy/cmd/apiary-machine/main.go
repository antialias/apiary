// Command apiary-machine is the connector a member runs on a computer that
// serves models to Apiary: it finds the model
// servers already running on the machine's loopback, declares the models its
// member names in the serve list (none until they name one), keeps a
// few outbound connections open to the switch proxy so the proxy can send it
// jobs, forwards only the declared models' routes, signs a statement of each
// job, and says when the machine is busy. Standard library only; no build tag:
// it is the same in both editions, and builds for windows/amd64,
// windows/arm64, darwin/arm64, linux/amd64 and linux/arm64.
//
//	apiary-machine enrol --name NAME     sign the machine in (device flow, kind machine)
//	apiary-machine discover              what it finds, with model ids, and what it serves
//	apiary-machine run                   serve, in the foreground
//	apiary-machine status                what the running connector says
//	apiary-machine pause | resume        say busy (paused), or stop saying it
//	apiary-machine config [flags]        hours, GPU-busy threshold, slots, backends, serve list
//	apiary-machine service install|remove|restart
//	apiary-machine version
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"os/user"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// version is set at build time (-ldflags "-X main.version=…").
var version = "dev"

func init() {
	if version != "dev" {
		return
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "vcs.revision" && len(s.Value) >= 12 {
				version = "dev+" + s.Value[:12]
			}
		}
	}
}

func userAgent() string { return "apiary-machine/" + version }

const usage = `apiary-machine: serve this computer's models to Apiary

  enrol --name NAME [--proxy URL]   sign this machine in (approve it at apiary.wtf/devices)
  discover                          list the backends and models, and which it serves
  run                               serve, in the foreground
  status                            what the running connector says
  pause | resume                    say busy (paused) | stop saying it
  config [--hours 22-08|always] [--card share|own] [--gpu-busy-mb N] [--slots N] [--proxy URL]
         [--backend KIND=URL|off|default] [--model-file NAME=PATH[,PATH]]
         [--serve NAME[,NAME…]|none]
  service install | remove | restart
  version
`

func main() {
	os.Exit(realMain(os.Args[1:], os.Stdout, os.Stderr))
}

func realMain(args []string, out, errw io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(errw, usage)
		return 2
	}
	fail := func(err error) int {
		fmt.Fprintf(errw, "apiary-machine %s: %v\n", args[0], err)
		return 1
	}
	var err error
	switch args[0] {
	case "version", "--version":
		fmt.Fprintf(out, "apiary-machine %s %s/%s\n", version, runtime.GOOS, runtime.GOARCH)
		return 0
	case "enrol", "enroll":
		err = cmdEnrol(args[1:], out)
	case "discover":
		err = cmdDiscover(args[1:], out, errw)
	case "run":
		err = cmdRun(args[1:], out)
	case "status":
		err = cmdStatus(args[1:], out)
	case "pause", "resume":
		err = cmdPause(args[0] == "pause", out)
	case "config":
		err = cmdConfig(args[1:], out)
	case "service":
		err = cmdService(args[1:], out)
	case "help", "-h", "--help":
		fmt.Fprint(out, usage)
		return 0
	default:
		fmt.Fprintf(errw, "apiary-machine: unknown command %q\n\n%s", args[0], usage)
		return 2
	}
	if err != nil {
		var ue usageError
		if errors.As(err, &ue) {
			fmt.Fprintf(errw, "apiary-machine %s: %v\n", args[0], err)
			return 2
		}
		return fail(err)
	}
	return 0
}

type usageError struct{ msg string }

func (e usageError) Error() string { return e.msg }

func newFlags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

func parseFlags(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return usageError{err.Error()}
	}
	if fs.NArg() > 0 {
		return usageError{fmt.Sprintf("unexpected argument %q", fs.Arg(0))}
	}
	return nil
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// ---- enrol ----

func cmdEnrol(args []string, out io.Writer) error {
	fs := newFlags("enrol")
	name := fs.String("name", "", "")
	proxy := fs.String("proxy", "", "")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	dir, err := stateDir()
	if err != nil {
		return err
	}
	cfg, err := loadConfig(dir)
	if err != nil {
		return err
	}
	if *proxy != "" {
		p, err := normalizeProxy(*proxy)
		if err != nil {
			return usageError{err.Error()}
		}
		cfg.Proxy = p
		if err := saveConfig(dir, cfg); err != nil {
			return err
		}
	}
	if _, err := normalizeProxy(cfg.proxy()); err != nil {
		return err
	}
	// No connector runs on this folder while it enrols: its credential is
	// about to be replaced.
	run, ok, err := tryLockFile(filepath.Join(dir, "run.lock"))
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("a connector is running on this machine: stop it first ('apiary-machine service remove', or Ctrl-C the one in a terminal), then enrol")
	}
	defer run.unlock()
	if *name == "" {
		h, _ := os.Hostname()
		*name = labelBad.ReplaceAllString(strings.ToLower(h), "-")
	}
	ctx, cancel := signalContext()
	defer cancel()
	e := &enrolment{dir: dir, proxy: cfg.proxy(), name: *name, out: out, client: newRelayClient(), pause: 5 * time.Second, now: time.Now}
	e.client.Timeout = 0 // each call carries its own deadline; a wait is held ~55 s
	return e.run(ctx)
}

// ---- discover ----

func cmdDiscover(args []string, out, errw io.Writer) error {
	if err := parseFlags(newFlags("discover"), args); err != nil {
		return err
	}
	dir, err := stateDir()
	if err != nil {
		return err
	}
	if err := ensureDir(dir); err != nil {
		return err
	}
	cfg, err := loadConfig(dir)
	if err != nil {
		return err
	}
	ctx, cancel := signalContext()
	defer cancel()
	d := newDiscoverer(dir, cfg, func(s string) { fmt.Fprintln(errw, s) })
	printDiscovery(out, d.Discover(ctx), cfg)
	return nil
}

// ---- run ----

func cmdRun(args []string, out io.Writer) error {
	fs := newFlags("run")
	asService := fs.Bool("service", false, "")
	home := fs.String("home", "", "")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if *home != "" {
		os.Setenv("APIARY_MACHINE_HOME", *home)
	}
	dir, err := stateDir()
	if err != nil {
		return err
	}
	if err := ensureDir(dir); err != nil {
		return err
	}
	logf := func(format string, a ...any) { fmt.Fprintf(out, format+"\n", a...) }
	if *asService {
		detachConsole()
		lg, err := openLog(dir)
		if err != nil {
			return err
		}
		defer lg.Close()
		l := log.New(lg, "", log.LstdFlags)
		logf = func(format string, a ...any) { l.Printf(format, a...) }
	}
	lock, ok, err := tryLockFile(filepath.Join(dir, "run.lock"))
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("another apiary-machine is already running for %s", dir)
	}
	defer lock.unlock()
	cfg, err := loadConfig(dir)
	if err != nil {
		return err
	}
	creds, err := loadCreds(dir, cfg.proxy())
	if err != nil {
		return err
	}
	key, err := loadReceiptKey(dir)
	if err != nil {
		return err
	}
	r, err := newRunner(dir, cfg, creds, key, logf)
	if err != nil {
		return err
	}
	ctx, cancel := signalContext()
	defer cancel()
	return r.Run(ctx)
}

// openLog opens the service's log, starting it again past 10 MB (the old one
// kept as .1).
func openLog(dir string) (*os.File, error) {
	path := filepath.Join(dir, "apiary-machine.log")
	if st, err := os.Stat(path); err == nil && st.Size() > 10<<20 {
		os.Rename(path, path+".1")
	}
	return os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
}

// ---- status ----

func cmdStatus(args []string, out io.Writer) error {
	if err := parseFlags(newFlags("status"), args); err != nil {
		return err
	}
	dir, err := stateDir()
	if err != nil {
		return err
	}
	cfg, err := loadConfig(dir)
	if err != nil {
		return err
	}
	// Read under refresh.lock, so a refresh's rename is never held up by
	// this read (Windows); if a refresh holds the lock for long (a lost
	// reply's retries), read anyway: the file is only ever replaced whole.
	var cred Credential
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	l, lerr := lockFileCtx(ctx, filepath.Join(dir, "refresh.lock"))
	cancel()
	found, err := readJSON(credPath(dir), &cred)
	if lerr == nil {
		l.unlock()
	}
	if err != nil {
		return err
	} else if !found || cred.Refresh == "" {
		fmt.Fprintln(out, "not enrolled: run 'apiary-machine enrol --name <name>'")
		return nil
	}
	running := false
	if l, ok, err := tryLockFile(filepath.Join(dir, "run.lock")); err == nil {
		if ok {
			l.unlock()
		} else {
			running = true
		}
	}
	var st Status
	readJSON(statusPath(dir), &st)
	fmt.Fprintln(out, statusLines(cfg, cred, st, running, time.Now()))
	return nil
}

func statusLines(cfg Config, cred Credential, st Status, running bool, now time.Time) string {
	var parts []string
	if running {
		parts = append(parts, "service: running")
		if st.Attached {
			parts = append(parts, "attached")
		} else {
			parts = append(parts, "not attached")
		}
		if st.Busy && st.InFlight > 0 {
			// A new job is refused; one already running finishes.
			parts = append(parts, fmt.Sprintf("busy: %s (%d %s finishing)", st.Reason, st.InFlight, plural(st.InFlight, "job", "jobs")))
		} else if st.Busy {
			parts = append(parts, "busy: "+st.Reason)
		} else if held := heldText(st.Held); held != "" {
			// Some models are held while the others serve.
			parts = append(parts, "busy: no (held: "+held+")")
		} else {
			parts = append(parts, "busy: no")
		}
	} else {
		parts = append(parts, "service: not running")
	}
	parts = append(parts, fmt.Sprintf("served: %d", st.Served))
	if cred.RefreshedAt > 0 {
		parts = append(parts, "token: refreshed "+time.Unix(cred.RefreshedAt, 0).Format("2006-01-02 15:04"))
	}
	if cred.RefreshExp > 0 {
		parts = append(parts, "sign-in lapses "+time.Unix(cred.RefreshExp, 0).Format("2006-01-02")+" if off")
	}
	lines := []string{strings.Join(parts, "; ")}
	lines = append(lines, fmt.Sprintf("machine: %s (%s) in %s; %d %s declared", cred.Name, cred.DeviceID, orDash(cred.Tenant), st.Models, plural(st.Models, "model", "models")))
	serveLine := "serve: " + serveText(cfg)
	if running && len(st.NotFound) > 0 {
		serveLine += "; named but not found: " + strings.Join(st.NotFound, ", ")
	}
	lines = append(lines, serveLine)
	switch {
	case st.Offered == nil:
		lines = append(lines, "offered: unknown (the proxy has not said)")
	case *st.Offered:
		lines = append(lines, "offered: yes")
	default:
		lines = append(lines, "offered: no")
	}
	hours := cfg.Hours
	if hours == "" {
		hours = "always"
	}
	lines = append(lines, fmt.Sprintf("rules: hours %s; card %s; gpu-busy-mb %d; slots %d; paused: %s", hours, cfg.cardRule(), cfg.gpuBusyMB(), cfg.slots(), yesNo(cfg.Paused)))
	if cred.Dead != "" {
		lines = append(lines, deadError{cred.Dead}.Error())
	}
	if cred.SentAt != 0 {
		lines = append(lines, "token: a refresh sent "+time.Unix(cred.SentAt, 0).Format("15:04:05")+" got no answer")
	}
	if running {
		for _, e := range []struct{ what, err string }{{"attach", st.AttachError}, {"state", st.StateError}, {"token", st.TokenError}} {
			if e.err != "" {
				lines = append(lines, e.what+": "+e.err)
			}
		}
	}
	return strings.Join(lines, "\n")
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

// ---- pause, resume ----

func cmdPause(pause bool, out io.Writer) error {
	dir, err := stateDir()
	if err != nil {
		return err
	}
	cfg, err := loadConfig(dir)
	if err != nil {
		return err
	}
	cfg.Paused = pause
	if err := saveConfig(dir, cfg); err != nil {
		return err
	}
	if pause {
		fmt.Fprintln(out, "paused: the machine takes no new job until 'apiary-machine resume'; a job already running finishes")
	} else {
		fmt.Fprintln(out, "resumed: the machine serves again, within its hours and while its card is free")
	}
	return nil
}

// ---- config ----

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

func cmdConfig(args []string, out io.Writer) error {
	fs := newFlags("config")
	hours := fs.String("hours", "", "")
	gpu := fs.String("gpu-busy-mb", "", "")
	card := fs.String("card", "", "")
	slots := fs.String("slots", "", "")
	proxy := fs.String("proxy", "", "")
	serve := fs.String("serve", "", "")
	var backends, files multiFlag
	fs.Var(&backends, "backend", "")
	fs.Var(&files, "model-file", "")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	dir, err := stateDir()
	if err != nil {
		return err
	}
	cfg, err := loadConfig(dir)
	if err != nil {
		return err
	}
	changed := false
	if *hours != "" {
		if *hours == "always" {
			cfg.Hours = ""
		} else {
			if _, _, err := parseHours(*hours); err != nil {
				return usageError{err.Error()}
			}
			cfg.Hours = *hours
		}
		changed = true
	}
	if *card != "" {
		switch *card {
		case cardShare:
			cfg.Card = ""
		case cardOwn:
			cfg.Card = cardOwn
		default:
			return usageError{"--card wants share (other programs on the card come first) or own (the card is for jobs)"}
		}
		changed = true
	}
	if *gpu != "" {
		n, err := strconv.Atoi(*gpu)
		if err != nil || n <= 0 {
			return usageError{"--gpu-busy-mb wants a number of MB over 0"}
		}
		cfg.GPUBusyMB, changed = n, true
	}
	if *slots != "" {
		n, err := strconv.Atoi(*slots)
		if err != nil || n < 1 || n > maxSlots {
			return usageError{fmt.Sprintf("--slots wants 1 to %d (the proxy serves at most %d at once)", maxSlots, maxSlots)}
		}
		cfg.Slots, changed = n, true
	}
	if *proxy != "" {
		p, err := normalizeProxy(*proxy)
		if err != nil {
			return usageError{err.Error()}
		}
		cfg.Proxy, changed = p, true
	}
	serveChanged := false
	fs.Visit(func(f *flag.Flag) { serveChanged = serveChanged || f.Name == "serve" })
	if serveChanged {
		list, err := parseServe(*serve)
		if err != nil {
			return err
		}
		cfg.Serve, changed = list, true
	}
	for _, b := range backends {
		kind, addr, ok := strings.Cut(b, "=")
		if !ok || defaultBackends[kind] == "" {
			return usageError{fmt.Sprintf("--backend %q: want KIND=URL, off or default; KIND one of %s", b, strings.Join(backendKinds, ", "))}
		}
		if cfg.Backends == nil {
			cfg.Backends = map[string]string{}
		}
		switch addr {
		case "default":
			delete(cfg.Backends, kind)
		case "off":
			cfg.Backends[kind] = "off"
		default:
			if err := checkLoopback(addr); err != nil {
				return usageError{err.Error()}
			}
			cfg.Backends[kind] = strings.TrimRight(addr, "/")
		}
		changed = true
	}
	for _, f := range files {
		name, paths, ok := strings.Cut(f, "=")
		if !ok || name == "" {
			return usageError{fmt.Sprintf("--model-file %q: want NAME=PATH[,PATH], or NAME= to forget it", f)}
		}
		if cfg.ModelFiles == nil {
			cfg.ModelFiles = map[string][]string{}
		}
		if paths == "" {
			delete(cfg.ModelFiles, name)
		} else {
			var abs []string
			for _, p := range strings.Split(paths, ",") {
				a, err := filepath.Abs(p)
				if err != nil {
					return err
				}
				abs = append(abs, a)
			}
			cfg.ModelFiles[name] = abs
		}
		changed = true
	}
	if changed {
		if err := saveConfig(dir, cfg); err != nil {
			return err
		}
	}
	printConfig(out, cfg)
	if serveChanged {
		fmt.Fprintln(out, "a running connector declares the new list within a minute, at its next look at the backends; 'apiary-machine discover' shows what each name matches")
	}
	return nil
}

// parseServe reads --serve: names or ids, comma-separated, or none.
func parseServe(v string) ([]string, error) {
	if strings.EqualFold(strings.TrimSpace(v), "none") {
		return nil, nil
	}
	var list []string
	seen := map[string]bool{}
	for _, n := range strings.Split(v, ",") {
		n = strings.TrimSpace(n)
		if n == "" || seen[strings.ToLower(n)] {
			continue
		}
		seen[strings.ToLower(n)] = true
		list = append(list, n)
	}
	if len(list) == 0 {
		return nil, usageError{"--serve wants NAME[,NAME…] (a model's name as 'apiary-machine discover' prints it, or its id), or none"}
	}
	return list, nil
}

// serveText is the serve list as config and status print it.
func serveText(cfg Config) string {
	if len(cfg.Serve) == 0 {
		return "none (this machine serves nothing until you name models with 'apiary-machine config --serve NAME[,NAME…]')"
	}
	return strings.Join(cfg.Serve, ", ")
}

func printConfig(out io.Writer, cfg Config) {
	hours := cfg.Hours
	if hours == "" {
		hours = "always"
	}
	fmt.Fprintf(out, "proxy: %s\nhours: %s\ncard: %s\ngpu-busy-mb: %d\nslots: %d\npaused: %s\n", cfg.proxy(), hours, cfg.cardRule(), cfg.gpuBusyMB(), cfg.slots(), yesNo(cfg.Paused))
	on := map[string]bool{}
	for _, b := range cfg.backends() {
		on[b.Kind] = true
		fmt.Fprintf(out, "backend %s: %s\n", b.Kind, b.URL)
	}
	for _, k := range backendKinds {
		if !on[k] {
			fmt.Fprintf(out, "backend %s: off\n", k)
		}
	}
	for _, name := range sortedKeys(cfg.ModelFiles) {
		fmt.Fprintf(out, "model-file %s: %s\n", name, strings.Join(cfg.ModelFiles[name], ", "))
	}
	fmt.Fprintf(out, "serve: %s\n", serveText(cfg))
}

// ---- service ----

func cmdService(args []string, out io.Writer) error {
	if len(args) != 1 {
		return usageError{"service wants install, remove or restart"}
	}
	dir, err := stateDir()
	if err != nil {
		return err
	}
	if err := ensureDir(dir); err != nil {
		return err
	}
	s, err := thisService(dir)
	if err != nil {
		return err
	}
	var lines []string
	switch args[0] {
	case "install":
		if _, err := os.Stat(credPath(dir)); err != nil {
			return errors.New("enrol first: apiary-machine enrol --name <name>")
		}
		lines, err = s.install()
	case "remove":
		lines, err = s.remove()
	case "restart":
		lines, err = s.restart()
	default:
		return usageError{"service wants install, remove or restart"}
	}
	if err != nil {
		return err
	}
	for _, l := range lines {
		fmt.Fprintln(out, l)
	}
	return nil
}

func thisService(dir string) (service, error) {
	exe, err := os.Executable()
	if err != nil {
		return service{}, err
	}
	if p, err := filepath.EvalSymlinks(exe); err == nil {
		exe = p
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return service{}, err
	}
	s := service{goos: runtime.GOOS, home: home, exe: exe, dir: dir, run: systemRun, uid: os.Getuid(),
		runFree: func() bool { return waitRunFree(dir, 15*time.Second) }}
	if u, err := user.Current(); err == nil {
		s.user = u.Username
	}
	return s, nil
}

// heldText says which models take no job now, and why:
// "machine/qwen3-8b-0123456789ab: card".
func heldText(held map[string]string) string {
	var out []string
	for id, why := range held {
		out = append(out, id+": "+why)
	}
	sort.Strings(out)
	return strings.Join(out, ", ")
}
