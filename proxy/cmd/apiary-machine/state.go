package main

// The connector's state folder: its settings, its sign-in, its receipt key,
// the digests it has taken and what the running connector last said.
//
//	config.json       the member's settings (config, pause, resume)
//	credential.json   the device's sign-in: refresh credential and access token, 0600
//	receipt.key       the Ed25519 key receipts are signed with, PKCS#8 PEM, 0600
//	digests.json      sha256 of model files, by path, cached by size and mtime
//	status.json       what the running connector last said (status reads it)
//	refresh.lock      held while the sign-in is refreshed
//	run.lock          held by the one running connector
//	apiary-machine.log  the service's log (.1: the one before, set aside past 10 MB)

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const defaultProxy = "https://switch.apiary.wtf"

// Backend kinds the connector knows. Each has its own discovery and its own
// allow-list of routes (forward.go).
const (
	kindLlama    = "llama-server"
	kindOllama   = "ollama"
	kindLMStudio = "lmstudio"
	kindImage    = "image-host"
)

var backendKinds = []string{kindImage, kindLlama, kindOllama, kindLMStudio}

// defaultBackends are where each backend listens out of the box, on loopback.
var defaultBackends = map[string]string{
	kindLlama:    "http://127.0.0.1:8080",
	kindOllama:   "http://127.0.0.1:11434",
	kindLMStudio: "http://127.0.0.1:1234",
	kindImage:    "http://127.0.0.1:8190",
}

const (
	defaultGPUBusyMB = 2000
	defaultSlots     = 1
	cardShare        = "share"
	cardOwn          = "own"
	maxSlots         = 4 // the proxy caps declared slots at 4 whatever is said
)

// Config is config.json. Zero values mean the defaults.
type Config struct {
	Proxy     string `json:"proxy,omitempty"`
	Hours     string `json:"hours,omitempty"`       // serving hours, "22-08"; empty is always
	GPUBusyMB int    `json:"gpu_busy_mb,omitempty"` // other programs' compute memory over which the card is busy
	Slots     int    `json:"slots,omitempty"`
	Paused    bool   `json:"paused,omitempty"`
	// Card is whose the card is: "own" on a machine whose card is for jobs
	// (never judged; the other backends' idle models are dropped before each
	// job); anything else is "share", the member's other programs first.
	Card string `json:"card,omitempty"`
	// Backends overrides where a kind listens ("off" turns it off).
	Backends map[string]string `json:"backends,omitempty"`
	// ModelFiles names a model's files where the backend can't say them
	// (LM Studio, a llama-server projector): the backend's model name to paths.
	ModelFiles map[string][]string `json:"model_files,omitempty"`
	// Serve is what the member offers: each a backend's name for a model or
	// a model's id. Only the models it names are declared; none, nothing is.
	Serve []string `json:"serve,omitempty"`
}

// serves says whether the serve list names this model: by the backend's
// own name for it, or by its id with or without "machine/", ignoring case.
func (c Config) serves(m *Model) bool {
	for _, n := range c.Serve {
		if nameMatches(n, m) {
			return true
		}
	}
	return false
}

func nameMatches(n string, m *Model) bool {
	if strings.EqualFold(n, m.Name) {
		return true
	}
	return m.ID != "" && (strings.EqualFold(n, m.ID) || strings.EqualFold(n, strings.TrimPrefix(m.ID, "machine/")))
}

// notFound is each name on the serve list that no model found matches.
func (c Config) notFound(backends []*Backend) []string {
	var out []string
	for _, n := range c.Serve {
		found := false
		for _, b := range backends {
			for _, m := range b.Models {
				if nameMatches(n, m) {
					found = true
				}
			}
		}
		if !found {
			out = append(out, n)
		}
	}
	return out
}

func (c Config) proxy() string {
	if c.Proxy != "" {
		if u, err := normalizeProxy(c.Proxy); err == nil {
			return u
		}
		return c.Proxy // newRunner and enrol refuse it, saying why
	}
	return defaultProxy
}

// normalizeProxy is the proxy's origin, scheme://host[:port], with any path
// or trailing slash dropped. It is https, or http on this machine's loopback
// only (a test's proxy): the device token never crosses a network in the
// clear.
func normalizeProxy(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" || u.User != nil {
		return "", fmt.Errorf("proxy %q is not an https:// address", raw)
	}
	switch u.Scheme {
	case "https":
	case "http":
		host := u.Hostname()
		if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return "", fmt.Errorf("proxy %q: http is for a proxy on this machine's loopback only; use https", raw)
		}
	default:
		return "", fmt.Errorf("proxy %q is not an https:// address", raw)
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host), nil
}

func (c Config) slots() int {
	if c.Slots <= 0 {
		return defaultSlots
	}
	if c.Slots > maxSlots {
		return maxSlots
	}
	return c.Slots
}

// cardRule is "own" or "share" (the default).
func (c Config) cardRule() string {
	if c.Card == cardOwn {
		return cardOwn
	}
	return cardShare
}

func (c Config) gpuBusyMB() int {
	if c.GPUBusyMB <= 0 {
		return defaultGPUBusyMB
	}
	return c.GPUBusyMB
}

// backends are the kinds turned on, with their base URLs, in a fixed order.
func (c Config) backends() []BackendAddr {
	var out []BackendAddr
	for _, k := range backendKinds {
		u := defaultBackends[k]
		if v, ok := c.Backends[k]; ok {
			u = v
		}
		if u == "" || u == "off" {
			continue
		}
		out = append(out, BackendAddr{Kind: k, URL: strings.TrimRight(u, "/")})
	}
	return out
}

// BackendAddr is a backend kind and where it listens.
type BackendAddr struct {
	Kind string
	URL  string
}

// checkLoopback refuses a backend address off this machine's loopback: the
// connector fronts servers on this computer and nothing else.
func checkLoopback(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.Host == "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.User != nil {
		return fmt.Errorf("%q is not a plain http://host:port address", raw)
	}
	host := u.Hostname()
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%q is not on this machine's loopback (127.0.0.1, ::1 or localhost)", raw)
	}
	return nil
}

// stateDir is the connector's folder: APIARY_MACHINE_HOME, or apiary-machine
// under the user's config folder (%AppData% on Windows, ~/Library/Application
// Support on macOS, ~/.config on Linux).
func stateDir() (string, error) {
	if d := os.Getenv("APIARY_MACHINE_HOME"); d != "" {
		return d, nil
	}
	base, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("no config folder for this user: %w", err)
	}
	return filepath.Join(base, "apiary-machine"), nil
}

// managedAccess is APIARY_MACHINE_ACCESS: unset, the connector makes its
// folder the member's alone; "managed", an installer that runs the connector
// as a service account owns the folder and its access list (the service
// account and the administrators who run status and discover both need it),
// and the connector leaves that list as it is.
func managedAccess() (bool, error) {
	switch v := os.Getenv("APIARY_MACHINE_ACCESS"); v {
	case "":
		return false, nil
	case "managed":
		return true, nil
	default:
		return false, fmt.Errorf("APIARY_MACHINE_ACCESS=%q: the one value is managed (the installer owns the folder's access list)", v)
	}
}

// ensureDir makes the state folder, the member's alone: 0700, and on
// Windows an access list of the current user only, inheritance removed
// (restrictDir), wherever --home put it. Under APIARY_MACHINE_ACCESS=managed
// the folder must already exist and is still refused unless it is the
// connector's own, but its access is the installer's and is not touched.
func ensureDir(dir string) error {
	if _, done := privateDirs.Load(dir); done {
		return nil
	}
	managed, err := managedAccess()
	if err != nil {
		return err
	}
	st, err := os.Stat(dir)
	switch {
	case err == nil && !st.IsDir():
		return fmt.Errorf("%s is not a folder", dir)
	case err == nil:
		ours, err := ownFolder(dir)
		if err != nil {
			return err
		}
		if !ours {
			return fmt.Errorf("%s holds other files: give apiary-machine a folder of its own (a new or empty one)", dir)
		}
	case managed:
		// Made here it would take its parent's access, which nobody chose.
		return fmt.Errorf("APIARY_MACHINE_ACCESS=managed: %s does not exist; the installer makes it, with its access list", dir)
	default:
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	if managed {
		privateDirs.Store(dir, true)
		return nil
	}
	// Made private whenever it is ours, not only when made: a folder made
	// by an older version, or by the member, is the member's alone too.
	if err := restrictDir(dir); err != nil {
		return fmt.Errorf("could not make %s yours alone: %w", dir, err)
	}
	privateDirs.Store(dir, true)
	return nil
}

// privateDirs are the folders made private by this process: once each.
var privateDirs sync.Map

// ownFiles are what a state folder holds.
var ownFiles = map[string]bool{"config.json": true, "credential.json": true, "receipt.key": true,
	"digests.json": true, "status.json": true, "run.lock": true, "refresh.lock": true,
	"apiary-machine.log": true, "apiary-machine.log.1": true, "bin": true}

// ownFolder says whether an existing folder is this program's: empty, or
// holding only what it writes (and its temporary files).
func ownFolder(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	for _, e := range entries {
		if !ownFiles[e.Name()] && !strings.HasPrefix(e.Name(), ".") {
			return false, nil
		}
	}
	return true, nil
}

// icaclsExe is Windows' icacls by its full path, never found through PATH.
func icaclsExe(systemRoot string) string {
	if systemRoot == "" {
		systemRoot = `C:\Windows`
	}
	return systemRoot + `\System32\icacls.exe`
}

// writeAtomic writes data to path through a temporary file in the same
// folder and a rename, so a reader sees the old file or the new one, never a
// part. Everything here is the member's alone.
func writeAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	ok := false
	defer func() {
		if !ok {
			f.Close()
			os.Remove(tmp)
		}
	}()
	// CreateTemp makes the file 0600 on Unix; on Windows the folder is the user's own.
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := robustRename(tmp, path); err != nil {
		return err
	}
	ok = true
	return nil
}

func writeJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(path, append(data, '\n'))
}

// readJSON reads path into v; a missing file leaves v as it is and says so.
func readJSON(path string, v any) (bool, error) {
	data, err := robustReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(data, v); err != nil {
		return true, fmt.Errorf("%s: %w", path, err)
	}
	return true, nil
}

func loadConfig(dir string) (Config, error) {
	var c Config
	_, err := readJSON(filepath.Join(dir, "config.json"), &c)
	return c, err
}

func saveConfig(dir string, c Config) error {
	if err := ensureDir(dir); err != nil {
		return err
	}
	return writeJSON(filepath.Join(dir, "config.json"), c)
}

// icaclsArgs restrict dir to one user by SID, full control inherited by
// what is made in it, and nothing inherited from above (Windows).
func icaclsArgs(dir, sid string) []string {
	return []string{dir, "/inheritance:r", "/grant:r", "*" + sid + ":(OI)(CI)F"}
}

// lockFileCtx takes the lock, waiting for it until ctx ends.
func lockFileCtx(ctx context.Context, path string) (*fileLock, error) {
	for {
		l, ok, err := tryLockFile(path)
		if err != nil {
			return nil, err
		}
		if ok {
			return l, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
