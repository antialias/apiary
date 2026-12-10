package main

// service install|remove|restart: run the connector at logon, by shelling
// out to the platform's own scheduler. Windows: a scheduled task at logon,
// with no time limit (a task stops after 72 h by default); macOS: a launchd
// agent; Linux: a user systemd unit. Each runs `apiary-machine run --service
// --home <state folder>`, which logs to apiary-machine.log in that folder.

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf16"
)

const (
	taskName     = "apiary-machine"
	launchdLabel = "wtf.apiary.machine"
	unitName     = "apiary-machine.service"
)

// service is what installing needs to know, so that a test can say it.
type service struct {
	goos string
	home string // the user's home folder
	user string // Windows: DOMAIN\user, for the logon trigger
	uid  int    // macOS: the launchd domain gui/<uid>
	exe  string
	dir  string
	run  func(name string, args ...string) (string, error)
	// runFree waits until no connector holds run.lock (a restart's old one).
	runFree func() bool
}

func systemRun(name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	hideWindow(cmd)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("%s %s: %v: %s", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

func (s service) runArgs() []string { return []string{"run", "--service", "--home", s.dir} }

// definition is the file the scheduler reads, and where it goes.
func (s service) definition() (string, []byte) {
	switch s.goos {
	case "windows":
		return filepath.Join(s.dir, "apiary-machine-task.xml"), windowsTaskXML(s.user, s.exe, s.runArgs())
	case "darwin":
		return filepath.Join(s.home, "Library", "LaunchAgents", launchdLabel+".plist"), launchdPlist(s.exe, s.runArgs(), filepath.Join(s.dir, "launchd.log"))
	default:
		return filepath.Join(s.home, ".config", "systemd", "user", unitName), systemdUnit(s.exe, s.runArgs())
	}
}

// installedExe is where the service runs the program from: a copy in the
// state folder, so that the service does not depend on a download folder
// the member may tidy.
func (s service) installedExe() string {
	name := "apiary-machine"
	if s.goos == "windows" {
		name += ".exe"
	}
	return filepath.Join(s.dir, "bin", name)
}

// copyExe puts this program at installedExe, unless it runs from there.
func (s *service) copyExe() error {
	target := s.installedExe()
	if same(s.exe, target) {
		s.exe = target
		return nil
	}
	if s.goos == "windows" {
		// The running task holds its exe open: stop it before replacing it.
		s.run("schtasks", "/End", "/TN", taskName)
		if s.runFree != nil && !s.runFree() {
			return errors.New("the running connector did not stop within 15 s")
		}
	}
	data, err := os.ReadFile(s.exe)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		return err
	}
	if err := writeAtomic(target, data); err != nil {
		return err
	}
	if err := os.Chmod(target, 0o700); err != nil {
		return err
	}
	s.exe = target
	return nil
}

func same(a, b string) bool {
	x, err1 := os.Stat(a)
	y, err2 := os.Stat(b)
	return err1 == nil && err2 == nil && os.SameFile(x, y)
}

func (s service) install() ([]string, error) {
	if err := s.copyExe(); err != nil {
		return nil, fmt.Errorf("copying the program into %s: %w", s.dir, err)
	}
	path, data := s.definition()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if err := writeAtomic(path, data); err != nil {
		return nil, err
	}
	switch s.goos {
	case "windows":
		if _, err := s.run("schtasks", "/Create", "/TN", taskName, "/XML", path, "/F"); err != nil {
			return nil, err
		}
		if _, err := s.run("schtasks", "/Run", "/TN", taskName); err != nil {
			return nil, err
		}
		return []string{"installed: a scheduled task '" + taskName + "' at logon, started now"}, nil
	case "darwin":
		dom := fmt.Sprintf("gui/%d", s.uid)
		s.run("launchctl", "bootout", dom+"/"+launchdLabel) // not loaded yet is fine
		if _, err := s.run("launchctl", "bootstrap", dom, path); err != nil {
			return nil, err
		}
		return []string{"installed: launchd agent " + launchdLabel + " at login, started now"}, nil
	default:
		if _, err := s.run("systemctl", "--user", "daemon-reload"); err != nil {
			return nil, err
		}
		if _, err := s.run("systemctl", "--user", "enable", "--now", unitName); err != nil {
			return nil, err
		}
		return []string{
			"installed: user unit " + unitName + ", enabled and started",
			"to run while you are logged out too: loginctl enable-linger",
		}, nil
	}
}

func (s service) remove() ([]string, error) {
	path, _ := s.definition()
	switch s.goos {
	case "windows":
		s.run("schtasks", "/End", "/TN", taskName)
		if _, err := s.run("schtasks", "/Delete", "/TN", taskName, "/F"); err != nil {
			return nil, err
		}
	case "darwin":
		s.run("launchctl", "bootout", fmt.Sprintf("gui/%d/%s", s.uid, launchdLabel))
	default:
		s.run("systemctl", "--user", "disable", "--now", unitName)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if s.goos == "linux" {
		s.run("systemctl", "--user", "daemon-reload")
	}
	return []string{"removed: the connector no longer starts at logon; the machine stays enrolled (revoke it at https://apiary.wtf/devices)"}, nil
}

func (s service) restart() ([]string, error) {
	switch s.goos {
	case "windows":
		s.run("schtasks", "/End", "/TN", taskName)
		if s.runFree != nil && !s.runFree() {
			return nil, errors.New("the old connector did not stop within 15 s")
		}
		if _, err := s.run("schtasks", "/Run", "/TN", taskName); err != nil {
			return nil, err
		}
	case "darwin":
		if _, err := s.run("launchctl", "kickstart", "-k", fmt.Sprintf("gui/%d/%s", s.uid, launchdLabel)); err != nil {
			return nil, err
		}
	default:
		if _, err := s.run("systemctl", "--user", "restart", unitName); err != nil {
			return nil, err
		}
	}
	return []string{"restarted: it refreshes its sign-in as it starts"}, nil
}

// waitRunFree polls run.lock until no connector holds it.
func waitRunFree(dir string, within time.Duration) bool {
	deadline := time.Now().Add(within)
	for {
		l, ok, err := tryLockFile(filepath.Join(dir, "run.lock"))
		if err == nil && ok {
			l.unlock()
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func xmlText(s string) string {
	var b bytes.Buffer
	xml.EscapeText(&b, []byte(s))
	return b.String()
}

// windowsTaskXML is the task, as UTF-16 with its byte-order mark, which is
// what schtasks /XML reads.
func windowsTaskXML(user, exe string, args []string) []byte {
	quoted := make([]string, len(args))
	for i, a := range args {
		if strings.ContainsAny(a, " \t\"") {
			a = `"` + strings.ReplaceAll(a, `"`, `\"`) + `"`
		}
		quoted[i] = a
	}
	doc := `<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>Apiary machine connector: serves this computer's models to Apiary.</Description>
  </RegistrationInfo>
  <Triggers>
    <LogonTrigger>
      <Enabled>true</Enabled>
      <UserId>` + xmlText(user) + `</UserId>
    </LogonTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <UserId>` + xmlText(user) + `</UserId>
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <IdleSettings>
      <StopOnIdleEnd>false</StopOnIdleEnd>
      <RestartOnIdle>false</RestartOnIdle>
    </IdleSettings>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>true</Enabled>
    <Hidden>false</Hidden>
    <RunOnlyIfIdle>false</RunOnlyIfIdle>
    <WakeToRun>false</WakeToRun>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <Priority>7</Priority>
    <RestartOnFailure>
      <Interval>PT1M</Interval>
      <Count>999</Count>
    </RestartOnFailure>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>` + xmlText(exe) + `</Command>
      <Arguments>` + xmlText(strings.Join(quoted, " ")) + `</Arguments>
    </Exec>
  </Actions>
</Task>
`
	doc = strings.ReplaceAll(doc, "\n", "\r\n")
	units := utf16.Encode([]rune(doc))
	out := []byte{0xFF, 0xFE}
	for _, u := range units {
		out = append(out, byte(u), byte(u>>8))
	}
	return out
}

func launchdPlist(exe string, args []string, logPath string) []byte {
	var argv strings.Builder
	for _, a := range append([]string{exe}, args...) {
		argv.WriteString("    <string>" + xmlText(a) + "</string>\n")
	}
	return []byte(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>` + launchdLabel + `</string>
  <key>ProgramArguments</key>
  <array>
` + argv.String() + `  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ThrottleInterval</key>
  <integer>30</integer>
  <key>StandardOutPath</key>
  <string>` + xmlText(logPath) + `</string>
  <key>StandardErrorPath</key>
  <string>` + xmlText(logPath) + `</string>
</dict>
</plist>
`)
}

func systemdQuote(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, `%`, `%%`, `$`, `$$`).Replace(s) + `"`
}

func systemdUnit(exe string, args []string) []byte {
	parts := []string{systemdQuote(exe)}
	for _, a := range args {
		parts = append(parts, systemdQuote(a))
	}
	return []byte(`[Unit]
Description=Apiary machine connector: serves this computer's models to Apiary
Wants=network-online.target
After=network-online.target

[Service]
ExecStart=` + strings.Join(parts, " ") + `
Restart=on-failure
RestartSec=30

[Install]
WantedBy=default.target
`)
}
