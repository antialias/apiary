package main

// On Windows a file another program has open (an antivirus scanning it, or
// a reader without FILE_SHARE_DELETE) can't be renamed over or read for a
// moment. Like cmd/go's internal/robustio, retry those errors for up to two
// seconds before giving up.

import (
	"errors"
	"math/rand/v2"
	"os"
	"os/exec"
	"os/user"
	"syscall"
	"time"
)

const (
	errAccessDenied     = syscall.Errno(5)
	errSharingViolation = syscall.Errno(32)
	errLockViolation    = syscall.Errno(33)
)

func ephemeral(err error) bool {
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case errAccessDenied, errSharingViolation, errLockViolation:
			return true
		}
	}
	return false
}

func retry(f func() error) error {
	deadline := time.Now().Add(2 * time.Second)
	wait := time.Millisecond
	for {
		err := f()
		if err == nil || !ephemeral(err) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(wait + time.Duration(rand.Int64N(int64(wait))))
		if wait < 100*time.Millisecond {
			wait *= 2
		}
	}
}

func robustRename(from, to string) error {
	return retry(func() error { return os.Rename(from, to) })
}

func robustReadFile(path string) ([]byte, error) {
	var data []byte
	err := retry(func() error {
		var err error
		data, err = os.ReadFile(path)
		return err
	})
	return data, err
}

// icacls runs icacls; a test replaces it.
var icacls = func(args ...string) error {
	cmd := exec.Command(icaclsExe(os.Getenv("SystemRoot")), args...)
	hideWindow(cmd)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return errors.New(string(out))
	}
	return nil
}

// restrictDir gives the folder an access list of the current user alone,
// full control inherited by what is made in it, and none inherited from
// above: whatever folder --home names, the credential and the receipt key in
// it are the member's only. No shell: icacls is run with its arguments.
func restrictDir(dir string) error {
	u, err := user.Current()
	if err != nil {
		return err
	}
	return icacls(icaclsArgs(dir, u.Uid)...)
}
