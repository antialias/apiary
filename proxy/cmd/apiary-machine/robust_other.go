//go:build !windows

package main

import "os"

func robustRename(from, to string) error         { return os.Rename(from, to) }
func robustReadFile(path string) ([]byte, error) { return os.ReadFile(path) }

// restrictDir: MkdirAll made it 0700 under the umask; say so outright.
func restrictDir(dir string) error { return os.Chmod(dir, 0o700) }
