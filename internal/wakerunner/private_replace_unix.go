//go:build !windows

package wakerunner

import "os"

func replacePrivateFile(from, to string, dir *os.File) error {
	if err := os.Rename(from, to); err != nil {
		return err
	}
	return dir.Sync()
}
