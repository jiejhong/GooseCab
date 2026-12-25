//go:build windows

package wakerunner

import (
	"golang.org/x/sys/windows"
	"os"
)

// Windows directory FlushFileBuffers is not supported for normal directory
// handles. Replace the already-fsynced file with an NTFS write-through rename.
func replacePrivateFile(from, to string, _ *os.File) error {
	a, e := windows.UTF16PtrFromString(from)
	if e != nil {
		return e
	}
	b, e := windows.UTF16PtrFromString(to)
	if e != nil {
		return e
	}
	return windows.MoveFileEx(a, b, windows.MOVEFILE_REPLACE_EXISTING|windows.MOVEFILE_WRITE_THROUGH)
}
