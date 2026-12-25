//go:build linux

package claudestream

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

func verifyPrivate(path string, dir bool) error {
	if !filepath.IsAbs(path) || os.Geteuid() == 0 {
		return errors.New("private state requires absolute non-root path")
	}
	s, e := os.Lstat(path)
	if e != nil {
		return e
	}
	mode := os.FileMode(0600)
	if dir {
		mode = 0700
	}
	if s.IsDir() != dir || (!dir && !s.Mode().IsRegular()) || s.Mode().Perm() != mode || s.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return errors.New("private state owner or mode mismatch")
	}
	resolved, e := filepath.EvalSymlinks(path)
	if e != nil || resolved != filepath.Clean(path) {
		return errors.New("private state path must not be symlinked")
	}
	return nil
}
func ensurePrivateDir(path string) error {
	if !filepath.IsAbs(path) || os.Geteuid() == 0 {
		return errors.New("private directory requires absolute non-root path")
	}
	if base, e := filepath.EvalSymlinks(filepath.Dir(path)); e != nil || base != filepath.Clean(filepath.Dir(path)) {
		return errors.New("private directory parent must not be symlinked")
	}
	if e := os.Mkdir(path, 0700); e != nil && !errors.Is(e, os.ErrExist) {
		return e
	}
	return verifyPrivate(path, true)
}
func lockRoot(root string) (func(), error) {
	if err := verifyPrivate(root, true); err != nil {
		return nil, err
	}
	f, e := os.OpenFile(filepath.Join(root, ".lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0600)
	if e != nil {
		return nil, e
	}
	if e = verifyPrivate(filepath.Join(root, ".lock"), false); e != nil {
		f.Close()
		return nil, e
	}
	if e = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		f.Close()
		return nil, errors.New("native state already in use")
	}
	return func() { syscall.Flock(int(f.Fd()), syscall.LOCK_UN); f.Close() }, nil
}
