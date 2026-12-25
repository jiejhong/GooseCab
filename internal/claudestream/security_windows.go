//go:build windows

package claudestream

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

func currentSID() (string, error) {
	token := windows.GetCurrentProcessToken()
	u, e := token.GetTokenUser()
	if e != nil {
		return "", e
	}
	return u.User.Sid.String(), nil
}

var acePattern = regexp.MustCompile(`\(([^()]*)\)`)

func verifyPrivate(path string, dir bool) error {
	if !filepath.IsAbs(path) {
		return errors.New("private state requires absolute path")
	}
	s, e := os.Lstat(path)
	if e != nil {
		return e
	}
	if s.IsDir() != dir || (!dir && !s.Mode().IsRegular()) || s.Mode()&os.ModeSymlink != 0 {
		return errors.New("invalid private state path")
	}
	resolved, e := filepath.EvalSymlinks(path)
	if e != nil || !strings.EqualFold(filepath.Clean(resolved), filepath.Clean(path)) {
		return errors.New("private state path must not be symlinked")
	}
	sid, e := currentSID()
	if e != nil {
		return e
	}
	sd, e := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if e != nil {
		return e
	}
	owner, _, e := sd.Owner()
	if e != nil || owner.String() != sid {
		return errors.New("private state must be owned by the current Windows user")
	}
	dacl, _, e := sd.DACL()
	if e != nil || dacl == nil {
		return errors.New("private state requires an explicit ACL")
	}
	sddl := sd.String()
	d := strings.Index(sddl, "D:")
	if d < 0 {
		return errors.New("missing private ACL")
	}
	clauses := acePattern.FindAllStringSubmatch(sddl[d:], -1)
	if len(clauses) == 0 {
		return errors.New("empty private ACL")
	}
	ownerAccess := false
	for _, c := range clauses {
		fields := strings.Split(c[1], ";")
		if len(fields) != 6 || fields[0] != "A" {
			return errors.New("unexpected private state ACL entry")
		}
		switch fields[5] {
		case sid:
			ownerAccess = true
		case "SY", "BA", "S-1-5-18", "S-1-5-32-544":
		default:
			return errors.New("private state grants access to an unexpected Windows principal")
		}
	}
	if !ownerAccess {
		return errors.New("private state ACL does not grant the owner access")
	}
	return nil
}
func ensurePrivateDir(path string) error {
	if !filepath.IsAbs(path) {
		return errors.New("private directory requires absolute path")
	}
	if _, e := os.Lstat(path); e == nil {
		return verifyPrivate(path, true)
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	base, e := filepath.EvalSymlinks(filepath.Dir(path))
	if e != nil || !strings.EqualFold(filepath.Clean(base), filepath.Clean(filepath.Dir(path))) {
		return errors.New("private directory parent must not be symlinked")
	}
	sid, e := currentSID()
	if e != nil {
		return e
	}
	sd, e := windows.SecurityDescriptorFromString("O:" + sid + "D:P(A;OICI;FA;;;" + sid + ")(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)")
	if e != nil {
		return e
	}
	ptr, e := windows.UTF16PtrFromString(path)
	if e != nil {
		return e
	}
	a := windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})), SecurityDescriptor: sd}
	if e = windows.CreateDirectory(ptr, &a); e != nil {
		return e
	}
	return verifyPrivate(path, true)
}
func lockRoot(root string) (func(), error) {
	if e := verifyPrivate(root, true); e != nil {
		return nil, e
	}
	p := filepath.Join(root, ".lock")
	f, e := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return nil, e
	}
	if e = verifyPrivate(p, false); e != nil {
		f.Close()
		return nil, e
	}
	var ov windows.Overlapped
	if e = windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &ov); e != nil {
		f.Close()
		return nil, errors.New("native state already in use")
	}
	return func() { windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &ov); f.Close() }, nil
}
