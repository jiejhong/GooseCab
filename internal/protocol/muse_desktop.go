package protocol

import (
	"encoding/hex"
	"strings"
)

// MuseDesktopMarker is an operator-issued synthetic side-chat marker, never a
// vendor conversation ID. It is intentionally a distinct namespace.
func ValidMuseDesktopMarker(s string) bool {
	const prefix = "muse_marker_"
	if !strings.HasPrefix(s, prefix) || len(s) != len(prefix)+32 {
		return false
	}
	h := s[len(prefix):]
	b, err := hex.DecodeString(h)
	if err != nil || hex.EncodeToString(b) != h {
		return false
	}
	for _, v := range b {
		if v != 0 {
			return true
		}
	}
	return false
}
