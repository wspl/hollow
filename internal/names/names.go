// Package names converts the names of files between the disk and the vault.
//
// On Linux a name is any sequence of bytes, and old archives still bring some that are not UTF-8. The
// vault is made of JSON, which cannot hold them: such bytes would come back as "\ufffd", and two names
// could become the same. In the vault, and everywhere in hollow, they are therefore written as
// characters of a private-use area, one for each byte. Linux gets the exact name back, and other systems,
// which only have names in Unicode, show these characters.
package names

import (
	"path/filepath"
	"runtime"
	"strings"
	"unicode/utf8"
)

// The byte b is written as escape+b. Only bytes from 0x80 on can be invalid.
const (
	escape = 0x10F700
	first  = escape + 0x80
	last   = escape + 0xFF
)

// anyBytes tells whether names on this system are bytes, not Unicode.
var anyBytes = runtime.GOOS != "windows" && runtime.GOOS != "darwin"

// FromDisk returns the name in the vault of a file or path on this machine, or of the target of a
// symbolic link.
func FromDisk(name string) string { return fromDisk(name, anyBytes) }

// ToDisk is the reverse of FromDisk.
func ToDisk(name string) string { return toDisk(name, anyBytes) }

// Join returns the path on this machine of something in a folder, from its path in the vault.
func Join(root, rel string) string {
	return filepath.Join(root, filepath.FromSlash(ToDisk(rel)))
}

func fromDisk(name string, anyBytes bool) string {
	if utf8.ValidString(name) && !(anyBytes && hasEscapes(name)) {
		return name
	}
	var b strings.Builder
	for i := 0; i < len(name); {
		r, n := utf8.DecodeRuneInString(name[i:])
		if r == utf8.RuneError && n == 1 || anyBytes && r >= first && r <= last {
			for _, c := range []byte(name[i : i+n]) {
				b.WriteRune(escape + rune(c))
			}
		} else {
			b.WriteString(name[i : i+n])
		}
		i += n
	}
	return b.String()
}

func toDisk(name string, anyBytes bool) string {
	if !anyBytes || !hasEscapes(name) {
		return name
	}
	var b strings.Builder
	for _, r := range name {
		if r >= first && r <= last {
			b.WriteByte(byte(r - escape))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func hasEscapes(name string) bool {
	for i := 0; ; i++ { // all of them begin with these two bytes
		j := strings.Index(name[i:], "\xF4\x8F")
		if j < 0 {
			return false
		}
		i += j
		if r, _ := utf8.DecodeRuneInString(name[i:]); r >= first && r <= last {
			return true
		}
	}
}
