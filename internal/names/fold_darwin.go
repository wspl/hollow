package names

import (
	"strings"

	"golang.org/x/text/unicode/norm"
)

// Fold returns the same string for names that are the same for this system where case does not matter.
// For macOS it does not matter either whether "é" is one character or two.
func Fold(name string) string { return norm.NFC.String(strings.ToLower(name)) }
