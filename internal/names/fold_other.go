//go:build !darwin

package names

import "strings"

// Fold returns the same string for names that are the same for this system where case does not matter.
func Fold(name string) string { return strings.ToLower(name) }
