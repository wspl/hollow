package durable

import "errors"

// NoSpace reports whether err means that a disk of this machine is full, or the user's share of it.
func NoSpace(err error) bool {
	var db interface{ Code() int }
	if errors.As(err, &db) && db.Code()&0xff == 13 { // SQLITE_FULL
		return true
	}
	for _, full := range noSpace {
		if errors.Is(err, full) {
			return true
		}
	}
	return false
}
