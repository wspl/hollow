package store

import (
	"errors"
	"time"

	"golang.org/x/sys/windows"
)

// retryBusy calls fn again for up to two seconds while somebody else has the file open: Windows does
// not replace, move, or delete it until then.
func retryBusy(fn func() error) error {
	for wait := time.Millisecond; ; wait *= 2 {
		err := fn()
		if wait > time.Second || !errors.Is(err, windows.ERROR_SHARING_VIOLATION) &&
			!errors.Is(err, windows.ERROR_LOCK_VIOLATION) && !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
			return err
		}
		time.Sleep(wait)
	}
}
