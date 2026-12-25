package cache

import (
	"time"

	"golang.org/x/sys/windows"
)

func systemBootTime() (time.Time, error) {
	return time.Now().Add(-windows.DurationSinceBoot()), nil
}
