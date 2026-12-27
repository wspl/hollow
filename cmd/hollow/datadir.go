package main

import (
	"errors"
	"fmt"
	"log"
	"net"
	"path/filepath"
	"time"

	"github.com/wspl/hollow/internal/filelock"
)

const (
	endingPatience  = 5 * time.Minute // it may have to finish an upload
	servingPatience = busyUnmountGrace + 5*time.Second
)

// lockDataDir makes this process the only one that uses the drive in dataDir.
//
// A process goes on for a while after its drive was unmounted. If the drive is mounted again meanwhile, the
// new process waits for the end of the old one: both would give the same numbers to different changes, and
// other machines would miss some of them.
func lockDataDir(dataDir string, ending, serving time.Duration) (*filelock.Lock, error) {
	path := filepath.Join(dataDir, "mount.lock")
	begin := time.Now()
	var answers time.Time // since when the other process does
	for told := false; ; time.Sleep(50 * time.Millisecond) {
		lock, err := filelock.Acquire(path)
		if err == nil {
			return lock, nil
		}
		if !errors.Is(err, filelock.ErrHeld) {
			// Some network file systems have no locks. The drive worked there before.
			log.Printf("warning: %s cannot be locked, so do not mount this drive twice: %v", dataDir, err)
			return nil, nil
		}
		now := time.Now()
		if !driveAnswers(dataDir) {
			answers = time.Time{}
		} else if answers.IsZero() {
			answers = now
		}
		if !answers.IsZero() && now.Sub(answers) >= serving {
			return nil, fmt.Errorf("the drive in %s is mounted already", dataDir)
		}
		if now.Sub(begin) >= ending {
			return nil, fmt.Errorf("another process still uses %s", dataDir)
		}
		if !told {
			log.Printf("waiting for another process that still uses %s", dataDir)
			told = true
		}
	}
}

// driveAnswers reports whether a process serves the drive in dataDir now.
func driveAnswers(dataDir string) bool {
	c, err := net.DialTimeout("unix", sockPath(dataDir), time.Second)
	if err != nil {
		return false
	}
	_ = c.Close()
	return true
}
