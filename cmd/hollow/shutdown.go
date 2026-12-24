package main

import (
	"log"
	"os"
	"time"
)

const (
	busyUnmountGrace = 10 * time.Second
	busyUnmountRetry = 500 * time.Millisecond
)

type unmounter interface {
	Unmount() error
	Detach() error
}

// unmountBusy unmounts srv after a signal to stop. A program with an open file or its working
// directory in the mount makes that fail. The drive then goes on as before, uploads included, and
// tries again until the grace period ends or another signal arrives. After that it detaches the
// mount, so that the process can always exit, and returns true: served, which is closed when the
// mount is gone, then stays open for as long as the programs use it.
func unmountBusy(srv unmounter, mountPoint string, sigCh <-chan os.Signal, served <-chan struct{}, grace, retry time.Duration) (detached bool) {
	log.Printf("unmounting %s...", mountPoint)
	err := srv.Unmount()
	if err == nil {
		return false
	}
	log.Printf("%s is in use, trying again for %s (another signal detaches it now): %v", mountPoint, grace, err)
	deadline := time.NewTimer(grace)
	defer deadline.Stop()
	tick := time.NewTicker(retry)
	defer tick.Stop()
	for {
		select {
		case <-served:
			return false
		case <-tick.C:
			if srv.Unmount() == nil {
				return false
			}
			continue
		case <-sigCh:
		case <-deadline.C:
		}
		log.Printf("%s is still in use, detaching it; programs that use it get errors from now on", mountPoint)
		if err := srv.Detach(); err != nil {
			log.Printf("detach %s: %v", mountPoint, err)
		}
		return true
	}
}
