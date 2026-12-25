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

// serveUntilStopped returns when srv is unmounted, by someone else or, after a signal, by itself.
func serveUntilStopped(srv interface {
	unmounter
	Wait()
}, mountPoint string, sigCh <-chan os.Signal) (signaled bool) {
	served := make(chan struct{})
	go func() {
		srv.Wait()
		close(served)
	}()
	select {
	case <-served:
		return false
	case <-sigCh:
		unmountBusy(srv, mountPoint, sigCh, served, busyUnmountGrace, busyUnmountRetry)
		return true
	}
}

// unmountBusy unmounts srv after a signal to stop and returns when served is closed, which tells that
// nothing uses it any more.
//
// A program with an open file or its working directory in the mount makes Unmount fail. A bind mount
// or a container that has a copy of the mount makes it succeed, but then the copy is still served, and
// Unmount may wait for that. Either way the drive goes on as before, uploads included, until the grace
// period ends or another signal arrives. Then it is detached, so that the process can always exit.
func unmountBusy(srv unmounter, mountPoint string, sigCh <-chan os.Signal, served <-chan struct{}, grace, retry time.Duration) {
	log.Printf("unmounting %s...", mountPoint)
	deadline := time.After(grace)
	result := make(chan error, 1)
	try := func() { result <- srv.Unmount() }
	go try()
	var again <-chan time.Time
	for told := false; ; {
		select {
		case <-served:
			return
		case err := <-result:
			if err == nil {
				continue
			}
			if !told {
				log.Printf("%s is in use, trying again for %s (another signal detaches it now): %v", mountPoint, grace, err)
				told = true
			}
			again = time.After(retry)
			continue
		case <-again:
			go try()
			continue
		case <-sigCh:
		case <-deadline:
		}
		log.Printf("%s is still in use, detaching it; programs that use it get errors from now on", mountPoint)
		if err := srv.Detach(); err != nil {
			log.Printf("detach %s: %v", mountPoint, err)
		}
		return
	}
}
