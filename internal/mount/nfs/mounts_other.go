//go:build !darwin

package nfsmount

func isGone(export string) (bool, error) { return true, nil }

func detachDead(mountPoint string) {}
