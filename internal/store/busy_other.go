//go:build !windows

package store

func retryBusy(fn func() error) error { return fn() }
