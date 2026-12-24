//go:build !darwin && !linux

package main

import "fmt"

func runService(args []string) error {
	return fmt.Errorf("hollow service is only available on macOS and Linux; run 'hollow mount' under Task Scheduler on this platform")
}
