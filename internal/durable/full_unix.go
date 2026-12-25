//go:build !windows

package durable

import "syscall"

var noSpace = []error{syscall.ENOSPC, syscall.EDQUOT}
