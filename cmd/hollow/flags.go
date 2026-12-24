package main

import "flag"

// parseFlags parses flags wherever they are among the other arguments. Package flag stops at the
// first other argument and leaves the flags after it unnoticed. Everything after "--" is no flag.
func parseFlags(fs *flag.FlagSet, args []string) {
	others := []string{"--"}
	for {
		_ = fs.Parse(args)
		left := fs.Args()
		if len(left) == 0 {
			break
		}
		if n := len(args) - len(left); n > 0 && args[n-1] == "--" {
			others = append(others, left...)
			break
		}
		others = append(others, left[0])
		args = left[1:]
	}
	_ = fs.Parse(others)
}
