//go:build darwin

package main

import (
	"bytes"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

const launchAgentLabel = "com.hollow.daemon"

func launchAgentPlistPath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, "Library", "LaunchAgents", launchAgentLabel+".plist")
}

func xmlEscape(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func runService(args []string) error {
	if len(args) < 1 {
		return errors.New("usage: hollow service <install|uninstall|status> [flags]")
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "install":
		fs := flag.NewFlagSet("service install", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault metadata & staging directory")
		mountPoint := fs.String("mount", "", "mountpoint path (required, e.g. ~/HollowMnt)")
		cacheDir := fs.String("cache-dir", "", "optional custom fast cache directory")
		cacheMaxMB := fs.Int64("cache-max-mb", 20480, "max clean read cache size in MiB")
		ramCacheMB := fs.Int64("ram-cache-mb", -1, "in-memory hot/sequential ring buffer in MiB (-1 = auto up to 192 MiB)")
		compression := fs.String("compression", "fast", "small-blob compression: fast | default | off")
		maxUploads := fs.Int("max-uploads", 4, "concurrent pack uploads")
		mode := fs.String("mode", "auto", "mount driver: auto | fuse | nfs")
		fuseBackend := fs.String("fuse-backend", "auto", "macOS FUSE backend: auto | fskit | kernel")
		loadNow := fs.Bool("load", true, "immediately load LaunchAgent via launchctl")
		parseFlags(fs, rest)

		if *mountPoint == "" && fs.NArg() > 0 {
			*mountPoint = fs.Arg(0)
		}
		if *mountPoint == "" {
			return errors.New("usage: hollow service install --mount ~/HollowMnt [flags]")
		}
		absData, err := filepath.Abs(*dataDir)
		if err != nil {
			return err
		}
		absMount, err := filepath.Abs(*mountPoint)
		if err != nil {
			return err
		}
		exe, err := os.Executable()
		if err != nil {
			return err
		}
		if realExe, err := filepath.EvalSymlinks(exe); err == nil {
			exe = realExe
		}
		if err := os.MkdirAll(absData, 0o700); err != nil {
			return err
		}

		progArgs := []string{
			exe, "mount",
			"--data-dir", absData,
			"--cache-max-mb", fmt.Sprintf("%d", *cacheMaxMB),
			"--compression", *compression,
			"--max-uploads", fmt.Sprintf("%d", *maxUploads),
			"--mode", *mode,
			"--fuse-backend", *fuseBackend,
		}
		if *ramCacheMB >= 0 {
			progArgs = append(progArgs, "--ram-cache-mb", fmt.Sprintf("%d", *ramCacheMB))
		}
		if *cacheDir != "" {
			absCache, _ := filepath.Abs(*cacheDir)
			progArgs = append(progArgs, "--cache-dir", absCache)
		}
		progArgs = append(progArgs, absMount)

		var argLines strings.Builder
		for _, a := range progArgs {
			argLines.WriteString("\t\t<string>")
			argLines.WriteString(xmlEscape(a))
			argLines.WriteString("</string>\n")
		}
		logPath := filepath.Join(absData, "daemon.log")
		plist := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>%s</string>
	<key>ProgramArguments</key>
	<array>
%s	</array>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<dict>
		<key>SuccessfulExit</key>
		<false/>
	</dict>
	<key>StandardOutPath</key>
	<string>%s</string>
	<key>StandardErrorPath</key>
	<string>%s</string>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PATH</key>
		<string>/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
	</dict>
</dict>
</plist>
`, launchAgentLabel, argLines.String(), xmlEscape(logPath), xmlEscape(logPath))

		plistPath := launchAgentPlistPath()
		if err := os.MkdirAll(filepath.Dir(plistPath), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(plistPath, []byte(plist), 0o644); err != nil {
			return err
		}
		fmt.Printf("installed LaunchAgent plist: %s\n", plistPath)
		fmt.Printf("daemon log: %s\n", logPath)
		if *loadNow {
			uid := fmt.Sprintf("gui/%d", os.Getuid())
			_ = exec.Command("launchctl", "bootout", uid, plistPath).Run()
			if out, err := exec.Command("launchctl", "bootstrap", uid, plistPath).CombinedOutput(); err != nil {
				return fmt.Errorf("launchctl bootstrap failed: %v (%s)", err, strings.TrimSpace(string(out)))
			}
			fmt.Printf("loaded %s (auto-starts at login, restarts on crash)\n", launchAgentLabel)
		}
		return nil

	case "uninstall":
		plistPath := launchAgentPlistPath()
		uid := fmt.Sprintf("gui/%d", os.Getuid())
		_ = exec.Command("launchctl", "bootout", uid, plistPath).Run()
		if err := os.Remove(plistPath); err != nil && !os.IsNotExist(err) {
			return err
		}
		fmt.Printf("uninstalled LaunchAgent %s\n", launchAgentLabel)
		return nil

	case "status":
		plistPath := launchAgentPlistPath()
		_, err := os.Stat(plistPath)
		installed := err == nil
		uid := fmt.Sprintf("gui/%d/%s", os.Getuid(), launchAgentLabel)
		out, lerr := exec.Command("launchctl", "print", uid).CombinedOutput()
		running := lerr == nil && strings.Contains(string(out), "state = running")
		fmt.Printf("LaunchAgent: %s\n", launchAgentLabel)
		fmt.Printf("Installed:   %v (%s)\n", installed, plistPath)
		fmt.Printf("Running:     %v\n", running)
		return nil

	default:
		return fmt.Errorf("unknown service subcommand %q (want install|uninstall|status)", sub)
	}
}
