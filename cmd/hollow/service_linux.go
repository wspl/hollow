package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const systemdUnit = "hollow.service"

func systemdUnitPath() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "systemd", "user", systemdUnit), nil
}

func systemctl(args ...string) (string, error) {
	out, err := exec.Command("systemctl", append([]string{"--user"}, args...)...).CombinedOutput()
	s := strings.TrimSpace(string(out))
	if errors.Is(err, exec.ErrNotFound) {
		return s, errors.New("hollow service needs systemd; run 'hollow mount' under the service manager of this system")
	}
	if err != nil {
		return s, fmt.Errorf("systemctl --user %s: %w: %s", strings.Join(args, " "), err, s)
	}
	return s, nil
}

// systemdQuote makes s one argument of a command line in a unit file.
func systemdQuote(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, `%`, `%%`, `$`, `$$`, "\n", `\n`, "\t", `\t`).Replace(s) + `"`
}

// systemdMountUnit is the unit that runs the command line mount. When unmount is set, it runs
// after the process has ended, to remove a mount that a killed process left behind.
func systemdMountUnit(mount, unmount []string) string {
	line := func(args []string) string {
		quoted := make([]string, len(args))
		for i, a := range args {
			quoted[i] = systemdQuote(a)
		}
		return strings.Join(quoted, " ")
	}
	var stopPost string
	if len(unmount) > 0 {
		stopPost = "ExecStopPost=-" + line(unmount) + "\n"
	}
	// A user unit cannot wait for the network, so a mount that fails at boot is tried again until
	// it works. Exit status 2 is a wrong flag, which stays wrong.
	return `[Unit]
Description=Hollow encrypted cloud drive
Documentation=https://github.com/wspl/hollow
StartLimitIntervalSec=0

[Service]
ExecStart=` + line(mount) + `
` + stopPost + `Restart=on-failure
RestartSec=10
RestartPreventExitStatus=2
TimeoutStopSec=30

[Install]
WantedBy=default.target
`
}

func runService(args []string) error {
	if len(args) < 1 {
		return errors.New("usage: hollow service <install|uninstall|status> [flags]")
	}
	switch args[0] {
	case "install":
		return installService(args[1:])
	case "uninstall":
		return uninstallService()
	case "status":
		return serviceStatus()
	default:
		return fmt.Errorf("unknown service subcommand %q (want install|uninstall|status)", args[0])
	}
}

func installService(args []string) error {
	fs := flag.NewFlagSet("service install", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault metadata & staging directory")
	mountPoint := fs.String("mount", "", "mountpoint path (required, e.g. ~/HollowMnt)")
	cacheDir := fs.String("cache-dir", "", "optional custom fast cache directory")
	cacheMaxMB := fs.Int64("cache-max-mb", 20480, "max clean read cache size in MiB")
	ramCacheMB := fs.Int64("ram-cache-mb", -1, "in-memory hot/sequential ring buffer in MiB (-1 = auto up to 192 MiB)")
	compression := fs.String("compression", "fast", "small-blob compression: fast | default | off")
	maxUploads := fs.Int("max-uploads", 4, "concurrent pack uploads")
	loadNow := fs.Bool("load", true, "immediately enable and start the service")
	parseFlags(fs, args)

	// What is left are other flags of 'hollow mount', given after "--".
	extra := fs.Args()
	if *mountPoint == "" && len(extra) > 0 && !strings.HasPrefix(extra[0], "-") {
		*mountPoint, extra = extra[0], extra[1:]
	}
	if *mountPoint == "" {
		return errors.New("usage: hollow service install --mount ~/HollowMnt [flags] [-- other flags of 'hollow mount']")
	}
	absData, err := filepath.Abs(*dataDir)
	if err != nil {
		return err
	}
	absMount, err := filepath.Abs(*mountPoint)
	if err != nil {
		return err
	}
	if _, _, err := loadConfig(absData); err != nil {
		return err
	}
	fusermount, err := exec.LookPath("fusermount3")
	if err != nil {
		return errors.New("fusermount3 not found; install the fuse3 package of this system")
	}
	if _, err := os.Stat(absMount); os.IsNotExist(err) {
		if err := os.MkdirAll(absMount, 0o755); err != nil {
			return fmt.Errorf("create the mountpoint (outside your home, create it as root and make it yours with chown): %w", err)
		}
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if realExe, err := filepath.EvalSymlinks(exe); err == nil {
		exe = realExe
	}

	mount := []string{
		exe, "mount",
		"--data-dir", absData,
		"--cache-max-mb", fmt.Sprint(*cacheMaxMB),
		"--compression", *compression,
		"--max-uploads", fmt.Sprint(*maxUploads),
	}
	if *ramCacheMB >= 0 {
		mount = append(mount, "--ram-cache-mb", fmt.Sprint(*ramCacheMB))
	}
	if *cacheDir != "" {
		absCache, err := filepath.Abs(*cacheDir)
		if err != nil {
			return err
		}
		mount = append(mount, "--cache-dir", absCache)
	}
	mount = append(append(mount, extra...), absMount)

	unitPath, err := systemdUnitPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(unitPath), 0o755); err != nil {
		return err
	}
	unit := systemdMountUnit(mount, []string{fusermount, "-uzq", absMount})
	if err := os.WriteFile(unitPath, []byte(unit), 0o644); err != nil {
		return err
	}
	fmt.Printf("installed systemd user unit: %s\n", unitPath)
	if !*loadNow {
		return nil
	}
	for _, args := range [][]string{{"daemon-reload"}, {"enable", systemdUnit}, {"restart", systemdUnit}} {
		if _, err := systemctl(args...); err != nil {
			return err
		}
	}
	if !waitMounted(absMount, 15*time.Second) {
		fmt.Printf("started %s, but %s is not mounted yet; see 'journalctl --user -u %s'\n", systemdUnit, absMount, systemdUnit)
	} else {
		fmt.Printf("started %s, mounted at %s (restarts on failure)\n", systemdUnit, absMount)
	}
	if !lingers() {
		fmt.Println("it runs only while you are logged in; to start it at boot: loginctl enable-linger")
	}
	return nil
}

// waitMounted waits until another file system than that of its parent is at dir.
func waitMounted(dir string, timeout time.Duration) bool {
	for deadline := time.Now().Add(timeout); ; time.Sleep(100 * time.Millisecond) {
		if exec.Command("mountpoint", "-q", dir).Run() == nil {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
	}
}

// lingers reports whether services of this user run without a login. It is true when unknown.
func lingers() bool {
	out, err := exec.Command("loginctl", "show-user", fmt.Sprint(os.Getuid()), "--property=Linger", "--value").Output()
	return err != nil || strings.TrimSpace(string(out)) != "no"
}

func uninstallService() error {
	unitPath, err := systemdUnitPath()
	if err != nil {
		return err
	}
	if _, err := os.Stat(unitPath); os.IsNotExist(err) {
		fmt.Printf("%s is not installed\n", systemdUnit)
		return nil
	}
	if _, err := systemctl("disable", "--now", systemdUnit); err != nil {
		return err
	}
	if err := os.Remove(unitPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	if _, err := systemctl("daemon-reload"); err != nil {
		return err
	}
	fmt.Printf("uninstalled %s\n", systemdUnit)
	return nil
}

func serviceStatus() error {
	unitPath, err := systemdUnitPath()
	if err != nil {
		return err
	}
	_, statErr := os.Stat(unitPath)
	// Both commands fail when the answer is not "enabled" or "active", and print it anyway.
	enabled, _ := systemctl("is-enabled", systemdUnit)
	active, _ := systemctl("is-active", systemdUnit)
	fmt.Printf("Unit:        %s\n", systemdUnit)
	fmt.Printf("Installed:   %v (%s)\n", statErr == nil, unitPath)
	fmt.Printf("Enabled:     %v\n", enabled == "enabled")
	fmt.Printf("Running:     %v (%s)\n", active == "active", active)
	fmt.Printf("Logs:        journalctl --user -u %s\n", systemdUnit)
	return nil
}
