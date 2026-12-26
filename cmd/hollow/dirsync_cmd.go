package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/wspl/hollow/internal/control"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/dirsync"
	fusemount "github.com/wspl/hollow/internal/mount/fuse"
	"github.com/wspl/hollow/internal/update"
	"github.com/wspl/hollow/internal/version"
)

func vfsSockAlive(dataDir string) bool {
	_, err := os.Stat(sockPath(dataDir))
	return err == nil
}

func dirsyncDBExists(dataDir string) bool {
	_, err := os.Stat(filepath.Join(dataDir, "dirsync", "dirsync.db"))
	return err == nil
}

type stringSliceFlag []string

func (s *stringSliceFlag) String() string { return strings.Join(*s, ",") }
func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func openDirSyncManager(ctx context.Context, dataDir, deviceID string, folders []dirsync.FolderConfig, compression string) (*dirsync.Manager, error) {
	vcfg, mk, err := loadConfig(dataDir)
	if err != nil {
		return nil, err
	}
	backend, err := openBackend(ctx, vcfg)
	if err != nil {
		return nil, err
	}
	dcfg := dirsync.DefaultConfig(dataDir, mk)
	dcfg.DeviceID = deviceID
	if compression != "" {
		cm, err := crypto.ParseCompressionMode(compression)
		if err != nil {
			return nil, err
		}
		dcfg.Compression = cm
	}
	return dirsync.NewManager(dcfg, backend, folders)
}

func registerFolder(dataDir string, fc dirsync.FolderConfig) (*dirsync.FolderConfig, error) {
	if err := fc.Normalize(); err != nil {
		return nil, err
	}
	list, err := dirsync.LoadFolderRegistry(dataDir)
	if err != nil {
		return nil, err
	}
	for _, existing := range list {
		if existing.ID == fc.ID {
			return nil, fmt.Errorf("folder id %q is already registered (local=%s prefix=%s)", existing.ID, existing.LocalDir, existing.RemotePrefix)
		}
		if existing.LocalDir == fc.LocalDir {
			return nil, fmt.Errorf("local directory %q is already registered as %q", existing.LocalDir, existing.ID)
		}
		if dirsync.PathsOverlap(existing.RemotePrefix, fc.RemotePrefix) {
			return nil, fmt.Errorf("vault prefix %q overlaps existing folder %q (%s)", fc.RemotePrefix, existing.ID, existing.RemotePrefix)
		}
	}
	list = append(list, fc)
	if err := dirsync.SaveFolderRegistry(dataDir, list); err != nil {
		return nil, err
	}
	return &fc, nil
}

func unregisterFolder(dataDir, target string, onlyMode dirsync.Mode) (*dirsync.FolderConfig, error) {
	list, err := dirsync.LoadFolderRegistry(dataDir)
	if err != nil {
		return nil, err
	}
	absTarget, _ := filepath.Abs(target)
	var kept []dirsync.FolderConfig
	var removed *dirsync.FolderConfig
	for _, fc := range list {
		match := (fc.ID == target || fc.LocalDir == absTarget || fc.RemotePrefix == target) && (onlyMode == "" || fc.Mode == onlyMode)
		if match && removed == nil {
			cp := fc
			removed = &cp
			continue
		}
		kept = append(kept, fc)
	}
	if removed == nil {
		return nil, fmt.Errorf("folder %q not found", target)
	}
	if removed.Mode == dirsync.ModeBidirectional {
		_ = os.Remove(filepath.Join(removed.LocalDir, dirsync.FolderMarkerName))
	}
	if err := dirsync.SaveFolderRegistry(dataDir, kept); err != nil {
		return nil, err
	}
	_ = dirsync.DeleteFolderBaseline(dataDir, removed.ID)
	return removed, nil
}

func runSync(args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Println(`Usage: hollow sync <subcommand> [flags]

Subcommands:
  add        Register a native local folder for bidirectional CRDT sync
  list       List registered sync folders (--all includes backup folders)
  remove     Unregister a sync folder (never deletes local files)
  now        Run a single sync pass (registered folders, ad-hoc <dir>, or mounted VFS with --vfs)
  run        Run continuous background bidirectional sync (no FUSE/WinFsp needed)
  devices    List active devices participating in vault sync
  conflicts  List unresolved conflict copies across the vault
  resolve    Resolve a projected conflict copy by vault path
  checkpoint Upload an encrypted compacted CRDT checkpoint`)
		return nil
	}
	sub := args[0]
	subArgs := args[1:]

	switch sub {
	case "add":
		fs := flag.NewFlagSet("sync add", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		id := fs.String("id", "", "optional folder ID (defaults to slug of remote prefix)")
		ignoreDefaults := fs.Bool("ignore-defaults", false, "also exclude build artifacts (node_modules, target, .venv, etc.)")
		var extraIgnore stringSliceFlag
		fs.Var(&extraIgnore, "ignore", "extra ignore glob pattern (repeatable)")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)
		if fs.NArg() < 1 {
			return errors.New("usage: hollow sync add [flags] <local-dir> [remote-prefix]")
		}
		localDir := fs.Arg(0)
		remotePrefix := ""
		if fs.NArg() >= 2 {
			remotePrefix = fs.Arg(1)
		} else {
			abs, _ := filepath.Abs(localDir)
			remotePrefix = "/" + filepath.Base(abs)
		}
		if err := os.MkdirAll(localDir, 0o755); err != nil {
			return err
		}
		fc, err := registerFolder(*dataDir, dirsync.FolderConfig{
			ID:             *id,
			LocalDir:       localDir,
			RemotePrefix:   remotePrefix,
			Mode:           dirsync.ModeBidirectional,
			IgnoreDefaults: *ignoreDefaults,
			ExtraIgnore:    extraIgnore,
		})
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(fc)
		}
		fmt.Printf("registered sync folder %q: %s <-> %s\n", fc.ID, fc.LocalDir, fc.RemotePrefix)
		return nil

	case "list":
		fs := flag.NewFlagSet("sync list", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		all := fs.Bool("all", false, "include one-way backup folders as well")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)

		list, err := dirsync.LoadFolderRegistry(*dataDir)
		if err != nil {
			return err
		}
		var out []dirsync.FolderConfig
		for _, fc := range list {
			if *all || fc.Mode == dirsync.ModeBidirectional {
				out = append(out, fc)
			}
		}
		if *asJSON {
			return printJSON(out)
		}
		if len(out) == 0 {
			fmt.Println("no sync folders registered (run 'hollow sync add <local-dir> [remote-prefix]')")
			return nil
		}
		for _, fc := range out {
			extra := ""
			if fc.Mode == dirsync.ModeBackup {
				extra = fmt.Sprintf(" policy=%s auto_snapshot=%v", fc.BackupPolicy, fc.AutoSnapshot)
			}
			fmt.Printf("%-14s  [%-13s]  %s <-> %s%s\n", fc.ID, fc.Mode, fc.LocalDir, fc.RemotePrefix, extra)
			printFolderProblems(*dataDir, fc)
		}
		return nil

	case "remove":
		fs := flag.NewFlagSet("sync remove", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		parseFlags(fs, subArgs)
		if fs.NArg() < 1 {
			return errors.New("usage: hollow sync remove [--data-dir ...] <id-or-local-dir>")
		}
		rem, err := unregisterFolder(*dataDir, fs.Arg(0), dirsync.ModeBidirectional)
		if err != nil {
			return err
		}
		fmt.Printf("unregistered sync folder %q (%s; local files untouched)\n", rem.ID, rem.LocalDir)
		return nil

	case "now":
		fs := flag.NewFlagSet("sync now", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		vfsMode := fs.Bool("vfs", false, "sync the mounted virtual drive daemon instead of local sync folders")
		noFlush := fs.Bool("no-flush", false, "skip flushing pending dirty files before syncing (VFS mode)")
		folderID := fs.String("folder", "", "restrict sync to one registered folder ID")
		deviceID := fs.String("device-id", "", "optional explicit device ID")
		compression := fs.String("compression", "fast", "compression mode: off | fast | best")
		ignoreDefaults := fs.Bool("ignore-defaults", false, "exclude build artifacts (ad-hoc mode)")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)

		reg, _ := dirsync.LoadFolderRegistry(*dataDir)
		hasSyncFolders := false
		for _, fc := range reg {
			if fc.Mode == dirsync.ModeBidirectional {
				hasSyncFolders = true
				break
			}
		}
		if *vfsMode || (fs.NArg() == 0 && !hasSyncFolders && vfsSockAlive(*dataDir)) {
			rep, err := control.NewClient(sockPath(*dataDir)).SyncNow(!*noFlush)
			if err != nil {
				return err
			}
			if *asJSON {
				return printJSON(rep)
			}
			fmt.Printf("synced device=%s pulled=%d pushed=%d conflicts=%d active_devices=%d\n",
				rep.DeviceID, rep.PulledOps, rep.PushedOps, rep.Conflicts, rep.ActiveDevs)
			return nil
		}

		ctx := context.Background()
		var folders []dirsync.FolderConfig
		var opts dirsync.SyncOptions
		if fs.NArg() >= 1 {
			localDir := fs.Arg(0)
			remotePrefix := "/" + filepath.Base(localDir)
			if fs.NArg() >= 2 {
				remotePrefix = fs.Arg(1)
			}
			folders = []dirsync.FolderConfig{{
				LocalDir:       localDir,
				RemotePrefix:   remotePrefix,
				Mode:           dirsync.ModeBidirectional,
				IgnoreDefaults: *ignoreDefaults,
			}}
		} else {
			folders = reg
			opts.OnlyMode = dirsync.ModeBidirectional
			if *folderID != "" {
				opts.FolderIDs = []string{*folderID}
			}
		}
		mgr, err := openDirSyncManager(ctx, *dataDir, *deviceID, folders, *compression)
		if err != nil {
			return err
		}
		defer mgr.Close()

		rep, err := mgr.SyncOnce(ctx, opts)
		return showDirSyncReport(rep, err, *asJSON)

	case "run":
		fs := flag.NewFlagSet("sync run", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		deviceID := fs.String("device-id", "", "optional explicit device ID")
		all := fs.Bool("all", false, "also run registered one-way backup folders")
		scanInterval := fs.Duration("scan-interval", 1*time.Second, "shortest time between two looks at a changed folder; also the scan interval where file events are unavailable")
		syncInterval := fs.Duration("sync-interval", 5*time.Second, "how often to ask the cloud for changes")
		quiescence := fs.Duration("quiescence", 500*time.Millisecond, "file write settle delay before uploading")
		compression := fs.String("compression", "fast", "compression mode: off | fast | best")
		ignoreDefaults := fs.Bool("ignore-defaults", false, "exclude build artifacts (ad-hoc mode)")
		autoUpdate := fs.Bool("auto-update", false, "periodically check and stage newer releases in the background (takes effect on next restart)")
		autoUpdateInterval := fs.Duration("auto-update-interval", 24*time.Hour, "background auto-update check interval when --auto-update is enabled")
		parseFlags(fs, subArgs)

		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if os.Getenv("GOGC") == "" {
			debug.SetGCPercent(50) // most of its memory is the index, which stays, so that is half as much garbage
		}

		var folders []dirsync.FolderConfig
		var opts dirsync.SyncOptions
		if fs.NArg() >= 1 {
			localDir := fs.Arg(0)
			remotePrefix := "/" + filepath.Base(localDir)
			if fs.NArg() >= 2 {
				remotePrefix = fs.Arg(1)
			}
			folders = []dirsync.FolderConfig{{
				LocalDir:       localDir,
				RemotePrefix:   remotePrefix,
				Mode:           dirsync.ModeBidirectional,
				IgnoreDefaults: *ignoreDefaults,
			}}
		} else {
			reg, err := dirsync.LoadFolderRegistry(*dataDir)
			if err != nil {
				return err
			}
			folders = reg
			if !*all {
				opts.OnlyMode = dirsync.ModeBidirectional
			}
		}

		vcfg, mk, err := loadConfig(*dataDir)
		if err != nil {
			return err
		}
		backend, err := openBackend(ctx, vcfg)
		if err != nil {
			return err
		}
		dcfg := dirsync.DefaultConfig(*dataDir, mk)
		dcfg.DeviceID = *deviceID
		dcfg.ScanInterval = *scanInterval
		dcfg.SyncInterval = *syncInterval
		dcfg.Quiescence = *quiescence
		if cm, err := crypto.ParseCompressionMode(*compression); err == nil {
			dcfg.Compression = cm
		}
		mgr, err := dirsync.NewManager(dcfg, backend, folders)
		if err != nil {
			return err
		}
		defer mgr.Close()

		if *autoUpdate {
			update.NewUpdater().StartAutoUpdateLoop(ctx, version.Current(fusemount.DriverName()).Version, *autoUpdateInterval, false, log.Printf)
		}
		fmt.Printf("hollow sync running (device=%s, folders=%d, scan=%s, sync=%s) — Ctrl-C to stop\n",
			mgr.DeviceID(), len(mgr.Folders()), dcfg.ScanInterval, dcfg.SyncInterval)
		err = mgr.Run(ctx, opts, func(rep *dirsync.SyncReport) {
			printDirSyncReport(rep)
		})
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err

	case "devices":
		fs := flag.NewFlagSet("sync devices", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		vfsMode := fs.Bool("vfs", false, "query mounted virtual drive daemon")
		pull := fs.Bool("pull", true, "pull latest heartbeats from cloud")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)

		if *vfsMode || (!dirsyncDBExists(*dataDir) && vfsSockAlive(*dataDir)) {
			st, err := control.NewClient(sockPath(*dataDir)).SyncStatus()
			if err != nil {
				return err
			}
			if *asJSON {
				return printJSON(st.ActiveDevices)
			}
			if len(st.ActiveDevices) == 0 {
				fmt.Println("no active devices seen yet (run 'hollow sync now' first)")
				return nil
			}
			for _, d := range st.ActiveDevices {
				self := ""
				if d.DeviceID == st.DeviceID {
					self = " (this device)"
				}
				fmt.Printf("%-24s  os=%-8s  hb_seq=%-5d  seen=%s%s\n",
					d.DeviceID, d.OS, d.Seq, time.Unix(0, d.SeenAtNS).Format("2006-01-02 15:04:05"), self)
			}
			return nil
		}

		ctx := context.Background()
		mgr, err := openDirSyncManager(ctx, *dataDir, "", nil, "")
		if err != nil {
			return err
		}
		defer mgr.Close()
		st, err := mgr.Status(ctx, *pull)
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(st.ActiveDevices)
		}
		if len(st.ActiveDevices) == 0 {
			fmt.Println("no active devices seen yet")
			return nil
		}
		for _, d := range st.ActiveDevices {
			self := ""
			if d.DeviceID == st.DeviceID {
				self = " (this device)"
			}
			fmt.Printf("%-24s  os=%-8s  hb_seq=%-5d  seen=%s%s\n",
				d.DeviceID, d.OS, d.Seq, time.Unix(0, d.SeenAtNS).Format("2006-01-02 15:04:05"), self)
		}
		return nil

	case "conflicts":
		fs := flag.NewFlagSet("sync conflicts", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		vfsMode := fs.Bool("vfs", false, "query mounted virtual drive daemon")
		prefix := fs.String("prefix", "", "optional vault prefix filter (e.g. /notes)")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)

		if *vfsMode || (!dirsyncDBExists(*dataDir) && vfsSockAlive(*dataDir)) {
			list, err := control.NewClient(sockPath(*dataDir)).SyncConflicts()
			if err != nil {
				return err
			}
			if *prefix != "" {
				norm, _ := dirsync.NormalizeRemotePrefix(*prefix)
				filtered := list[:0]
				for _, c := range list {
					if _, inside := dirsync.StripVaultPrefix(norm, c.Path); inside {
						filtered = append(filtered, c)
					}
				}
				list = filtered
			}
			if *asJSON {
				return printJSON(list)
			}
			if len(list) == 0 {
				fmt.Println("no unresolved conflicts")
				return nil
			}
			for _, c := range list {
				fmt.Printf("[%-7s] %s  (primary=%s size=%d rev=%s)\n", c.Kind, c.Path, c.PrimaryPath, c.Size, c.RevID)
			}
			return nil
		}

		ctx := context.Background()
		mgr, err := openDirSyncManager(ctx, *dataDir, "", nil, "")
		if err != nil {
			return err
		}
		defer mgr.Close()
		list, err := mgr.Conflicts(*prefix)
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(list)
		}
		if len(list) == 0 {
			fmt.Println("no unresolved conflicts")
			return nil
		}
		for _, c := range list {
			fmt.Printf("[%-7s] %s  (primary=%s size=%d rev=%s)\n", c.Kind, c.Path, c.PrimaryPath, c.Size, c.RevID)
		}
		return nil

	case "resolve":
		fs := flag.NewFlagSet("sync resolve", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		vfsMode := fs.Bool("vfs", false, "resolve via mounted virtual drive daemon")
		parseFlags(fs, subArgs)
		if fs.NArg() < 1 {
			return errors.New("usage: hollow sync resolve [--data-dir ...] [--vfs] <conflict-vault-path>")
		}
		if *vfsMode || (!dirsyncDBExists(*dataDir) && vfsSockAlive(*dataDir)) {
			if err := control.NewClient(sockPath(*dataDir)).SyncResolve(fs.Arg(0)); err != nil {
				return err
			}
			fmt.Printf("resolved conflict %s\n", fs.Arg(0))
			return nil
		}
		ctx := context.Background()
		mgr, err := openDirSyncManager(ctx, *dataDir, "", nil, "")
		if err != nil {
			return err
		}
		defer mgr.Close()
		if err := mgr.ResolveConflict(ctx, fs.Arg(0)); err != nil {
			return err
		}
		fmt.Printf("resolved conflict %s\n", fs.Arg(0))
		return nil

	case "checkpoint":
		fs := flag.NewFlagSet("sync checkpoint", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		vfsMode := fs.Bool("vfs", false, "checkpoint via mounted virtual drive daemon")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)

		if *vfsMode || (!dirsyncDBExists(*dataDir) && vfsSockAlive(*dataDir)) {
			resp, err := control.NewClient(sockPath(*dataDir)).SyncCheckpoint()
			if err != nil {
				return err
			}
			if *asJSON {
				return printJSON(resp)
			}
			fmt.Printf("uploaded encrypted sync checkpoint: %s\n", resp.Path)
			return nil
		}

		ctx := context.Background()
		mgr, err := openDirSyncManager(ctx, *dataDir, "", nil, "")
		if err != nil {
			return err
		}
		defer mgr.Close()
		if _, err := mgr.Engine().Pull(ctx); err != nil { // it must have all that is in the last one
			return err
		}
		p, err := mgr.WriteCheckpoint(ctx)
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(map[string]string{"path": p})
		}
		fmt.Printf("uploaded encrypted sync checkpoint: %s\n", p)
		return nil

	default:
		return fmt.Errorf("unknown sync subcommand %q (run 'hollow sync --help')", sub)
	}
}

func runBackup(args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Println(`Usage: hollow backup <subcommand> [flags]

Subcommands:
  add              Register a local folder for one-way encrypted backup
  list             List registered backup folders
  remove           Unregister a backup folder (never deletes local files)
  run              Execute one-way backup (registered folders or ad-hoc <local-dir> [remote-prefix])
  snapshots        List encrypted point-in-time backup snapshots in the cloud vault
  restore          Restore a point-in-time backup snapshot bit-exact into <dest-dir>
  delete           Delete a backup snapshot manifest so GC can reclaim unreferenced packs
  prune            Delete old snapshots, except for some of each hour, day, week, month, or year`)
		return nil
	}
	sub := args[0]
	subArgs := args[1:]

	switch sub {
	case "add":
		fs := flag.NewFlagSet("backup add", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		id := fs.String("id", "", "optional backup ID")
		policy := fs.String("policy", string(dirsync.PolicyMirror), "deletion policy: mirror | append-only")
		autoSnap := fs.Bool("snapshot", true, "automatically create a point-in-time encrypted snapshot on changes")
		snapshotOnly := fs.Bool("snapshot-only", false, "low-memory direct backup mode bypassing CRDT (streams 1M+ files in <100 MiB RAM directly to /.backups/)")
		sqliteConsistent := fs.Bool("sqlite-consistent", true, "back up a consistent state of live SQLite DBs")
		preHook := fs.String("pre-hook", "", "optional shell command to run before scanning this folder")
		postHook := fs.String("post-hook", "", "optional shell command to run after scanning this folder")
		ignoreDefaults := fs.Bool("ignore-defaults", false, "also exclude build artifacts (node_modules, target, .venv, etc.)")
		var extraIgnore stringSliceFlag
		fs.Var(&extraIgnore, "ignore", "extra ignore glob pattern (repeatable)")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)
		if fs.NArg() < 1 {
			return errors.New("usage: hollow backup add [flags] <local-dir> [remote-prefix]")
		}
		localDir := fs.Arg(0)
		remotePrefix := ""
		if fs.NArg() >= 2 {
			remotePrefix = fs.Arg(1)
		} else {
			abs, _ := filepath.Abs(localDir)
			remotePrefix = "/backups/" + filepath.Base(abs)
		}
		sc := *sqliteConsistent
		fc, err := registerFolder(*dataDir, dirsync.FolderConfig{
			ID:               *id,
			LocalDir:         localDir,
			RemotePrefix:     remotePrefix,
			Mode:             dirsync.ModeBackup,
			BackupPolicy:     dirsync.BackupPolicy(*policy),
			AutoSnapshot:     *autoSnap || *snapshotOnly,
			SnapshotOnly:     *snapshotOnly,
			SQLiteConsistent: &sc,
			PreHook:          *preHook,
			PostHook:         *postHook,
			IgnoreDefaults:   *ignoreDefaults,
			ExtraIgnore:      extraIgnore,
		})
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(fc)
		}
		fmt.Printf("registered one-way backup %q: %s -> %s (policy=%s, auto_snapshot=%v, snapshot_only=%v)\n",
			fc.ID, fc.LocalDir, fc.RemotePrefix, fc.BackupPolicy, fc.AutoSnapshot, fc.SnapshotOnly)
		return nil

	case "list":
		fs := flag.NewFlagSet("backup list", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)

		list, err := dirsync.LoadFolderRegistry(*dataDir)
		if err != nil {
			return err
		}
		var out []dirsync.FolderConfig
		for _, fc := range list {
			if fc.Mode == dirsync.ModeBackup {
				out = append(out, fc)
			}
		}
		if *asJSON {
			return printJSON(out)
		}
		if len(out) == 0 {
			fmt.Println("no backup folders registered (run 'hollow backup add <local-dir> [remote-prefix]')")
			return nil
		}
		for _, fc := range out {
			extra := ""
			if fc.SnapshotOnly {
				extra = "  snapshot_only=true"
			}
			fmt.Printf("%-16s  %s -> %s  policy=%-11s  auto_snapshot=%v%s\n",
				fc.ID, fc.LocalDir, fc.RemotePrefix, fc.BackupPolicy, fc.AutoSnapshot, extra)
			printFolderProblems(*dataDir, fc)
		}
		return nil

	case "remove":
		fs := flag.NewFlagSet("backup remove", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		parseFlags(fs, subArgs)
		if fs.NArg() < 1 {
			return errors.New("usage: hollow backup remove [--data-dir ...] <id-or-local-dir>")
		}
		rem, err := unregisterFolder(*dataDir, fs.Arg(0), dirsync.ModeBackup)
		if err != nil {
			return err
		}
		fmt.Printf("unregistered backup %q (%s; local files and cloud snapshots untouched)\n", rem.ID, rem.LocalDir)
		return nil

	case "run":
		fs := flag.NewFlagSet("backup run", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		folderID := fs.String("folder", "", "restrict backup to one registered folder ID")
		deviceID := fs.String("device-id", "", "optional explicit device ID")
		policy := fs.String("policy", string(dirsync.PolicyMirror), "policy for ad-hoc backup: mirror | append-only")
		autoSnap := fs.Bool("snapshot", true, "create point-in-time snapshot on changes (ad-hoc mode)")
		sqliteConsistent := fs.Bool("sqlite-consistent", true, "back up a consistent state of live SQLite DBs (ad-hoc mode)")
		preHook := fs.String("pre-hook", "", "optional shell command to run before scanning (ad-hoc mode)")
		postHook := fs.String("post-hook", "", "optional shell command to run after scanning (ad-hoc mode)")
		forceSnap := fs.Bool("force-snapshot", false, "create a snapshot even if no files changed")
		note := fs.String("note", "", "optional snapshot note")
		watch := fs.Bool("watch", false, "keep running periodically on --interval")
		interval := fs.Duration("interval", 5*time.Minute, "backup interval when --watch is enabled")
		compression := fs.String("compression", "fast", "compression mode: off | fast | best")
		ignoreDefaults := fs.Bool("ignore-defaults", false, "exclude build artifacts (ad-hoc mode)")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)

		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		var folders []dirsync.FolderConfig
		opts := dirsync.SyncOptions{
			ForceSnapshot: *forceSnap,
			SnapshotNote:  *note,
		}
		if fs.NArg() >= 1 {
			localDir := fs.Arg(0)
			abs, _ := filepath.Abs(localDir)
			remotePrefix := "/backups/" + filepath.Base(abs)
			if fs.NArg() >= 2 {
				remotePrefix = fs.Arg(1)
			}
			sc := *sqliteConsistent
			folders = []dirsync.FolderConfig{{
				LocalDir:         localDir,
				RemotePrefix:     remotePrefix,
				Mode:             dirsync.ModeBackup,
				BackupPolicy:     dirsync.BackupPolicy(*policy),
				AutoSnapshot:     *autoSnap,
				SQLiteConsistent: &sc,
				PreHook:          *preHook,
				PostHook:         *postHook,
				IgnoreDefaults:   *ignoreDefaults,
			}}
		} else {
			reg, err := dirsync.LoadFolderRegistry(*dataDir)
			if err != nil {
				return err
			}
			folders = reg
			opts.OnlyMode = dirsync.ModeBackup
			if *folderID != "" {
				opts.FolderIDs = []string{*folderID}
			}
		}

		mgr, err := openDirSyncManager(ctx, *dataDir, *deviceID, folders, *compression)
		if err != nil {
			return err
		}
		defer mgr.Close()

		runOnce := func() error {
			rep, err := mgr.SyncOnce(ctx, opts)
			return showDirSyncReport(rep, err, *asJSON)
		}

		if !*watch {
			return runOnce()
		}
		if err := runOnce(); errors.As(err, new(*pausedError)) {
			fmt.Fprintf(os.Stderr, "backup pass warning: %v\n", err)
		} else if err != nil {
			return err
		}
		t := time.NewTicker(*interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-t.C:
				if err := runOnce(); err != nil {
					fmt.Fprintf(os.Stderr, "backup pass warning: %v\n", err)
				}
			}
		}

	case "snapshots":
		fs := flag.NewFlagSet("backup snapshots", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		prefix := fs.String("prefix", "", "optional remote prefix filter")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)

		ctx := context.Background()
		mgr, err := openDirSyncManager(ctx, *dataDir, "", nil, "")
		if err != nil {
			return err
		}
		defer mgr.Close()
		snaps, err := mgr.ListBackupSnapshots(ctx, *prefix)
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(snaps)
		}
		if len(snaps) == 0 {
			fmt.Println("no backup snapshots found in vault")
			return nil
		}
		for _, s := range snaps {
			fmt.Printf("%-32s  %-20s  files=%-5d  bytes=%-10d  policy=%-11s  %s\n",
				s.ID, s.RemotePrefix, s.FileCount, s.TotalBytes, s.Policy,
				time.Unix(0, s.CreatedNS).Format("2006-01-02 15:04:05"))
		}
		return nil

	case "restore":
		fs := flag.NewFlagSet("backup restore", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)
		if fs.NArg() < 2 {
			return errors.New("usage: hollow backup restore [--data-dir ...] <snapshot-id> <dest-dir>")
		}
		snapID, destDir := fs.Arg(0), fs.Arg(1)
		ctx := context.Background()
		mgr, err := openDirSyncManager(ctx, *dataDir, "", nil, "")
		if err != nil {
			return err
		}
		defer mgr.Close()
		rep, restoreErr := mgr.RestoreBackupSnapshot(ctx, snapID, destDir)
		if rep == nil {
			return restoreErr
		}
		if *asJSON {
			return errors.Join(printJSON(rep), restoreErr)
		}
		same := ""
		if rep.UnchangedFiles > 0 {
			same = fmt.Sprintf(" unchanged=%d", rep.UnchangedFiles)
		}
		fmt.Printf("restored snapshot %s (%s) -> %s: files=%d%s dirs=%d bytes=%d downloaded=%dB\n",
			rep.SnapshotID, rep.RemotePrefix, rep.DestDir, rep.RestoredFiles, same, rep.RestoredDirs, rep.RestoredBytes, rep.DownloadedBytes)
		if n := len(rep.SkippedLinks); n > 0 {
			fmt.Printf("  %d symlinks were not restored, because Windows does not let this user create them: %s\n", n, examples(rep.SkippedLinks, n))
		}
		for i, r := range rep.Renamed {
			if i == 10 {
				fmt.Printf("  and %d more renamed files (--json lists all)\n", len(rep.Renamed)-i)
				break
			}
			fmt.Printf("  renamed, because this system does not allow the name or has it already: %q -> %q\n", r.From, r.To)
		}
		return restoreErr

	case "delete":
		fs := flag.NewFlagSet("backup delete", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		parseFlags(fs, subArgs)
		if fs.NArg() < 1 {
			return errors.New("usage: hollow backup delete [--data-dir ...] <snapshot-id>")
		}
		ctx := context.Background()
		mgr, err := openDirSyncManager(ctx, *dataDir, "", nil, "")
		if err != nil {
			return err
		}
		defer mgr.Close()
		if err := mgr.DeleteBackupSnapshot(ctx, fs.Arg(0)); err != nil {
			return err
		}
		fmt.Printf("deleted backup snapshot %s\n", fs.Arg(0))
		return nil

	case "prune":
		fs := flag.NewFlagSet("backup prune", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
		prefix := fs.String("prefix", "", "prune the snapshots with this path in the vault, of all machines (default: those this machine has made of its registered backups)")
		var keep dirsync.Retention
		fs.IntVar(&keep.Last, "keep-last", 0, "keep the newest `n` snapshots (here and below, -1 keeps all)")
		fs.IntVar(&keep.Hourly, "keep-hourly", 0, "keep the newest snapshot of each of the last `n` hours that have any")
		fs.IntVar(&keep.Daily, "keep-daily", 0, "the same for days")
		fs.IntVar(&keep.Weekly, "keep-weekly", 0, "the same for weeks")
		fs.IntVar(&keep.Monthly, "keep-monthly", 0, "the same for months")
		fs.IntVar(&keep.Yearly, "keep-yearly", 0, "the same for years")
		dryRun := fs.Bool("dry-run", false, "only show what would be deleted")
		asJSON := fs.Bool("json", false, "output JSON")
		parseFlags(fs, subArgs)
		if fs.NArg() > 0 || keep == (dirsync.Retention{}) {
			return errors.New("usage: hollow backup prune [--dry-run] [--prefix <path>] --keep-hourly 48 --keep-daily 30 --keep-monthly -1")
		}
		reg, err := dirsync.LoadFolderRegistry(*dataDir)
		if err != nil {
			return err
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		mgr, err := openDirSyncManager(ctx, *dataDir, "", reg, "")
		if err != nil {
			return err
		}
		defer mgr.Close()
		snaps, err := mgr.PruneBackupSnapshots(ctx, keep, dirsync.PruneOptions{RemotePrefix: *prefix, DryRun: *dryRun})
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(snaps)
		}
		old := 0
		for _, s := range snaps {
			if s.Keep && !*dryRun {
				continue
			}
			what := "keep (" + strings.Join(s.Reasons, ", ") + ")"
			if !s.Keep {
				old++
				what = "deleted"
				if *dryRun {
					what = "would be deleted"
				}
			}
			fmt.Printf("%-40s  %-20s  %s  %s\n", s.ID, s.RemotePrefix, time.Unix(0, s.CreatedNS).Format("2006-01-02 15:04"), what)
		}
		if *dryRun {
			fmt.Printf("%d of %d snapshots would be deleted\n", old, len(snaps))
		} else {
			fmt.Printf("deleted %d of %d snapshots; `hollow gc` frees their space\n", old, len(snaps))
		}
		return nil

	default:
		return fmt.Errorf("unknown backup subcommand %q", sub)
	}
}

// pausedError fails a one-shot command whose folders could not all be synced, or not completely.
type pausedError struct{ error }

func printFolderProblems(dataDir string, fc dirsync.FolderConfig) {
	if p := dirsync.FolderProblem(dataDir, fc); p != "" {
		fmt.Printf("  PAUSED: %s\n", p)
	}
	printMissedFiles(dirsync.MissedFiles(dataDir, fc))
}

func printMissedFiles(files []dirsync.MissedFile) {
	const show = 20
	for i, f := range files {
		if i == show {
			fmt.Printf("  and %d more files (--json lists all)\n", len(files)-show)
			break
		}
		label := "not backed up this time"
		switch {
		case f.Sync && f.Failed:
			label = "NOT SYNCED"
		case f.Sync:
			label = "not synced"
		case f.Failed:
			label = "NOT BACKED UP"
		}
		fmt.Printf("  %s: %s\n", label, f)
	}
}

// showDirSyncReport prints what a pass has done, even if it failed in the end with err.
func showDirSyncReport(rep *dirsync.SyncReport, err error, asJSON bool) error {
	if rep == nil {
		return err
	}
	if asJSON {
		if err := printJSON(rep); err != nil {
			return err
		}
	} else {
		printDirSyncReport(rep)
	}
	if err != nil {
		return err
	}
	if err := rep.Err(); err != nil {
		return &pausedError{err}
	}
	return nil
}

func printDirSyncReport(rep *dirsync.SyncReport) {
	fmt.Printf("device=%s pulled=%d pushed=%d conflicts=%d active_devices=%d\n",
		rep.DeviceID, rep.PulledOps, rep.PushedOps, rep.Conflicts, rep.ActiveDevs)
	for _, f := range rep.Folders {
		if f.Error != "" {
			fmt.Printf("  [%s] %s (%s) PAUSED: %s\n", f.Mode, f.FolderID, f.RemotePrefix, f.Error)
			if !f.DidAnything() {
				continue
			}
		}
		snap := ""
		if f.SnapshotID != "" {
			snap = " snapshot=" + f.SnapshotID
		}
		def := ""
		if len(f.DeferredLocked) > 0 {
			def = fmt.Sprintf(" deferred=%d", len(f.DeferredLocked))
		}
		if f.SQLiteSnapshots > 0 {
			def += fmt.Sprintf(" databases=%d", f.SQLiteSnapshots)
		}
		if f.SQLiteCopies > 0 {
			def += fmt.Sprintf(" copied=%d", f.SQLiteCopies)
		}
		if f.RepackedBytes > 0 {
			def += fmt.Sprintf(" repacked=%dB", f.RepackedBytes)
		}
		fmt.Printf("  [%s] %s (%s) local:+%d ~%d -%d mv:%d res:%d | remote:+%d -%d mv:%d | up=%dB dedup=%dB down=%dB%s%s\n",
			f.Mode, f.FolderID, f.RemotePrefix,
			f.LocalCreated, f.LocalModified, f.LocalDeleted, f.LocalMoved, f.LocalResolved,
			f.RemoteApplied, f.RemoteDeleted, f.RemoteMoved,
			f.UploadedBytes, f.DedupSavedBytes, f.DownloadedBytes, snap, def)
		printMissedFiles(f.Missed)
		printSkippedPaths(f.Skipped)
	}
}

// printSkippedPaths tells what was left out on purpose, so that nobody finds out from a restore.
func printSkippedPaths(skipped []dirsync.SkippedPaths) {
	const show = 10
	for i, s := range skipped {
		if i == show {
			fmt.Printf("  and paths of %d more rules (--json lists all)\n", len(skipped)-show)
			break
		}
		var n []string
		if s.Files > 0 {
			n = append(n, plural(s.Files, "file"))
		}
		if s.Folders > 0 {
			n = append(n, plural(s.Folders, "folder"))
		}
		fmt.Printf("  skipped %s: %s (%s): %s\n", strings.Join(n, " and "), s.Rule, s.From, examples(s.Examples, s.Files+s.Folders))
	}
}

func plural(n int, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return fmt.Sprintf("%d %ss", n, what)
}

// examples lists the first of n paths.
func examples(paths []string, n int) string {
	paths = paths[:min(len(paths), 3)]
	s := strings.Join(paths, ", ")
	if n > len(paths) {
		s += ", ..."
	}
	return s
}
