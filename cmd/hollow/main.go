package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/control"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/dirsync"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	fusemount "github.com/wspl/hollow/internal/mount/fuse"
	nfsmount "github.com/wspl/hollow/internal/mount/nfs"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	"github.com/wspl/hollow/internal/update"
	"github.com/wspl/hollow/internal/version"
	"github.com/wspl/hollow/internal/vfs"
)

type VaultConfig struct {
	Backend     string `json:"backend"` // "localdir" or "gdrive"
	LocalDir    string `json:"local_dir,omitempty"`
	RcloneConf  string `json:"rclone_conf,omitempty"`
	RcloneSec   string `json:"rclone_section,omitempty"`
	VaultFolder string `json:"vault_folder,omitempty"`
	// RootFolderID and DriveID are the sole source of the Drive anchor once saved in config.
	// init and recover populate them from flags, falling back to the rclone remote's root_folder_id / team_drive.
	RootFolderID string `json:"root_folder_id,omitempty"`
	DriveID      string `json:"drive_id,omitempty"`
	ProxyURL     string `json:"proxy_url,omitempty"`
	MasterKey    string `json:"master_key_hex"` // 32-byte hex key (0600 file)
}

func defaultDataDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".hollow")
}

func configPath(dataDir string) string { return filepath.Join(dataDir, "config.json") }
func defaultRcloneConf() string {
	home, _ := os.UserHomeDir()
	candidates := []string{
		filepath.Join(home, ".config", "rclone", "rclone.conf"),
	}
	if runtime.GOOS == "windows" {
		candidates = append(candidates,
			filepath.Join(home, "scoop", "apps", "rclone", "current", "rclone.conf"),
			filepath.Join(os.Getenv("APPDATA"), "rclone", "rclone.conf"),
		)
	}
	for _, p := range candidates {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return candidates[0]
}

func sockPath(dataDir string) string {
	abs, err := filepath.Abs(dataDir)
	if err == nil {
		dataDir = abs
	}
	p := filepath.Join(dataDir, "hollow.sock")
	if len(p) <= 95 {
		return p
	}
	h := crypto.HashBytes([]byte(dataDir))
	return filepath.Join(os.TempDir(), "hollow-"+crypto.HashHex(h)[:16]+".sock")
}

func loadConfig(dataDir string) (*VaultConfig, [32]byte, error) {
	var key [32]byte
	b, err := os.ReadFile(configPath(dataDir))
	if err != nil {
		return nil, key, fmt.Errorf("read config %s (run 'hollow init' first): %w", configPath(dataDir), err)
	}
	var cfg VaultConfig
	if err := json.Unmarshal(b, &cfg); err != nil {
		return nil, key, err
	}
	kb, err := hex.DecodeString(cfg.MasterKey)
	if err != nil || len(kb) != 32 {
		return nil, key, errors.New("invalid master_key_hex in config")
	}
	copy(key[:], kb)
	return &cfg, key, nil
}

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	update.CleanupStaleBinary()
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	var err error
	switch cmd {
	case "init":
		err = runInit(args)
	case "mount":
		err = runMount(args)
	case "cloud":
		err = runCloud(args)
	case "sync":
		err = runSync(args)
	case "backup":
		err = runBackup(args)
	case "status":
		err = runStatus(args)
	case "gc":
		err = runGC(args)
	case "service":
		err = runService(args)
	case "update":
		err = runUpdate(args)
	case "version", "--version", "-v":
		err = runVersion(args)
	case "-h", "--help", "help":
		usage()
	default:
		usage()
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "hollow %s: %v\n", cmd, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Println(`Hollow - local-first encrypted cloud storage (Cloud, Sync, & Backup)

Commands:
  init     Initialize or join an encrypted vault (--master-key to join)
  mount    Mount the virtual cloud drive (FSKit / FUSE3 / WinFsp / NFS)
  cloud    Cloud mode operations (offload | restore | list | jobs | pin | unpin | evict | flush | rm | purge | snap | db | import-backup)
  sync     Sync mode & multi-device CRDT (add | list | remove | now | run | devices | conflicts | resolve | checkpoint)
  backup   Backup mode one-way snapshots (add | list | remove | run | snapshots | restore | delete)
  status   Show vault, cache, sync, and registered folder status
  gc       Reclaim dead & sparse packs (multi-device & backup-snapshot safe)
  service  Manage background system service (install | uninstall | status)
  update   Check for and install the latest release (--check, --version, --prerelease)
  version  Show version and build metadata (--json)`)
}

func runVersion(args []string) error {
	fs := flag.NewFlagSet("version", flag.ExitOnError)
	asJSON := fs.Bool("json", false, "output JSON")
	parseFlags(fs, args)
	info := version.Current(fusemount.DriverName())
	if *asJSON {
		return printJSON(info)
	}
	fmt.Println(info.String())
	printUpdateHint(defaultDataDir())
	return nil
}

func printUpdateHint(dataDir string) {
	info := version.Current(fusemount.DriverName())
	if res := update.NewUpdater().CheckCached(context.Background(), dataDir, info.Version, update.DefaultCheckTTL); res != nil && res.UpdateAvailable {
		fmt.Printf("Update available: %s -> %s (run 'hollow update' to upgrade)\n", res.CurrentVersion, res.LatestVersion)
	}
}

func runUpdate(args []string) error {
	fs := flag.NewFlagSet("update", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	checkOnly := fs.Bool("check", false, "check for updates without downloading or installing")
	targetVer := fs.String("version", "", "install a specific SemVer release tag (e.g. v0.1.0)")
	prerelease := fs.Bool("prerelease", false, "include pre-releases (e.g. -rc.1)")
	force := fs.Bool("force", false, "reinstall even if already on the latest version")
	asJSON := fs.Bool("json", false, "output structured JSON")
	parseFlags(fs, args)

	cur := version.Current(fusemount.DriverName()).Version
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	u := update.NewUpdater()
	opts := update.Options{
		CurrentVersion: cur,
		TargetVersion:  *targetVer,
		Prerelease:     *prerelease,
		Force:          *force,
	}

	var (
		res *update.Result
		err error
	)
	if *checkOnly {
		res, err = u.Check(ctx, opts)
	} else {
		res, err = u.Apply(ctx, opts)
	}
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(res)
	}
	if *checkOnly {
		if res.UpdateAvailable {
			fmt.Printf("Update available: %s -> %s (%s)\nRun 'hollow update' to install.\n", res.CurrentVersion, res.LatestVersion, res.ReleaseURL)
		} else {
			fmt.Printf("Hollow is up to date (%s).\n", res.CurrentVersion)
		}
		return nil
	}
	if !res.Updated {
		fmt.Printf("Hollow is already up to date (%s).\n", res.CurrentVersion)
		return nil
	}
	fmt.Printf("Updated Hollow: %s -> %s (%s)\n", res.CurrentVersion, res.LatestVersion, res.BinaryPath)
	if vfsSockAlive(*dataDir) {
		fmt.Printf("Note: restart the running mount/service to activate %s.\n", res.LatestVersion)
	}
	return nil
}

func cloudUsage() {
	fmt.Println(`Usage: hollow cloud <subcommand> [flags]

Subcommands:
  offload   Zero-copy move of a local folder into cloud (replaces with symlink/junction)
  restore   Hydrate an offloaded folder back into a real local directory
  list      List offloaded folders with local/cloud usage and sync state
  jobs      Show background offload jobs, or 'jobs cancel [--restore] <job_id>'
  pin       Pin a file or directory to local cache (never evict)
  unpin     Unpin a file or directory
  fetch     Download files or directories into the local cache before they are read
  evict     Free local clean cache for a path (default /)
  flush     Pack & upload all pending dirty writes now and wait
  rm        Fast atomic delete of a file or subtree (-r for directories)
  purge     Delete a path from live tree AND all snapshots, then scrub cloud packs
  snap           Manage instant read-only VFS snapshots (create | list | delete)
  db             Cloud metadata disaster recovery (backup | recover)
  import-backup  Zero-reupload import of a cloud backup snapshot into Cloud Drive meta.db`)
}

func runCloud(args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		cloudUsage()
		return nil
	}
	sub := args[0]
	subArgs := args[1:]
	switch sub {
	case "offload":
		return runOffload(subArgs)
	case "restore":
		return runRestore(subArgs)
	case "list":
		return runList(subArgs)
	case "jobs":
		if len(subArgs) > 0 && subArgs[0] == "cancel" {
			return runJob(subArgs)
		}
		return runJobs(subArgs)
	case "pin":
		return runPin(subArgs, true)
	case "unpin":
		return runPin(subArgs, false)
	case "fetch":
		return runFetch(subArgs)
	case "evict":
		return runEvict(subArgs)
	case "flush":
		return runFlush(subArgs)
	case "rm":
		return runRemove(subArgs)
	case "purge":
		return runPurge(subArgs)
	case "snap":
		return runSnap(subArgs)
	case "db":
		return runCloudDB(subArgs)
	case "import-backup":
		return runImportBackup(subArgs)
	default:
		return fmt.Errorf("unknown cloud subcommand %q (run 'hollow cloud --help')", sub)
	}
}

func runCloudDB(args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Println("Usage: hollow cloud db <backup|recover> [flags]")
		return nil
	}
	switch args[0] {
	case "backup":
		return runSnapshot(args[1:])
	case "recover":
		return runRecover(args[1:])
	default:
		return fmt.Errorf("unknown cloud db subcommand %q (expected backup|recover)", args[0])
	}
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func runInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault metadata & local staging directory")
	backend := fs.String("backend", "localdir", "storage backend: localdir | gdrive")
	localDir := fs.String("local-dir", "", "backend directory when --backend=localdir")
	rcloneConf := fs.String("rclone-conf", defaultRcloneConf(), "path to rclone.conf for gdrive OAuth")
	rcloneSec := fs.String("rclone-section", "gdrive", "section name in rclone.conf")
	vaultFolder := fs.String("vault-folder", "hollow-vault", "folder path on Google Drive")
	rootFolderID := fs.String("root-folder-id", "", "gdrive: ID of a shared folder to put the vault in (default: rclone root_folder_id, else My Drive)")
	driveID := fs.String("drive-id", "", "gdrive: Shared Drive ID (default: rclone team_drive)")
	proxyURL := fs.String("proxy", "", "optional HTTP, HTTPS, or SOCKS5 proxy URL (else uses HTTPS_PROXY)")
	masterKeyHex := fs.String("master-key", "", "optional 64-hex master key to join an existing multi-device vault")
	parseFlags(fs, args)

	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		return err
	}
	mkHex := strings.TrimSpace(*masterKeyHex)
	if mkHex != "" {
		kb, err := hex.DecodeString(mkHex)
		if err != nil || len(kb) != 32 {
			return errors.New("--master-key must be 64 hex characters (32 bytes)")
		}
	} else {
		keyBytes, err := crypto.RandomBytes(32)
		if err != nil {
			return err
		}
		mkHex = hex.EncodeToString(keyBytes)
	}
	rootID, drive, rootFromRemote, driveFromRemote, err := resolveGDriveAnchor(*backend, *rcloneConf, *rcloneSec, *rootFolderID, *driveID)
	if err != nil {
		return err
	}
	if note := gdriveAnchorRemoteNotice(*vaultFolder, rootID, drive, rootFromRemote, driveFromRemote); note != "" {
		fmt.Println(note)
	}
	cfg := VaultConfig{
		Backend:      *backend,
		LocalDir:     *localDir,
		RcloneConf:   *rcloneConf,
		RcloneSec:    *rcloneSec,
		VaultFolder:  *vaultFolder,
		RootFolderID: rootID,
		DriveID:      drive,
		ProxyURL:     *proxyURL,
		MasterKey:    mkHex,
	}
	if cfg.Backend == "localdir" && cfg.LocalDir == "" {
		cfg.LocalDir = filepath.Join(*dataDir, "cloud-local")
	}
	b, _ := json.MarshalIndent(cfg, "", "  ")
	if err := durable.WriteFile(configPath(*dataDir), b, 0o600); err != nil {
		return err
	}
	// Initialize SQLite schema immediately.
	m, err := meta.Open(filepath.Join(*dataDir, "meta.db"))
	if err != nil {
		return err
	}
	_ = m.Close()
	fmt.Printf("initialized hollow vault in %s (backend=%s)\n", *dataDir, cfg.Backend)
	return nil
}

// applyVaultDriveAnchor makes the Hollow config the only source of the Drive anchor. The rclone
// remote's root_folder_id and team_drive are read once, by init, so editing the remote later
// cannot move an existing vault. Configs without the keys stay at the My Drive root.
func applyVaultDriveAnchor(gcfg *store.GDriveConfig, cfg *VaultConfig) {
	gcfg.RootFolderID = cfg.RootFolderID
	gcfg.DriveID = cfg.DriveID
}

// resolveGDriveAnchor picks the root_folder_id and drive_id to store in a new gdrive config.
// Flags win; any value left empty is taken from the rclone remote. Only init and recover
// (when writing a new config) call this.
func resolveGDriveAnchor(backend, rcloneConf, rcloneSec, rootFolderID, driveID string) (string, string, bool, bool, error) {
	if backend != "gdrive" || (rootFolderID != "" && driveID != "") {
		return rootFolderID, driveID, false, false, nil
	}
	gcfg, err := store.LoadRcloneGDriveConfig(rcloneConf, rcloneSec, "")
	if err != nil {
		return "", "", false, false, fmt.Errorf("read rclone remote %q for root_folder_id/team_drive: %w", rcloneSec, err)
	}
	var rootFromRemote, driveFromRemote bool
	if rootFolderID == "" && gcfg.RootFolderID != "" {
		rootFolderID = gcfg.RootFolderID
		rootFromRemote = true
	}
	if driveID == "" && gcfg.DriveID != "" {
		driveID = gcfg.DriveID
		driveFromRemote = true
	}
	return rootFolderID, driveID, rootFromRemote, driveFromRemote, nil
}

// gdriveAnchorRemoteNotice formats a message when init or recover takes a Drive anchor
// from the rclone remote, so joining an existing My Drive vault does not silently move.
func gdriveAnchorRemoteNotice(vaultFolder, rootID, driveID string, rootFromRemote, driveFromRemote bool) string {
	if !rootFromRemote && !driveFromRemote {
		return ""
	}
	var parts []string
	var where string
	if rootFromRemote {
		where = fmt.Sprintf("Drive folder %s", rootID)
		parts = append(parts, "root_folder_id from the rclone remote; use --root-folder-id root for My Drive")
	}
	if driveFromRemote {
		if where == "" {
			where = fmt.Sprintf("Shared Drive %s", driveID)
		} else {
			where += fmt.Sprintf(" in Shared Drive %s", driveID)
		}
		parts = append(parts, "team_drive from the rclone remote; use --drive-id to override")
	}
	return fmt.Sprintf("vault folder: %s in %s (%s)", vaultFolder, where, strings.Join(parts, "; "))
}

func openBackend(ctx context.Context, cfg *VaultConfig) (store.Backend, error) {
	switch cfg.Backend {
	case "localdir":
		return store.NewLocalDir(cfg.LocalDir, 0)
	case "gdrive":
		gcfg, err := store.LoadRcloneGDriveConfig(cfg.RcloneConf, cfg.RcloneSec, cfg.VaultFolder)
		if err != nil {
			return nil, err
		}
		if cfg.ProxyURL != "" {
			gcfg.ProxyURL = cfg.ProxyURL
		}
		applyVaultDriveAnchor(gcfg, cfg)
		return store.NewGDrive(ctx, *gcfg)
	default:
		return nil, fmt.Errorf("unknown backend %q", cfg.Backend)
	}
}

func runMount(args []string) error {
	fs := flag.NewFlagSet("mount", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault metadata & staging directory")
	cacheDir := fs.String("cache-dir", "", "custom fast cache directory (defaults to <data-dir>/cache)")
	cacheMaxMB := fs.Int64("cache-max-mb", 20480, "max clean read cache size in MiB (SSD S3-GDSF tier)")
	ramCacheMB := fs.Int64("ram-cache-mb", -1, "in-memory hot/sequential ring buffer in MiB (-1 = auto up to 192 MiB; 0 = disabled)")
	stagingMaxMB := fs.Int64("staging-max-mb", -1, "soft backpressure quota for dirty write staging in MiB (-1 = auto max(2*cache, 512 MiB); 0 = unlimited)")
	minFreeMB := fs.Int64("min-free-mb", -1, "minimum free disk space floor in MiB before aggressively trimming clean cache (-1 = auto 5% of volume up to 1 GiB; 0 = disabled)")
	mode := fs.String("mode", "auto", "mount driver: auto | fuse | nfs")
	volName := fs.String("volname", "Hollow", "volume label in Finder / Explorer")
	fuseBackend := fs.String("fuse-backend", "auto", "macOS FUSE backend: auto | fskit | kernel | smb | nfs")
	allowOther := fs.Bool("allow-other", false, "FUSE allow_other option")
	maxUploads := fs.Int("max-uploads", 4, "concurrent pack uploads")
	packSizeMB := fs.Int64("pack-size-mb", 32, "target pack size in MiB")
	chunkSizeMB := fs.Int64("chunk-size-mb", 4, "large-file chunk size in MiB")
	quiescence := fs.Duration("quiescence", 10*time.Second, "wait after file/dir quiet before packing partial tail")
	tinyQuiescence := fs.Duration("tiny-quiescence", 60*time.Second, "longer wait for tiny (<1 MiB) tail batches to prevent 1 KB pack fragmentation")
	tinyBatchKB := fs.Int64("tiny-batch-kb", 1024, "tail batch threshold in KiB below which --tiny-quiescence applies")
	compression := fs.String("compression", "fast", "small-blob compression mode: fast (zstd level 1, ~440 MiB/s) | default | off")
	keepCache := fs.Bool("keep-cache", true, "retain uploaded files in clean cache until LRU/evict")
	autoSnap := fs.Bool("auto-snapshot", true, "automatically back up encrypted metadata deltas/snapshots to cloud after changes settle")
	autoSnapInterval := fs.Duration("auto-snapshot-interval", 5*time.Minute, "minimum cooldown between automatic incremental metadata delta uploads when --auto-snapshot is enabled")
	autoSnapCompactInterval := fs.Duration("auto-snapshot-compact-interval", 24*time.Hour, "maximum age of a base metadata snapshot before compacting deltas into a new base")
	autoGC := fs.Duration("auto-gc", time.Hour, "Gear-1 automatic dead-pack GC interval (0 disables; 0 bandwidth, uses Trash)")
	autoGCGrace := fs.Duration("auto-gc-grace", 24*time.Hour, "minimum pack age before automatic GC removes a 0%-live pack")
	autoRepack := fs.Bool("auto-repack", false, "Gear-2 automatic sparse-pack compaction (false by default to protect home bandwidth)")
	autoCompactTiny := fs.Bool("auto-compact-tiny", false, "Gear-2 automatic zero-decrypt compaction of accumulated tiny (<4 MiB) packs during auto-gc")
	autoCompactTinyMin := fs.Int("auto-compact-tiny-min-packs", 16, "minimum tiny packs before --auto-compact-tiny compacts them into full packs")
	syncEnabled := fs.Bool("sync", false, "enable serverless multi-device CRDT sync (encrypted per-device journals)")
	deviceID := fs.String("device-id", "", "optional explicit device ID for multi-device sync (auto-generated & persisted if empty)")
	syncInterval := fs.Duration("sync-interval", 5*time.Second, "background sync pull/push interval when --sync is enabled (0 disables background loop)")
	autoUpdate := fs.Bool("auto-update", false, "periodically check and stage newer releases in the background (takes effect on next restart)")
	autoUpdateInterval := fs.Duration("auto-update-interval", 24*time.Hour, "background auto-update check interval when --auto-update is enabled")
	parseFlags(fs, args)

	if fs.NArg() < 1 {
		return errors.New("usage: hollow mount [flags] <mountpoint>")
	}
	rawMount := strings.TrimSpace(fs.Arg(0))
	var mountPoint string
	if runtime.GOOS == "windows" && ((len(rawMount) == 2 && rawMount[1] == ':') || (len(rawMount) == 3 && rawMount[1] == ':' && (rawMount[2] == '\\' || rawMount[2] == '/'))) {
		mountPoint = strings.ToUpper(rawMount[:2])
	} else {
		var err error
		mountPoint, err = filepath.Abs(rawMount)
		if err != nil {
			return err
		}
		if realParent, err := filepath.EvalSymlinks(filepath.Dir(mountPoint)); err == nil {
			mountPoint = filepath.Join(realParent, filepath.Base(mountPoint))
		}
	}

	cfg, masterKey, err := loadConfig(*dataDir)
	if err != nil {
		return err
	}
	cDir := *cacheDir
	if cDir == "" {
		cDir = filepath.Join(*dataDir, "cache")
	}
	lock, err := lockDataDir(*dataDir, endingPatience, servingPatience)
	if err != nil {
		return err
	}
	defer lock.Close()
	m, err := meta.Open(filepath.Join(*dataDir, "meta.db"))
	if err != nil {
		return err
	}
	defer m.Close()

	c, err := cache.New(filepath.Join(*dataDir, "staging"), cDir, *cacheMaxMB*1024*1024)
	if err != nil {
		return err
	}
	if *ramCacheMB >= 0 {
		c.SetRAMCap(*ramCacheMB * 1024 * 1024)
	}
	if *stagingMaxMB >= 0 {
		c.SetStagingMaxBytes(*stagingMaxMB * 1024 * 1024)
	} else {
		autoStg := max(*cacheMaxMB*2, int64(512))
		c.SetStagingMaxBytes(autoStg * 1024 * 1024)
	}
	if *minFreeMB >= 0 {
		c.SetMinFreeBytes(*minFreeMB * 1024 * 1024)
	} else {
		c.SetMinFreeBytes(cache.AutoMinFreeBytes(cDir))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	backend, err := openBackend(ctx, cfg)
	if err != nil {
		return err
	}

	compMode, err := crypto.ParseCompressionMode(*compression)
	if err != nil {
		return err
	}
	pcfg := pack.Config{
		ChunkSize:          *chunkSizeMB * 1024 * 1024,
		TargetPackSize:     *packSizeMB * 1024 * 1024,
		MaxUploads:         *maxUploads,
		Quiescence:         *quiescence,
		TinyQuiescence:     *tinyQuiescence,
		TinyBatchThreshold: *tinyBatchKB * 1024,
		KeepInCache:        *keepCache,
		Compression:        compMode,
	}
	vcfg := vfs.DefaultConfig()
	vcfg.AutoSnapshot = *autoSnap
	vcfg.AutoSnapshotMinInterval = *autoSnapInterval
	vcfg.AutoSnapshotCompactInterval = *autoSnapCompactInterval
	vcfg.AutoGCInterval = *autoGC
	vcfg.AutoGCGrace = *autoGCGrace
	vcfg.AutoRepack = *autoRepack
	vcfg.AutoCompactTiny = *autoCompactTiny
	vcfg.AutoCompactTinyMinPacks = *autoCompactTinyMin
	vcfg.SyncEnabled = *syncEnabled
	vcfg.DeviceID = *deviceID
	vcfg.SyncInterval = *syncInterval
	if *syncEnabled && os.Getenv("GOGC") == "" {
		debug.SetGCPercent(50) // most of its memory is the index, which stays, so that is half as much garbage
	}
	hfs := vfs.New(vcfg, pcfg, masterKey, m, c, backend)
	hfs.Start(ctx)
	defer hfs.Stop()

	if *autoUpdate {
		update.NewUpdater().StartAutoUpdateLoop(ctx, version.Current(fusemount.DriverName()).Version, *autoUpdateInterval, false, log.Printf)
	}

	chosen := *mode
	if chosen == "auto" {
		switch runtime.GOOS {
		case "linux", "windows":
			chosen = "fuse"
		case "darwin":
			if fusemount.Available() {
				chosen = "fuse"
			} else {
				chosen = "nfs"
			}
		default:
			chosen = "nfs"
		}
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	switch chosen {
	case "fuse":
		srv, err := fusemount.Mount(mountPoint, hfs, fusemount.Options{
			AllowOther: *allowOther,
			VolName:    *volName,
			Backend:    *fuseBackend,
		})
		if err != nil {
			return err
		}
		ctrl, err := control.StartServer(sockPath(*dataDir), mountPoint, hfs)
		if err != nil {
			_ = srv.Unmount()
			return err
		}
		defer ctrl.Close()
		log.Printf("hollow mounted (fuse) at %s (backend=%s cache=%s)", mountPoint, cfg.Backend, cDir)
		if serveUntilStopped(srv, mountPoint, sigCh) {
			cancel()
		}
	case "nfs":
		srv, err := nfsmount.Mount(mountPoint, hfs, nfsmount.Options{AllowOther: *allowOther, VolName: *volName})
		if err != nil {
			return err
		}
		ctrl, err := control.StartServer(sockPath(*dataDir), mountPoint, hfs)
		if err != nil {
			_ = srv.Unmount()
			return err
		}
		defer ctrl.Close()
		log.Printf("hollow mounted (nfs %s) at %s (backend=%s cache=%s)", srv.Addr(), mountPoint, cfg.Backend, cDir)
		serveUntilStopped(srv, mountPoint, sigCh)
		cancel()
	default:
		return fmt.Errorf("unknown mount mode %q", chosen)
	}
	return nil
}

func runStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	vfsOnly := fs.Bool("vfs", false, "query mounted virtual drive status")
	syncOnly := fs.Bool("sync", false, "query standalone sync/backup engine status")
	pull := fs.Bool("pull", false, "pull latest cloud changes before reporting sync status")
	asJSON := fs.Bool("json", false, "output structured JSON")
	parseFlags(fs, args)

	if !*syncOnly && (*vfsOnly || vfsSockAlive(*dataDir)) {
		st, err := control.NewClient(sockPath(*dataDir)).Status()
		if err == nil {
			if *asJSON {
				return printJSON(st)
			}
			fmt.Printf("Mount:      %s (compression=%s)\n", st.MountPoint, st.Compression)
			fmt.Printf("Files:      %d total (%d dirty / %.1f MiB, %d cached / %.1f MiB, %d cloud / %.1f MiB)\n",
				st.Vault.TotalFiles,
				st.Vault.DirtyFiles, float64(st.Vault.DirtyBytes)/(1<<20),
				st.Vault.CachedFiles, float64(st.Vault.CachedBytes)/(1<<20),
				st.Vault.CloudFiles, float64(st.Vault.CloudBytes)/(1<<20))
			fmt.Printf("Packs:      %d packs (%.1f MiB), %d deduped blobs (%.1f MiB raw)\n",
				st.Vault.PackCount, float64(st.Vault.PackBytes)/(1<<20),
				st.Vault.BlobCount, float64(st.Vault.BlobRawBytes)/(1<<20))
			fmt.Printf("LocalCache: SSD=%.1f/%.0f MiB (S=%.1f M=%.1f G=%.1f) | RAM=%.1f/%.0f MiB | ActiveUploads=%d Jobs=%d\n",
				float64(st.Cache.SSDBytes)/(1<<20), float64(st.Cache.SSDMaxBytes)/(1<<20),
				float64(st.Cache.SmallBytes)/(1<<20), float64(st.Cache.MainBytes)/(1<<20), float64(st.Cache.GhostBytes)/(1<<20),
				float64(st.Cache.RAMBytes)/(1<<20), float64(st.Cache.RAMMaxBytes)/(1<<20),
				st.ActiveUploads, st.ActiveJobs)
			fmt.Printf("CacheStats: policy=%s ram_hits=%d ssd_hits=%d seq_bypass=%d ghost_promotes=%d ssd_written=%.1f MiB\n",
				st.Cache.Policy, st.Cache.RAMHits, st.Cache.SSDHits, st.Cache.SeqBypasses, st.Cache.GhostPromotes,
				float64(st.Cache.SSDWriteBytes)/(1<<20))
			fmt.Printf("Reads:      local=%d frames=%d blobs=%d whole_packs=%d ahead=%d\n",
				st.LocalHits, st.FrameFetches, st.BlobFetches, st.WholePackFetches, st.AheadFetches)
			if l := st.Link; l.RoundTripMS > 0 {
				fmt.Printf("Link:       round_trip=%d ms", l.RoundTripMS)
				if l.BytesPerSecond > 0 {
					fmt.Printf(" speed=%.1f MiB/s per connection", float64(l.BytesPerSecond)/(1<<20))
				}
				if l.RequestsPerSecond > 0 {
					fmt.Printf(" requests<=%.0f/s", l.RequestsPerSecond)
				}
				fmt.Println()
			}
			fmt.Printf("Backend:    GETs=%d (%.1f MiB) | PUTs=%d (%.1f MiB) | retries=%d\n",
				st.BackendGets, float64(st.BackendGetBytes)/(1<<20),
				st.BackendPuts, float64(st.BackendPutBytes)/(1<<20),
				st.BackendRetries)
			fmt.Printf("Snapshots:  %d | Reclaimable: %.1f MiB (%d dead, %d sparse, %d tiny packs)\n",
				st.SnapshotCount, float64(st.GCReclaimBytes)/(1<<20), st.GCDeadPacks, st.GCSparsePacks, st.GCTinyPacks)
			if reg, _ := dirsync.LoadFolderRegistry(*dataDir); len(reg) > 0 {
				fmt.Printf("Folders:    %d registered (run 'hollow sync list --all' for details)\n", len(reg))
			}
			printUpdateHint(*dataDir)
			return nil
		}
		if *vfsOnly {
			return err
		}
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
		return printJSON(st)
	}
	fmt.Printf("Device:        %s\n", st.DeviceID)
	fmt.Printf("Journal Seq:   batch=%d op=%d (pending_ops=%d pending_packs=%d)\n", st.BatchSeq, st.OpSeq, st.PendingOps, st.PendingPacks)
	fmt.Printf("Packs:         known=%d tombstoned=%d\n", st.KnownPacks, st.TombstonedPack)
	fmt.Printf("Conflicts:     %d\n", st.Conflicts)
	fmt.Printf("Active Devs:   %d\n", len(st.ActiveDevices))
	if reg, _ := dirsync.LoadFolderRegistry(*dataDir); len(reg) > 0 {
		fmt.Printf("Folders:       %d registered\n", len(reg))
	}
	printUpdateHint(*dataDir)
	return nil
}

func runFlush(args []string) error {
	fs := flag.NewFlagSet("flush", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	parseFlags(fs, args)
	t0 := time.Now()
	if err := control.NewClient(sockPath(*dataDir)).Flush(); err != nil {
		return err
	}
	fmt.Printf("flushed in %.2fs\n", time.Since(t0).Seconds())
	return nil
}

func runEvict(args []string) error {
	fs := flag.NewFlagSet("evict", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	parseFlags(fs, args)
	p := "/"
	if fs.NArg() > 0 {
		p = fs.Arg(0)
	}
	res, err := control.NewClient(sockPath(*dataDir)).Evict(p)
	if err != nil {
		return err
	}
	fmt.Printf("evicted %d files, freed %.1f MiB\n", res.EvictedFiles, float64(res.FreedBytes)/(1<<20))
	return nil
}

func runPin(args []string, pinned bool) error {
	fs := flag.NewFlagSet("pin", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	hydrate := fs.Bool("hydrate", true, "immediately download cloud-only files when pinning")
	parseFlags(fs, args)
	if fs.NArg() < 1 {
		return errors.New("path required")
	}
	n, err := control.NewClient(sockPath(*dataDir)).Pin(fs.Arg(0), pinned, *hydrate)
	if err != nil {
		return err
	}
	fmt.Printf("updated %d inodes (pinned=%v)\n", n, pinned)
	return nil
}

func runFetch(args []string) error {
	fs := flag.NewFlagSet("fetch", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	list := fs.String("files-from", "", "read more paths from this file, one per line (- = standard input)")
	parseFlags(fs, args)
	paths := fs.Args()
	if *list != "" {
		in := os.Stdin
		if *list != "-" {
			file, err := os.Open(*list)
			if err != nil {
				return err
			}
			defer file.Close()
			in = file
		}
		raw, err := io.ReadAll(in)
		if err != nil {
			return err
		}
		for line := range strings.Lines(string(raw)) {
			if line = strings.TrimRight(line, "\r\n"); line != "" {
				paths = append(paths, line)
			}
		}
	}
	if len(paths) == 0 {
		return errors.New("path required")
	}
	begin := time.Now()
	res, err := control.NewClient(sockPath(*dataDir)).Fetch(paths)
	if err != nil {
		return err
	}
	const mib = 1 << 20
	fmt.Printf("%d files, %.1f MiB: fetched %.1f MiB in %.1fs, the rest was there already\n", res.Files, float64(res.Bytes)/mib, float64(res.Fetched)/mib, time.Since(begin).Seconds())
	if res.LeftOut > 0 {
		fmt.Printf("%.1f MiB do not fit into the cache (see --cache-max-mb of hollow mount)\n", float64(res.LeftOut)/mib)
	}
	if res.Missing > 0 {
		return fmt.Errorf("%d paths do not exist, such as %s", res.Missing, strings.Join(res.Examples, ", "))
	}
	return nil
}

func runSnapshot(args []string) error {
	fs := flag.NewFlagSet("snapshot", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	full := fs.Bool("full", false, "force a full compacted base snapshot instead of an incremental delta")
	parseFlags(fs, args)
	t0 := time.Now()
	res, err := control.NewClient(sockPath(*dataDir)).SnapshotFull(*full)
	if err != nil {
		return err
	}
	switch res.Kind {
	case "noop":
		fmt.Printf("metadata snapshot already up to date (base=%s, seq=%d) in %.2fs\n",
			res.BaseID, res.ToSeq, time.Since(t0).Seconds())
	case "delta":
		fmt.Printf("uploaded delta snapshot %s (%d ops, seq=%d..%d, raw %.1f KiB -> enc %.1f KiB, id=%s) in %.2fs\n",
			res.Name, res.OpCount, res.FromSeq, res.ToSeq, float64(res.RawBytes)/1024, float64(res.EncBytes)/1024, res.RemoteID, time.Since(t0).Seconds())
	default:
		fmt.Printf("uploaded base snapshot %s (raw %.1f KiB -> enc %.1f KiB, id=%s) in %.2fs\n",
			res.Name, float64(res.RawBytes)/1024, float64(res.EncBytes)/1024, res.RemoteID, time.Since(t0).Seconds())
	}
	return nil
}

func runRecover(args []string) error {
	fs := flag.NewFlagSet("recover", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "target vault directory to restore into")
	masterKeyHex := fs.String("master-key", "", "64-char hex master key (or leave empty to read from existing config.json)")
	backend := fs.String("backend", "", "storage backend: localdir | gdrive (if creating new config)")
	localDir := fs.String("local-dir", "", "backend directory when --backend=localdir")
	rcloneConf := fs.String("rclone-conf", defaultRcloneConf(), "path to rclone.conf for gdrive OAuth")
	rcloneSec := fs.String("rclone-section", "gdrive", "section name in rclone.conf")
	vaultFolder := fs.String("vault-folder", "hollow-vault", "folder path on Google Drive")
	rootFolderID := fs.String("root-folder-id", "", "gdrive: shared folder ID, when creating a new config (default: rclone root_folder_id)")
	driveID := fs.String("drive-id", "", "gdrive: Shared Drive ID, when creating a new config (default: rclone team_drive)")
	proxyURL := fs.String("proxy", "", "optional HTTP, HTTPS, or SOCKS5 proxy URL")
	snapName := fs.String("snapshot", "", "specific snapshot filename (defaults to newest)")
	parseFlags(fs, args)

	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		return err
	}
	lock, err := lockDataDir(*dataDir, endingPatience, 0)
	if err != nil {
		return fmt.Errorf("%w; unmount it before running recover", err)
	}
	defer lock.Close()
	var cfg *VaultConfig
	var masterKey [32]byte
	if *backend != "" || *masterKeyHex != "" {
		if len(*masterKeyHex) != 64 {
			return errors.New("--master-key must be a 64-char hex string")
		}
		kb, err := hex.DecodeString(*masterKeyHex)
		if err != nil || len(kb) != 32 {
			return errors.New("invalid --master-key hex")
		}
		copy(masterKey[:], kb)
		if *backend == "" {
			*backend = "gdrive"
		}
		rootID, drive, rootFromRemote, driveFromRemote, err := resolveGDriveAnchor(*backend, *rcloneConf, *rcloneSec, *rootFolderID, *driveID)
		if err != nil {
			return err
		}
		if note := gdriveAnchorRemoteNotice(*vaultFolder, rootID, drive, rootFromRemote, driveFromRemote); note != "" {
			fmt.Println(note)
		}
		cfg = &VaultConfig{
			Backend:      *backend,
			LocalDir:     *localDir,
			RcloneConf:   *rcloneConf,
			RcloneSec:    *rcloneSec,
			VaultFolder:  *vaultFolder,
			RootFolderID: rootID,
			DriveID:      drive,
			ProxyURL:     *proxyURL,
			MasterKey:    *masterKeyHex,
		}
		b, _ := json.MarshalIndent(cfg, "", "  ")
		if err := durable.WriteFile(configPath(*dataDir), b, 0o600); err != nil {
			return err
		}
	} else {
		var err error
		cfg, masterKey, err = loadConfig(*dataDir)
		if err != nil {
			return err
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	be, err := openBackend(ctx, cfg)
	if err != nil {
		return err
	}
	t0 := time.Now()
	rep, err := vfs.RecoverMetaDBWithReport(ctx, masterKey, be, filepath.Join(*dataDir, "meta.db"), *snapName)
	if err != nil {
		return err
	}
	if rep.DeltasApplied > 0 {
		fmt.Printf("recovered %s (+%d deltas, %d ops -> seq=%d, %d cloud files ready) into %s in %.2fs\n",
			rep.BaseSnapshot.Name, rep.DeltasApplied, rep.OpsApplied, rep.FinalSeq, rep.CloudFiles, *dataDir, time.Since(t0).Seconds())
	} else {
		fmt.Printf("recovered %s (%d cloud files ready) into %s in %.2fs\n",
			rep.BaseSnapshot.Name, rep.CloudFiles, *dataDir, time.Since(t0).Seconds())
	}
	return nil
}

func runImportBackup(args []string) error {
	fs := flag.NewFlagSet("cloud import-backup", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "target Cloud Drive vault data directory (must be unmounted)")
	destPath := fs.String("dest", "/", "destination directory inside the Cloud Drive")
	prefix := fs.String("prefix", "", "optional backup remote prefix filter when importing latest snapshot")
	overwrite := fs.Bool("overwrite", false, "overwrite existing files/symlinks at the destination path")
	asJSON := fs.Bool("json", false, "output JSON")
	parseFlags(fs, args)

	snapID := "latest"
	if fs.NArg() >= 1 {
		snapID = fs.Arg(0)
	}
	cfg, masterKey, err := loadConfig(*dataDir)
	if err != nil {
		return err
	}
	lock, err := lockDataDir(*dataDir, endingPatience, 0)
	if err != nil {
		return fmt.Errorf("%w; unmount it before running import-backup", err)
	}
	defer lock.Close()
	ctx := context.Background()
	be, err := openBackend(ctx, cfg)
	if err != nil {
		return err
	}
	m, err := meta.Open(filepath.Join(*dataDir, "meta.db"))
	if err != nil {
		return err
	}
	defer m.Close()

	var lastLog time.Time
	res, err := vfs.ImportBackupSnapshot(ctx, masterKey, be, m, vfs.ImportBackupOptions{
		SnapshotID: snapID,
		Prefix:     *prefix,
		DestPath:   *destPath,
		Overwrite:  *overwrite,
		OnProgress: func(done, total, files int) {
			if *asJSON || total <= 1 {
				return
			}
			if done == total || time.Since(lastLog) >= 3*time.Second {
				lastLog = time.Now()
				fmt.Fprintf(os.Stderr, "import-backup: %d/%d shards (%d files)...\n", done, total, files)
			}
		},
	})
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(res)
	}
	fmt.Printf("imported backup %s (%s) -> %s: files=%d dirs=%d symlinks=%d bytes=%.2f GiB packs=%d blobs=%d shards=%d in %.1fs\n",
		res.SnapshotID, res.RemotePrefix, res.DestPath, res.Files, res.Dirs, res.Symlinks,
		float64(res.Bytes)/(1<<30), res.Packs, res.Blobs, res.Shards, float64(res.DurationMS)/1000)
	return nil
}

func runOffload(args []string) error {
	fs := flag.NewFlagSet("offload", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	vaultPath := fs.String("vault-path", "", "destination path inside vault (default offloads/<name>)")
	policy := fs.String("policy", vfs.PolicyUpload, "build-cache policy: upload (faithful all) | drop-caches | ignore-local")
	evict := fs.Bool("evict", true, "release local staging space immediately after each pack commits to cloud")
	dryRun := fs.Bool("dry-run", false, "preview files, bytes, and any dropped caches without modifying disk")
	waitDone := fs.Bool("wait", false, "flush and wait for upload to complete before returning")
	asJSON := fs.Bool("json", false, "output structured JSON")
	parseFlags(fs, args)
	if fs.NArg() < 1 {
		return errors.New("local directory path required")
	}
	cli := control.NewClient(sockPath(*dataDir))
	res, err := cli.Offload(control.OffloadReq{
		Path:             fs.Arg(0),
		VaultPath:        *vaultPath,
		Policy:           *policy,
		EvictAfterUpload: *evict,
		DryRun:           *dryRun,
	})
	if err != nil {
		return err
	}
	if *waitDone && !*dryRun {
		if err := cli.Flush(); err != nil {
			return err
		}
	}
	if *asJSON {
		return printJSON(res)
	}
	if res.DryRun {
		fmt.Printf("[dry-run] %s -> %s (policy=%s, evict=%v)\n", res.OrigPath, res.VaultPath, res.Policy, res.EvictOnSync)
		fmt.Printf("  Upload:     %d files (%.2f MiB)\n", res.Files, float64(res.Bytes)/(1<<20))
		if res.DroppedFiles > 0 || len(res.DroppedDirs) > 0 {
			fmt.Printf("  DropCaches: %d files (%.2f MiB) in %v\n", res.DroppedFiles, float64(res.DroppedBytes)/(1<<20), res.DroppedDirs)
		}
		if res.LocalOnlyFiles > 0 {
			fmt.Printf("  LocalOnly:  %d files (%.2f MiB)\n", res.LocalOnlyFiles, float64(res.LocalOnlyBytes)/(1<<20))
		}
		return nil
	}
	fmt.Printf("offloaded %d files (%.2f MiB) -> %s [job=%s policy=%s evict=%v]\n",
		res.Files, float64(res.Bytes)/(1<<20), res.VaultPath, res.JobID, res.Policy, res.EvictOnSync)
	if res.DroppedFiles > 0 {
		fmt.Printf("  dropped build caches: %d files (%.2f MiB) in %v\n", res.DroppedFiles, float64(res.DroppedBytes)/(1<<20), res.DroppedDirs)
	}
	if res.LocalOnlyFiles > 0 {
		fmt.Printf("  kept local-only:      %d files (%.2f MiB)\n", res.LocalOnlyFiles, float64(res.LocalOnlyBytes)/(1<<20))
	}
	return nil
}

func runList(args []string) error {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	asJSON := fs.Bool("json", false, "output structured JSON")
	parseFlags(fs, args)
	list, err := control.NewClient(sockPath(*dataDir)).Offloads()
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(list)
	}
	if len(list) == 0 {
		fmt.Println("no offloaded folders")
		return nil
	}
	for _, o := range list {
		fmt.Printf("%-10s  %6d files  %7.1f MiB (dirty=%.1f cached=%.1f cloud=%.1f local=%.1f)  %s -> %s\n",
			o.Status, o.TotalFiles, float64(o.TotalBytes)/(1<<20),
			float64(o.DirtyBytes)/(1<<20), float64(o.CachedBytes)/(1<<20),
			float64(o.CloudBytes)/(1<<20), float64(o.LocalOnlyBytes)/(1<<20),
			o.OrigPath, o.VaultPath)
	}
	return nil
}

func runJobs(args []string) error {
	fs := flag.NewFlagSet("jobs", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	asJSON := fs.Bool("json", false, "output structured JSON")
	parseFlags(fs, args)
	list, err := control.NewClient(sockPath(*dataDir)).Jobs()
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(list)
	}
	if len(list) == 0 {
		fmt.Println("no upload jobs")
		return nil
	}
	for _, j := range list {
		fmt.Printf("%-16s  %-9s  %5.1f%%  synced=%d/%d (%.1f/%.1f MiB)  dedup=%.1f MiB  skipped=%d  subtree_dirty=%d  %s\n",
			j.JobID, j.State, j.ProgressPct,
			j.SyncedFiles, j.InitialFiles,
			float64(j.SyncedBytes)/(1<<20), float64(j.InitialBytes)/(1<<20),
			float64(j.DedupedBytes)/(1<<20), j.SkippedFiles, j.SubtreeDirtyFiles, j.OrigPath)
	}
	return nil
}

func runJob(args []string) error {
	if len(args) < 1 {
		return errors.New("usage: hollow cloud jobs cancel [--restore] [--json] <job_id>")
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "cancel":
		fs := flag.NewFlagSet("job cancel", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
		restore := fs.Bool("restore", false, "also restore the offloaded directory back to a normal local directory")
		asJSON := fs.Bool("json", false, "output structured JSON")
		parseFlags(fs, rest)
		if fs.NArg() < 1 {
			return errors.New("job_id required")
		}
		st, err := control.NewClient(sockPath(*dataDir)).CancelJob(fs.Arg(0), *restore)
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(st)
		}
		fmt.Printf("canceled %s (state=%s, restored=%v, synced=%d/%d)\n",
			st.JobID, st.State, *restore, st.SyncedFiles, st.InitialFiles)
		return nil
	default:
		return fmt.Errorf("unknown job subcommand %q (expected cancel)", sub)
	}
}

func runRestore(args []string) error {
	fs := flag.NewFlagSet("restore", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	asJSON := fs.Bool("json", false, "output structured JSON")
	parseFlags(fs, args)
	if fs.NArg() < 1 {
		return errors.New("original offloaded path required")
	}
	res, err := control.NewClient(sockPath(*dataDir)).Restore(fs.Arg(0))
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(res)
	}
	fmt.Printf("restored %d files (%.1f MiB) back into real local directory %s\n",
		res.Files, float64(res.Bytes)/(1<<20), fs.Arg(0))
	return nil
}

func runGC(args []string) error {
	fs := flag.NewFlagSet("gc", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	target := fs.String("target", "auto", "gc target: auto | cloud | sync")
	dryRun := fs.Bool("dry-run", false, "only show what would be removed")
	minLive := fs.Float64("min-live", 0.60, "repack sparse packs whose live ratio is below this threshold")
	minPackMB := fs.Int64("min-pack-mb", 4, "merge healthy tiny packs smaller than this size in MiB when >=2 exist")
	maxMoveMB := fs.Int64("max-move-mb", 0, "repack at most this much in MiB, the packs with the least use first; the next gc goes on (0 = everything)")
	deadOnly := fs.Bool("dead-only", false, "only remove 0%-live dead packs (0 bytes download/upload)")
	scanOrphans := fs.Bool("scan-orphans", false, "also remove packs that nothing in the vault uses, such as those of machines that are gone; they must be 3 days old")
	permanent := fs.Bool("permanent", false, "delete packs at once; otherwise they go to the trash, where Google Drive keeps them for 30 days")
	asJSON := fs.Bool("json", false, "output structured JSON")
	parseFlags(fs, args)

	useCloud := false
	switch strings.ToLower(*target) {
	case "cloud", "vfs":
		useCloud = true
	case "sync", "dirsync":
		useCloud = false
	case "auto", "":
		useCloud = vfsSockAlive(*dataDir)
	default:
		return fmt.Errorf("invalid --target %q (expected auto|cloud|sync)", *target)
	}

	if !useCloud {
		// This process does nothing else, and may run on a small server: rather a little more work
		// for the garbage collector of Go than twice the memory.
		debug.SetGCPercent(30)
		ctx := context.Background()
		mgr, err := openDirSyncManager(ctx, *dataDir, "", nil, "")
		if err != nil {
			return err
		}
		defer mgr.Close()
		rep, err := mgr.RunGCWithOptions(ctx, dirsync.GCOptions{
			DryRun:       *dryRun,
			AllowRepack:  !*deadOnly,
			MinLiveRatio: *minLive,
			MinPackSize:  *minPackMB * 1024 * 1024,
			MaxMoveBytes: *maxMoveMB * 1024 * 1024,
			Permanent:    *permanent,
			ScanOrphans:  *scanOrphans,
		})
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(rep)
		}
		fmt.Printf("gc dry_run=%v removed=%d tombstoned=%d orphans_removed=%d repacked=%d new_packs=%d moved_blobs=%d rewritten_snaps=%d pruned_shards=%d pruned_journals=%d pruned_heartbeats=%d reclaimed=%.2fMiB\n",
			rep.DryRun, rep.HardDeleted, rep.TombstonedPacks, rep.OrphansRemoved, rep.RepackedPacks, rep.NewPacks,
			rep.MovedBlobs, rep.RewrittenSnapshots, rep.PrunedTreeShards, rep.PrunedJournals, rep.PrunedHeartbeats,
			float64(rep.ReclaimedBytes)/(1<<20))
		printLeft(rep.LeftPacks)
		if rep.OrphanPacks > 0 && (rep.DryRun || !*scanOrphans) {
			fmt.Printf("%d packs (%.2f MiB) from other machines are not used by anything in the vault; --scan-orphans removes them\n",
				rep.OrphanPacks, float64(rep.OrphanBytes)/(1<<20))
		}
		printOrphansKept(rep.OrphansRecent, rep.OrphansUnclear)
		return nil
	}

	t0 := time.Now()
	rep, err := control.NewClient(sockPath(*dataDir)).GC(control.GCReq{
		DryRun:           *dryRun,
		MinLiveRatio:     *minLive,
		MinPackSize:      *minPackMB * 1024 * 1024,
		MaxMoveBytes:     *maxMoveMB * 1024 * 1024,
		Permanent:        *permanent,
		AllowRepack:      !*deadOnly,
		ScanCloudOrphans: *scanOrphans,
	})
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(rep)
	}
	mode := "GC"
	if rep.DryRun {
		mode = "GC dry-run"
	}
	fmt.Printf("%s completed in %.2fs:\n", mode, time.Since(t0).Seconds())
	fmt.Printf("  Packs:   %d dead (0%% live), %d sparse (<%.0f%% live), %d tiny (<%d MiB), %d healthy, %d cloud orphans\n",
		rep.DeadPacks, rep.SparsePacks, *minLive*100, rep.TinyPacks, *minPackMB, rep.HealthyPacks, rep.CloudOrphans)
	if rep.DryRun {
		fmt.Printf("  Plan:    reclaimable %.2f MiB | est download %.2f MiB | est upload %.2f MiB (%d blobs moved, %d blobs dead)\n",
			float64(rep.ReclaimableBytes)/(1<<20), float64(rep.DownloadBytes)/(1<<20), float64(rep.UploadBytes)/(1<<20),
			rep.MovedBlobs, rep.DeletedBlobs)
	} else {
		fmt.Printf("  Result:  reclaimed %.2f MiB | %d new packs | downloaded %.2f MiB | uploaded %.2f MiB | cloud_snapshot=%v\n",
			float64(rep.ReclaimableBytes)/(1<<20), rep.NewPacks, float64(rep.DownloadBytes)/(1<<20), float64(rep.UploadBytes)/(1<<20),
			rep.SnapshotUploaded)
	}
	printLeft(rep.LeftPacks)
	printOrphansKept(rep.OrphansRecent, rep.OrphansUnclear)
	return nil
}

func printLeft(packs int) {
	if packs > 0 {
		fmt.Printf("%d more packs are worth a repack; they are beyond --max-move-mb\n", packs)
	}
}

func printOrphansKept(recent, unclear int) {
	if recent > 0 {
		fmt.Printf("%d packs that nothing uses yet are less than 3 days old and stay: a backup may be running\n", recent)
	}
	if unclear > 0 {
		fmt.Printf("%d packs stay because a drive may have uploaded them after it last listed its packs\n", unclear)
	}
}

func runRemove(args []string) error {
	fs := flag.NewFlagSet("rm", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	recursive := fs.Bool("r", false, "recursively remove directories and their contents")
	asJSON := fs.Bool("json", false, "output structured JSON")
	parseFlags(fs, args)
	if fs.NArg() < 1 {
		return errors.New("usage: hollow cloud rm [-r] [--json] <vault-path>")
	}
	t0 := time.Now()
	res, err := control.NewClient(sockPath(*dataDir)).Remove(fs.Arg(0), *recursive)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(res)
	}
	fmt.Printf("removed %s (%d files, %d dirs, freed %.2f MiB staging) in %.3fs\n",
		res.Path, res.DeletedFiles, res.DeletedDirs, float64(res.FreedStagingBytes)/(1<<20), time.Since(t0).Seconds())
	return nil
}

func runPurge(args []string) error {
	fs := flag.NewFlagSet("purge", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	permanent := fs.Bool("permanent", false, "permanently delete scrubbed packs instead of moving to Drive Trash")
	asJSON := fs.Bool("json", false, "output structured JSON")
	parseFlags(fs, args)
	if fs.NArg() < 1 {
		return errors.New("usage: hollow cloud purge [--permanent] <vault-path>")
	}
	res, err := control.NewClient(sockPath(*dataDir)).Purge(fs.Arg(0), *permanent)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(res)
	}
	fmt.Printf("purged %s (%d records removed across active tree & snapshots); reclaimed %.2f MiB (%d dead, %d repacked)\n",
		fs.Arg(0), res.RemovedNodes, float64(res.GC.ReclaimedBytes)/(1<<20), res.GC.DeadPacks, res.GC.SparsePacks)
	return nil
}

func runSnap(args []string) error {
	if len(args) < 1 {
		return errors.New("usage: hollow cloud snap <create|list|delete> [flags] [name]")
	}
	sub := args[0]
	rest := args[1:]
	fs := flag.NewFlagSet("snap "+sub, flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	note := fs.String("note", "", "optional snapshot note")
	asJSON := fs.Bool("json", false, "output structured JSON")
	parseFlags(fs, rest)

	cli := control.NewClient(sockPath(*dataDir))
	switch sub {
	case "create":
		name := ""
		if fs.NArg() > 0 {
			name = fs.Arg(0)
		}
		rec, err := cli.SnapCreate(name, *note)
		if err != nil {
			return err
		}
		fmt.Printf("created snapshot %s (%d files, %.1f MiB) -> browse at /.snapshots/%s\n",
			rec.Name, rec.FileCount, float64(rec.TotalSize)/(1<<20), rec.Name)
		return nil
	case "list":
		list, err := cli.SnapList()
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(list)
		}
		if len(list) == 0 {
			fmt.Println("no snapshots")
			return nil
		}
		for _, s := range list {
			fmt.Printf("%-22s  %6d files  %8.1f MiB  %s  %s\n",
				s.Name, s.FileCount, float64(s.TotalSize)/(1<<20),
				time.Unix(0, s.CreatedNS).Format("2006-01-02 15:04:05"), s.Note)
		}
		return nil
	case "delete":
		if fs.NArg() < 1 {
			return errors.New("snapshot name required")
		}
		if err := cli.SnapDelete(fs.Arg(0)); err != nil {
			return err
		}
		fmt.Printf("deleted snapshot %s (run 'hollow gc' to reclaim unreferenced packs)\n", fs.Arg(0))
		return nil
	default:
		return fmt.Errorf("unknown snap subcommand %q (expected create|list|delete)", sub)
	}
}
