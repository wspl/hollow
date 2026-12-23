package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/wspl/hollow/internal/store"
)

// writeRcloneRemote writes an rclone.conf with one gdrive remote, optionally with shared-folder keys.
func writeRcloneRemote(t *testing.T, extra string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "rclone.conf")
	conf := "[gdrive]\ntype = drive\nscope = drive\ntoken = {\"access_token\":\"abc\",\"refresh_token\":\"def\",\"token_type\":\"Bearer\"}\n" + extra
	if err := os.WriteFile(p, []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// An existing config without the keys must stay at the My Drive root, even when the rclone
// remote now names a shared folder or Shared Drive. Otherwise updating moves the vault.
func TestOpenBackendIgnoresRcloneAnchorKeys(t *testing.T) {
	conf := writeRcloneRemote(t, "root_folder_id = shared_folder_1\nteam_drive = drive_1\n")
	gcfg, err := store.LoadRcloneGDriveConfig(conf, "gdrive", "hollow-vault")
	if err != nil {
		t.Fatal(err)
	}
	if gcfg.RootFolderID != "shared_folder_1" || gcfg.DriveID != "drive_1" {
		t.Fatalf("rclone keys not parsed: %+v", gcfg)
	}

	legacy := &VaultConfig{Backend: "gdrive", VaultFolder: "hollow-vault"}
	applyVaultDriveAnchor(gcfg, legacy)
	if gcfg.RootFolderID != "" || gcfg.DriveID != "" {
		t.Fatalf("legacy config picked up rclone anchor: root=%q drive=%q", gcfg.RootFolderID, gcfg.DriveID)
	}

	stored := &VaultConfig{Backend: "gdrive", VaultFolder: "hollow-vault", RootFolderID: "shared_folder_2", DriveID: "drive_2"}
	applyVaultDriveAnchor(gcfg, stored)
	if gcfg.RootFolderID != "shared_folder_2" || gcfg.DriveID != "drive_2" {
		t.Fatalf("stored config not applied: root=%q drive=%q", gcfg.RootFolderID, gcfg.DriveID)
	}
}

func TestResolveGDriveAnchor(t *testing.T) {
	conf := writeRcloneRemote(t, "root_folder_id = shared_folder_1\nteam_drive = drive_1\n")
	plain := writeRcloneRemote(t, "")

	cases := []struct {
		name       string
		backend    string
		conf       string
		root, data string
		wantRoot   string
		wantDrive  string
	}{
		{"init reads both keys from rclone", "gdrive", conf, "", "", "shared_folder_1", "drive_1"},
		{"flags override rclone", "gdrive", conf, "shared_folder_9", "drive_9", "shared_folder_9", "drive_9"},
		{"flag fills only its own key", "gdrive", conf, "shared_folder_9", "", "shared_folder_9", "drive_1"},
		{"plain remote stays My Drive", "gdrive", plain, "", "", "", ""},
		{"localdir never reads rclone", "localdir", "/nonexistent/rclone.conf", "", "", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root, drive, err := resolveGDriveAnchor(tc.backend, tc.conf, "gdrive", tc.root, tc.data)
			if err != nil {
				t.Fatalf("resolveGDriveAnchor: %v", err)
			}
			if root != tc.wantRoot || drive != tc.wantDrive {
				t.Fatalf("got root=%q drive=%q, want root=%q drive=%q", root, drive, tc.wantRoot, tc.wantDrive)
			}
		})
	}
}

func TestResolveGDriveAnchorMissingRemoteErrors(t *testing.T) {
	_, _, err := resolveGDriveAnchor("gdrive", filepath.Join(t.TempDir(), "absent.conf"), "gdrive", "", "")
	if err == nil {
		t.Fatal("expected an error when the rclone remote cannot be read for a gdrive vault")
	}
}
