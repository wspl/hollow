package hsync

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/crypto"
)

// PrefixDrives holds the lists of the packs that drives use.
const PrefixDrives = "drives/"

// DriveListMaxAge is how old its list may be when a drive uploads a pack. Whoever finds an unknown
// pack that is newer than the list by more than this knows that it is not from this drive.
const DriveListMaxAge = 24 * time.Hour

var driveListAAD = []byte("hollow-drive-list-v1")

// DriveList names the packs a drive uses. The metadata of a drive has them as well, but it can take
// a gigabyte to read, and a drive that does not upload its metadata leaves no other trace.
type DriveList struct {
	Version  uint32   `json:"v"`
	DriveID  string   `json:"id"`
	Hostname string   `json:"host,omitempty"`
	Synced   bool     `json:"synced,omitempty"` // the journals of the vault have its packs as well
	Bases    []string `json:"bases,omitempty"`  // IDs of its metadata snapshots
	Packs    []string `json:"packs,omitempty"`

	StoredAt time.Time `json:"-"` // by the clock of the vault
}

func driveListPath(driveID string) string { return PrefixDrives + driveID + ".list.enc" }

// PutDriveList replaces the list of a drive.
func PutDriveList(ctx context.Context, st ObjectStore, masterKey [32]byte, l DriveList) error {
	l.Version = WireFormatVersion
	raw, err := json.Marshal(l)
	if err != nil {
		return err
	}
	enc, err := crypto.EncryptEnvelope(masterKey, driveListAAD, raw)
	if err != nil {
		return err
	}
	path := driveListPath(l.DriveID)
	id, err := st.PutObject(ctx, path, enc)
	if err != nil {
		return fmt.Errorf("list the packs of this drive: %w", err)
	}
	// Some backends keep both. An older list that stays only protects more than needed.
	objs, err := st.ListObjects(ctx, path)
	if err != nil {
		return nil
	}
	for _, o := range objs {
		if o.Path == path && o.RemoteID != id {
			_ = st.DeleteObject(ctx, o.RemoteID)
		}
	}
	return nil
}

func getDriveList(ctx context.Context, st ObjectStore, masterKey [32]byte, o CloudObject) (*DriveList, error) {
	enc, err := st.GetObject(ctx, o.RemoteID)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", o.Path, err)
	}
	raw, err := crypto.DecryptEnvelope(masterKey, driveListAAD, enc)
	if err != nil {
		return nil, fmt.Errorf("decrypt %s: %w", o.Path, err)
	}
	l := &DriveList{StoredAt: o.ModTime}
	if err := json.Unmarshal(raw, l); err != nil {
		return nil, fmt.Errorf("decode %s: %w", o.Path, err)
	}
	if l.Version != WireFormatVersion {
		return nil, fmt.Errorf("%s has version %d, which needs a newer hollow", o.Path, l.Version)
	}
	return l, nil
}

func isDriveList(o CloudObject) bool {
	return strings.HasPrefix(o.Path, PrefixDrives) && strings.HasSuffix(o.Path, ".list.enc")
}
