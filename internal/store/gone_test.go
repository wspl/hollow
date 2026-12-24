package store

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

// A device killed between deleting an object and recording it asks for the deletion again. When
// Drive's 404 counted as a failure, a device never got past that object: every later heartbeat
// stayed in the cloud.
func TestDeletingWhatIsGoneSucceeds(t *testing.T) {
	local, err := NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string]Backend{
		"localdir": local,
		"gdrive":   newTestGDrive(t, newFakeDriveServer(t), false),
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for what, remove := range map[string]func(context.Context, string) error{"delete": b.Delete, "trash": b.Trash} {
				id, err := b.PutPack(ctx, "pack-"+what, []byte("data"))
				if err != nil {
					t.Fatal(err)
				}
				if err := b.Delete(ctx, id); err != nil {
					t.Fatal(err)
				}
				if err := remove(ctx, id); err != nil {
					t.Errorf("%s of an object that is gone: %v", what, err)
				}
				if _, err := b.GetRange(ctx, id, 0, -1); !IsGone(err) {
					t.Errorf("reading an object that is gone: %v", err)
				}
			}
		})
	}
	if IsGone(nil) || IsGone(errors.New("offline")) || IsGone(context.DeadlineExceeded) {
		t.Error("IsGone must only be true for objects that do not exist")
	}
}

// gc looks at the vault once more after moving packs to the trash and puts back what is in use.
func TestUntrashPutsBackTheSameObject(t *testing.T) {
	local, err := NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string]Backend{
		"localdir": local,
		"gdrive":   newTestGDrive(t, newFakeDriveServer(t), false),
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			check := func(when string, id string, listed bool) {
				t.Helper()
				packs, err := b.ListPacks(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if got := slices.ContainsFunc(packs, func(p SnapshotInfo) bool { return p.RemoteID == id }); got != listed {
					t.Errorf("%s: listed = %v", when, got)
				}
				if !listed {
					return
				}
				if data, err := b.GetRange(ctx, id, 0, -1); err != nil || string(data) != "data of a pack" {
					t.Errorf("%s: read %q, %v", when, data, err)
				}
			}
			id, err := b.PutPack(ctx, "aabbcc", []byte("data of a pack"))
			if err != nil {
				t.Fatal(err)
			}
			check("uploaded", id, true)
			if err := b.Untrash(ctx, id); err != nil {
				t.Errorf("untrash of an object that is not in the trash: %v", err)
			}
			check("untrashed without need", id, true)
			for range 2 {
				if err := b.Trash(ctx, id); err != nil {
					t.Fatal(err)
				}
				check("trashed", id, false)
				if err := b.Untrash(ctx, id); err != nil {
					t.Fatal(err)
				}
				check("untrashed", id, true)
			}
			// Deleting works from the trash as well, and what is deleted does not come back.
			if err := b.Trash(ctx, id); err != nil {
				t.Fatal(err)
			}
			if err := b.Delete(ctx, id); err != nil {
				t.Fatal(err)
			}
			if err := b.Untrash(ctx, id); !IsGone(err) {
				t.Errorf("untrash of a deleted object: %v", err)
			}
			check("deleted", id, false)
		})
	}
}
