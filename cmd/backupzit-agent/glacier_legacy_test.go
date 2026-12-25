package main

import (
	"context"
	"os"
	"testing"

	"github.com/max-zit/backupzit/internal/backend"
	"github.com/max-zit/backupzit/internal/repo"
)

// Optional interop test. Point GLACIER_TEST_LEGACY at the synthetic,
// two-pack v0.80.0 image fixture, never at a production repository.
func TestGlacierLegacyFixture(t *testing.T) {
	dir := os.Getenv("GLACIER_TEST_LEGACY")
	if dir == "" {
		t.Skip("no legacy fixture")
	}
	ctx := context.Background()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	hot, e := backend.OpenLocal(t.TempDir())
	check(e)
	cold, e := backend.OpenLocal(dir)
	check(e)
	split := backend.NewSplit(hot, cold, "test")
	check(migrateArchive(ctx, split, "fixture", true, func(label string, keys []string) error { t.Log(label, len(keys)); return nil }))
	packs, e := hot.List(ctx, "data")
	check(e)
	if len(packs) != 1 {
		t.Fatal(packs)
	}
	dst, e := repo.Open(ctx, split, repo.Password("fixture"))
	check(e)
	defer dst.Close()
	sn, e := dst.LoadSnapshot(ctx, "latest")
	check(e)
	ids, e := dst.LoadBlockMap(ctx, &sn.Images[0].Partitions[0])
	check(e)
	b, e := dst.LoadBlob(ctx, repo.DataBlob, ids[0])
	check(e)
	if string(b) != "windows image block 0.80.0" {
		t.Fatal("payload mismatch")
	}
}
