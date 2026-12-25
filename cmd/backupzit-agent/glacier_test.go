package main

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/max-zit/backupzit/internal/backend"
	"github.com/max-zit/backupzit/internal/repo"
	"github.com/max-zit/backupzit/internal/testutil"
)

type frozen struct{ backend.Backend }

func (f frozen) Load(context.Context, string) ([]byte, error) { return nil, errors.New("cold GET") }
func (f frozen) LoadRange(context.Context, string, int64, int) ([]byte, error) {
	return nil, errors.New("cold range GET")
}

func TestGlacierImage(t *testing.T) {
	ctx := context.Background()
	ok := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	srv, e := testutil.StartS3Server("hot", "cold", "wrong")
	ok(e)
	defer srv.Close()
	open := func(loc string) backend.Backend {
		b, e := backend.Open(ctx, "s3://"+srv.Host+"/"+loc+"?tls=false", backend.Options{S3AccessKey: "key", S3SecretKey: "secret"})
		ok(e)
		return b
	}
	const pass = "test-key"
	pw := repo.Password(pass)
	legacy, e := repo.Init(ctx, open("cold/host"), pw)
	ok(e)
	data := bytes.Repeat([]byte{7}, 65536)
	image := func(r *repo.Repository, body []byte) *repo.Snapshot {
		id, _, e := r.SaveBlob(ctx, repo.DataBlob, body)
		ok(e)
		maps, e := r.SaveBlockMap(ctx, []repo.ID{id})
		ok(e)
		tree, e := r.SaveTree(ctx, &repo.Tree{})
		ok(e)
		ok(r.Flush(ctx))
		sn := &repo.Snapshot{Tree: tree, Time: time.Now(), Hostname: "win", Images: []repo.DiskImage{{Head: id, Partitions: []repo.PartitionImage{{Included: true, Blocks: 1, Maps: maps}}}}}
		_, e = r.SaveSnapshot(ctx, sn)
		ok(e)
		return sn
	}
	first := image(legacy, data)
	ok(legacy.Close())
	split := open("hot+cold/host").(*backend.Split)
	inspect := func(label string, ns []string) error {
		for _, n := range ns {
			state, _, e := backend.ArchiveState(ctx, split.Cold, n, false, 3)
			ok(e)
			if state != "ready" {
				t.Fatal(n)
			}
		}
		return nil
	}
	ok(migrateArchive(ctx, split, pass, false, inspect))
	if _, e := split.Hot.Size(ctx, "config"); !errors.Is(e, backend.ErrNotFound) {
		t.Fatalf("dry run wrote config %v", e)
	}
	ok(migrateArchive(ctx, split, pass, true, inspect))
	if e := migrateArchive(ctx, split, pass, true, inspect); e == nil {
		t.Fatal("merge allowed")
	}
	dirs, e := backend.RepositoryDirs(ctx, open("hot+cold"))
	ok(e)
	if len(dirs) != 1 || dirs[0] != "host" {
		t.Fatal(dirs)
	}
	dirs, e = backend.RepositoryDirs(ctx, open("hot+cold/host"))
	ok(e)
	if len(dirs) != 1 || dirs[0] != backend.SplitRoot(split.Location()) {
		t.Fatal(dirs)
	}
	if _, e := backend.Open(ctx, "s3://"+srv.Host+"/hot+wrong/host?tls=false", backend.Options{S3AccessKey: "key", S3SecretKey: "secret"}); e == nil {
		t.Fatal("wrong cold bucket accepted")
	}
	split = open("hot+cold/host").(*backend.Split)
	split.Cold = frozen{split.Cold}
	r, e := repo.Open(ctx, backend.Throttle(split), pw)
	ok(e)
	sns, e := r.ListSnapshots(ctx)
	ok(e)
	if len(sns) != 1 || sns[0].ID != first.ID {
		t.Fatal(sns)
	}
	_, e = r.BlobsOf(ctx, sns)
	ok(e)
	second := image(r, []byte("another block"))
	_, e = r.BlobsOf(ctx, []*repo.Snapshot{second})
	ok(e)
	loc, found := r.Index().Lookup(repo.BlobHandle{Type: repo.DataBlob, ID: second.Images[0].Head})
	if !found {
		t.Fatal("missing data")
	}
	if _, e := split.Hot.Size(ctx, archivePack(loc.Pack)); !errors.Is(e, backend.ErrNotFound) {
		t.Fatal("payload went to META")
	}
	_, e = split.Cold.Size(ctx, archivePack(loc.Pack))
	ok(e)
	ok(r.Close())
	dst := open("hot+cold/dest").(*backend.Split)
	dst.Cold = frozen{dst.Cold}
	copyRepo, e := repo.Init(ctx, backend.Throttle(dst), pw)
	ok(e)
	src, e := repo.Open(ctx, open("hot+cold/host"), pw)
	ok(e)
	both, e := src.ListSnapshots(ctx)
	ok(e)
	_, copies, e := repo.Copy(ctx, src, copyRepo, both, nil, nil)
	ok(e)
	if len(copies) != 2 {
		t.Fatal(len(copies))
	}
	st, _, e := repo.Copy(ctx, src, copyRepo, both, nil, nil)
	ok(e)
	if st.Skipped != 2 {
		t.Fatal(st)
	}
	lock, e := copyRepo.Lock(ctx, true, 0)
	ok(e)
	ok(copyRepo.RemoveSnapshot(ctx, copies[0].ID))
	pr, e := copyRepo.Prune(ctx, repo.PruneOptions{})
	ok(e)
	if pr.PacksRepacked != 0 {
		t.Fatal(pr)
	}
	ok(lock.Unlock())
	ok(copyRepo.Close())
	ok(src.Close())
	restored, e := repo.Open(ctx, open("hot+cold/dest"), pw)
	ok(e)
	defer restored.Close()
	got, e := restored.LoadBlob(ctx, repo.DataBlob, second.Images[0].Head)
	ok(e)
	if string(got) != "another block" {
		t.Fatal("restore mismatch")
	}
}
