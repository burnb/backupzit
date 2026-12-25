package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"path"
	"slices"
	"sort"
	"strings"

	"github.com/max-zit/backupzit/internal/backend"
	"github.com/max-zit/backupzit/internal/repo"
)

func cmdGlacier(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("glacier", flag.ExitOnError)
	rf := addRepoFlags(fs)
	migrate := fs.Bool("migrate", false, "plan migration of an existing DATA repository to empty META at same prefix")
	apply := fs.Bool("apply", false, "copy verified metadata to META after both migration phases are ready")
	request := fs.String("request", "", "explicit billable restore: catalog, maps or image")
	days := fs.Int("days", 3, "temporary restore period")
	ref := fs.String("snapshot", "", "plan retrieval for a snapshot in a split repository")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *days < 1 || *days > 365 || *migrate == (*ref != "") || (*apply && (!*migrate || *request != "")) || (*request != "" && ((*migrate && *request != "maps" && *request != "catalog") || (!*migrate && *request != "image"))) {
		return errors.New("choose --migrate [--request catalog|maps OR --apply] or --snapshot ID [--request image]")
	}
	be, e := rf.backend(ctx)
	if e != nil {
		return e
	}
	defer be.Close()
	s := backend.SplitOf(be)
	if s == nil {
		return errors.New("use --repo s3://endpoint/META+DATA/prefix/agent-folder")
	}
	inspect := func(label string, names []string) error {
		sort.Strings(names)
		var total, archived int64
		var waiting int
		for _, n := range names {
			state, size, e := backend.ArchiveState(ctx, s.Cold, n, *request == label, *days)
			if e != nil {
				return e
			}
			total += size
			if state != "ready" {
				waiting++
				archived += size
			}
		}
		fmt.Printf("%s: %d objects, %d bytes; unavailable: %d objects, %d bytes\n", label, len(names), total, waiting, archived)
		if waiting > 0 {
			return fmt.Errorf("%s: repeat plan after retrieval; --request %s initiates billable retrieval of archived objects only", label, label)
		}
		return nil
	}
	if *migrate {
		return migrateArchive(ctx, s, rf.password, *apply, inspect)
	}
	r, e := repo.Open(ctx, s, repo.Password(rf.password))
	if e != nil {
		return e
	}
	defer r.Close()
	sn, e := r.LoadSnapshot(ctx, *ref)
	if e != nil {
		return e
	}
	used, e := r.BlobsOf(ctx, []*repo.Snapshot{sn})
	if e != nil {
		return e
	}
	hot, e := s.Hot.List(ctx, "data")
	if e != nil {
		return e
	}
	seen := map[string]bool{}
	for _, n := range hot {
		seen[n] = true
	}
	var names []string
	for h := range used {
		loc, ok := r.Index().Lookup(h)
		if !ok {
			return fmt.Errorf("missing block %s", h.ID)
		}
		n := archivePack(loc.Pack)
		if !seen[n] {
			names = append(names, n)
			seen[n] = true
		}
	}
	fmt.Printf("snapshot %s\n", sn.ID)
	return inspect("image", names)
}

func archivePack(id repo.ID) string { h := id.String(); return "data/" + h[:2] + "/" + h }

func archiveCatalog(ctx context.Context, b backend.Backend) ([]string, error) {
	var names []string
	for _, d := range []string{"keys", "index", "snapshots", "recover"} {
		list, e := b.List(ctx, d)
		if e != nil {
			return nil, e
		}
		for _, n := range list {
			if _, e := repo.ParseID(path.Base(n)); e != nil || path.Dir(n) != d {
				return nil, fmt.Errorf("unexpected object %s", n)
			}
		}
		names = append(names, list...)
	}
	sort.Strings(names)
	return names, nil
}

// The source must be offline to writers. Only the hot store receives PUTs.
// Publish config last, after checking every snapshot and its required packs.
func migrateArchive(ctx context.Context, s *backend.Split, password string, apply bool, inspect func(string, []string) error) error {
	if _, e := s.Hot.Size(ctx, "config"); e == nil {
		return errors.New("META already has a config; refusing to merge repositories")
	} else if !errors.Is(e, backend.ErrNotFound) {
		return e
	}
	names, e := archiveCatalog(ctx, s.Cold)
	if e != nil {
		return e
	}
	if e = inspect("catalog", append(slices.Clone(names), "config")); e != nil {
		return e
	}
	src, e := repo.Open(ctx, s.Cold, repo.Password(password))
	if e != nil {
		return e
	}
	defer src.Close()
	if len(src.DamagedIndexFiles()) != 0 {
		return errors.New("damaged source index")
	}
	sns, e := src.ListSnapshots(ctx)
	if e != nil {
		return e
	}
	if len(sns) == 0 {
		return errors.New("no snapshots at DATA prefix")
	}
	meta := map[string]bool{}
	src.Index().Each(func(h repo.BlobHandle, l repo.Location) {
		if h.Type != repo.DataBlob {
			meta[archivePack(l.Pack)] = true
		}
	})
	var packs []string
	for n := range meta {
		packs = append(packs, n)
	}
	if e = inspect("maps", packs); e != nil {
		return e
	}
	used, e := src.BlobsOf(ctx, sns)
	if e != nil {
		return e
	}
	present, e := s.Cold.List(ctx, "data")
	if e != nil {
		return e
	}
	have := map[string]bool{}
	for _, n := range present {
		have[n] = true
	}
	for h := range used {
		l, ok := src.Index().Lookup(h)
		if !ok || !have[archivePack(l.Pack)] {
			return fmt.Errorf("missing DATA pack for %s", h.ID)
		}
	}
	fmt.Printf("verified references: %d snapshots, %d blobs; DATA stays in place\n", len(sns), len(used))
	if !apply {
		return nil
	}
	wanted := map[string]bool{}
	for _, n := range names {
		wanted[n] = true
	}
	existing, e := archiveCatalog(ctx, s.Hot)
	if e != nil {
		return e
	}
	for _, n := range existing {
		if !wanted[n] {
			return fmt.Errorf("foreign object in META: %s", n)
		}
	}
	existing, e = s.Hot.List(ctx, "data")
	if e != nil {
		return e
	}
	for _, n := range existing {
		if !meta[n] {
			return fmt.Errorf("foreign pack in META: %s", n)
		}
	}
	for _, n := range append(packs, names...) {
		b, e := backend.LoadMax(ctx, s.Cold, n, 512<<20)
		if e != nil {
			return e
		}
		if repo.Hash(b).String() != path.Base(n) {
			return fmt.Errorf("wrong hash: %s", n)
		}
		if _, e = s.Hot.Size(ctx, n); errors.Is(e, backend.ErrNotFound) {
			if e = s.Hot.Save(ctx, n, b); e != nil {
				return e
			}
		} else if e != nil {
			return e
		}
		got, e := backend.LoadMax(ctx, s.Hot, n, int64(len(b)))
		if e != nil {
			return e
		}
		if !bytes.Equal(b, got) {
			return fmt.Errorf("META mismatch: %s", n)
		}
	}
	again, e := archiveCatalog(ctx, s.Cold)
	if e != nil {
		return e
	}
	if !slices.Equal(names, again) {
		return errors.New("source changed during migration; keep writers stopped")
	}
	cfg, e := backend.LoadMax(ctx, s.Cold, "config", 1<<20)
	if e != nil {
		return e
	}
	if _, e = s.Hot.Size(ctx, "config"); !errors.Is(e, backend.ErrNotFound) {
		return errors.New("META configuration changed")
	}
	if e = s.Save(ctx, "config", cfg); e != nil {
		return e
	}
	dest, e := repo.Open(ctx, s, repo.Password(password))
	if e != nil {
		return e
	}
	defer dest.Close()
	check, e := dest.ListSnapshots(ctx)
	if e != nil {
		return e
	}
	if len(check) != len(sns) || dest.Config().ID != src.Config().ID {
		return errors.New("repository mismatch after migration")
	}
	if _, e = dest.BlobsOf(ctx, check); e != nil {
		return e
	}
	fmt.Println("META published and verified:", strings.TrimSpace(s.Location()))
	return nil
}
