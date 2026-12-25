package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"sort"

	"github.com/max-zit/backupzit/internal/backend"
	"github.com/max-zit/backupzit/internal/glacier"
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

func migrateArchive(ctx context.Context, s *backend.Split, password string, apply bool, inspect func(string, []string) error) error {
	return (glacier.Migration{Apply: apply, Inspect: inspect, Log: func(format string, args ...any) { fmt.Printf(format, args...) }}).Run(ctx, s, password)
}
