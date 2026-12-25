// Package glacier shares the migration checks between the console and CLI.
package glacier

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"sort"

	"github.com/max-zit/backupzit/internal/backend"
	"github.com/max-zit/backupzit/internal/repo"
)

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
type Migration struct {
	Apply, Resume bool
	Inspect       func(string, []string) error
	Log           func(string, ...any)
}

func (m Migration) Run(ctx context.Context, s *backend.Split, password string) error {
	published := false
	if _, e := s.Hot.Size(ctx, "config"); e == nil {
		if !m.Resume {
			return errors.New("META already has a config; refusing to merge repositories")
		}
		pair, err := backend.LoadMax(ctx, s.Hot, "glacier-pair", 4096)
		if err != nil || string(pair) != s.Cold.Location() {
			return errors.New("META has an unrelated repository")
		}
		published = true
	} else if !errors.Is(e, backend.ErrNotFound) {
		return e
	}
	names, e := archiveCatalog(ctx, s.Cold)
	if e != nil {
		return e
	}
	if e = m.Inspect("catalog", append(slices.Clone(names), "config")); e != nil {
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
	if e = m.Inspect("maps", packs); e != nil {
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
	if m.Log != nil {
		m.Log("verified references: %d snapshots, %d blobs; DATA stays in place\n", len(sns), len(used))
	}
	if !m.Apply && !m.Resume {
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
	cfg, e := backend.LoadMax(ctx, s.Cold, "config", 1<<20)
	if e != nil {
		return e
	}
	if published {
		old, err := backend.LoadMax(ctx, s.Hot, "config", 1<<20)
		if err != nil || !bytes.Equal(cfg, old) {
			return errors.New("META configuration differs from DATA")
		}
	}
	if !m.Apply {
		return nil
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
			if published {
				return fmt.Errorf("incomplete published META: %s", n)
			}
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
	current, e := backend.LoadMax(ctx, s.Cold, "config", 1<<20)
	if e != nil {
		return e
	}
	if !bytes.Equal(current, cfg) {
		return errors.New("DATA config changed")
	}
	if !published {
		if _, e = s.Hot.Size(ctx, "config"); !errors.Is(e, backend.ErrNotFound) {
			return errors.New("META configuration changed")
		}
		if e = s.Save(ctx, "config", cfg); e != nil {
			return e
		}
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
	if m.Log != nil {
		m.Log("META published and verified: %s\n", s.Location())
	}
	return nil
}
