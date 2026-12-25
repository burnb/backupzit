package glacier

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/max-zit/backupzit/internal/backend"
	"github.com/max-zit/backupzit/internal/repo"
	"golang.org/x/sync/errgroup"
)

// ImagePacks resolves the selected partitions from the hot block maps.
// A legacy mixed pack already copied to META never needs a Glacier request.
func ImagePacks(ctx context.Context, r *repo.Repository, head repo.ID, parts []*repo.PartitionImage) ([]string, error) {
	pair := backend.SplitOf(r.Backend())
	if pair == nil {
		return nil, errors.New("expected a split repository")
	}
	hot, e := pair.Hot.List(ctx, "data")
	if e != nil {
		return nil, e
	}
	seen := map[string]bool{}
	for _, n := range hot {
		seen[n] = true
	}
	var packs []string
	add := func(id repo.ID) error {
		if id.IsNull() {
			return nil
		}
		l, ok := r.Index().Lookup(repo.BlobHandle{Type: repo.DataBlob, ID: id})
		if !ok {
			return fmt.Errorf("missing image block %s", id)
		}
		n := archivePack(l.Pack)
		if !seen[n] {
			packs = append(packs, n)
			seen[n] = true
		}
		return nil
	}
	if e = add(head); e != nil {
		return nil, e
	}
	for _, p := range parts {
		ids, e := r.LoadBlockMap(ctx, p)
		if e != nil {
			return nil, e
		}
		for _, id := range ids {
			if e = add(id); e != nil {
				return nil, e
			}
		}
	}
	sort.Strings(packs)
	return packs, nil
}

type Status struct {
	Objects, Archived, Pending int
	Bytes, Unavailable         uint64
}

func Inspect(ctx context.Context, cold backend.Backend, names []string, request bool) (Status, error) {
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	var mu sync.Mutex
	var out Status
	for _, n := range names {
		if ctx.Err() != nil {
			break
		}
		group.Go(func() error {
			state, size, e := backend.ArchiveState(ctx, cold, n, request, 3)
			if e != nil {
				return e
			}
			if size < 0 {
				return errors.New("invalid object size")
			}
			mu.Lock()
			defer mu.Unlock()
			out.Objects++
			out.Bytes += uint64(size)
			if state != "ready" {
				out.Unavailable += uint64(size)
				if state == "archived" {
					out.Archived++
				} else {
					out.Pending++
				}
			}
			return nil
		})
	}
	if e := group.Wait(); e != nil {
		return Status{}, e
	}
	if out.Objects != len(names) {
		return Status{}, context.Canceled
	}
	return out, nil
}

// RequireReady is also called on the recovery machine immediately before
// destructive work. A queued restore can outlive a temporary thaw.
func RequireReady(ctx context.Context, r *repo.Repository, head repo.ID, parts []*repo.PartitionImage) error {
	pair := backend.SplitOf(r.Backend())
	if pair == nil {
		return nil
	}
	packs, e := ImagePacks(ctx, r, head, parts)
	if e != nil {
		return e
	}
	status, e := Inspect(ctx, pair.Cold, packs, false)
	if e != nil {
		return e
	}
	if status.Pending+status.Archived > 0 {
		return errors.New("image packs unavailable: prepare the selected disk in Glacier before restoring")
	}
	return nil
}
