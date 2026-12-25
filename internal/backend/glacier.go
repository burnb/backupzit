package backend

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
)

// Split exposes one BackupZit namespace. Both stores retain the normal
// data/xx/hash layout; a legacy mixed pack can have a hot duplicate.
type Split struct {
	Hot, Cold Backend
	location  string
	mu        sync.Mutex
	hotPacks  map[string]bool
}

func NewSplit(hot, cold Backend, location string) *Split {
	return &Split{Hot: hot, Cold: cold, location: location}
}
func SplitOf(b Backend) *Split {
	for {
		if s, ok := b.(*Split); ok {
			return s
		}
		w, ok := b.(interface{ Unwrap() Backend })
		if !ok {
			return nil
		}
		b = w.Unwrap()
	}
}
func openSplit(ctx context.Context, u *url.URL, opts Options) (Backend, error) {
	if opts.S3LockDays != 0 || !opts.AsOf.IsZero() {
		return nil, errors.New("Glacier split storage does not support Object Lock or --as-of")
	}
	bucket, tail, _ := strings.Cut(strings.TrimPrefix(u.Path, "/"), "/")
	meta, data, _ := strings.Cut(bucket, "+")
	if meta == "" || data == "" || meta == data || strings.Contains(data, "+") {
		return nil, errors.New("expected distinct META+DATA buckets")
	}
	open := func(bucket string) (*S3, error) {
		v := *u
		v.Path = "/" + bucket + "/" + tail
		v.RawPath = ""
		return OpenS3(ctx, &v, opts)
	}
	hot, err := open(meta)
	if err != nil {
		return nil, err
	}
	cold, err := open(data)
	if err != nil {
		return nil, errors.Join(err, hot.Close())
	}
	s := NewSplit(hot, cold, u.String())
	pair, e := LoadMax(ctx, hot, "glacier-pair", 4096)
	if e == nil && string(pair) != cold.Location() {
		return nil, errors.New("META belongs to a different DATA bucket or prefix")
	}
	if e != nil && !errors.Is(e, ErrNotFound) {
		return nil, e
	}
	return s, nil
}

type metadataPack struct{}

func WithMetadataPack(ctx context.Context) context.Context {
	return context.WithValue(ctx, metadataPack{}, true)
}
func (s *Split) Location() string { return s.location }
func (s *Split) Concurrency() int { return Concurrency(s.Cold) }
func (s *Split) Close() error     { return errors.Join(s.Hot.Close(), s.Cold.Close()) }
func (s *Split) ListDirs(ctx context.Context, d string) ([]string, error) {
	l, ok := s.Hot.(DirLister)
	if !ok {
		return nil, errors.New("META does not support directory discovery")
	}
	return l.ListDirs(ctx, d)
}
func (s *Split) Save(ctx context.Context, n string, b []byte) error {
	if n == "config" {
		if e := s.Hot.Save(ctx, "glacier-pair", []byte(s.Cold.Location())); e != nil {
			return e
		}
	}
	if !strings.HasPrefix(n, "data/") {
		return s.Hot.Save(ctx, n, b)
	}
	if ctx.Value(metadataPack{}) != true {
		return s.Cold.Save(ctx, n, b)
	}
	if err := s.Hot.Save(ctx, n, b); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hotPacks != nil {
		s.hotPacks[n] = true
	}
	return nil
}
func (s *Split) List(ctx context.Context, d string) ([]string, error) {
	names, e := s.Hot.List(ctx, d)
	if e != nil || (d != "data" && d != "" && !strings.HasPrefix(d, "data/")) {
		return names, e
	}
	seen := map[string]bool{}
	for _, n := range names {
		seen[n] = true
	}
	other, e := s.Cold.List(ctx, d)
	if e != nil {
		return nil, e
	}
	for _, n := range other {
		if strings.HasPrefix(n, "data/") && !seen[n] {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	return names, nil
}

// Only list hot packs, once per open. A different writer can add a
// metadata pack later, so a cold miss is retried in the hot bucket.
func (s *Split) store(ctx context.Context, n string) (Backend, error) {
	if !strings.HasPrefix(n, "data/") {
		return s.Hot, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hotPacks == nil {
		ns, e := s.Hot.List(ctx, "data")
		if e != nil {
			return nil, e
		}
		s.hotPacks = map[string]bool{}
		for _, k := range ns {
			s.hotPacks[k] = true
		}
	}
	if s.hotPacks[n] {
		return s.Hot, nil
	}
	return s.Cold, nil
}
func splitRead[T any](ctx context.Context, s *Split, n string, f func(Backend) (T, error)) (T, error) {
	b, e := s.store(ctx, n)
	if e != nil {
		var z T
		return z, e
	}
	v, e := f(b)
	if errors.Is(e, ErrNotFound) && strings.HasPrefix(n, "data/") {
		if b == s.Hot {
			return f(s.Cold)
		}
		return f(s.Hot)
	}
	return v, e
}
func (s *Split) Load(ctx context.Context, n string) ([]byte, error) {
	return splitRead(ctx, s, n, func(b Backend) ([]byte, error) { return b.Load(ctx, n) })
}
func (s *Split) LoadMax(ctx context.Context, n string, m int64) ([]byte, error) {
	return splitRead(ctx, s, n, func(b Backend) ([]byte, error) { return LoadMax(ctx, b, n, m) })
}
func (s *Split) LoadRange(ctx context.Context, n string, o int64, l int) ([]byte, error) {
	return splitRead(ctx, s, n, func(b Backend) ([]byte, error) { return b.LoadRange(ctx, n, o, l) })
}
func (s *Split) Size(ctx context.Context, n string) (int64, error) {
	return splitRead(ctx, s, n, func(b Backend) (int64, error) { return b.Size(ctx, n) })
}
func (s *Split) Remove(ctx context.Context, n string) error {
	if !strings.HasPrefix(n, "data/") {
		return s.Hot.Remove(ctx, n)
	}
	for _, b := range []Backend{s.Hot, s.Cold} {
		if _, e := b.Size(ctx, n); errors.Is(e, ErrNotFound) {
			continue
		} else if e != nil {
			return e
		}
		if e := b.Remove(ctx, n); e != nil && !errors.Is(e, ErrNotFound) {
			return e
		}
	}
	s.mu.Lock()
	delete(s.hotPacks, n)
	s.mu.Unlock()
	return nil
}

// ArchiveState never issues a billable retrieval without explicit approval.
func ArchiveState(ctx context.Context, b Backend, n string, request bool, days int) (string, int64, error) {
	s, ok := b.(*S3)
	if !ok {
		return "", 0, errors.New("expected S3 storage")
	}
	obj, e := s.client.StatObject(ctx, s.bucket, s.key(n), minio.StatObjectOptions{})
	if e != nil {
		return "", 0, fmt.Errorf("HEAD %s: %w", n, e)
	}
	if obj.Restore != nil && obj.Restore.OngoingRestore {
		return "pending", obj.Size, nil
	}
	// StatObject preserves the class as a header, ListObjects as a field.
	class := obj.Metadata.Get("X-Amz-Storage-Class")
	if class == "" {
		class = obj.StorageClass
	}
	restored := obj.Restore != nil && (obj.Restore.ExpiryTime.IsZero() || obj.Restore.ExpiryTime.After(time.Now()))
	if restored || (class != "GLACIER" && class != "DEEP_ARCHIVE") {
		return "ready", obj.Size, nil
	}
	if !request {
		return "archived", obj.Size, nil
	}
	var req minio.RestoreRequest
	req.SetDays(days)
	e = s.client.RestoreObject(ctx, s.bucket, s.key(n), obj.VersionID, req)
	if e != nil && minio.ToErrorResponse(e).Code != "RestoreAlreadyInProgress" {
		return "", 0, fmt.Errorf("restore %s: %w", n, e)
	}
	return "pending", obj.Size, nil
}

// SplitRoot names a repository stored directly at the selected prefix in
// the console's directory-based import protocol.
func SplitRoot(base string) string {
	if !strings.HasPrefix(base, "s3://") {
		return ""
	}
	u, e := url.Parse(base)
	if e != nil || !strings.Contains(strings.SplitN(strings.TrimPrefix(u.Path, "/"), "/", 2)[0], "+") {
		return ""
	}
	return fmt.Sprintf("glacier-root-%x", sha256.Sum256([]byte(base)))[:29]
}
