package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/minio/minio-go/v7/pkg/s3utils"

	"github.com/max-zit/backupzit/internal/backend"
	"github.com/max-zit/backupzit/internal/glacier"
)

func (t Target) CanSplit() bool {
	return t.Kind == "s3" && !t.AgentsOnly && t.S3LockDays == 0 && backend.SplitRoot(t.URL) == ""
}

func splitLocation(t Target, meta string) (string, error) {
	u, e := url.Parse(t.URL)
	if !t.CanSplit() || e != nil || u.Scheme != "s3" || u.Host == "" || u.User != nil || u.Fragment != "" {
		return "", errors.New("expected a console-accessible S3 target without Object Lock")
	}
	data, _, _ := strings.Cut(strings.TrimPrefix(u.Path, "/"), "/")
	if data == meta || s3utils.CheckValidBucketNameStrict(meta) != nil || s3utils.CheckValidBucketName(data) != nil {
		return "", errors.New("enter a valid, distinct META bucket name")
	}
	return strings.Replace(t.URL, "://"+u.Host+"/", "://"+u.Host+"/"+meta+"+", 1), nil
}

type splitStage struct {
	Dir, Phase string
	glacier.Status
}
type splitPage struct {
	ID                          int64
	Name, Location, Meta, Error string
	Stages                      []splitStage
	Ready, Catalog, Maps        bool
}

var errGlacierWaiting = errors.New("waiting for Glacier")

func (p *splitPage) inspect(ctx context.Context, b backend.Backend, dir, action, phase string, names []string) error {
	status, e := glacier.Inspect(ctx, b, names, action == phase)
	if e != nil {
		return e
	}
	row := splitStage{Dir: dir, Phase: phase, Status: status}
	p.Stages = append(p.Stages, row)
	if row.Archived > 0 {
		p.Catalog = p.Catalog || phase == "catalog"
		p.Maps = p.Maps || phase == "maps"
	}
	if row.Archived+row.Pending > 0 {
		return errGlacierWaiting
	}
	return nil
}

// Include a repository at the prefix itself as well as agent directories.
func splitDirs(ctx context.Context, b backend.Backend) ([]string, error) {
	dirs, e := backend.RepositoryDirs(ctx, b)
	if e != nil {
		return nil, e
	}
	if _, e = b.Size(ctx, "config"); e == nil {
		dirs = append(dirs, "")
	} else if !errors.Is(e, backend.ErrNotFound) {
		return nil, e
	}
	return dirs, nil
}

func (p *splitPage) process(ctx context.Context, t Target, action string) error {
	be, done, e := openTargetBackend(ctx, t, t.URL)
	if e != nil {
		return e
	}
	defer done()
	pair := backend.SplitOf(be)
	if pair == nil {
		return errors.New("invalid split target")
	}
	dirs, e := splitDirs(ctx, pair.Cold)
	if e != nil {
		return e
	}
	hot, e := splitDirs(ctx, pair.Hot)
	if e != nil {
		return e
	}
	for _, d := range hot {
		if !slices.Contains(dirs, d) {
			return fmt.Errorf("unrelated repository in META: %s", d)
		}
	}
	if len(dirs) == 0 {
		return errors.New("no DATA repositories found at this prefix")
	}
	for _, d := range dirs {
		if d == consoleRepoDir || d == backend.SplitRoot(t.URL) {
			return fmt.Errorf("reserved repository directory: %s, use a dedicated agent prefix", d)
		}
	}
	ready := true
	for _, d := range dirs {
		e = p.repository(ctx, t, d, action, false)
		if errors.Is(e, errGlacierWaiting) {
			ready = false
			continue
		}
		if e != nil {
			return fmt.Errorf("%s: %w", d, e)
		}
	}
	if ready && action == "apply" {
		for _, d := range dirs {
			if e = p.repository(ctx, t, d, "", true); e != nil {
				return fmt.Errorf("%s: %w", d, e)
			}
		}
		again, e := splitDirs(ctx, pair.Cold)
		if e != nil {
			return e
		}
		if !slices.Equal(dirs, again) {
			return errors.New("DATA repository list changed")
		}
	}
	p.Ready = ready
	return nil
}

func (p *splitPage) repository(ctx context.Context, t Target, dir, action string, apply bool) error {
	loc := t.URL
	if dir != "" {
		loc = repoURL(t, Agent{RepoDir: dir})
	}
	be, done, e := openTargetBackend(ctx, t, loc)
	if e != nil {
		return e
	}
	defer done()
	pair := backend.SplitOf(be)
	if pair == nil {
		return errors.New("expected META+DATA")
	}
	migration := glacier.Migration{Apply: apply, Resume: true, Inspect: func(phase string, names []string) error {
		if apply {
			return nil
		} // the complete target was preflighted above
		return p.inspect(ctx, pair.Cold, dir, action, phase, names)
	}}
	return migration.Run(ctx, pair, t.RecoveryKey)
}

// Lock just this target against modifications and concurrent cutovers.
// Historical run URLs (including copy sources) are used directly for restores.
func (s *Server) migrateTarget(ctx context.Context, t Target, p *splitPage, action string) error {
	next, e := splitLocation(t, p.Meta)
	if e != nil {
		return e
	}
	if e = s.consoleBackupUsesTarget(ctx, t.ID); e != nil {
		return e
	}
	tx, e := s.store.db.Begin(ctx)
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback(ctx) }()
	locked, e := scanTarget(tx.QueryRow(ctx, "SELECT "+targetCols+" FROM storage_targets WHERE id=$1 FOR UPDATE NOWAIT", t.ID))
	if e != nil {
		return errors.New("storage is busy or was removed")
	}
	if e = s.store.decryptTarget(&locked); e != nil {
		return e
	}
	if locked != t {
		return errors.New("storage changed, reload the page")
	}
	var busy bool
	if e = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM runs WHERE (target_id=$1 OR source_target_id=$1) AND status IN ('queued','running'))`, t.ID).Scan(&busy); e != nil {
		return e
	}
	if busy {
		return errors.New("wait for all queued and running tasks on this storage to finish")
	}
	dest := t
	dest.URL = next
	if e = p.process(ctx, dest, action); e != nil {
		return e
	}
	if action != "apply" || !p.Ready {
		return nil
	}
	if e = switchSplit(ctx, tx, t, next); e != nil {
		return e
	}
	return tx.Commit(ctx)
}

func switchSplit(ctx context.Context, tx pgx.Tx, t Target, next string) error {
	if _, e := tx.Exec(ctx, "UPDATE storage_targets SET url=$2 WHERE id=$1", t.ID, next); e != nil {
		return e
	}
	// Use the bucket component only. URLs of individual repositories can
	// contain escaped prefix characters and have the TLS query after the dir.
	base := func(raw string) string {
		u, _ := url.Parse(raw)
		bucket, _, _ := strings.Cut(strings.TrimPrefix(u.Path, "/"), "/")
		return "s3://" + u.Host + "/" + bucket
	}
	for _, query := range []string{
		`UPDATE runs SET repo_url=$3 || substr(repo_url,length($2)+1) WHERE target_id=$1 AND starts_with(repo_url,$2)`,
		`UPDATE runs SET source_repo_url=$3 || substr(source_repo_url,length($2)+1) WHERE source_target_id=$1 AND starts_with(source_repo_url,$2)`,
		`UPDATE repo_size_reports SET repo_url=$3 || substr(repo_url,length($2)+1) WHERE target_id=$1 AND starts_with(repo_url,$2)`,
		`UPDATE repo_deletions SET repo_url=$3 || substr(repo_url,length($2)+1) WHERE target_id=$1 AND starts_with(repo_url,$2)`,
	} {
		if _, e := tx.Exec(ctx, query, t.ID, base(t.URL), base(next)); e != nil {
			return e
		}
	}
	return nil
}

func (s *Server) handleGlacier(w http.ResponseWriter, r *http.Request, user string) {
	id, _ := pathID(r)
	t, e := s.store.GetTarget(r.Context(), id)
	if e != nil || !t.CanSplit() {
		http.NotFound(w, r)
		return
	}
	p := splitPage{ID: id, Name: t.Name, Location: t.URL}
	if r.Method == http.MethodPost {
		action := r.PostFormValue("action")
		p.Meta = strings.TrimSpace(r.PostFormValue("meta"))
		switch action {
		case "plan":
		case "catalog", "maps", "apply":
			if r.PostFormValue("confirm") != "yes" {
				p.Error = "Confirm the operation first."
			} else if e = s.confirmAdmin(r); e != nil {
				p.Error = e.Error()
			}
		default:
			http.Error(w, "invalid action", http.StatusBadRequest)
			return
		}
		if p.Error == "" {
			e = s.migrateTarget(r.Context(), t, &p, action)
			if action != "plan" {
				s.audit(r, "storage.glacier", "target %d, action %s, ready %t, error %t", id, action, p.Ready, e != nil)
			}
			if e != nil {
				p.Error = splitError(t, e).Error()
			} else if action == "apply" && p.Ready {
				redirectMsg(w, r, "/targets", "META verified. Storage and restore points now use META+DATA.")
				return
			}
		}
	}
	s.render(w, r, "glacier", pageData{Title: "Glacier", Nav: "targets", User: user, Data: p})
}

func (s *Store) checkSplitAgent(ctx context.Context, t Target, location string, agentID int64) error {
	if backend.SplitRoot(t.URL) == "" {
		return nil
	}
	if location != "" && backend.SplitRoot(location) == "" {
		return errors.New("storage migrated during queueing, retry the task")
	}
	a, e := s.GetAgent(ctx, agentID)
	if e != nil {
		return e
	}
	if !strings.Contains(a.Version, "-glacier") {
		return errors.New("split storage requires a Glacier agent or recovery media")
	}
	return nil
}
