package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/max-zit/backupzit/internal/api"
	"github.com/max-zit/backupzit/internal/backend"
	"github.com/max-zit/backupzit/internal/glacier"
	"github.com/max-zit/backupzit/internal/imaging"
	"github.com/max-zit/backupzit/internal/repo"
)

func imageState(ctx context.Context, t Target, b Run, disk int, request bool) (glacier.Status, error) {
	var empty glacier.Status
	if t.AgentsOnly || b.Expired || b.Kind != api.KindImageBackup || backend.SplitRoot(t.URL) == "" || backend.SplitRoot(b.RepoURL) == "" {
		return empty, errors.New("expected an available split image backup accessible to the console")
	}
	root, rootErr := url.Parse(t.URL)
	loc, locErr := url.Parse(b.RepoURL)
	if rootErr != nil || locErr != nil || root.Host != loc.Host || loc.User != nil || root.RawQuery != loc.RawQuery || (loc.Path != root.Path && !strings.HasPrefix(loc.Path, root.Path+"/")) {
		return empty, errors.New("image storage location changed")
	}
	if _, err := repo.ParseID(b.SnapshotID); err != nil {
		return empty, err
	}
	be, done, e := openTargetBackend(ctx, t, b.RepoURL)
	if e != nil {
		return empty, e
	}
	defer done()
	r, e := repo.Open(ctx, be, repo.Password(t.RecoveryKey))
	if e != nil {
		return empty, e
	}
	defer r.Close()
	sn, e := r.LoadSnapshot(ctx, b.SnapshotID)
	if e != nil {
		return empty, e
	}
	if disk < 0 || disk >= len(sn.Images) {
		return empty, errors.New("choose a disk of the backup")
	}
	img := sn.Images[disk]
	var parts []*repo.PartitionImage
	for i := range img.Partitions {
		if img.Partitions[i].Included {
			parts = append(parts, &img.Partitions[i])
		}
	}
	var head repo.ID
	if img.Style == imaging.StyleMBR {
		head = img.Head
	}
	names, e := glacier.ImagePacks(ctx, r, head, parts)
	if e != nil {
		return empty, e
	}
	return glacier.Inspect(ctx, backend.SplitOf(be).Cold, names, request)
}

func (s *Server) handleGlacierImage(w http.ResponseWriter, r *http.Request, user string) {
	id, _ := pathID(r)
	b, e := s.store.GetRun(r.Context(), id)
	if e != nil || b.TargetID == nil {
		http.NotFound(w, r)
		return
	}
	t, e := s.store.GetTarget(r.Context(), *b.TargetID)
	if e != nil {
		http.NotFound(w, r)
		return
	}
	disk, e := strconv.Atoi(r.PostFormValue("disk"))
	action := r.PostFormValue("action")
	if e != nil || (action != "plan" && action != "retrieve") {
		http.Error(w, "invalid request", 400)
		return
	}
	request := action == "retrieve"
	back := fmt.Sprintf("/runs/%d", id)
	if request {
		if !currentUser(r).Can(string(PermStorage)) || r.PostFormValue("confirm") != "yes" {
			http.Error(w, "storage permission and confirmation required", 403)
			return
		}
		if e = s.confirmAdmin(r); e != nil {
			redirectErr(w, r, back, e)
			return
		}
	}
	state, e := imageState(r.Context(), t, b, disk, request)
	if request {
		s.audit(r, "storage.glacier.image", "run %d disk index %d retrieval error %t", id, disk, e != nil)
	}
	if e != nil {
		redirectErr(w, r, back, splitError(t, e))
		return
	}
	s.render(w, r, "glacier_image", pageData{Title: "Glacier", Nav: "runs", User: user, Data: map[string]any{"ID": id, "Disk": disk, "State": state}})
}

func splitError(t Target, e error) error {
	msg := e.Error()
	for _, key := range []string{t.S3AccessKey, t.S3SecretKey, t.RecoveryKey} {
		if key != "" {
			msg = strings.ReplaceAll(msg, key, "***")
		}
	}
	return errors.New(msg)
}
