package server_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/max-zit/backupzit/internal/agent"
	"github.com/max-zit/backupzit/internal/api"
	"github.com/max-zit/backupzit/internal/backend"
	"github.com/max-zit/backupzit/internal/repo"
	"github.com/max-zit/backupzit/internal/server"
	"github.com/max-zit/backupzit/internal/testutil"
)

func TestGlacierConsole(t *testing.T) {
	e := setup(t)
	ctx := e.ctx
	fail := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	srv, err := testutil.StartS3Server("meta", "data")
	fail(err)
	defer srv.Close()
	admin := newClient(t, e)
	admin.login("admin", "admin-pass-123")
	post := func(path string, form url.Values) {
		code, loc, _ := admin.do("POST", path, form)
		if code != 303 || strings.Contains(loc, "err=") {
			t.Fatalf("%s: %d %s", path, code, unflash(loc))
		}
	}
	post("/targets", url.Values{"kind": {"s3"}, "name": {"Dual"}, "s3_endpoint": {srv.Host}, "s3_bucket": {"meta"}, "s3_glacier": {"data"}, "s3_http": {"on"}, "s3_access_key": {"key"}, "s3_secret_key": {"secret"}})
	tg, err := e.store.ListTargets(ctx)
	fail(err)
	if len(tg) != 1 || !strings.Contains(tg[0].URL, "meta+data") {
		t.Fatal("target")
	}
	id := tg[0].ID
	be, err := backend.Open(ctx, "s3://"+srv.Host+"/meta+data/win-old?tls=false", backend.Options{S3AccessKey: "key", S3SecretKey: "secret"})
	fail(err)
	r, err := repo.Init(ctx, be)
	fail(err)
	tree, err := r.SaveTree(ctx, &repo.Tree{})
	fail(err)
	head, _, err := r.SaveBlob(ctx, repo.DataBlob, []byte("head"))
	fail(err)
	fail(r.Flush(ctx))
	sn := &repo.Snapshot{Tree: tree, Hostname: "WIN-OLD", Time: time.Now(), Tags: []string{"image"}, Images: []repo.DiskImage{{Head: head, Model: "SSD", Size: 1 << 30}}}
	_, err = r.SaveSnapshot(ctx, sn)
	fail(err)
	fail(r.Close())
	_, _, page := admin.do("GET", fmt.Sprintf("/targets/%d/scan", id), nil)
	if !strings.Contains(page, "WIN-OLD") || !strings.Contains(page, "win-old") {
		t.Fatal("image not discovered")
	}
	post(fmt.Sprintf("/targets/%d/import", id), url.Values{"dir": {"win-old"}})
	runs, err := e.store.ListRuns(ctx, server.RunFilter{Limit: 10})
	fail(err)
	if len(runs) != 1 || runs[0].Kind != api.KindImageBackup || runs[0].SnapshotID != sn.ID.String() {
		t.Fatal("wrong imported run")
	}
	_, _, page = admin.do("GET", fmt.Sprintf("/targets/%d/scan", id), nil)
	if strings.Contains(page, `value="win-old"`) {
		t.Fatal("duplicate suggestion")
	}
	const version = "0.81.1-glacier4"
	token, _, err := e.store.CreateEnrollmentToken(ctx, time.Hour)
	fail(err)
	cfg, err := agent.Enroll(ctx, e.ts.URL, token, e.fp, version)
	fail(err)
	agents, err := e.store.ListAgents(ctx)
	fail(err)
	a := agents[0]
	fail(e.store.TouchAgent(ctx, a.ID, api.PollRequest{Version: version, Disks: json.RawMessage(`[{"number":0,"model":"SSD","serial":"disk-123","size":68719476736,"sector_size":512,"style":"gpt","system":true,"partitions":[{"number":1,"offset":1048576,"length":60000000,"file_system":"NTFS"}]}]`)}, ""))
	post("/jobs", url.Values{"kind": {"image"}, "name": {"New PC"}, "agent_id": {fmt.Sprint(a.ID)}, "target_id": {fmt.Sprint(id)}, "image_disk": {"0"}, "sched_kind": {"manual"}, "keep_last": {"3"}, "image_files": {`C:\Temp\`}})
	jobs, err := e.store.ListJobs(ctx)
	fail(err)
	if len(jobs) != 1 || len(jobs[0].Excludes) != 1 {
		t.Fatal("exclusions not saved")
	}
	_, _, page = admin.do("GET", fmt.Sprintf("/jobs/%d/edit", jobs[0].ID), nil)
	if !strings.Contains(page, `C:\Temp\`) {
		t.Fatal("missing rule in editor")
	}
	_, err = e.store.QueueBackup(ctx, jobs[0].ID, "manual")
	fail(err)
	b, _ := json.Marshal(api.PollRequest{Hostname: "win", Version: version})
	req, _ := http.NewRequest("POST", e.ts.URL+api.PathPoll, bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer "+cfg.AgentUUID+":"+cfg.Secret)
	resp, err := e.ts.Client().Do(req)
	fail(err)
	defer resp.Body.Close()
	var pr api.PollResponse
	fail(json.NewDecoder(resp.Body).Decode(&pr))
	if pr.Run == nil || len(pr.Run.Excludes) != 1 || pr.Run.Excludes[0] != `C:\Temp\` {
		t.Fatal("missing rule in agent request")
	}
}

func TestGlacierStorageMigration(t *testing.T) {
	e := setup(t)
	ctx := e.ctx
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	srv, err := testutil.StartS3Server("meta", "data")
	check(err)
	defer srv.Close()
	admin := newClient(t, e)
	admin.login("admin", "admin-pass-123")
	base := "s3://" + srv.Host + "/data/prefix?tls=false"
	tg := server.Target{Name: "old", Kind: "s3", URL: base, S3AccessKey: "key", S3SecretKey: "secret-unique", Encrypted: true, RecoveryKey: "private-fixture-key"}
	id, err := e.store.CreateTarget(ctx, tg)
	check(err)
	opts := backend.Options{S3AccessKey: tg.S3AccessKey, S3SecretKey: tg.S3SecretKey}
	loc := "s3://" + srv.Host + "/data/prefix/computer?tls=false"
	be, err := backend.Open(ctx, loc, opts)
	check(err)
	r, err := repo.Init(ctx, be, repo.Password(tg.RecoveryKey))
	check(err)
	tree, err := r.SaveTree(ctx, &repo.Tree{})
	check(err)
	block, _, err := r.SaveBlob(ctx, repo.DataBlob, []byte("test image"))
	check(err)
	maps, err := r.SaveBlockMap(ctx, []repo.ID{block})
	check(err)
	check(r.Flush(ctx))
	sn := &repo.Snapshot{Tree: tree, Hostname: "PC", Time: time.Now(), Tags: []string{"image"}, Images: []repo.DiskImage{{Style: "mbr", Head: block, Model: "SSD", Size: 1 << 30, Partitions: []repo.PartitionImage{{Included: true, Blocks: 1, Maps: maps}}}}}
	_, err = r.SaveSnapshot(ctx, sn)
	check(err)
	check(r.Close())
	root := fmt.Sprintf("/targets/%d", id)
	code, redir, _ := admin.do("POST", root+"/import", url.Values{"dir": {"computer"}})
	if code != 303 || strings.Contains(redir, "err=") {
		t.Fatal(code, unflash(redir))
	}
	runs, err := e.store.ListRuns(ctx, server.RunFilter{Limit: 10})
	check(err)
	if len(runs) != 1 {
		t.Fatal("missing initial run")
	}
	run := runs[0]
	page := func(method, path string, f url.Values, expect string) {
		t.Helper()
		code, _, body := admin.do(method, path, f)
		if strings.Contains(body, tg.S3SecretKey) || strings.Contains(body, tg.RecoveryKey) {
			t.Fatal("storage secret in page")
		}
		if code != 200 || !strings.Contains(body, expect) {
			t.Fatalf("%s %d expected %s, tail: %s", path, code, expect, body[max(0, len(body)-750):])
		}
	}
	page("GET", "/targets", nil, root+"/glacier")
	wizard := root + "/glacier"
	page("GET", wizard, nil, "META")
	form := url.Values{"meta": {"meta"}, "action": {"plan"}}
	page("POST", wizard, form, `value="apply"`)
	form.Set("action", "apply")
	page("POST", wizard, form, "Confirm the operation")
	current, err := e.store.GetTarget(ctx, id)
	check(err)
	if current.URL != base {
		t.Fatal("unauthorized switch")
	}
	form.Set("confirm", "yes")
	form.Set("reauth_password", "admin-pass-123")
	// Simulate failure after publishing config but before committing the new URL.
	_, err = e.pool.Exec(ctx, `ALTER TABLE storage_targets ADD CONSTRAINT test_cutover CHECK (position('+' in url)=0)`)
	check(err)
	code, _, _ = admin.do("POST", wizard, form)
	if code != 200 {
		t.Fatal("expected blocked cutover")
	}
	before, err := e.store.GetTarget(ctx, id)
	check(err)
	unchanged, err := e.store.GetRun(ctx, run.ID)
	check(err)
	if before.URL != base || unchanged.RepoURL != loc {
		t.Fatal("partial database switch")
	}
	partial, err := backend.Open(ctx, strings.Replace(loc, "/data/", "/meta/", 1), opts)
	check(err)
	_, err = partial.Size(ctx, "config")
	check(err)
	check(partial.Close())
	_, err = e.pool.Exec(ctx, `ALTER TABLE storage_targets DROP CONSTRAINT test_cutover`)
	check(err)
	code, redir, body := admin.do("POST", wizard, form)
	if code != 303 || strings.Contains(redir, "err=") {
		t.Fatalf("switch failed: %d %s %s", code, unflash(redir), body[max(0, len(body)-1600):])
	}
	current, err = e.store.GetTarget(ctx, id)
	check(err)
	if current.URL != strings.Replace(base, "/data/", "/meta+data/", 1) || current.RecoveryKey != tg.RecoveryKey || current.S3SecretKey != tg.S3SecretKey {
		t.Fatal("storage changed incorrectly")
	}
	saved, err := e.store.GetRun(ctx, run.ID)
	check(err)
	if saved.RepoURL != strings.Replace(loc, "/data/", "/meta+data/", 1) || saved.SnapshotID != sn.ID.String() {
		t.Fatal("history")
	}
	page("GET", fmt.Sprintf("/runs/%d", run.ID), nil, fmt.Sprintf("/runs/%d/glacier", run.ID))
	page("POST", fmt.Sprintf("/runs/%d/glacier", run.ID), url.Values{"action": {"plan"}, "disk": {"0"}}, "Data is available")
	dest, err := backend.Open(ctx, saved.RepoURL, opts)
	check(err)
	destRepo, err := repo.Open(ctx, dest, repo.Password(current.RecoveryKey))
	check(err)
	defer destRepo.Close()
	got, err := destRepo.LoadBlob(ctx, repo.DataBlob, block)
	check(err)
	if string(got) != "test image" {
		t.Fatal("wrong image data")
	}
}

func TestGlacierSelectiveDisk(t *testing.T) {
	e := setup(t)
	ctx := e.ctx
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	srv, err := testutil.StartS3Server("hot", "cold")
	check(err)
	defer srv.Close()
	u, err := url.Parse("http://" + srv.Host)
	check(err)
	proxy := httputil.NewSingleHostReverseProxy(u)
	var frozen atomic.Bool
	var requests atomic.Int32
	var requested atomic.Value
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if frozen.Load() && strings.HasPrefix(r.URL.Path, "/cold/pc/data/") {
			switch r.Method {
			case "HEAD":
				w.Header().Set("x-amz-storage-class", "GLACIER")
				w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
				w.Header().Set("Content-Length", "400")
				if requests.Load() > 0 {
					w.Header().Set("x-amz-restore", `ongoing-request="true"`)
				}
				w.WriteHeader(200)
				return
			case "POST":
				if !r.URL.Query().Has("restore") {
					t.Error("wrong request")
				}
				requested.Store(r.URL.Path)
				requests.Add(1)
				w.WriteHeader(202)
				return
			default:
				t.Error("read cold data")
				w.WriteHeader(403)
				return
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	defer endpoint.Close()
	base := "s3://" + strings.TrimPrefix(endpoint.URL, "http://") + "/hot+cold"
	id, err := e.store.CreateTarget(ctx, server.Target{Name: "pair", Kind: "s3", URL: base + "?tls=false", S3AccessKey: "key", S3SecretKey: "secret"})
	check(err)
	be, err := backend.Open(ctx, base+"/pc?tls=false", backend.Options{S3AccessKey: "key", S3SecretKey: "secret"})
	check(err)
	r, err := repo.Init(ctx, be)
	check(err)
	tree, err := r.SaveTree(ctx, &repo.Tree{})
	check(err)
	sn := &repo.Snapshot{Tree: tree, Hostname: "pc", Time: time.Now(), Tags: []string{"image"}}
	for i := range 2 {
		data, _, err := r.SaveBlob(ctx, repo.DataBlob, []byte{byte(i + 1)})
		check(err)
		maps, err := r.SaveBlockMap(ctx, []repo.ID{data, data})
		check(err)
		check(r.Flush(ctx))
		sn.Images = append(sn.Images, repo.DiskImage{Number: i, Style: "mbr", Head: data, Size: 1 << 30, Partitions: []repo.PartitionImage{{Included: true, Blocks: 2, Maps: maps}}})
	}
	_, err = r.SaveSnapshot(ctx, sn)
	check(err)
	loc, ok := r.Index().Lookup(repo.BlobHandle{Type: repo.DataBlob, ID: sn.Images[1].Head})
	if !ok {
		t.Fatal("missing second disk")
	}
	check(r.Close())
	admin := newClient(t, e)
	admin.login("admin", "admin-pass-123")
	code, redir, _ := admin.do("POST", fmt.Sprintf("/targets/%d/import", id), url.Values{"dir": {"pc"}})
	if code != 303 || strings.Contains(redir, "err=") {
		t.Fatal(code, unflash(redir))
	}
	runs, err := e.store.ListRuns(ctx, server.RunFilter{Limit: 10})
	check(err)
	if len(runs) != 1 {
		t.Fatal("missing run")
	}
	path := fmt.Sprintf("/runs/%d/glacier", runs[0].ID)
	frozen.Store(true)
	form := url.Values{"disk": {"1"}, "action": {"plan"}}
	code, _, body := admin.do("POST", path, form)
	if code != 200 || !strings.Contains(body, "Archived objects (1)") || requests.Load() != 0 {
		t.Fatal("plan", code)
	}
	form.Set("action", "retrieve")
	code, _, _ = admin.do("POST", path, form)
	if code != 403 || requests.Load() != 0 {
		t.Fatal("unconfirmed restore")
	}
	form.Set("confirm", "yes")
	form.Set("reauth_password", "admin-pass-123")
	code, _, body = admin.do("POST", path, form)
	if code != 200 || !strings.Contains(body, "Retrievals in progress (1)") || requests.Load() != 1 || !strings.HasSuffix(requested.Load().(string), loc.Pack.String()) {
		t.Fatal("wrong retrieval", code, requests.Load(), requested.Load())
	}
	form.Set("action", "plan")
	code, _, body = admin.do("POST", path, form)
	if code != 200 || !strings.Contains(body, "Retrievals in progress (1)") || requests.Load() != 1 {
		t.Fatal("pending")
	}
	frozen.Store(false)
	code, _, body = admin.do("POST", path, form)
	if code != 200 || !strings.Contains(body, "Data is available") {
		t.Fatal("still frozen")
	}
}
