package server_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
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
	const version = "0.81.1-glacier2"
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
