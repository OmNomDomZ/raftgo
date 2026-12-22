package server

import (
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func expectPost(t *testing.T, h http.Handler, path, body string, status int, response string) {
	t.Helper()
	w := queryRequest(h, "POST", path, body)
	if w.Code != status || !strings.Contains(w.Body.String(), response) {
		t.Fatalf("%s %s: %d %s, want %d %s", path, body, w.Code, w.Body, status, response)
	}
}

func TestHTTPCASContract(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api, _, _ := stringAPI(t, true)
		h := api.Handler()
		expectPost(t, h, "/cas", `{"key":"x","expected":null,"new":1}`, 404, `"not_found"`)
		expectPost(t, h, "/query", `{"key":"x","value":{"n":9007199254740993,"a":[1e99,null]}}`, 200, `"leader_log_index"`)
		expectPost(t, h, "/cas", `{"key":"x","expected":{"a":[1e99,null],"n":9007199254740992},"new":null}`, 412, `"mismatch"`)
		expectPost(t, h, "/cas", `{"key":"x","expected":{"a":[10e98,null],"n":9007199254740993.0},"new":null}`, 200, `"leader_log_index"`)
		expectPost(t, h, "/cas", `{"key":"x","expected":null}`, 422, `"detail"`)
		codes := make(chan int, 2)
		for _, body := range []string{
			`{"key":"x","expected":null,"new":1}`,
			`{"key":"x","expected":null,"new":2}`,
		} {
			go func() { codes <- queryRequest(h, "POST", "/cas", body).Code }()
		}
		first, second := <-codes, <-codes
		if !(first == 200 && second == 412 || first == 412 && second == 200) {
			t.Fatalf("concurrent CAS: %d %d", first, second)
		}
	})
}

func TestHTTPLeaseContract(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api, _, _ := stringAPI(t, true)
		h := api.Handler()
		const lockA = `{"key":"x","owner_id":"a","ttl":1.5}`
		const lockB = `{"key":"x","owner_id":"b","ttl":1.5}`
		const releaseA = `{"key":"x","owner_id":"a"}`
		const releaseB = `{"key":"x","owner_id":"b"}`
		for _, bad := range []string{
			`{"key":"","owner_id":"a","ttl":1}`,
			`{"key":"x","owner_id":"","ttl":1}`,
			`{"key":"x","owner_id":"a","ttl":0}`,
			`{"key":"x","owner_id":"a","ttl":86401}`,
			`{"key":"x","owner_id":"a","ttl":86400.00000000000001}`,
			`{"key":"x","owner_id":"a","ttl":"1"}`,
		} {
			expectPost(t, h, "/lock", bad, 422, `"detail"`)
		}
		expectPost(t, h, "/lock", `{"key":"tiny","owner_id":"tiny","ttl":1e-500}`, 200, `"leader_log_index"`)
		expectPost(t, h, "/lock", lockA, 200, `"leader_log_index"`)
		expectPost(t, h, "/query", `{"key":"x","value":1}`, 200, `"leader_log_index"`)
		expectPost(t, h, "/cas", `{"key":"x","expected":1,"new":2}`, 200, `"leader_log_index"`)
		expectPost(t, h, "/lock", lockB, 412, `"lease_held"`)
		expectPost(t, h, "/release", releaseB, 412, `"owner_retired"`)
		time.Sleep(time.Second)
		expectPost(t, h, "/lock", lockA, 200, `"leader_log_index"`)
		time.Sleep(time.Second)
		expectPost(t, h, "/lock", lockB, 412, `"lease_held"`)
		time.Sleep(time.Second)
		expectPost(t, h, "/lock", lockA, 412, `"owner_retired"`)
		expectPost(t, h, "/lock", lockB, 200, `"leader_log_index"`)
		expectPost(t, h, "/release", releaseA, 412, `"owner_retired"`)
		expectPost(t, h, "/release", releaseB, 200, `"leader_log_index"`)
		expectPost(t, h, "/lock", lockB, 412, `"owner_retired"`)
		w := queryRequest(h, "GET", "/query?key=x", "")
		if w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"key":"x","value":2}` {
			t.Fatalf("KV after release: %d %s", w.Code, w.Body)
		}
	})
}

func TestHTTPLeaseRequiresAppliedCurrentTerm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api, _, _ := stringAPI(t, false)
		expectPost(t, api.Handler(), "/lock", `{"key":"x","owner_id":"a","ttl":1}`, 503, `"leader_not_ready"`)
		if s := api.Node.Status(); s.LastLogIndex != 1 {
			t.Fatalf("lease was enqueued before apply: %+v", s)
		}
	})
}

func TestHTTPCASApplyTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api, tr, _ := stringAPI(t, true)
		h := api.Handler()
		expectPost(t, h, "/query", `{"key":"x","value":1}`, 200, `"leader_log_index"`)
		tr.isolated.Store(true)
		expectPost(t, h, "/cas", `{"key":"x","expected":1,"new":2}`, 503, `"apply_timeout"`)
		tr.isolated.Store(false)
		time.Sleep(time.Minute)
		synctest.Wait()
		w := queryRequest(h, "GET", "/query?key=x", "")
		if w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"key":"x","value":2}` {
			t.Fatalf("unconfirmed CAS did not apply after recovery: %d %s", w.Code, w.Body)
		}
		if s := api.Node.Status(); s.LastLogIndex != 3 {
			t.Fatalf("CAS proposed more than once: %+v", s)
		}
	})
}
