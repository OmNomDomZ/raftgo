package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"raftgo/raft"
	"raftgo/storage"
)

func queryRequest(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
	return w
}

func TestHTTPQueryContract(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api, tr, _ := stringAPI(t, true)
		h := api.Handler()
		if w := queryRequest(h, "GET", "/log", ""); w.Code != 200 || strings.TrimSpace(w.Body.String()) != "[]" {
			t.Fatalf("empty log: %d %s", w.Code, w.Body)
		}
		if w := queryRequest(h, "GET", "/query?key=absent", ""); w.Code != 404 {
			t.Fatalf("missing key: %d %s", w.Code, w.Body)
		}
		// JSON-подобная строка из /entries остаётся строковой командой.
		if w := entryRequest(h, `{"command":"{\"key\":\"a&b\",\"value\":\"plain\"}"}`); w.Code != 201 {
			t.Fatalf("string entry: %d %s", w.Code, w.Body)
		}
		values := []string{`"Привет"`, "9007199254740993", "-0.25e-2", `[true,null,{}]`, `{"nested":[false]}`, "null"}
		var wantLog []string
		for _, value := range values {
			body := `{"key":"a&b","value":` + value + "}"
			wantLog = append(wantLog, `{"key":"a\u0026b","value":`+value+"}")
			post := queryRequest(h, "POST", "/query", body)
			get := queryRequest(h, "GET", "/query?key=a%26b", "")
			for _, w := range []*httptest.ResponseRecorder{post, get} {
				var cmd struct {
					Key   string          `json:"key"`
					Value json.RawMessage `json:"value"`
				}
				if err := json.Unmarshal(w.Body.Bytes(), &cmd); err != nil || w.Code != 200 || cmd.Key != "a&b" || string(cmd.Value) != value {
					t.Fatalf("value %s: %d %s (%v)", value, w.Code, w.Body, err)
				}
			}
		}
		for _, body := range []string{"{", `{}`, `{"value":1}`, `{"key":null,"value":null}`, `{"key":"x"}`, `{"key":"x","value":true}`, `{"key":"x","value":false}`} {
			before := api.Node.Status().LastLogIndex
			w := queryRequest(h, "POST", "/query", body)
			if w.Code != 422 || !strings.Contains(w.Body.String(), `"detail":[`) || api.Node.Status().LastLogIndex != before {
				t.Fatalf("invalid body %q: %d %s", body, w.Code, w.Body)
			}
		}
		for _, path := range []string{"/query", "/query?key=", "/query?key=%FF"} {
			if w := queryRequest(h, "GET", path, ""); w.Code != 422 {
				t.Fatalf("%s: %d %s", path, w.Code, w.Body)
			}
		}
		tr.isolated.Store(true)
		index, _, err := api.Node.StartKV([]byte(`{"key":"tail","value":1}`))
		synctest.Wait()
		if err != nil || api.Node.Status().CommitIndex >= index {
			t.Fatalf("expected uncommitted tail at %d: %v", index, err)
		}
		w := queryRequest(h, "GET", "/log", "")
		wantLog = append(wantLog, `{"key":"tail","value":1}`)
		if want := "[" + strings.Join(wantLog, ",") + "]"; w.Code != 200 || strings.TrimSpace(w.Body.String()) != want {
			t.Fatalf("log: %d %s, want %s", w.Code, w.Body, want)
		}
	})
}

func TestHTTPQueryReadWaitsForApplication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := make(chan raft.ApplyMsg, 32)
		node, err := raft.New(raft.Config{ID: "a", Storage: &storage.Memory{}, Transport: &applyTestTransport{}, ApplyCh: ch, ElectionTimeoutMin: time.Hour, ElectionTimeoutMax: 2 * time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go node.Run(ctx)
		synctest.Wait()
		time.Sleep(2 * time.Hour)
		synctest.Wait()
		api := NewAPI(node, nil)
		const command = `{"key":"x","value":{"n":1}}`
		index, _, err := node.StartKV([]byte(command))
		if err != nil || node.Status().CommitIndex != index {
			t.Fatalf("write did not commit: %d %v", index, err)
		}

		done := make(chan *httptest.ResponseRecorder, 1)
		go func() { done <- queryRequest(api.Handler(), "GET", "/query?key=x", "") }()
		synctest.Wait()
		select {
		case w := <-done:
			t.Fatalf("read before apply: %d %s", w.Code, w.Body)
		default:
		}
		go api.Consume(ctx, ch)
		synctest.Wait()
		select {
		case w := <-done:
			if w.Code != 200 || strings.TrimSpace(w.Body.String()) != command {
				t.Fatalf("read after apply: %d %s", w.Code, w.Body)
			}
		default:
			t.Fatal("read still blocked after apply")
		}
	})
}
