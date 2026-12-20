package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
	"unicode/utf8"

	"raftgo/kv"
	"raftgo/raft"
)

// Даже после кодирования в base64 одна KV-команда помещается в HTTP-лимит AppendEntries (8 МиБ).
const maxKVCommandBytes = 4 << 20

func (a *API) postQuery(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 6*maxKVCommandBytes+128))
	var fields map[string]json.RawMessage
	if err != nil || !utf8.Valid(raw) || json.Unmarshal(raw, &fields) != nil || fields == nil {
		queryValidationError(w, []string{"body"}, "expected one UTF-8 JSON object within request size limit", "value_error")
		return
	}
	var key *string
	if json.Unmarshal(fields["key"], &key) != nil || key == nil {
		queryValidationError(w, []string{"body", "key"}, "key must be a string", "string_type")
		return
	}
	value := fields["value"]
	if len(value) == 0 {
		queryValidationError(w, []string{"body", "value"}, "value is required", "missing")
		return
	}
	cmd := kv.Command{Key: *key, Value: value}
	data, err := json.Marshal(cmd)
	if err != nil || len(data) > maxKVCommandBytes {
		queryValidationError(w, []string{"body"}, fmt.Sprintf("command must be at most %d bytes", maxKVCommandBytes), "value_error")
		return
	}
	index, term, err := a.Node.StartKV(data)
	if err != nil {
		a.failure(w, r, err)
		return
	}
	if a.confirmEntry(w, r, index, term) {
		writeJSON(w, http.StatusOK, map[string]raft.Index{"leader_log_index": index})
	}
}

func (a *API) getQuery(w http.ResponseWriter, r *http.Request) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	key := params.Get("key")
	if err != nil || key == "" || !utf8.ValidString(key) {
		queryValidationError(w, []string{"query", "key"}, "key must be a non-empty UTF-8 string", "value_error")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	index, err := a.Node.ReadIndex(ctx)
	if err != nil {
		a.failure(w, r, err)
		return
	}
	if err := a.waitApplied(ctx, index); err != nil {
		problem(w, http.StatusGatewayTimeout, "read barrier timed out")
		return
	}
	a.mu.Lock()
	cmd, ok := a.store.Get(key)
	a.mu.Unlock()
	if !ok {
		problem(w, http.StatusNotFound, "key not found")
		return
	}
	writeJSON(w, http.StatusOK, cmd)
}

func (a *API) queryLog(w http.ResponseWriter, r *http.Request) {
	_, entries := a.Node.InspectLog()
	commands := make([]kv.Command, 0)
	for _, entry := range entries {
		if entry.Kind == raft.EntryKV {
			var cmd kv.Command
			if err := json.Unmarshal(entry.Command, &cmd); err != nil {
				problem(w, http.StatusInternalServerError, "invalid KV command in local log")
				return
			}
			commands = append(commands, cmd)
		}
	}
	writeJSON(w, http.StatusOK, commands)
}

func queryValidationError(w http.ResponseWriter, loc []string, message, kind string) {
	writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
		"detail": []map[string]any{{"loc": loc, "msg": message, "type": kind}},
	})
}
