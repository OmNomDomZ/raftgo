package server

import (
	"context"
	"encoding/json"
	"errors"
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

type entryID struct {
	index raft.Index
	term  raft.Term
}

func decodeKV(w http.ResponseWriter, r *http.Request) (map[string]json.RawMessage, bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 6*maxKVCommandBytes+128))
	var fields map[string]json.RawMessage
	if err != nil || !utf8.Valid(raw) || json.Unmarshal(raw, &fields) != nil || fields == nil {
		queryValidationError(w, []string{"body"}, "expected one UTF-8 JSON object within request size limit", "value_error")
		return nil, false
	}
	return fields, true
}

func kvString(w http.ResponseWriter, fields map[string]json.RawMessage, name string, nonEmpty bool) (string, bool) {
	var value *string
	if json.Unmarshal(fields[name], &value) != nil || value == nil {
		queryValidationError(w, []string{"body", name}, name+" must be a string", "string_type")
		return "", false
	}
	if nonEmpty && *value == "" {
		queryValidationError(w, []string{"body", name}, name+" must not be empty", "string_too_short")
		return "", false
	}
	return *value, true
}

func (a *API) postQuery(w http.ResponseWriter, r *http.Request) {
	fields, ok := decodeKV(w, r)
	if !ok {
		return
	}
	key, ok := kvString(w, fields, "key", false)
	if !ok {
		return
	}
	value := fields["value"]
	if len(value) == 0 {
		queryValidationError(w, []string{"body", "value"}, "value is required", "missing")
		return
	}
	a.proposeKV(w, r, kv.Command{Key: key, Value: value})
}

func (a *API) postCAS(w http.ResponseWriter, r *http.Request) {
	fields, ok := decodeKV(w, r)
	if !ok {
		return
	}
	key, ok := kvString(w, fields, "key", false)
	if !ok {
		return
	}
	for _, name := range []string{"expected", "new"} {
		if len(fields[name]) == 0 {
			queryValidationError(w, []string{"body", name}, name+" is required", "missing")
			return
		}
	}
	a.proposeKV(w, r, kv.Command{Op: kv.OpCAS, Key: key, Expected: fields["expected"], Value: fields["new"]})
}

func (a *API) postLease(w http.ResponseWriter, r *http.Request) {
	fields, ok := decodeKV(w, r)
	if !ok {
		return
	}
	key, ok := kvString(w, fields, "key", true)
	if !ok {
		return
	}
	owner, ok := kvString(w, fields, "owner_id", true)
	if !ok {
		return
	}
	cmd := kv.Command{Key: key, OwnerID: owner, Op: kv.OpRelease}
	if r.URL.Path == "/lock" {
		ttl, ok := kv.ParseTTL(fields["ttl"])
		if !ok {
			queryValidationError(w, []string{"body", "ttl"}, "ttl must be a number in (0, 86400]", "value_error")
			return
		}
		cmd.Op = kv.OpLock
		cmd.TTL = ttl
	}
	a.proposeKV(w, r, cmd)
}

func (a *API) proposeKV(w http.ResponseWriter, r *http.Request, cmd kv.Command) {
	lease := cmd.Op == kv.OpLock || cmd.Op == kv.OpRelease
	a.mu.Lock()
	if lease {
		a.store.PrepareLease(&cmd)
	}
	data, err := json.Marshal(cmd)
	if err != nil || len(data) > maxKVCommandBytes {
		a.mu.Unlock()
		queryValidationError(w, []string{"body"}, fmt.Sprintf("command must be at most %d bytes", maxKVCommandBytes), "value_error")
		return
	}
	var id entryID
	if lease {
		id.index, id.term, err = a.Node.StartLease(data, a.appliedTerm)
	} else {
		id.index, id.term, err = a.Node.StartKV(data)
	}
	if err != nil {
		a.mu.Unlock()
		a.kvFailure(w, r, err)
		return
	}
	var outcome string
	// Потребитель использует тот же mutex, поэтому не пропустит результат
	// даже при немедленном commit на кластере из одного узла.
	a.kvPending[id] = &outcome
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		delete(a.kvPending, id)
		a.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := a.waitApplied(ctx, id.index); err != nil {
		problem(w, http.StatusServiceUnavailable, "apply_timeout")
		return
	}
	if appliedTerm, ok := a.Node.EntryTerm(id.index); !ok || appliedTerm != id.term {
		problem(w, http.StatusConflict, "entry_lost")
		return
	}
	switch outcome {
	case "":
		writeJSON(w, http.StatusOK, map[string]raft.Index{"leader_log_index": id.index})
	case "not_found":
		problem(w, http.StatusNotFound, outcome)
	default:
		problem(w, http.StatusPreconditionFailed, outcome)
	}
}

func (a *API) kvFailure(w http.ResponseWriter, r *http.Request, err error) {
	if a.redirectLeader(w, r, err, "send this request to the leader") {
		return
	}
	if errors.Is(err, raft.ErrLeaderNotReady) {
		problem(w, http.StatusServiceUnavailable, "leader_not_ready")
		return
	}
	problem(w, http.StatusServiceUnavailable, "leader_unknown")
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
		a.kvFailure(w, r, err)
		return
	}
	if err := a.waitApplied(ctx, index); err != nil {
		a.kvFailure(w, r, err)
		return
	}
	a.mu.Lock()
	cmd, ok := a.store.Get(key)
	a.mu.Unlock()
	if !ok {
		problem(w, http.StatusNotFound, "not_found")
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
			if cmd.Op == "" {
				commands = append(commands, cmd)
			}
		}
	}
	writeJSON(w, http.StatusOK, commands)
}

func queryValidationError(w http.ResponseWriter, loc []string, message, kind string) {
	writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
		"detail": []map[string]any{{"loc": loc, "msg": message, "type": kind}},
	})
}
