// Package kv хранит состояние, восстановленное из подтверждённых команд Raft.
package kv

import (
	"encoding/json"
	"time"
)

const (
	OpCAS     = "cas"
	OpLock    = "lock"
	OpRelease = "release"
)

type Command struct {
	Key      string          `json:"key"`
	Value    json.RawMessage `json:"value,omitempty"`
	Op       string          `json:"op,omitempty"`
	Expected json.RawMessage `json:"expected,omitempty"`
	OwnerID  string          `json:"owner_id,omitempty"`
	TTL      time.Duration   `json:"ttl_ns,omitempty"`
	Version  uint64          `json:"lease_version,omitempty"`
	Expired  bool            `json:"lease_expired,omitempty"`
}

// Store вызывается под mutex потребителя ApplyCh.
type Store struct {
	values  map[string]json.RawMessage
	leases  map[string]lease
	owners  map[string]string
	retired map[string]struct{}
}

func New() *Store {
	return &Store{
		values:  make(map[string]json.RawMessage),
		leases:  make(map[string]lease),
		owners:  make(map[string]string),
		retired: make(map[string]struct{}),
	}
}

func (s *Store) Get(key string) (Command, bool) {
	value, ok := s.values[key]
	return Command{Key: key, Value: value}, ok
}

// Apply возвращает код ошибки команды или пустую строку при успехе.
func (s *Store) Apply(cmd Command, index uint64) string {
	switch cmd.Op {
	case "":
		s.values[cmd.Key] = cmd.Value
	case OpCAS:
		value, ok := s.values[cmd.Key]
		if !ok {
			return "not_found"
		}
		if !equalJSON(value, cmd.Expected) {
			return "mismatch"
		}
		s.values[cmd.Key] = cmd.Value
	case OpLock, OpRelease:
		return s.applyLease(cmd, index)
	}
	return ""
}
