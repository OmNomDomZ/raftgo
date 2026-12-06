// Package kv хранит состояние, восстановленное из подтверждённых команд Raft.
package kv

import "encoding/json"

type Command struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// Store вызывается под mutex потребителя ApplyCh.
type Store struct {
	values map[string]json.RawMessage
}

func New() *Store { return &Store{values: make(map[string]json.RawMessage)} }

func (s *Store) Get(key string) (Command, bool) {
	value, ok := s.values[key]
	return Command{Key: key, Value: value}, ok
}

func (s *Store) Apply(cmd Command) {
	s.values[cmd.Key] = cmd.Value
}
