package kv

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// ParseTTL принимает положительное JSON-число и округляет его вверх до наносекунды.
func ParseTTL(raw json.RawMessage) (time.Duration, bool) {
	const maxTTL = 24 * time.Hour
	const nsDigits = 14 // в 86400 секундах 86400000000000 наносекунд
	var value json.Number
	if len(raw) == 0 || raw[0] < '0' || raw[0] > '9' || json.Unmarshal(raw, &value) != nil {
		return 0, false
	}
	digits, power := decimal(value)
	if digits == "" {
		return 0, false
	}
	if !power.IsInt64() {
		return time.Nanosecond, power.Sign() < 0
	}
	shift := int64(len(digits)) + 9
	if power.Int64() <= -shift {
		return time.Nanosecond, true
	}
	if power.Int64() > nsDigits-shift {
		return 0, false
	}
	integerDigits := int(power.Int64() + shift)
	if integerDigits >= len(digits) {
		ns, _ := strconv.ParseInt(digits+strings.Repeat("0", integerDigits-len(digits)), 10, 64)
		ttl := time.Duration(ns)
		return ttl, ttl <= maxTTL
	}
	ns, _ := strconv.ParseInt(digits[:integerDigits], 10, 64)
	// Последняя значащая цифра ненулевая, поэтому дробную часть округляем вверх.
	ttl := time.Duration(ns + 1)
	return ttl, ttl <= maxTTL
}

type lease struct {
	ownerID  string
	version  uint64
	deadline time.Time
}

// PrepareLease фиксирует наблюдение лидера. В журнале истекает только
// наблюдавшаяся версия аренды, поэтому устаревшая команда не отменит продление.
func (s *Store) PrepareLease(cmd *Command) {
	current, ok := s.leases[cmd.Key]
	if ok {
		cmd.Version = current.version
		cmd.Expired = !time.Now().Before(current.deadline)
	}
}

func (s *Store) applyLease(cmd Command, index uint64) string {
	current := s.leases[cmd.Key]
	if cmd.Expired && current.version == cmd.Version {
		s.retire(cmd.Key, current.ownerID)
		current = lease{}
	}
	if cmd.Op == OpRelease {
		switch {
		case current.ownerID != cmd.OwnerID:
			return "owner_retired"
		case current.version != cmd.Version:
			return "lease_changed"
		}
		s.retire(cmd.Key, cmd.OwnerID)
		return ""
	}
	if _, retired := s.retired[cmd.OwnerID]; retired {
		return "owner_retired"
	}
	if key, used := s.owners[cmd.OwnerID]; used && key != cmd.Key {
		return "owner_retired"
	}
	if current.ownerID != "" && current.ownerID != cmd.OwnerID {
		return "lease_held"
	}

	// Только лидер использует локальные монотонные часы при подготовке
	// следующей команды. Любая реплика отсчитывает TTL после commit, то есть
	// не раньше старта клиентского отсчёта. Продление не сокращает аренду.
	deadline := time.Now().Add(cmd.TTL)
	if current.deadline.After(deadline) {
		deadline = current.deadline
	}
	s.leases[cmd.Key] = lease{cmd.OwnerID, index, deadline}
	s.owners[cmd.OwnerID] = cmd.Key
	return ""
}

func (s *Store) retire(key, ownerID string) {
	delete(s.leases, key)
	delete(s.owners, ownerID)
	s.retired[ownerID] = struct{}{}
}
