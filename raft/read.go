package raft

import (
	"context"
	"slices"
)

type pendingRead struct {
	round uint64
	// Ноль, пока лидер не подтвердил запись своего term.
	index Index
	done  chan error
}

// ReadIndex подтверждает лидерство свежим кворумом и возвращает индекс
// для линейризуемого чтения после применения всех записей до него (§6.4).
func (rf *Raft) ReadIndex(ctx context.Context) (Index, error) {
	rf.mu.Lock()
	if err := rf.runningLocked(); err != nil {
		rf.mu.Unlock()
		return 0, err
	}
	if rf.role != Leader {
		err := rf.notLeaderErrLocked()
		rf.mu.Unlock()
		return 0, err
	}
	// Считаем только ответы на AppendEntries, отправленные после начала чтения.
	rf.readRound++
	r := &pendingRead{round: rf.readRound, done: make(chan error, 1)}
	rf.reads = append(rf.reads, r)
	rf.resolveReadsLocked()
	rf.wakeReplicatorsLocked()
	stopped := rf.done
	rf.mu.Unlock()

	select {
	case err := <-r.done:
		if err != nil {
			return 0, err
		}
		return r.index, nil
	case <-ctx.Done():
		rf.mu.Lock()
		rf.reads = slices.DeleteFunc(rf.reads, func(p *pendingRead) bool { return p == r })
		rf.mu.Unlock()
		return 0, ctx.Err()
	case <-stopped:
		return 0, ErrStopped
	}
}

func (rf *Raft) resolveReadsLocked() {
	rf.reads = slices.DeleteFunc(rf.reads, func(r *pendingRead) bool {
		// Commit записи текущего term подтверждает и префикс предыдущих лидеров.
		if r.index == 0 && rf.termAtLocked(rf.commitIndex) == rf.currentTerm {
			r.index = rf.commitIndex
		}
		if r.index == 0 || !rf.roundConfirmedLocked(r.round) {
			return false
		}
		r.done <- nil
		return true
	})
}

// Считаем свой голос и ответы соседей на этот или более поздний раунд.
func (rf *Raft) roundConfirmedLocked(round uint64) bool {
	acks := 1
	for _, p := range rf.peers {
		if rf.ackedRound[p.id] >= round {
			acks++
		}
	}
	return acks >= rf.quorum()
}

func (rf *Raft) failReadsLocked(err error) {
	for _, r := range rf.reads {
		r.done <- err
	}
	rf.reads = nil
}
