package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"raftgo/raft"
	"raftgo/server"
	"raftgo/storage"
	"raftgo/transport"
)

func main() {
	if err := run(); err != nil {
		slog.Error("node failed", "error", err)
		os.Exit(1)
	}
}
func run() error {
	logLevel := flag.String("log-level", "info", "log level: debug, info, warn, error")
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "Usage: raftgo [-log-level level] self_ip:port [peer_ip:port ...]")
		flag.PrintDefaults()
	}
	flag.Parse()
	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		return err
	}
	members, err := parseMembers(flag.Args())
	if err != nil {
		return err
	}
	id := members[0].ID
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})).With("node", id))
	memory := &storage.Memory{}
	peers := make(map[raft.NodeID]string, len(members)-1)
	ids := make([]raft.NodeID, 0, len(members)-1)
	for _, m := range members[1:] {
		peers[m.ID] = m.RPCURL
		ids = append(ids, m.ID)
	}
	client := &http.Client{
		Timeout:       time.Second,
		Transport:     &http.Transport{IdleConnTimeout: 30 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	apply := make(chan raft.ApplyMsg, 128)
	node, err := raft.New(raft.Config{ID: id, Peers: ids, Storage: memory, Transport: &transport.HTTP{Peers: peers, Client: client}, ApplyCh: apply, Logger: slog.Default(), ElectionTimeoutMin: 800 * time.Millisecond, ElectionTimeoutMax: 1600 * time.Millisecond, HeartbeatInterval: 100 * time.Millisecond, AppendEntriesTimeout: 400 * time.Millisecond, RequestVoteTimeout: 400 * time.Millisecond})
	if err != nil {
		return err
	}
	api := server.NewAPI(node, members)
	listener, err := net.Listen("tcp", string(id))
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	nodeDone := make(chan struct{})
	consumerDone := make(chan struct{})
	go func() { defer close(consumerDone); api.Consume(ctx, apply) }()
	go func() { defer close(nodeDone); node.Run(ctx) }()
	apiServer := &http.Server{Handler: api.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second}
	errs := make(chan error, 1)
	go func() { errs <- apiServer.Serve(listener) }()
	slog.Info("listening", "address", id)
	select {
	case <-ctx.Done():
	case err = <-errs:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	cancel()
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancelShutdown()
	if e := apiServer.Shutdown(shutdown); e != nil {
		_ = apiServer.Close()
		if err == nil {
			err = fmt.Errorf("shutdown: %w", e)
		}
	}
	<-nodeDone
	<-consumerDone
	return err
}
