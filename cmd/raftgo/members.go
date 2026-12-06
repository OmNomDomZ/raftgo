package main

import (
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strings"

	"raftgo/raft"
	"raftgo/server"
)

// Первый адрес принадлежит этому процессу, остальные — соседям.
func parseMembers(args []string) ([]server.Member, error) {
	if len(args) == 0 {
		return nil, fmt.Errorf("usage: raftgo [-log-level level] self_ip:port [peer_ip:port ...]")
	}
	members := make([]server.Member, 0, len(args))
	seen := make(map[netip.AddrPort]bool, len(args))
	for _, arg := range args {
		addr := arg
		if host, port, err := net.SplitHostPort(arg); err == nil && strings.EqualFold(host, "localhost") {
			addr = net.JoinHostPort("127.0.0.1", port)
		}
		endpoint, err := netip.ParseAddrPort(addr)
		if err != nil || endpoint.Port() == 0 {
			return nil, fmt.Errorf("invalid node address %q, expected IP:port", arg)
		}
		ip := endpoint.Addr().Unmap()
		if ip.IsUnspecified() || ip.IsMulticast() {
			return nil, fmt.Errorf("invalid node address %q, expected a specific unicast IP", arg)
		}
		endpoint = netip.AddrPortFrom(ip, endpoint.Port())
		if seen[endpoint] {
			return nil, fmt.Errorf("duplicate node address %s", endpoint)
		}
		seen[endpoint] = true
		base := url.URL{Scheme: "http", Host: endpoint.String()}
		members = append(members, server.Member{
			ID: raft.NodeID(endpoint.String()), RPCURL: base.String(), APIURL: base.String(),
		})
	}
	return members, nil
}
