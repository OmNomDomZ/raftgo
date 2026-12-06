package main

import (
	"reflect"
	"testing"

	"raftgo/server"
)

func TestParseMembers(t *testing.T) {
	members, err := parseMembers([]string{"localhost:18001", "172.20.10.3:18002", "[::1]:18003"})
	if err != nil {
		t.Fatal(err)
	}
	want := []server.Member{
		{ID: "127.0.0.1:18001", APIURL: "http://127.0.0.1:18001", RPCURL: "http://127.0.0.1:18001"},
		{ID: "172.20.10.3:18002", APIURL: "http://172.20.10.3:18002", RPCURL: "http://172.20.10.3:18002"},
		{ID: "[::1]:18003", APIURL: "http://[::1]:18003", RPCURL: "http://[::1]:18003"},
	}
	if !reflect.DeepEqual(members, want) {
		t.Fatalf("members = %+v, want %+v", members, want)
	}
	for _, args := range [][]string{
		nil,
		{"127.0.0.1"},
		{":18001"},
		{"0.0.0.0:18001"},
		{"127.0.0.1:0"},
		{"127.0.0.1:65536"},
		{"127.0.0.1:18001", "localhost:18001"},
		{"127.0.0.1:18001", "[::ffff:127.0.0.1]:18001"},
	} {
		if _, err := parseMembers(args); err == nil {
			t.Errorf("accepted invalid addresses %q", args)
		}
	}
}
