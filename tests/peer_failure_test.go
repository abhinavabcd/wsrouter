package main

import (
	"context"
	"math"
	"net"
	"testing"
	"time"
)

// A peer that accepts TCP but never answers (a vanished pod) must not stall the caller:
// routing workers call getPeerLink and enqueue for every forwarded packet.
func TestUnreachablePeerDoesNotBlockRouting(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	s := newServer(0, "https://one.example", "")
	owner := peer{ID: 10, Addr: "https://" + listener.Addr().String()}
	start := time.Now()
	link, err := s.getPeerLink(owner)
	if err != nil {
		t.Fatal(err)
	}
	for range 1000 {
		if err := link.enqueue(context.Background(), packet{Type: "data", Dest: "dest", SrcNodeID: "src", Payload: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	if again, _ := s.getPeerLink(owner); again != link {
		t.Fatal("a second link was started while the first was still dialing")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("routing waited %s on an unreachable peer", elapsed)
	}
	link.mu.Lock()
	retained := len(link.history) - link.head
	link.mu.Unlock()
	if retained != 1000 {
		t.Fatalf("dialing link retained %d of 1000 packets for replay", retained)
	}
	link.close()
}

// A refused dial fails the queued packet, then packets for that peer fail at once
// until the retry time, after which one new dial is allowed.
func TestRefusedPeerFailsFastThenRetries(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	s := newServer(0, "https://one.example", "")
	// Every node hashes below MaxInt64, so the unreachable peer owns all of them.
	if !s.applySnapshot([]peer{{ID: 0, Addr: s.addr}, {ID: math.MaxInt64, Addr: "https://" + address}}, s.epoch, 2) {
		t.Fatal("ring was not applied")
	}
	p := packet{Type: "data", Dest: "example.com|dest", SrcNodeID: "example.com|src", Payload: "x"}
	if err := s.routePacket(context.Background(), p); err != nil {
		t.Fatalf("packet was not queued on the dialing link: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for s.routeErrors.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("queued packet was not failed after the dial was refused")
		}
		time.Sleep(time.Millisecond)
	}
	start := time.Now()
	if err := s.routePacket(context.Background(), p); err == nil {
		t.Fatal("packet was queued for a peer inside its retry delay")
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("failing a packet for an unavailable peer took %s", elapsed)
	}
	time.Sleep(1100 * time.Millisecond)
	if err := s.routePacket(context.Background(), p); err != nil {
		t.Fatalf("peer was not retried after its delay: %v", err)
	}
}
