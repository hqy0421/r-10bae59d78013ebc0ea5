package server

import (
	"context"
	"io"
	"leasecanvas/internal/journal"
	"leasecanvas/internal/pools"
	"leasecanvas/internal/wire"
	"net"
	"net/netip"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }
func testConfig(dir string) Config {
	return Config{ServerID: "s", Listen: "127.0.0.1:0", JournalPath: filepath.Join(dir, "leases.lcj"), OfferSeconds: 10, SweepMilliseconds: 10, Pools: pools.Config{Generation: 1, Pools: []pools.PoolConfig{{ID: "p", Family: pools.IPv4, Subnet: "10.0.0.0/24", Start: "10.0.0.10", End: "10.0.0.20", DefaultLease: 60, MinimumLease: 10, MaximumLease: 100}}}}
}
func TestLifecycleAndRestart(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "a", BindingID: "eth0"}
	offer, err := s.Handle(d, wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
	r := d
	r.Type = wire.Request
	r.Requested = offer.Assigned
	r.OfferToken = offer.OfferToken
	ack, err := s.Handle(r, wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("ack=%#v err=%v", ack, err)
	}
	s.Close()
	s2, scan, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if len(scan.Events) != 2 {
		t.Fatalf("events=%d", len(scan.Events))
	}
	if l, ok := s2.Store().ByIdentity("4:a:eth0"); !ok || l.Resource != ack.Assigned {
		t.Fatalf("lease=%#v ok=%t", l, ok)
	}
}
func wireAddr() netip.Addr { return netip.MustParseAddr("127.0.0.1") }

func TestJournalFailureDoesNotPublishOffer(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	s, _, _ := Open(cfg, clock, io.Discard)
	defer s.Close()
	s.SetJournalFault(journal.FaultBeforeSync)
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "a", BindingID: "eth0"}
	reply, err := s.Handle(d, wireAddr())
	if err != nil {
		t.Fatal(err)
	}
	if reply.Type != wire.Nak {
		t.Fatalf("reply=%#v", reply)
	}
	if _, ok := s.Store().ByIdentity("4:a:eth0"); ok {
		t.Fatal("failed offer reached memory")
	}
}
func TestUDPExchange(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	s, _, _ := Open(cfg, clock, io.Discard)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u, err := Listen(ctx, cfg, s)
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	defer s.Close()
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 9, ClientID: "udp", BindingID: "eth0"}
	raw, _ := d.MarshalBinary()
	conn, err := net.Dial("udp", u.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	_, _ = conn.Write(raw)
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := wire.Unmarshal(buf[:n])
	if err != nil || reply.Type != wire.Offer {
		t.Fatalf("reply=%#v err=%v", reply, err)
	}
}

func TestSnapshotAndOfflineReplay(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "a", BindingID: "eth0"}
	offer, _ := s.Handle(d, wireAddr())
	r := d
	r.Type = wire.Request
	r.Requested = offer.Assigned
	r.OfferToken = offer.OfferToken
	_, _ = s.Handle(r, wireAddr())
	snapshot := s.Snapshot()
	path := filepath.Join(t.TempDir(), "state.lcs")
	if _, err := s.SaveSnapshot(path); err != nil {
		t.Fatal(err)
	}
	s.Close()
	result, err := ReplayOffline(cfg.Pools, &snapshot, nil, clock.now)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Leases.Leases) != 1 || len(result.Pools.Used) != 1 {
		t.Fatalf("result=%#v", result)
	}
}

func optionsTestConfig(dir string) Config {
	cfg := testConfig(dir)
	cfg.Pools.Pools[0].Options = &pools.Options{DNSServers: []string{"10.0.0.2", "10.0.0.3"}, Routes: []pools.Route{{Prefix: "0.0.0.0/0", Via: "10.0.0.1"}, {Prefix: "192.0.2.0/24", Via: "10.0.0.254"}}}
	return cfg
}

func bindClient(t *testing.T, s *Service, xid uint32, clientID string) wire.Message {
	t.Helper()
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: xid, ClientID: clientID, BindingID: "eth0"}
	offer, err := s.Handle(d, wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
	r := d
	r.Type = wire.Request
	r.Requested = offer.Assigned
	r.OfferToken = offer.OfferToken
	ack, err := s.Handle(r, wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("ack=%#v err=%v", ack, err)
	}
	return ack
}

func TestOfferAndAckCarryPoolOptions(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, _, err := Open(optionsTestConfig(t.TempDir()), clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "a", BindingID: "eth0"}
	offer, err := s.Handle(d, wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
	if !reflect.DeepEqual(offer.DNSServers, []string{"10.0.0.2", "10.0.0.3"}) {
		t.Fatalf("offer dns=%v", offer.DNSServers)
	}
	wantRoutes := []wire.Route{{Prefix: "0.0.0.0/0", Via: "10.0.0.1"}, {Prefix: "192.0.2.0/24", Via: "10.0.0.254"}}
	if !reflect.DeepEqual(offer.Routes, wantRoutes) {
		t.Fatalf("offer routes=%v", offer.Routes)
	}
	if offer.PoolGeneration != 1 {
		t.Fatalf("offer generation=%d", offer.PoolGeneration)
	}
	r := d
	r.Type = wire.Request
	r.Requested = offer.Assigned
	r.OfferToken = offer.OfferToken
	ack, err := s.Handle(r, wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("ack=%#v err=%v", ack, err)
	}
	if !reflect.DeepEqual(ack.DNSServers, offer.DNSServers) || !reflect.DeepEqual(ack.Routes, offer.Routes) || ack.PoolGeneration != 1 {
		t.Fatalf("ack dns=%v routes=%v generation=%d", ack.DNSServers, ack.Routes, ack.PoolGeneration)
	}
}

func TestAckKeepsOfferSnapshotAfterRepublish(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, _, err := Open(optionsTestConfig(t.TempDir()), clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "a", BindingID: "eth0"}
	offer, err := s.Handle(d, wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
	replacement := pools.Options{DNSServers: []string{"10.0.0.9"}, Routes: []pools.Route{{Prefix: "198.51.100.0/24", Via: "10.0.0.254"}}}
	if err := s.PublishPoolOptions(2, map[string]pools.Options{"p": replacement}); err != nil {
		t.Fatal(err)
	}
	r := d
	r.Type = wire.Request
	r.Requested = offer.Assigned
	r.OfferToken = offer.OfferToken
	ack, err := s.Handle(r, wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("ack=%#v err=%v", ack, err)
	}
	if !reflect.DeepEqual(ack.DNSServers, []string{"10.0.0.2", "10.0.0.3"}) || ack.PoolGeneration != 1 {
		t.Fatalf("ack dns=%v generation=%d, want offer-time snapshot", ack.DNSServers, ack.PoolGeneration)
	}
	lease, ok := s.Store().ByIdentity("4:a:eth0")
	if !ok || lease.Options == nil || !reflect.DeepEqual(lease.Options.DNSServers, []string{"10.0.0.2", "10.0.0.3"}) || lease.PoolGeneration != 1 {
		t.Fatalf("lease=%#v", lease)
	}
	d2 := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 2, ClientID: "b", BindingID: "eth0"}
	offer2, err := s.Handle(d2, wireAddr())
	if err != nil || offer2.Type != wire.Offer {
		t.Fatalf("offer2=%#v err=%v", offer2, err)
	}
	if !reflect.DeepEqual(offer2.DNSServers, []string{"10.0.0.9"}) || offer2.PoolGeneration != 2 {
		t.Fatalf("offer2 dns=%v generation=%d, want published set", offer2.DNSServers, offer2.PoolGeneration)
	}
	if !reflect.DeepEqual(offer2.Routes, []wire.Route{{Prefix: "198.51.100.0/24", Via: "10.0.0.254"}}) {
		t.Fatalf("offer2 routes=%v", offer2.Routes)
	}
}

func TestRenewWithoutGenerationMoveKeepsOptions(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, _, err := Open(optionsTestConfig(t.TempDir()), clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ack := bindClient(t, s, 1, "a")
	if err := s.PublishPoolOptions(2, map[string]pools.Options{"p": {DNSServers: []string{"10.0.0.9"}}}); err != nil {
		t.Fatal(err)
	}
	clock.now = clock.now.Add(30 * time.Second)
	renew := wire.Message{Type: wire.Renew, Family: wire.IPv4, TransactionID: 2, ClientID: "a", BindingID: "eth0", Requested: ack.Assigned, ServerID: ack.ServerID}
	renewAck, err := s.Handle(renew, wireAddr())
	if err != nil || renewAck.Type != wire.Ack {
		t.Fatalf("renewAck=%#v err=%v", renewAck, err)
	}
	if !reflect.DeepEqual(renewAck.DNSServers, []string{"10.0.0.2", "10.0.0.3"}) || renewAck.PoolGeneration != 1 {
		t.Fatalf("renew dns=%v generation=%d, want confirmed set", renewAck.DNSServers, renewAck.PoolGeneration)
	}
	lease, ok := s.Store().ByIdentity("4:a:eth0")
	if !ok || lease.Options == nil || !reflect.DeepEqual(lease.Options.DNSServers, []string{"10.0.0.2", "10.0.0.3"}) || lease.PoolGeneration != 1 {
		t.Fatalf("lease=%#v", lease)
	}
	if !lease.ExpiresAt.Equal(clock.now.Add(60 * time.Second)) {
		t.Fatalf("renewal did not extend lease: expires=%s", lease.ExpiresAt)
	}
}

func TestRenewGenerationMoveAppliesOptionsAtomically(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, _, err := Open(optionsTestConfig(t.TempDir()), clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ack := bindClient(t, s, 1, "a")
	if err := s.PublishPoolOptions(2, map[string]pools.Options{"p": {DNSServers: []string{"10.0.0.9"}, Routes: []pools.Route{{Prefix: "198.51.100.0/24", Via: "10.0.0.254"}}}}); err != nil {
		t.Fatal(err)
	}
	clock.now = clock.now.Add(30 * time.Second)
	renew := wire.Message{Type: wire.Renew, Family: wire.IPv4, TransactionID: 2, ClientID: "a", BindingID: "eth0", Requested: ack.Assigned, ServerID: ack.ServerID, PoolGeneration: 2}
	moved, err := s.Handle(renew, wireAddr())
	if err != nil || moved.Type != wire.Ack {
		t.Fatalf("moved=%#v err=%v", moved, err)
	}
	if !reflect.DeepEqual(moved.DNSServers, []string{"10.0.0.9"}) || moved.PoolGeneration != 2 {
		t.Fatalf("moved dns=%v generation=%d", moved.DNSServers, moved.PoolGeneration)
	}
	lease, ok := s.Store().ByIdentity("4:a:eth0")
	if !ok {
		t.Fatal("lease missing after renewal")
	}
	if lease.Generation != 3 {
		t.Fatalf("lease generation=%d, want one bump from activation", lease.Generation)
	}
	if lease.Options == nil || !reflect.DeepEqual(lease.Options.DNSServers, []string{"10.0.0.9"}) || lease.PoolGeneration != 2 {
		t.Fatalf("lease options=%#v generation=%d", lease.Options, lease.PoolGeneration)
	}
	if !lease.ExpiresAt.Equal(clock.now.Add(60 * time.Second)) {
		t.Fatalf("generation move did not extend lease: expires=%s", lease.ExpiresAt)
	}
	// A renewal naming the lease's own generation keeps the set.
	renew.TransactionID = 3
	renew.PoolGeneration = 2
	again, err := s.Handle(renew, wireAddr())
	if err != nil || again.Type != wire.Ack || !reflect.DeepEqual(again.DNSServers, []string{"10.0.0.9"}) {
		t.Fatalf("again=%#v err=%v", again, err)
	}
	// Stale or unknown generations are rejected.
	for _, generation := range []uint64{1, 99} {
		renew.TransactionID++
		renew.PoolGeneration = generation
		nak, err := s.Handle(renew, wireAddr())
		if err != nil {
			t.Fatal(err)
		}
		if nak.Type != wire.Nak {
			t.Fatalf("generation %d: nak expected, got %#v", generation, nak)
		}
	}
}

func TestRestartRecoversConfirmedOptions(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := optionsTestConfig(t.TempDir())
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ack := bindClient(t, s, 1, "a")
	s.Close()
	s2, scan, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if len(scan.Events) != 2 {
		t.Fatalf("events=%d", len(scan.Events))
	}
	lease, ok := s2.Store().ByIdentity("4:a:eth0")
	if !ok || lease.Options == nil || !reflect.DeepEqual(lease.Options.DNSServers, []string{"10.0.0.2", "10.0.0.3"}) {
		t.Fatalf("recovered lease=%#v", lease)
	}
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 2, ClientID: "a", BindingID: "eth0"}
	offer, err := s2.Handle(d, wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
	if !reflect.DeepEqual(offer.DNSServers, []string{"10.0.0.2", "10.0.0.3"}) {
		t.Fatalf("re-offer dns=%v", offer.DNSServers)
	}
	renew := wire.Message{Type: wire.Renew, Family: wire.IPv4, TransactionID: 3, ClientID: "a", BindingID: "eth0", Requested: ack.Assigned, ServerID: ack.ServerID}
	renewAck, err := s2.Handle(renew, wireAddr())
	if err != nil || renewAck.Type != wire.Ack {
		t.Fatalf("renewAck=%#v err=%v", renewAck, err)
	}
	if !reflect.DeepEqual(renewAck.DNSServers, []string{"10.0.0.2", "10.0.0.3"}) || renewAck.PoolGeneration != 1 {
		t.Fatalf("renew after restart dns=%v generation=%d", renewAck.DNSServers, renewAck.PoolGeneration)
	}
}

func TestPoolWithoutOptionsServesPlainReplies(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	s, _, err := Open(testConfig(t.TempDir()), clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ack := bindClient(t, s, 1, "a")
	if len(ack.DNSServers) != 0 || len(ack.Routes) != 0 {
		t.Fatalf("optionless pool emitted options: %#v", ack)
	}
	lease, ok := s.Store().ByIdentity("4:a:eth0")
	if !ok || lease.Options != nil {
		t.Fatalf("lease=%#v", lease)
	}
	renew := wire.Message{Type: wire.Renew, Family: wire.IPv4, TransactionID: 2, ClientID: "a", BindingID: "eth0", Requested: ack.Assigned, ServerID: ack.ServerID}
	renewAck, err := s.Handle(renew, wireAddr())
	if err != nil || renewAck.Type != wire.Ack {
		t.Fatalf("renewAck=%#v err=%v", renewAck, err)
	}
	if len(renewAck.DNSServers) != 0 || len(renewAck.Routes) != 0 {
		t.Fatalf("optionless renewal emitted options: %#v", renewAck)
	}
}
