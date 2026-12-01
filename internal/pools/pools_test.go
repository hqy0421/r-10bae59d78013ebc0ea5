package pools

import (
	"net/netip"
	"testing"
)

func configForTest() Config {
	return Config{Generation: 2, Pools: []PoolConfig{{ID: "default", Family: IPv4, Subnet: "10.0.0.0/24", Start: "10.0.0.10", End: "10.0.0.12", DefaultLease: 100, MinimumLease: 10, MaximumLease: 200, Reservations: map[string]string{"4:vip:eth0": "10.0.0.11"}}, {ID: "relay", Family: IPv4, Subnet: "10.1.0.0/24", Start: "10.1.0.10", End: "10.1.0.20", RelayCircuit: "rack", DefaultLease: 100, MinimumLease: 10, MaximumLease: 200}, {ID: "pd", Family: IPv6Prefix, Subnet: "2001:db8::/48", DelegatedBits: 56, DefaultLease: 100, MinimumLease: 10, MaximumLease: 200}}}
}
func TestReservationAndSequentialCandidate(t *testing.T) {
	m, err := NewManager(configForTest())
	if err != nil {
		t.Fatal(err)
	}
	vip, err := m.Candidate("default", "4:vip:eth0", "")
	if err != nil || vip != "10.0.0.11" {
		t.Fatalf("vip=%s err=%v", vip, err)
	}
	ordinary, err := m.Candidate("default", "4:other:eth0", "")
	if err != nil {
		t.Fatal(err)
	}
	if ordinary == vip {
		t.Fatal("reservation leaked to other identity")
	}
}
func TestClaimTransferRelease(t *testing.T) {
	m, _ := NewManager(configForTest())
	r, _ := m.Candidate("default", "4:a:x", "")
	if err := m.Claim("default", r, "offer"); err != nil {
		t.Fatal(err)
	}
	if err := m.Transfer("default", r, "offer", "active"); err != nil {
		t.Fatal(err)
	}
	if err := m.Release("default", r, "offer"); err == nil {
		t.Fatal("wrong owner release succeeded")
	}
	if err := m.Release("default", r, "active"); err != nil {
		t.Fatal(err)
	}
}
func TestRelaySelectionUsesCircuit(t *testing.T) {
	m, _ := NewManager(configForTest())
	p, err := m.SelectByLink(netip.MustParseAddr("10.1.0.1"), "rack", "", IPv4)
	if err != nil {
		t.Fatal(err)
	}
	if p.ID != "relay" {
		t.Fatalf("selected %s", p.ID)
	}
}
func TestPrefixDelegationProducesDistinctPrefixes(t *testing.T) {
	m, _ := NewManager(configForTest())
	a, err := m.Candidate("pd", "6:a:x", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Claim("pd", a, "a"); err != nil {
		t.Fatal(err)
	}
	b, err := m.Candidate("pd", "6:b:x", "")
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("prefix repeated")
	}
}
func TestSnapshotGenerationMismatch(t *testing.T) {
	m, _ := NewManager(configForTest())
	if err := m.Restore(Snapshot{Generation: 9, Used: map[string]string{}, Cursors: map[string]string{}}); err == nil {
		t.Fatal("expected generation mismatch")
	}
}

func TestDiffAndMigrationPlan(t *testing.T) {
	from := configForTest()
	to := configForTest()
	to.Generation = 3
	to.Pools[0].Start = "10.0.0.11"
	diff, err := DiffConfig(from, to)
	if err != nil {
		t.Fatal(err)
	}
	if len(diff.Changes) == 0 || !diff.Changes[0].Destructive {
		t.Fatalf("diff=%#v", diff)
	}
	plan, err := PlanMigration(from, to, []LiveBinding{{LeaseID: "l", Identity: "4:a:x", PoolID: "default", Resource: "10.0.0.10"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Blocking != 1 {
		t.Fatalf("plan=%#v", plan)
	}
}

func TestInventoryAndPagination(t *testing.T) {
	m, _ := NewManager(configForTest())
	r, _ := m.Candidate("default", "4:a:x", "")
	_ = m.Claim("default", r, "l")
	inventory, err := m.Inventory("default")
	if err != nil {
		t.Fatal(err)
	}
	if inventory.Total != 3 || inventory.Used != 1 {
		t.Fatalf("inventory=%#v", inventory)
	}
	page, err := m.ListResources("default", "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Resources) != 2 || page.Complete {
		t.Fatalf("page=%#v", page)
	}
}

func TestTopologyFindsAmbiguousPools(t *testing.T) {
	cfg := configForTest()
	cfg.Pools = append(cfg.Pools, PoolConfig{ID: "duplicate", Family: IPv4, Subnet: "10.0.0.0/24", Start: "10.0.0.30", End: "10.0.0.40", DefaultLease: 100, MinimumLease: 10, MaximumLease: 200})
	issues, err := ValidateTopology(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(issues) == 0 {
		t.Fatal("expected ambiguity")
	}
}

func TestOptionsCompileAndCanonicalize(t *testing.T) {
	cfg := configForTest()
	cfg.Pools[0].Options = &Options{DNSServers: []string{"10.0.0.2", "10.0.0.3"}, Routes: []Route{{Prefix: "10.9.0.1/24", Via: "10.0.0.1"}}}
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	p, _ := m.Pool("default")
	if p.Options == nil || len(p.Options.DNSServers) != 2 {
		t.Fatalf("options=%#v", p.Options)
	}
	if p.Options.Routes[0].Prefix != "10.9.0.0/24" {
		t.Fatalf("route prefix not masked: %#v", p.Options.Routes[0])
	}
	v6 := configForTest()
	v6.Pools[2].Options = &Options{DNSServers: []string{"2001:db8::53"}, Routes: []Route{{Prefix: "::/0", Via: "2001:db8::1"}}}
	if _, err := NewManager(v6); err != nil {
		t.Fatalf("ipv6 options rejected: %v", err)
	}
}

func TestOptionsRejected(t *testing.T) {
	cases := map[string]Options{
		"bad dns":        {DNSServers: []string{"not-an-ip"}},
		"ipv6 dns in v4": {DNSServers: []string{"2001:db8::53"}},
		"duplicate dns":  {DNSServers: []string{"10.0.0.2", "10.0.0.2"}},
		"bad prefix":     {Routes: []Route{{Prefix: "junk", Via: "10.0.0.1"}}},
		"bad next hop":   {Routes: []Route{{Prefix: "10.0.0.0/8", Via: "junk"}}},
		"ipv6 prefix":    {Routes: []Route{{Prefix: "2001:db8::/32", Via: "10.0.0.1"}}},
		"ipv6 next hop":  {Routes: []Route{{Prefix: "10.0.0.0/8", Via: "2001:db8::1"}}},
		"duplicate route": {DNSServers: []string{"10.0.0.2"}, Routes: []Route{
			{Prefix: "10.0.0.0/8", Via: "10.0.0.1"},
			{Prefix: "10.0.0.0/8", Via: "10.0.0.1"},
		}},
	}
	for name, options := range cases {
		cfg := configForTest()
		set := options
		cfg.Pools[0].Options = &set
		if _, err := NewManager(cfg); err == nil {
			t.Fatalf("%s: expected rejection", name)
		}
	}
	v6 := configForTest()
	v6.Pools[2].Options = &Options{DNSServers: []string{"10.0.0.2"}}
	if _, err := NewManager(v6); err == nil {
		t.Fatal("ipv4 dns accepted on ipv6 pool")
	}
}

func TestPublishOptions(t *testing.T) {
	m, err := NewManager(configForTest())
	if err != nil {
		t.Fatal(err)
	}
	before, _ := m.Pool("default")
	if before.Options != nil {
		t.Fatalf("unexpected options: %#v", before.Options)
	}
	if err := m.PublishOptions(2, map[string]Options{"default": {DNSServers: []string{"10.0.0.2"}}}); err == nil {
		t.Fatal("expected non-advancing generation error")
	}
	if err := m.PublishOptions(3, map[string]Options{"missing": {DNSServers: []string{"10.0.0.2"}}}); err == nil {
		t.Fatal("expected unknown pool error")
	}
	if err := m.PublishOptions(3, map[string]Options{"default": {DNSServers: []string{"10.0.0.2"}, Routes: []Route{{Prefix: "0.0.0.0/0", Via: "10.0.0.1"}}}}); err != nil {
		t.Fatal(err)
	}
	if m.Generation() != 3 {
		t.Fatalf("generation=%d", m.Generation())
	}
	after, _ := m.Pool("default")
	if after.Options == nil || len(after.Options.DNSServers) != 1 || len(after.Options.Routes) != 1 {
		t.Fatalf("options=%#v", after.Options)
	}
	if before.Options != nil {
		t.Fatal("publish mutated a pool snapshot taken before it")
	}
	if err := m.PublishOptions(4, map[string]Options{"default": {DNSServers: []string{"junk"}}}); err == nil {
		t.Fatal("expected invalid options error")
	}
	if m.Generation() != 3 {
		t.Fatalf("failed publish moved generation to %d", m.Generation())
	}
	if err := m.PublishOptions(4, map[string]Options{"default": {}}); err != nil {
		t.Fatal(err)
	}
	cleared, _ := m.Pool("default")
	if cleared.Options != nil {
		t.Fatalf("empty publish did not disable options: %#v", cleared.Options)
	}
}
