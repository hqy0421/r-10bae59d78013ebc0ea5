package leases

import (
	"testing"
	"time"
)

func makeOffer(t *testing.T) (*Store, Lease, time.Time) {
	t.Helper()
	s := NewStore()
	now := time.Unix(1000, 0).UTC()
	o, err := s.BuildOffer("4:a:eth0", "a", "eth0", "ipv4", "p", "10.0.0.10", 1, 7, RelayBinding{}, now, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(o); err != nil {
		t.Fatal(err)
	}
	return s, o, now
}
func TestOfferActivateReplacesIndex(t *testing.T) {
	s, o, now := makeOffer(t)
	a, err := Activate(o, o.OfferToken, 7, now.Add(time.Second), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(a); err != nil {
		t.Fatal(err)
	}
	got, ok := s.ByIdentity(o.Identity)
	if !ok || got.ID != a.ID || got.State != Active {
		t.Fatalf("got %#v", got)
	}
	if _, ok := s.ByOfferToken(o.OfferToken); ok {
		t.Fatal("offer token still indexed")
	}
	if err := s.CheckInvariants(now.Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
}
func TestWrongTransactionCannotActivate(t *testing.T) {
	_, o, now := makeOffer(t)
	if _, err := Activate(o, o.OfferToken, 8, now, time.Hour); err == nil {
		t.Fatal("expected transaction rejection")
	}
}
func TestResourceConflict(t *testing.T) {
	s, o, now := makeOffer(t)
	other := o
	other.ID = "other"
	other.Identity = "4:b:eth0"
	other.ClientID = "b"
	other.OfferToken = "different"
	other.UpdatedAt = now.Add(time.Second)
	if err := s.Apply(other); err == nil {
		t.Fatal("expected resource conflict")
	}
}
func TestRenewAndTerminal(t *testing.T) {
	s, o, now := makeOffer(t)
	a, _ := Activate(o, o.OfferToken, 7, now.Add(time.Second), time.Hour)
	if err := s.Apply(a); err != nil {
		t.Fatal(err)
	}
	r, err := RenewLease(a, now.Add(20*time.Minute), 2*time.Hour, "renew", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(r); err != nil {
		t.Fatal(err)
	}
	done, err := Terminal(r, Released, now.Add(21*time.Minute), "release")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(done); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.ByIdentity(o.Identity); ok {
		t.Fatal("terminal lease remained indexed")
	}
}
func TestRestoreRejectsConflictingSnapshot(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	a := Lease{ID: "a", Generation: 1, Identity: "4:a:x", ClientID: "a", Family: "ipv4", PoolID: "p", PoolGeneration: 1, Resource: "10.0.0.1", State: Active, AcquiredAt: now, T1At: now.Add(time.Minute), T2At: now.Add(2 * time.Minute), ExpiresAt: now.Add(3 * time.Minute), UpdatedAt: now}
	b := a
	b.ID = "b"
	b.Identity = "4:b:x"
	b.ClientID = "b"
	s := NewStore()
	if err := s.Restore(Snapshot{Leases: []Lease{a, b}}); err == nil {
		t.Fatal("expected conflict")
	}
}
func TestRenewLeaseOptionsUpdate(t *testing.T) {
	_, o, now := makeOffer(t)
	o.Options = &Options{DNSServers: []string{"10.0.0.2"}, Routes: []Route{{Prefix: "0.0.0.0/0", Via: "10.0.0.1"}}}
	a, err := Activate(o, o.OfferToken, 7, now.Add(time.Second), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !a.Options.Equal(o.Options) {
		t.Fatalf("activation dropped offer options: %#v", a.Options)
	}
	kept, err := RenewLease(a, now.Add(time.Minute), time.Hour, "renew", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !kept.Options.Equal(a.Options) || kept.PoolGeneration != 1 {
		t.Fatalf("plain renewal changed options: %#v generation=%d", kept.Options, kept.PoolGeneration)
	}
	moved, err := RenewLease(a, now.Add(time.Minute), time.Hour, "renew", &OptionsUpdate{Options: &Options{DNSServers: []string{"10.0.0.9"}}, PoolGeneration: 2})
	if err != nil {
		t.Fatal(err)
	}
	if moved.Options == nil || len(moved.Options.DNSServers) != 1 || moved.Options.DNSServers[0] != "10.0.0.9" || len(moved.Options.Routes) != 0 {
		t.Fatalf("update options=%#v", moved.Options)
	}
	if moved.PoolGeneration != 2 {
		t.Fatalf("update generation=%d", moved.PoolGeneration)
	}
	if !moved.ExpiresAt.Equal(kept.ExpiresAt) {
		t.Fatal("options update changed lease timing")
	}
}
func TestValidateRejectsMalformedOptions(t *testing.T) {
	_, o, _ := makeOffer(t)
	badDNS := o
	badDNS.Options = &Options{DNSServers: []string{"junk"}}
	if err := badDNS.Validate(); err == nil {
		t.Fatal("expected dns validation error")
	}
	badRoute := o
	badRoute.Options = &Options{Routes: []Route{{Prefix: "10.0.0.0/8", Via: "junk"}}}
	if err := badRoute.Validate(); err == nil {
		t.Fatal("expected route validation error")
	}
}
func TestAuditHistoryOptionsDrift(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	base := Lease{Generation: 1, Identity: "4:a:x", ClientID: "a", Family: "ipv4", PoolID: "p", PoolGeneration: 1, Resource: "10.0.0.1", State: Active, AcquiredAt: now, T1At: now.Add(time.Minute), T2At: now.Add(2 * time.Minute), ExpiresAt: now.Add(3 * time.Minute), UpdatedAt: now, Options: &Options{DNSServers: []string{"10.0.0.2"}}}
	base.ID = LeaseID(base.Identity, base.PoolID, base.Resource, base.Generation)
	drift := base
	drift.Generation = 2
	drift.ID = LeaseID(drift.Identity, drift.PoolID, drift.Resource, drift.Generation)
	drift.PreviousID = base.ID
	drift.UpdatedAt = now.Add(time.Minute)
	drift.Options = &Options{DNSServers: []string{"10.0.0.9"}}
	report, err := AuditHistory([]Transition{{Sequence: 1, Lease: base}, {Sequence: 2, Lease: drift}})
	if err == nil {
		t.Fatal("expected options-drift report")
	}
	found := false
	for _, issue := range report.Issues {
		if issue.Kind == "options-drift" {
			found = true
		}
	}
	if !found {
		t.Fatalf("issues=%v", report.Issues)
	}
	moved := drift
	moved.PoolGeneration = 2
	if _, err := AuditHistory([]Transition{{Sequence: 1, Lease: base}, {Sequence: 2, Lease: moved}}); err != nil {
		t.Fatalf("generation move should make options change legal: %v", err)
	}
}
