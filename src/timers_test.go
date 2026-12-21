package stateless

import (
	"context"
	"testing"
	"time"

	reasonr "github.com/reasonr-lang/reasonr-compiler"
	"github.com/reasonr-lang/reasonr-engine/kind"
	"github.com/reasonr-lang/reasonr-engine/kind/kindtest"
	"github.com/reasonr-lang/reasonr-engine/port"
)

// TestTimers: fireDue runs the timers that have fired by the kernel clock
// and leaves the later ones; the main store holds what is left.
func TestTimers(t *testing.T) {
	m := kindtest.Machine(t)
	e := kindtest.Start(t, "engine: stateless\n", m)
	s := m.Schema()
	box := s.Lookup("Box")
	ctx := context.Background()
	call := func(id reasonr.Value, cmd string, args ...reasonr.Value) {
		t.Helper()
		a := reasonr.NewArena()
		res, err := e.Executor.Command(ctx, &kind.CommandRequest{Tenant: port.DefaultTenant, Call: reasonr.CommandCall{
			Entity: box.Ref, ID: id, Command: box.Method(cmd).Ref, Arena: a, Args: a.Record(0, args...),
			Caller: reasonr.Caller{Kind: reasonr.CallerUser, Roles: []string{"admin"}},
		}})
		if err != nil || len(res.Errors) > 0 {
			t.Fatalf("%s: %v %v", cmd, err, res)
		}
		res.Release()
	}
	k := e.Executor.(kind.Kernel)
	soon, _ := k.NewID(ctx, port.DefaultTenant, box.Ref)
	later, _ := k.NewID(ctx, port.DefaultTenant, box.Ref)
	for _, b := range []reasonr.Value{soon, later} {
		call(b, "Put", reasonr.Enum(s.Lookup("Kind").Ref, 0), reasonr.Int(1), reasonr.None)
	}
	call(soon, "Arm", reasonr.Duration(time.Millisecond))
	call(later, "Arm", reasonr.Duration(time.Hour))
	time.Sleep(20 * time.Millisecond)

	// The timers of the running engine's kernel: an engine opened on its host.
	eng := &engine{h: e.Host, k: k, interval: TimerInterval}
	eng.fireDue(ctx)
	// What is left: only the later timer (leasing it as if two hours passed).
	left, err := e.Host.Timers().Lease(ctx, port.LeaseRequest{Tenant: port.DefaultTenant,
		Now: k.Clock().Now(port.DefaultTenant).Add(2 * time.Hour), Limit: 10, TTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 1 || left[0].EntityID.UUID() != later.UUID() {
		t.Fatalf("timers left: %+v", left)
	}
}
