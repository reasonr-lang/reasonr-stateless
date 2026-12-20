// Package stateless is the stateless engine kind (RFC §30–31): the
// transactions are the database's. Every instance runs commands with a
// kernel over the main store, which keeps the state, the timers and the
// outbox; leases in the store share the work between the instances. A binary gets it by linking this package
// (reasonrd does); `engine: stateless` in engine.yaml, the default.
//
// The kind adds two roles to the host's: timers runs the fired timers of
// the main store, dispatch runs its effect stream (asynchronous
// projections, the event store, the forget log, the ACL reactions of other
// bounded contexts, the external requests).
package stateless

import (
	"context"
	"errors"
	"time"

	"github.com/tycheg/reasonr-engine/kind"
	"github.com/tycheg/reasonr-engine/kind/obs"
	"github.com/tycheg/reasonr-engine/port"
)

func init() { kind.RegisterKind("stateless", Kind{}) }

// Kind is the stateless engine kind.
type Kind struct{}

var (
	_ kind.Kind          = Kind{}
	_ kind.KindTestRoles = Kind{}
)

// TimerInterval is how often the timers role looks for fired timers.
const TimerInterval = time.Second

// timerBatch is how many fired timers one lease takes.
const timerBatch = 100

// Open opens the engine on the host: the executor is a kernel over the main
// store (the host's configuration); the effect stream of each main store —
// state's, and the own stores of tenants placed apart (compiler plan 0047,
// A8), each by its own positions and coordinator — is built here.
func (Kind) Open(_ context.Context, h kind.Host) (kind.Engine, error) {
	k, err := h.NewKernel(h.KernelConfig())
	if err != nil {
		return nil, err
	}
	e := &engine{h: h, k: k, interval: TimerInterval}
	cfg := h.Config()
	for _, ms := range h.MainStores() {
		src, ok := ms.Store.(kind.EffectSource)
		if !ok {
			continue // a main store without an outbox: no effect stream
		}
		var consumers []kind.Consumer
		if cfg.Contexts != nil || len(cfg.ContextMain) > 0 || len(cfg.ContextStores) > 0 {
			// A process of some bounded contexts, or of contexts with stores
			// of their own or that move to one (compiler plan 0050): events
			// of other bounded contexts, or of another store, go to the ACL
			// reactions of its own (RFC §23.2).
			consumers = append(consumers, h.ACL(cfg.Contexts, h.Programs(), k.Deliver))
		}
		queue, _ := ms.Store.(kind.RequestQueue)
		effects, err := h.Effects(kind.EffectsConfig{State: ms.Store, Source: src, Catalog: h.Programs(), Consumers: consumers, Requests: queue, Logger: h.Log()})
		if err != nil {
			return nil, err
		}
		if effects.Wake != nil {
			h.OnRequests(effects.Wake)
		}
		e.streams = append(e.streams, stream{effects: effects, coord: ms.Coordinator})
	}
	return e, nil
}

// stream is a main store's effect stream and the coordinator of its cursors.
type stream struct {
	effects *kind.Effects
	coord   port.Coordinator
}

// TestRoles: the tests run the timers and the effect stream next to the engine.
func (Kind) TestRoles() []string { return []string{"timers", "dispatch"} }

type engine struct {
	h        kind.Host
	k        kind.Kernel
	streams  []stream
	interval time.Duration
	meter    *obs.Meter
}

func (e *engine) Executor() kind.Executor { return e.k }
func (e *engine) Close() error            { return nil }

func (e *engine) Roles() []kind.Role {
	roles := []kind.Role{{Name: "timers", Run: e.runTimers}}
	switch len(e.streams) {
	case 0:
	case 1:
		roles = append(roles, kind.Role{Name: "dispatch", Run: e.streams[0].effects.Run(e.streams[0].coord)})
	default:
		roles = append(roles, kind.Role{Name: "dispatch", Run: e.dispatch})
	}
	return roles
}

// dispatch runs every main store's effect stream; the first error stops
// the others.
func (e *engine) dispatch(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, len(e.streams))
	for _, s := range e.streams {
		run := s.effects.Run(s.coord)
		go func() { errs <- run(ctx) }()
	}
	var first error
	for range e.streams {
		if err := <-errs; err != nil && first == nil {
			first = err
			cancel()
		}
	}
	return first
}

// runTimers is the timers role: every interval it leases the fired timers
// and runs their commands.
func (e *engine) runTimers(ctx context.Context) error {
	if e.h.Timers() == nil {
		return errors.New("the timers role: the main store cannot keep timers")
	}
	tick := time.NewTicker(e.interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			e.fireDue(ctx)
		}
	}
}

// fireDue runs every timer that has fired by now, of the tenants the host
// gives (in test mode not the ephemeral ones: they live by virtual clocks);
// the kernel logs faults and postpones the timer.
func (e *engine) fireDue(ctx context.Context) {
	tenants, all := e.h.TimerTenants()
	var late time.Duration
	if all {
		late = e.fire(ctx, "")
	}
	for _, t := range tenants {
		late = max(late, e.fire(ctx, t))
	}
	if e.meter == nil {
		e.meter = obs.New(e.h.Metrics(), obs.Options{})
	}
	e.meter.Lag("timers", "timers", late)
}

// fire runs the fired timers of the tenant tenant ("" — of all) and
// returns how late the most overdue of them was.
func (e *engine) fire(ctx context.Context, tenant port.Tenant) (late time.Duration) {
	k := e.k
	for ctx.Err() == nil {
		now := k.Clock().Now(tenant)
		ts, err := e.h.Timers().Lease(ctx, port.LeaseRequest{Tenant: tenant, Now: now, Limit: timerBatch, TTL: kind.TimerLease})
		if err != nil {
			e.h.Log().Error("timers not selected", "error", err)
			return late
		}
		for i := range ts {
			late = max(late, now.Sub(ts[i].At.Add(-ts[i].Offset)))
			if res, err := k.Fire(ctx, &ts[i]); err == nil && res != nil {
				res.Release()
			}
		}
		if len(ts) < timerBatch {
			return late
		}
	}
	return late
}
