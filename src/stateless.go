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
	"fmt"
	"sync"
	"time"

	"github.com/reasonr-lang/reasonr-engine/kind"
	"github.com/reasonr-lang/reasonr-engine/port"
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

// TimerWorkers is how many fired timers of a lease run at once by default
// (stateless.timer_workers): each is a unit of work with its commit, so
// one at a time the role fell behind the timers a load sets (the pilot's
// offers and reminders: ~50 a second on PostgreSQL).
const TimerWorkers = 16

// Open opens the engine on the host: the executor is a kernel over the main
// store (the host's configuration); the effect stream of each main store —
// state's, and the own stores of tenants placed apart (compiler plan 0047,
// A8), each by its own positions and coordinator — is built here.
func (Kind) Open(_ context.Context, h kind.Host) (kind.Engine, error) {
	e := &engine{h: h, interval: TimerInterval, workers: TimerWorkers}
	kc := h.KernelConfig()
	size, reads := "256MB", "cached"
	if n := h.Settings(); n != nil {
		if err := n.Only("timer_workers", "cache", "reads"); err != nil {
			return nil, fmt.Errorf("stateless: %w", err)
		}
		var err error
		if e.workers, err = n.Int("timer_workers", TimerWorkers); err != nil {
			return nil, fmt.Errorf("stateless: %w", err)
		}
		if e.workers < 1 {
			return nil, fmt.Errorf("stateless.timer_workers: at least 1")
		}
		if size, err = n.String("cache", size); err != nil {
			return nil, fmt.Errorf("stateless: %w", err)
		}
		if reads, err = n.String("reads", reads); err != nil {
			return nil, fmt.Errorf("stateless: %w", err)
		}
	}
	// The entity cache (compiler plan 0058): records by identifier from the
	// instance's memory while they have not changed; reads: linearizable
	// reads every one from the store.
	limit, err := kind.ParseSize(size)
	if err != nil {
		return nil, fmt.Errorf("stateless.cache: %w", err)
	}
	switch reads {
	case "cached":
		kc.Cache = kind.NewEntityCache(limit)
	case "linearizable":
	default:
		return nil, fmt.Errorf("stateless.reads: %q — cached or linearizable", reads)
	}
	k, err := h.NewKernel(kc)
	if err != nil {
		return nil, err
	}
	e.k = k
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
	workers  int // fired timers of a lease run at once
	lag      port.Gauge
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
	if e.lag == nil {
		e.lag = e.h.Gauge("reasonr_lag_seconds")
	}
	e.lag.Set(max(late, 0).Seconds(), "timers", "timers")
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
		// The lease's timers run e.workers at once; timers of one entity
		// that meet are a version conflict the kernel repeats.
		sem := make(chan struct{}, max(e.workers, 1))
		var wg sync.WaitGroup
		for i := range ts {
			late = max(late, now.Sub(ts[i].At.Add(-ts[i].Offset)))
			sem <- struct{}{}
			wg.Add(1)
			go func(t *kind.LeasedTimer) {
				defer func() { <-sem; wg.Done() }()
				if res, err := k.Fire(ctx, t); err == nil && res != nil {
					res.Release()
				}
			}(&ts[i])
		}
		wg.Wait()
		if len(ts) < timerBatch {
			return late
		}
	}
	return late
}
