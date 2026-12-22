package stateless_test

import (
	"context"
	"testing"

	"github.com/reasonr-lang/reasonr-engine/kind"
	"github.com/reasonr-lang/reasonr-engine/kind/kindtest"
	stateless "github.com/reasonr-lang/reasonr-stateless/src"
)

// TestKind: linking the package registers the stateless kind, the default
// of engine.yaml: an engine.yaml without engine: runs on it.
func TestKind(t *testing.T) {
	e := kindtest.Start(t, "", kindtest.Machine(t))
	if _, ok := e.Executor.(kind.Kernel); !ok {
		t.Fatalf("the executor of the default kind is %T", e.Executor)
	}
}

// TestCommands: the engine runs commands with the host's kernel; two
// engines give the same history.
func TestCommands(t *testing.T) {
	m := kindtest.Machine(t)
	e := kindtest.Start(t, "engine: stateless\n", m)
	got := kindtest.ExecutorHistory(t, e.Executor)
	if len(got) == 0 {
		t.Fatal("no history")
	}
	kindtest.CompareHistories(t, got, kindtest.ExecutorHistory(t, kindtest.Start(t, "engine: stateless\n", m).Executor))
}

// TestRoles: the engine is a kernel over the main store with the timers role and the
// effect stream of the main store in the dispatch role.
func TestRoles(t *testing.T) {
	m := kindtest.Machine(t)
	e := kindtest.Start(t, "engine: stateless\n", m)
	roles := map[string]bool{}
	eng, err := stateless.Kind{}.Open(context.Background(), e.Host)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range eng.Roles() {
		roles[r.Name] = true
	}
	if !roles["timers"] || !roles["dispatch"] || eng.Executor() == nil {
		t.Fatalf("roles %v", roles)
	}
}
