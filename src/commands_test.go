package stateless_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/reasonr-lang/reasonr-engine/kind"
	"github.com/reasonr-lang/reasonr-engine/kind/kindtest"
	_ "github.com/reasonr-lang/reasonr-engine/server" // reasonrd, whose commands the kind adds
	stateless "github.com/reasonr-lang/reasonr-stateless/src"
)

// reasonrd runs reasonrd with args: the code, stdout and stderr.
func reasonrd(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut kindtest.Buffer
	code := kindtest.Serve(t, context.Background(), args, &out, &errOut, nil)
	return code, out.String(), errOut.String()
}

// TestRetryCommands: reasonrd timers retry brings the main store's dead
// timers back to work, reasonrd dispatch retry delivers the dead letters
// of every main store's effect stream again; without retry, a model or a
// stream they are refused.
func TestRetryCommands(t *testing.T) {
	model := kindtest.ModelDir("timerprepare")
	dir := t.TempDir()
	write := func(name, yaml string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(yaml), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	cfg := write("engine.yaml", "stores:\n  main: { type: memory }\nstate: main\nevents: main\n")
	if code, out, errOut := reasonrd(t, "timers", "retry", "--config", cfg, "--model", model); code != 0 || !strings.Contains(out, "dead timers brought back to work: 0") {
		t.Fatalf("timers retry: %d %s %s", code, out, errOut)
	}
	if code, out, errOut := reasonrd(t, "timers", "retry", "--tenant", "default", "--config", cfg, "--model", model); code != 0 || !strings.Contains(out, "brought back") {
		t.Fatalf("timers retry of a tenant: %d %s %s", code, out, errOut)
	}
	if code, out, errOut := reasonrd(t, "dispatch", "retry", "--config", cfg, "--model", model); code != 0 || !strings.Contains(out, "dead letters delivered: 0") {
		t.Fatalf("dispatch retry: %d %s %s", code, out, errOut)
	}
	apart := write("apart.yaml", "stores:\n  main: { type: memory }\n  big: { type: memory }\nstate: main\nevents: main\nmain_stores: [big]\ntenants:\n  default: { main: big }\n")
	if code, out, errOut := reasonrd(t, "dispatch", "retry", "--consumer", "events", "--config", apart, "--model", model); code != 0 || !strings.Contains(out, "dead letters delivered: 0") {
		t.Fatalf("dispatch retry of two streams: %d %s %s", code, out, errOut)
	}
	for _, c := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"timers"}, 2, "timers retry — bring dead timers back"},
		{[]string{"dispatch", "again"}, 2, "dispatch retry — deliver dead letters again"},
		{[]string{"timers", "retry", "--config", cfg}, 2, "set --model"},
		{[]string{"timers", "retry", "--nope"}, 2, "nope"},
	} {
		code, _, errOut := reasonrd(t, c.args...)
		if code != c.code || !strings.Contains(errOut, c.want) {
			t.Errorf("reasonrd %v: %d %s", c.args, code, errOut)
		}
	}
}

// TestStreams: with tenants in main stores of their own the dispatch role
// runs each store's effect stream.
func TestStreams(t *testing.T) {
	m := kindtest.Machine(t)
	e := kindtest.Start(t, "engine: stateless\nstores:\n  main: { type: memory }\n  big: { type: memory }\nstate: main\nevents: main\nmain_stores: [big]\ntenants:\n  default: { main: big }\n", m)
	eng, err := stateless.Kind{}.Open(context.Background(), e.Host)
	if err != nil {
		t.Fatal(err)
	}
	var dispatch kind.Role
	for _, r := range eng.Roles() {
		if r.Name == "dispatch" {
			dispatch = r
		}
	}
	if dispatch.Run == nil {
		t.Fatal("no dispatch role")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- dispatch.Run(ctx) }()
	cancel()
	if err := <-done; err != nil && ctx.Err() == nil {
		t.Fatal(err)
	}
	kindtest.CompareHistories(t, kindtest.ExecutorHistory(t, kindtest.Start(t, "engine: stateless\n", m).Executor), kindtest.ExecutorHistory(t, e.Executor))
}
