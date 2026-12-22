package stateless

import (
	"context"
	"flag"
	"fmt"
	"io"

	"github.com/reasonr-lang/reasonr-engine/kind"
	"github.com/reasonr-lang/reasonr-engine/port"
	"github.com/reasonr-lang/reasonr-engine/port/registry"
)

// The commands of the stateless engine's main store: reasonrd timers retry
// and reasonrd dispatch retry.
func init() {
	registry.RegisterCommand("timers", timersCommand)
	registry.RegisterCommand("dispatch", dispatchCommand)
}

// reviver is a main store that keeps dead timers (they failed every
// attempt) and brings them back to work.
type reviver interface {
	Revive(ctx context.Context, tenant port.Tenant) (int64, error)
}

// timersCommand is reasonrd timers retry [--tenant t]: the dead timers of
// the main store go back to work.
func timersCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs, cfg, model := flags("timers retry", stderr)
	tenant := fs.String("tenant", "", "a data tenant; by default — all")
	if code := parse(fs, args, "timers retry — bring dead timers back to work", stderr); code != 0 {
		return code
	}
	t, code := open(ctx, "timers retry", *cfg, *model, stderr)
	if t == nil {
		return code
	}
	defer t.Close()
	r, ok := t.Store.(reviver)
	if !ok {
		fmt.Fprintln(stderr, "reasonrd: the main store does not keep dead timers")
		return 2
	}
	n, err := r.Revive(ctx, port.Tenant(*tenant))
	if err != nil {
		fmt.Fprintf(stderr, "reasonrd: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "dead timers brought back to work: %d\n", n)
	return 0
}

// dispatchCommand is reasonrd dispatch retry [--consumer c]: the dead
// letters of the main stores' effect streams are delivered again (after the
// recipient is fixed); the delivered ones are deleted.
func dispatchCommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs, cfg, model := flags("dispatch retry", stderr)
	consumer := fs.String("consumer", "", "the consumer (events, forget_log, projections:<store>); by default — all")
	if code := parse(fs, args, "dispatch retry — deliver dead letters again", stderr); code != 0 {
		return code
	}
	t, code := open(ctx, "dispatch retry", *cfg, *model, stderr)
	if t == nil {
		return code
	}
	defer t.Close()
	e, ok := t.Engine.(*engine)
	if !ok || len(e.streams) == 0 {
		fmt.Fprintln(stderr, "reasonrd: the configuration has no effect stream consumers (the stateless engine)")
		return 2
	}
	// Every main store's stream (compiler plan 0047, A8).
	total := 0
	for _, s := range e.streams {
		n, err := s.effects.Retry(s.coord)(ctx, *consumer)
		if err != nil {
			fmt.Fprintf(stderr, "reasonrd: %v\n", err)
			return 1
		}
		total += n
	}
	fmt.Fprintf(stdout, "dead letters delivered: %d\n", total)
	return 0
}

func flags(name string, stderr io.Writer) (*flag.FlagSet, *string, *string) {
	fs := flag.NewFlagSet("reasonrd "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg := fs.String("config", "", "the engine configuration engine.yaml")
	model := fs.String("model", "", "the model module directory")
	return fs, cfg, model
}

// parse checks the subcommand retry and parses the flags after it.
func parse(fs *flag.FlagSet, args []string, usage string, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "retry" {
		fmt.Fprintln(stderr, "reasonrd: "+usage)
		return 2
	}
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	return 0
}

// open opens the engine of the configuration as a tool process.
func open(ctx context.Context, name, cfg, model string, stderr io.Writer) (*kind.Tool, int) {
	if model == "" {
		fmt.Fprintln(stderr, "reasonrd: set --model <module directory>")
		return nil, 2
	}
	return kind.OpenTool(ctx, name, cfg, model, false, stderr)
}
