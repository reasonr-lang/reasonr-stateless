# ReasonR stateless engine

The stateless engine kind of the [ReasonR engine](https://github.com/reasonr-lang/reasonr-engine) (RFC §30–31), `engine: stateless` in `engine.yaml` — the default. Every instance runs commands with the host's kernel over the main store; the store keeps the state, the timers and the outbox, and leases in it share the work between the instances. The kind adds the roles `timers` and `dispatch` ([docs/roles.md](docs/roles.md)).

A binary gets the kind by linking the package, as `reasonrd` does:

```go
import _ "github.com/reasonr-lang/reasonr-stateless/src"
```

The transactions are the database's: every instance runs commands with a kernel over the main store. The kind sees the engine only through `kind.Host` (`reasonr-engine/kind`) and registers itself with `kind.RegisterKind`.

## Contracts

Imports of the engine: `kind`, `port` and `port/registry` (tests: `kind/kindtest`). The kind implements `kind.Kind` and `kind.KindTestRoles` and uses of `kind.Host` the kernel, the main store and its timers, `Effects`, `Coordinator`, `OnRequests`, `TimerTenants`. The kernel stays in the engine: other engine kinds run commands with it too.

## Layout

| Path | What is in it |
|---|---|
| `src/stateless.go` | The kind: `Open` builds a kernel over the main store (the executor, `Host.NewKernel`) and the effect stream of the main store (`Host.Effects`); the `timers` and `dispatch` roles |
| `src/commands.go` | `reasonrd timers retry` and `reasonrd dispatch retry`: the dead timers and dead letters of the main store |
| `docs` | The documentation |

## Documentation

- [Roles](docs/roles.md) and the commands `timers retry`, `dispatch retry`
- [Development and tests](docs/development.md)
