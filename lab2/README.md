# Lab 2: Raft (built on top of Lab 1)

Lab 2 keeps **all Lab 1 files unchanged** and adds a `raft/` package that
implements the Raft consensus algorithm on top of the Lab 1 RPC layer.

## Folder structure

```
lab2/
├── go.mod                  (from Lab 1, module name stays "lab1")
├── cmd/ping/main.go        (from Lab 1, unchanged)
├── rpc/
│   ├── rpc.go              (from Lab 1, unchanged)
│   ├── rpc_test.go         (from Lab 1, unchanged)
│   └── rpc_extra_test.go   (from Lab 1, unchanged)
├── raft/
│   ├── raft.go             NEW: Raft implementation
│   └── raft_test.go        NEW: 3A / 3B tests
├── README.md               this summary
└── team.txt                team members
```

The module name is still `lab1` because the code imports `lab1/rpc`.

## What was done

- Each Raft peer starts its own `rpc.Server` (Lab 1) and talks to the other
  peers only through `rpc.Client.Call`. Arguments and results travel as JSON, and
  `LogEntry` has a custom `UnmarshalJSON` so integer commands stay `int`
  (commands are stored as `any`, not assumed to be ints).
- **Leader election:** follower, candidate and leader roles; randomized election
  timeout (300-500 ms); `RequestVote` with the log up-to-date check; one vote per
  term; a higher term always turns the peer into a follower.
- **Heartbeats:** the leader sends `AppendEntries` every 110 ms (below the limit
  of 10 per second).
- **Log replication:** `Start(command)` appends to the leader's log and
  replicates it with `AppendEntries`. Followers reject inconsistent entries and
  repair conflicts; the leader backs `nextIndex` up using `ConflictTerm` and
  `ConflictIndex`.
- **Commit rule:** `commitIndex` advances only when a majority has the entry and
  the entry belongs to the leader's current term.
- **Applying entries:** a separate applier goroutine sends committed entries to
  `applyCh` in order and exactly once, without holding the lock while sending.
- Persistence, snapshots, log compaction and membership changes are out of scope.
  `UseSnapshot` / `Snapshot` in `ApplyMsg` are ignored.

## Tests (`raft/raft_test.go`)

The tests connect the peers through TCP proxies that can disconnect a peer, drop
or delay messages, and count RPCs.

- **3A:** `TestInitialElection3A`, `TestReElection3A`, `TestHeartbeatRate3A`
- **3B:** `TestBasicAgree3B`, `TestNonIntCommands3B`, `TestFailAgree3B`,
  `TestFailNoAgree3B`, `TestRejoin3B`, `TestConcurrentStarts3B`,
  `TestUnreliableAgree3B`, `TestCount3B`

## Commands

Run all of them from the project root (the folder that contains `go.mod`).

```
go test ./...                 # all tests (Lab 1 + Lab 2)
go test -run 3A ./raft        # checkpoint: leader election and heartbeats
go test -run 3B ./raft        # final: log replication
go test -race ./...           # race detector
go test -v -run 3B ./raft     # verbose output
go run ./cmd/ping             # Lab 1 demo (prints Pong1 .. Pong4)
```

On Windows, `-race` needs a C compiler (gcc) installed.
