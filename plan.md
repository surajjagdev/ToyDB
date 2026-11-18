# ToyDB — Complete Handoff Document

This file is a self-contained context handoff for an AI coding agent (DeepSeek)
continuing work on ToyDB. It contains:
- Current state of the codebase (what exists, what works)
- Architecture reference (how the layers fit together)
- How to work with the code (testing, style, conventions)
- Detailed plans for every remaining phase

The agent must also be given the complete source tree. This document assumes
the agent can read every `.go` file and every `_test.go` file in the repository.

---

# PART 1 — Repository state (end of Phase 3)

## What the database is

ToyDB is a from-scratch, Postgres-flavored relational storage engine written in
Go. It implements MVCC (Multi-Version Concurrency Control) with snapshot
isolation, WAL-based durability, fuzzy checkpointing, and background vacuum.
It currently has no SQL layer (that's Phase 5), so it is used via a Go API.

The goal of the project is education: to understand every layer of a database
by building it from primitives, not by wrapping an existing library.

## Package layout
toy-db/
cmd/toydb/main.go — placeholder; becomes server in Phase 5.8
internal/
common/ — IDs (RelationID, BlockID, SlotIndex,
TransactionID, CommandID, FrameIndex),
PageSize (8 KB), ByteOrder (LittleEndian),
RecordId, RowId
catalog/ — Schema, Column, types.SchemaType
clog/ — Commit log. 2 bits/xid, persistent file,
page cache. Manager type.
control/ — Master record file (48 bytes, CRC,
atomic write: tmp+fsync+rename+fsync-dir)
checkpoint/ — Fuzzy checkpoint manager (background loop)
db/ — Assembly layer. Open/Close, wires every
subsystem. Only entry point above storage.
lock/ — Row lock manager (implemented, not wired
into TM yet). Has LockMode (Shared,
Exclusive), Acquire, Release,
ReleaseAll. Currently Transaction.LockRow
is a no-op.
recovery/ — Analyze (WAL scan), Redo, Undo, Driver
(Recover). Reads control file, uses
checkpoint if present.
transaction/ — Snapshot (XMin, XMax, InProgress[],
IsVisible), Transaction, TransactionManager
(Begin/Commit/Abort, xid alloc, CLOG write)
vacuum/ — Vacuumer (background loop, bloat threshold,
rate limit)
wal/ — Record codec (32-byte header, CRC32C),
Writer goroutine (group commit), segment
rotation, recovery scan (recoverFromDisk),
Iterator, ReadAt, TruncateBefore
access/ — TableHeap (MVCC CRUD), FSM (free space map),
HeapApplier (recovery redo/undo), to-be
Index, IndexScan
storage/
buffer/ — BufferPool, Frame (recLSN tracking),
DirtyPageTable, per-partition latches
disk/ — VFDCache (fd pool, refcount, LRU), VFDEntry,
DirectManager (page I/O)
page/ — Page base (slotted, 8 KB), checksum
heap/ — HeapPage, TupleHeader, ItemId (4-bit flags),
Build/Install, Delete, replay primitives
fsm/ — FSMPage (tree of bytes, free space search)
types/ — Value interface: Int, BigInt, Text, Float8,
Bool, Null, Timestamp, Date, Oid

text

## Storage substrate (Phase 0-1) — COMPLETE

**`storage/page`** — 8 KB slotted page. Base header (16 bytes) at offset 0.
Lower/upper pointers. Slot array grows from lower, tuple data from upper.
Checksum: CRC32C Castagnoli over the whole page with the checksum field zeroed.

**`storage/page/heap`** — Heap page extends base page. Per-slot ItemId is a
4-byte packed uint32:
bits 0-12 size (13 bits, max 8191)
bits 13-18 flags (6 bits, values 0-63)
bits 19-31 offset (13 bits, max 8191)

text
Use `packItemId(offset, flags, size)` and `UnpackItemId(v) (offset, flags, size)`.
ItemIdFlag constants: `ItemIdFlagUnused = 1`, `ItemIdFlagNormal = 2`,
`ItemIdFlagRedirect = 4`, `ItemIdFlagDeleted = 8`.

Tuple header (23 bytes minimum, padded to hoff which is 8-aligned):
offset 0 4 xmin creating txid
offset 4 4 xmax deleting txid (0 = live)
offset 8 4 cid command id
offset 12 6 ctid self-location (blockID uint32, slot uint16)
offset 18 2 infomask2
offset 20 2 infomask
offset 22 1 hoff offset where user data begins

text

Key methods: `BuildTupleBytes`, `InstallTuple`, `CanDeleteTuple`, `DeleteTuple`,
`NextSlot`, `NextSlotIdx`, `VacuumTuple`, `ReplayInsert`, `ReplayDelete`,
`ReplayRemoveTuple`, `ReplayRestoreTuple`, `GetTupleHeader`, `DoesTupleInSlotExist`,
`GetTupleWithSlot`, `GetNumSlots`, `GetFreeSpace`.

**`storage/page/fsm`** — Free space map, one byte per heap page, tree of bytes
for O(log N) search of a page with enough room. `FSMPage`.

**`storage/disk`** — `VFDCache` (max open fds, LRU eviction of OS fd, refcount).
`VFDEntry` holds the `*os.File`, path, flags, refcount. I/O methods:
`ReadAt`, `WriteAt`, `Sync`, `Truncate`, `Stat`. `DirectManager` handles page I/O:
`AllocateBlock`, `ReadPage`, `WritePage`, `GetPageCount`, `SyncPage`, `Shutdown`.

## Durability (Phase 1) — COMPLETE

**`wal`** — 32-byte record header:
offset 0 4 TotalLen header + payload
offset 4 8 LSN (segNo << 32) | offset
offset 12 8 PrevLSN previous record of same tx (undo chain)
offset 20 4 TxID
offset 24 1 Type
offset 25 1 Flags bit 0 = has-before, bit 1 = has-after
offset 26 2 Reserved
offset 28 4 CRC32C over [0,28) with CRC field zeroed, plus payload
offset 32 .. payload

text

Record types (in order): RecBegin, RecCommit, RecAbort, RecInsert, RecUpdate,
RecDelete, RecFPW, RecCheckpoint, RecClear. **Reserved 100+ for B-tree records**
(RecBTreeInsert, RecBTreeDelete, RecBTreeSplit, RecBTreeMerge,
RecBTreeRedistribute — these are Phase 4 additions).

Writer goroutine batches Append calls. Config: `BatchWait=2ms`, `MaxBatch=64KB`,
`SegmentSize=16MB`. Methods: `Append`, `Sync`, `FlushUpTo`, `LastLSN`,
`LastDurableLSN`, `ReadAt`, `IterateFrom`, `TruncateBefore`, `Close`.

Recovery scan (`recoverFromDisk`) walks all segments, validates CRCs, truncates
torn tail.

**`buffer`** — `Frame` holds a `*Page`, pin count, `dirty` flag, `recLSN` (LSN
of first WAL record that dirtied the frame since last flush, kept as minimum),
and latches. `BufferPool` has N partitions, each with M frames, clock-sweep
eviction.

Critical methods:
- `GetPage(tag) (*Frame, error, fromCache bool)` — pins the frame.
- `AllocatePage(tag) (*Frame, error)` — allocates a fresh zeroed frame.
- `Unpin(frame)`, `frame.Pin()`, `frame.WLatch()`, `frame.WUnlatch()`,
  `frame.RLatch()`, `frame.RUnlatch()`.
- `MarkDirty(frame)` and `MarkDirtyWithLSN(frame, lsn)`.
- `FlushPage(tag)`, `FlushAllPages()`.
- `DirtyPageTable() []DirtyPageEntry` — snapshot of dirty frames + recLSN.
- `Shutdown()`.

**Write-ahead rule** is enforced in `writePageOut`: before writing the page to
disk, `bp.FlushUpTo(page.PageLSN())` is called. If that fails, the page is not
written.

**`BufferPool.GetDiskManager() (disk.DiskManager, error)`** — accessor for the
underlying manager.

## Transactions and MVCC (Phase 2-3) — COMPLETE

**`clog`** — 2 bits per xid, 4 xids per byte, 8KB pages. Persistent file
`<dir>/clog`. In-memory page cache. Writes lazily flushed. Methods:
`Open(vfd, dir)`, `GetStatus(xid)`, `SetStatus(xid, status)`,
`IsCommitted(xid)`, `Flush()`, `Close()`. Status values: `InProgress=0`,
`Committed=1`, `Aborted=2`, `SubCommitted=3`.

**`transaction`** — Key types and methods:

```go
type State uint8
const (
    Active State = iota + 1
    Committing
    Committed
    Aborting
    Aborted
)

type Snapshot struct {
    XMin common.TransactionID
    XMax common.TransactionID
    InProgress []common.TransactionID  // sorted
}

func (s *Snapshot) IsVisible(
    xmin, xmax common.TransactionID,
    cid common.CommandID,
    currentTxID common.TransactionID,
    currentCID common.CommandID,
    isoLevel IsolationLevel,
    tm *TransactionManager,
) bool

func (s *Snapshot) committedInSnapshot(txid) bool
func (s *Snapshot) InProgressContains(txid) bool

type Transaction struct {
    Id common.TransactionID
    State State
    IsolationLevel IsolationLevel  // ReadCommitted, SnapshotIsolation
    Snapshot Snapshot
    LastLSN wal.LSN
    FirstLSN wal.LSN
    // manager, mu, commandID, ctx, done chan struct{} (all unexported)
}

func (tx *Transaction) Log(rec *wal.Record) (wal.LSN, error)
func (tx *Transaction) NextCommandID() common.CommandID
func (tx *Transaction) CurrentCommandID() common.CommandID
func (tx *Transaction) LockRow(row common.RowId, mode lock.LockMode) error  // no-op
func (tx *Transaction) HoldsLock(row common.RowId) bool  // returns false

type TransactionManager struct { /* ... */ }

func NewManager(w *wal.WAL, c *clog.Manager) *TransactionManager
func (m *TransactionManager) Begin(ctx, opts BeginOptions) (*Transaction, error)
func (m *TransactionManager) Commit(tx *Transaction) error
func (m *TransactionManager) Abort(tx *Transaction, applier UndoApplier) error
func (m *TransactionManager) IsInProgress(txid) bool
func (m *TransactionManager) IsCommitted(xid) (bool, error)
func (m *TransactionManager) GetTxnState(xid) State
func (m *TransactionManager) ActiveTxIDs() []common.TransactionID
func (m *TransactionManager) NextTxID() common.TransactionID
func (m *TransactionManager) OldestActiveSnapshot() common.TransactionID
func (m *TransactionManager) WaitForTxn(ctx, targetXid) error
func (m *TransactionManager) RecordState(xid, state) error  // recovery-facing
func (m *TransactionManager) ResetForRecovery(nextTxID)
Special xids: InvalidXID=0, BootstrapXID=1, FrozenXID=2. All three are
treated as "always committed" by IsCommitted and GetTxnState.

OldestActiveSnapshot returns min(tx.Snapshot.XMin) across all active
transactions, or m.nextTxID if none active. This is the boundary for vacuum:
any tuple with xmax < oldestXmin (committed) is invisible to all future
snapshots.

access — TableHeap implements MVCC CRUD on heap pages.

go
type TableHeap struct {
    bp *buffer.BufferPool
    fsm *FSM
    rel common.RelationID
    fork common.ForkID  // always ForkMain for the heap itself
    tm *transaction.TransactionManager
    wal *wal.WAL
    // unexported: extendMu, liveTuples atomic.Uint64, deadTuples atomic.Uint64
}

func NewTableHeap(bp, fsm, rel, tm, w) *TableHeap
func (th *TableHeap) InsertTuple(tx, tuple, schema) (common.RecordId, error)
func (th *TableHeap) GetTuple(tx, rid, schema) (*Tuple, error)
func (th *TableHeap) MarkTupleAsDeleted(tx, rid) error
func (th *TableHeap) UpdateTuple(tx, rid, newTuple, schema) (common.RecordId, error)
func (th *TableHeap) SelectForUpdate(tx, rid, schema) (*Tuple, error)
func (th *TableHeap) SelectForShare(tx, rid, schema) (*Tuple, error)
func (th *TableHeap) Iterator(tx, schema) *TableIterator
func (th *TableHeap) LiveTupleCount() uint64
func (th *TableHeap) DeadTupleCount() uint64
func (th *TableHeap) TupleCounts() (live, dead uint64)
func (th *TableHeap) VacuumPage(blockID, oldestXmin) (removed int, reclaimed []RowId, modified bool, err error)
func (th *TableHeap) VacuumRelation(oldestXmin) (VacuumStats, error)

type VacuumStats struct {
    PagesScanned, TuplesRemoved, PagesModified int
    ReclaimedRIDs []common.RowId  // NEEDS TO CHANGE: see Phase 4 pre-work
}
TableHeap.InsertTuple writes a full-page image (RecFPW) when allocating a new
block, then a RecInsert for the tuple. Page LSN is set after each record.
MarkTupleAsDeleted writes a RecDelete with the full before-image.

access.HeapApplier — implements recovery's RedoApplier and
UndoApplier. Routes WAL records to the correct TableHeap by relation ID.

vacuum — Vacuumer runs background loops. Bloat threshold: 20% dead
ratio and 100 min dead count. Rate limit: 100 pages/sec.

go
type Vacuumer struct { /* ... */ }

func New(opts Options, tm *transaction.TransactionManager, heaps map[common.RelationID]*access.TableHeap) *Vacuumer
func (v *Vacuumer) Start()
func (v *Vacuumer) Stop()
func (v *Vacuumer) Take(ctx) error
func (v *Vacuumer) LastStats() Stats

type Options struct {
    Interval time.Duration         // default 60s
    DeadRatio float64              // default 0.20
    DeadTupleMin uint64            // default 100
    PagesPerSecond int             // default 100
    LogProgress bool
    tickInterval time.Duration     // unexported, for tests
}
Vacuumer.take snapshots OldestActiveSnapshot, then for each relation:
checks bloat, calls VacuumRelation, applies rate limit.

Recovery and checkpointing (Phase 1) — COMPLETE

control — 48-byte master record file <dir>/control:

text
offset 0  4  Magic        0xCAFEBABE
offset 4  4  Version      1
offset 8  8  RedoLSN
offset 16 8  CheckpointLSN
offset 24 8  NextTxID
offset 32 4  Reserved
offset 36 4  CRC32C
offset 40 8  Reserved
Atomic write: tmp file + fsync + rename + fsync-dir. Methods:
Read(vfd, dir), Write(vfd, dir, rec), Remove(vfd, dir). Errors:
ErrNotFound, ErrCorrupt.

checkpoint — Background manager writes RecCheckpoint records.

go
type Manager struct { /* ... */ }
func New(opts Options, w *wal.WAL, tm *transaction.TransactionManager, bp *buffer.BufferPool) *Manager
func (m *Manager) Start()
func (m *Manager) Stop()
func (m *Manager) Take(ctx) error
func (m *Manager) LastCheckpointLSN() wal.LSN

type Options struct {
    Dir string
    VFD *disk.VFDCache
    Interval time.Duration         // default 5 min
    WALSizeThreshold int64         // default 1 GiB
    LogProgress bool
    tickInterval time.Duration     // unexported, for tests
}
take() sequence: snapshot ActiveTxIDs + DPT → compute RedoLSN →
append RecCheckpoint → flush record → flush listed pages → write control file →
truncate WAL.

recovery — Driver orchestrates Analyze → Redo → Undo → populate CLOG →
reset TM.

go
type Deps struct {
    WAL *wal.WAL
    TM *transaction.TransactionManager
    CLOG *clog.Manager
    Apply RecoveryApplier  // implements RedoApplier and UndoApplier
}

type Options struct {
    LogProgress bool
    ControlDir string
    VFD *disk.VFDCache
}

type RecoveryResult struct {
    Analysis *AnalysisResult
    RedoStats RedoStats
    UndoStats UndoStats
    CLOGUpdates int
    NextTxID common.TransactionID
    Duration time.Duration
    UsedCheckpoint bool
}

func Recover(deps Deps, opts Options) (*RecoveryResult, error)
Analyze scans WAL from byte 0 or from last checkpoint's RedoLSN. Builds
TxTable (txid → TxEntry{Status, FirstLSN, LastLSN, CommitLSN, AbortLSN}),
DirtyPages (RowId → recLSN). Returns Losers (txns still active at end of
log), MaxTxID, MaxLSN, RedoStart.

Redo replays every page-modifying record from RedoStart to MaxLSN via
the applier. The applier's ApplyAfterImage checks page.PageLSN() >= rec.LSN
before applying — this is idempotence.

Undo walks each loser's prevLSN chain backward, calling
ApplyBeforeImage for records with FlagHasBefore, and writes a CLR after
each undo.

DB assembly (Phase 3) — COMPLETE

db — The public API.

go
type Options struct {
    Dir string
    SegmentSize uint32
    Fsync bool
    CheckpointInterval time.Duration
    WALSizeThreshold int64
    LogProgress bool
}

type DB struct { /* ... */ }

func Open(ctx, opts) (*DB, error)
func (d *DB) Close(ctx) error

// Accessors
func (d *DB) WAL() *wal.WAL
func (d *DB) BufferPool() *buffer.BufferPool
func (d *DB) CLOG() *clog.Manager
func (d *DB) TM() *transaction.TransactionManager
func (d *DB) VFD() *disk.VFDCache
func (d *DB) Dir() string
func (d *DB) Heaps() map[common.RelationID]*access.TableHeap
func (d *DB) Heap(rel) *access.TableHeap
func (d *DB) Applier() *access.HeapApplier
func (d *DB) RecoveryResult() *recovery.RecoveryResult
func (d *DB) CheckpointManager() *checkpoint.Manager
func (d *DB) Vacuumer() *vacuum.Vacuumer   // NEEDS TO BE ADDED
Open sequence: open VFD → disk manager → WAL → CLOG → buffer pool → TM →
create TableHeap for relation 1 → build HeapApplier → run recovery → register
heaps → construct checkpoint manager + start → construct vacuumer + start
(vacuum wiring is PENDING — see below).

Close sequence: stop vacuumer → stop checkpoint manager → final checkpoint →
buffer pool shutdown → CLOG close → WAL close → VFD close all.

Test suite

Every package has _test.go files. The most important:

internal/wal/*_test.go — record codec round-trips, CRC detection,
segment rotation, recovery scan, group commit, concurrent appenders.
internal/storage/buffer/*_test.go — hit/miss, eviction, write-ahead
rule enforcement, dirty page table.
internal/storage/page/heap/*_test.go — insert, delete, replay primitives,
slot management, ItemId round-trip.
internal/transaction/*_test.go — snapshot visibility (all cases), Begin/
Commit/Abort, OldestActiveSnapshot (including stale-long-run case), IsCommitted,
WaitForTxn, RecordState, ResetForRecovery.
internal/access/*_test.go — insert/read/update/delete, MVCC visibility,
concurrent inserts/deletes, iterator, WAL integration, HOT-ready items.
internal/clog/*_test.go — status round-trip, persistence, CRC detection.
internal/control/*_test.go — atomic write, CRC validation, not-found.
internal/checkpoint/*_test.go — Take, background loop, truncation,
idempotence, concurrent Take.
internal/recovery/*_test.go — Analyze, Redo, Undo, mixed transactions,
idempotence, empty WAL, corrupt control fallback.
internal/vacuum/*_test.go — bloat threshold, reclaim superseded versions,
respect oldest snapshot, background loop.
internal/db/*_test.go — TestCrashRecovery (subprocess SIGKILL),
TestDBOpenWriteCheckpointClose, TestDBBackgroundCheckpoint,
TestDBRepeatedOpenClose.
The subprocess crash test (TestCrashRecovery) is the durability proof. It
spawns a child process (same test binary with TOYDB_CRASH_CHILD=1), has the
child write transactions with Fsync: true, SIGKILLs the child mid-workload,
reopens on the parent, runs recovery, and verifies:

Every committed row is present.
Every uncommitted row is gone.
The transaction table shows 10+ committed, 3 aborted, 0 losers.
Known gaps (before Phase 4)

VacuumStats.ReclaimedRIDs []RowId must change to
ReclaimedTuples []struct{Rid RowId, TupleBytes []byte}.
Vacuum currently returns only RIDs, but Phase 4.9 needs the tuple bytes to
extract keys for index cleanup. VacuumPage must copy the tuple bytes
before calling VacuumTuple.
Vacuum is not wired into db.Open / db.Close. The db.DB struct has
no vac field. Add it, construct in Open after checkpoint, start it, stop
it first in Close. Add a Vacuumer() accessor.
Transaction.LockRow is a no-op. The lock manager exists but isn't
wired into the TM. This is intentional for now (optimistic-only execution).
Phase 4.7 will need the lock manager for unique-constraint key locks.
Hint bits are not implemented. Every visibility check consults the CLOG
via tm.IsCommitted. This is correct but slow. Phase 6.1.
PART 2 — How to work on this codebase

Principles

Read before writing. Before adding code to a package, read every file
in it and its tests. The contracts are in the tests.
Layer by layer. Each sub-phase in the plan below has tests that must
pass before the next sub-phase starts. Do not write Phase 4.5 before Phase
4.4's tests are green.
Tests are the spec. Every function has:

A happy-path test.
At least one error/failure test.
If it's concurrent, a -race test.
Run go test ./internal/... -race before claiming a phase is done.
All packages must pass. If a package's tests were passing before your change
and fail after, the change broke something.
Explain the design before writing code. For any non-trivial function,
add a comment explaining what it does, why it does it, and what invariants
it maintains. Then write the code. Then the test.
Prefer clarity over cleverness. Explicit code, meaningful names,
docstrings on exported symbols.
Handle errors explicitly. Never ignore errors that could indicate
corruption. fmt.Errorf("specific context: %w", err) is the pattern.
Don't refactor while building. When implementing Phase 4, don't refactor
Phase 3 code (except the specific changes listed above). Refactoring is a
separate task.
When a test fails

The agent should:

Read the failure message literally. Don't guess. The error message
contains the specific line, the assertion, and the actual vs. expected values.
Trace the code path. Follow the failing test from its first line through
the code it exercises. Note every branch the code takes.
Instrument, don't guess. Add println or t.Logf at the branch points
to see which one fires. Then remove them after fixing.
Ask: what changed? If the test was passing before, what did you just
modify? The bug is almost always in the last thing you changed.
Never weaken the test to make it pass. If the test is checking a real
invariant, fix the code. If the test itself is wrong (rare), explain why
before changing it.
Check for unsigned underflow. common.TransactionID and other ID types
are uint32 or uint64. Subtracting past zero wraps to a huge positive
number. If a test computes xid - N, verify N <= xid. Better: never
subtract from an ID — use a real Begin().
Check for stale builds. Run go clean -cache -testcache before
re-running if a test result seems impossible.
Error message conventions

The codebase uses fmt.Errorf with:

%w for wrapping (preserves the error chain, enables errors.Is).
%v for printing without wrapping.
Context prefix: "wal: ...", "bp: ...", "clog: ...", "tx: ...",
"recovery: ...", "checkpoint: ...", "vacuum: ...", "heap: ...".
Sentinel errors use errors.New in errors.go files:

wal.ErrClosed, wal.ErrCorrupt, wal.ErrFsync, wal.ErrShortRead,
wal.ErrBadLSN, wal.ErrRecordSize.
clog.ErrClosed.
control.ErrNotFound, control.ErrCorrupt.
transaction.ErrTxNotActive, transaction.ErrSerializationFailure.
lock.ErrLockTimeout.
access.ErrTupleNotFound.
Testing patterns

Table-driven tests for anything with multiple cases.
t.TempDir() for any test that touches the filesystem.
t.Cleanup(func() { ... }) to close resources, not defer.
testing.Verbose() to gate expensive or noisy test output.
-race for all concurrency tests.
No globals. Each test constructs its own db.DB or subsystem.
No sleeps for synchronization. Use channels or condition variables. The
only exception is rate-limiting tests (TestVacuumBackgroundLoop), which
must actually wait for a timer.
Code conventions

Receiver names are short (1-2 letters matching the type): bp for
BufferPool, w for WAL, th for TableHeap, tm for TransactionManager,
tx for Transaction, s for Snapshot, m for Manager.
Package names are lowercase, no underscores.
Exported symbols have docstrings starting with the symbol name.
Unexported helpers may have shorter comments.
Constants grouped in const blocks with comments.
Struct fields grouped by ownership/locking discipline with comments.
Avoid interface{} in favor of concrete types or narrow interfaces.
PART 3 — Phase 4 plan (indexes)

Status: NOT STARTED. This is the next phase.

Full scope (no deferrals): Multi-column keys, unique constraints, HOT
updates, merge-on-delete, Lehman-Yao concurrency. All integrated with heap,
transactions, recovery, and vacuum.

Pre-work (do this before Phase 4.1)

Pre-1: Change VacuumStats.ReclaimedRIDs to ReclaimedTuples

In internal/access/table_heap.go, modify VacuumPage and VacuumRelation.

go
type ReclaimedTuple struct {
    Rid        common.RowId
    TupleBytes []byte
}

type VacuumStats struct {
    PagesScanned  int
    TuplesRemoved int
    PagesModified int
    ReclaimedTuples []ReclaimedTuple  // was ReclaimedRIDs []common.RowId
}
In VacuumPage, before calling hp.VacuumTuple(slot):

go
raw := hp.GetTupleWithSlot(slot)
tupleBytes := make([]byte, len(raw))
copy(tupleBytes, raw)

if err := hp.VacuumTuple(slot); err != nil {
    continue
}
removed++
reclaimed = append(reclaimed, ReclaimedTuple{
    Rid:        common.RowId{RelationID: th.rel, BlockID: blockID, Slot: slot},
    TupleBytes: tupleBytes,
})
Update VacuumRelation to accumulate ReclaimedTuples instead of ReclaimedRIDs.

Update vacuum tests (internal/vacuum/vacuum_test.go) — they don't currently
assert on ReclaimedRIDs, so only the field name change is needed.

Pre-2: Wire the vacuumer into db.Open / db.Close

In internal/db/db.go:

go
// Add to DB struct:
vac *vacuum.Vacuumer

// Add to Open, after checkpoint manager start:
d.vac = vacuum.New(vacuum.Options{
    Interval:    60 * time.Second,
    LogProgress: d.opts.LogProgress,
}, d.tm, d.heaps)
d.vac.Start()

// Add to Close, FIRST (before checkpoint stop):
if d.vac != nil {
    d.vac.Stop()
}

// Add accessor:
func (d *DB) Vacuumer() *vacuum.Vacuumer { return d.vac }
Add an end-to-end test in internal/db/db_test.go:

go
func TestDBBackgroundVacuum(t *testing.T) {
    // Open DB, insert a row, update it 100 times, verify DeadTupleCount > 0.
    // Call d.Vacuumer().Take(ctx), verify DeadTupleCount == 0.
    // Verify live row still readable.
}
Phase 4 sub-phases (build in order)

4.1 — Order-preserving key encoding

New package: internal/btree/key.go and internal/btree/key_test.go.

Functions:

go
func EncodeInt32(dst []byte, v int32) []byte
func EncodeInt64(dst []byte, v int64) []byte
func EncodeFloat64(dst []byte, v float64) []byte
func EncodeBool(dst []byte, v bool) []byte
func EncodeText(dst []byte, s []byte) []byte
func EncodeTupleKey(dst []byte, cols []int, tuple *Tuple, schema *Schema) []byte
func DecodeTupleKey(src []byte, cols []int, schema *Schema) (*Tuple, error)
Design notes:

Integers: flip the sign bit, then big-endian. uint32(v) ^ 0x80000000.
Floats: if positive, flip sign bit. If negative, flip all bits. Then big-endian.
Bool: 0x00 for false, 0x01 for true.
Text: null-byte escape. 0x00 in the source becomes 0x00 0xFF. Terminator
is 0x00 0x00. This is order-preserving because 0x00 0xFF < 0x01 and
0x00 0x00 < 0x00 0xFF.
Tests: Fuzz with random key pairs — for every pair (a, b),
bytes.Compare(EncodeTupleKey(a), EncodeTupleKey(b)) has the same sign as
logical comparison. Cover positive, negative, zero, max, min, empty string,
multi-column combinations, NULL values (if supported).

Do not proceed until the fuzz test is green. An incorrect encoding silently
corrupts the B-tree — keys sort wrong, searches return wrong entries, and the
bug is invisible until much later.

4.2 — B-tree page layout

New files: internal/btree/page.go, internal/btree/page_test.go.

Design:

32-byte B-tree header (extends base 16-byte page.Page header):

text
offset 16  1  Level       (0 = leaf, >0 = internal)
offset 17  3  Padding
offset 20  8  RightLink   (BlockID of right sibling, 0 = none)
offset 28  2  HighKeyLen
offset 30  2  Padding
offset 32  ..  HighKey bytes (padded to 8-byte alignment after)
Entries use the same packItemId/UnpackItemId scheme as heap pages. Each
entry is (keyLen uint16, keyBytes, payloadLen uint16, payloadBytes).
Slots point at entries in the entry region (grows from upper).

Functions:

go
type BTreePage struct { page.Page }

func (p *BTreePage) Level() uint8
func (p *BTreePage) SetLevel(l uint8)
func (p *BTreePage) RightLink() common.BlockID
func (p *BTreePage) SetRightLink(b common.BlockID)
func (p *BTreePage) HighKey() []byte
func (p *BTreePage) SetHighKey(k []byte)
func (p *BTreePage) EntryCount() int
func (p *BTreePage) EntryAt(idx int) (key, payload []byte, err error)
func (p *BTreePage) InsertEntry(idx int, key, payload []byte) error
func (p *BTreePage) RemoveEntry(idx int) error
func (p *BTreePage) FindInsertPosition(key []byte) int  // binary search
func (p *BTreePage) FindChild(key []byte) (common.BlockID, error)  // internal nodes
func (p *BTreePage) HasRoomFor(key, payload []byte) bool
func (p *BTreePage) InitLeaf(pageID common.BlockID, highKey []byte) error
func (p *BTreePage) InitInternal(pageID common.BlockID, level uint8, highKey []byte) error
func (p *BTreePage) InitRootLeaf(pageID common.BlockID) error
Tests:

Header round-trip (Level, RightLink, HighKey for various lengths).
Insert 10 entries at sorted positions; verify EntryAt(i) for all i.
Remove entry at middle; verify order and free space updates.
FindInsertPosition for: empty page, before first, after last, between
entries, equal key (returns position after existing equal keys).
FindChild: given a key, returns the child that would contain it.
HasRoomFor: boundary cases (exactly fits, one byte too large).
This is the foundation for everything else. Test it thoroughly before 4.3.

4.3 — WAL records for B-tree

Extend internal/wal/record.go and internal/wal/record_test.go.

New record types (100-104):

go
const (
    RecBTreeInsert      RecordType = iota + 100
    RecBTreeDelete
    RecBTreeSplit
    RecBTreeMerge
    RecBTreeRedistribute
)
All use FlagHasAfter only. No undo — index inserts/deletes are undone via
heap undo (abort marks the heap tuple dead; vacuum later removes the index
entry). Vacuum operations have no user transaction, so no undo.

Payload layouts:

text
RecBTreeInsert / RecBTreeDelete:
  rel(4) | fork(2) | blockID(8) | idx(2) | entryLen(4) | entryBytes

RecBTreeSplit / RecBTreeMerge / RecBTreeRedistribute:
  rel(4) | fork(2) | newRootBlockID(8) | pageCount(2) 
  | page_0{blockID(8), pageBytes(8192)} 
  | page_1{...} | ...
Functions:

go
func EncodeBTreeInsert(rel common.RelationID, fork common.ForkID, blockID common.BlockID, idx uint16, entry []byte) []byte
func DecodeBTreeInsert(b []byte) (rel, fork, blockID, idx, entry, err)
func EncodeBTreeDelete(rel, fork, blockID, idx, entry) []byte
func DecodeBTreeDelete(b []byte) (...)
func EncodeBTreeSplit(rel, pages []BTreePageBytes, newRoot common.BlockID) []byte
func DecodeBTreeSplit(b []byte) (rel, pages, newRoot, err)

type BTreePageBytes struct {
    BlockID   common.BlockID
    PageBytes []byte  // exactly common.PageSize bytes
}
Tests:

Round-trip each type.
Truncated payload → ErrCorrupt.
Wrong page size in EncodeBTreeSplit → ErrCorrupt on decode.
Empty entry (zero-length key + payload) → valid.
4.4 — B-tree algorithm with WAL

New files: internal/btree/tree.go, internal/btree/node.go,
internal/btree/tree_test.go, internal/btree/node_test.go.

Public API:

go
type Tree struct {
    bp        *buffer.BufferPool
    rel       common.RelationID
    root      common.BlockID
    unique    bool
    locks     *lock.Manager       // for unique-constraint key locks (Phase 4.7)
    heapCheck func(common.RowId) (bool, error)  // check tuple liveness
}

func New(bp, rel, unique, locks) (*Tree, error)
func (t *Tree) Init() error  // create root leaf, log FPW
func (t *Tree) Insert(tx *transaction.Transaction, key, payload []byte) error
func (t *Tree) Delete(tx *transaction.Transaction, key, payload []byte) error
func (t *Tree) Lookup(key []byte) ([]common.RowId, error)
func (t *Tree) Scan(start, end []byte) (*Iterator, error)
func (t *Tree) Root() common.BlockID
Insert path:

go
func (t *Tree) Insert(tx *transaction.Transaction, key, payload []byte) error {
    // 1. If unique, acquire key lock (Phase 4.7).
    if t.unique && tx != nil {
        keyHash := hashKey(key)
        if err := t.locks.AcquireIndexKeyLock(tx.ctx, tx.Id, t.rel, keyHash); err != nil {
            return err
        }
    }
    
    // 2. Descend to leaf.
    leafFrame, err := t.searchLeaf(key)
    if err != nil { return err }
    defer leafFrame.Unpin()
    
    // 3. Insert or split.
    leaf := &BTreePage{Page: leafFrame.Page}
    if leaf.HasRoomFor(key, payload) {
        return t.insertSimple(tx, leafFrame, key, payload)
    }
    return t.insertWithSplit(tx, leafFrame, key, payload)
}
insertSimple: find position, log RecBTreeInsert, InsertEntry, set
page LSN, mark dirty.

insertWithSplit:

Build post-split bytes for left and right pages in memory.
Allocate block for right page via dm.AllocateBlock.
Log RecBTreeSplit with both pages' post-split bytes.
Apply in memory (overwrite left, allocate+fill right).
Recurse into parent with the promoted key and right block ID.
Root split: allocate new root block, log RecBTreeSplit with three pages
(new root, left leaf, right leaf), update t.root.

searchLeaf: descend from root, at each internal node use FindChild.
If the leaf's highKey < key (key belongs to a later page), follow
rightLink.

Delete: leaf-only (no merge/rebalance in the base path — merges happen
during vacuum, Phase 4.9). Search, log RecBTreeDelete, RemoveEntry.

Lookup: descend, find entries with exact key. Return payloads as RowIds.

Scan: descend to leaf for start, iterate via right-links until past
end.

Tests (single-threaded):

Insert 100 sequential keys. Lookup each.
Insert 10,000 random keys. Scan and verify sorted order.
Insert 10,000, delete 5,000, scan, verify remaining.
Verify tree invariants: all leaves at same level, every internal node has
1+ entries, all high-keys correct, all right-links correct.
Trigger a split, verify promoted key and both children's state.
Trigger a root split, verify new root and both children.
Do not proceed until all these tests pass. Every bug in this phase will be
catastrophic later.

4.5 — Recovery integration

Extend internal/recovery/analysis.go:

go
func applyDirtyPageRecord(res *AnalysisResult, rec *wal.Record) {
    switch rec.Type {
    // ... existing heap cases ...
    
    case wal.RecBTreeInsert, wal.RecBTreeDelete:
        rel, _, blockID, _, _, err := wal.DecodeBTreeInsert(rec.Data)
        if err != nil { return }
        res.DirtyPages.Add(common.RowId{RelationID: rel, BlockID: blockID, Slot: 0}, rec.LSN)
    
    case wal.RecBTreeSplit, wal.RecBTreeMerge, wal.RecBTreeRedistribute:
        rel, pages, _, err := wal.DecodeBTreeSplit(rec.Data)
        if err != nil { return }
        for _, p := range pages {
            res.DirtyPages.Add(common.RowId{RelationID: rel, BlockID: p.BlockID, Slot: 0}, rec.LSN)
        }
    }
}
New file internal/btree/recovery.go:

go
type Applier struct {
    trees map[common.RelationID]*Tree
    bp    *buffer.BufferPool
}

func NewApplier(bp, trees) *Applier

func (a *Applier) ApplyBTreeInsert(rel, blockID, idx, entryBytes, lsn) error
func (a *Applier) ApplyBTreeDelete(rel, blockID, idx, lsn) error
func (a *Applier) ApplyBTreeSplit(rel, pages, lsn) error
ApplyBTreeInsert: fetch page, check pageLSN >= lsn (idempotence),
InsertEntry(idx, key, payload), set LSN, mark dirty.

ApplyBTreeSplit: for each page, replayFPW (overwrite whole page, set LSN).

Extend access.HeapApplier.ApplyAfterImage to dispatch B-tree records to
the btree.Applier.

Tests (in internal/recovery/ or internal/btree/recovery_test.go):

In-process crash: create tree, insert 1000 keys, abandon BP (don't shutdown),
close WAL, reopen, recover, verify all 1000 present.
Idempotence: run recovery twice, verify identical state.
Split recovery: insert enough to force splits, crash, recover, verify tree
invariants hold.
4.6 — Concurrency (Lehman-Yao)

Modify internal/btree/tree.go.

Reads: No latches. Relies on buffer pool pins preventing eviction. If a
page is evicted mid-read, re-fetch and retry. If the key isn't where expected
(high-key check fails), follow right-link.

Writes: Exclusive latch on the leaf during insert. Lock coupling on
descent: hold parent latch, acquire child latch, release parent.

Split path: Acquire exclusive latches on leaf and its parent (leaf first,
then parent). Allocate block for right page without a latch. Log and apply.
Release.

Simplification for v1: Lock the whole tree for split operations (a single
tree-wide sync.RWMutex, writer for splits, reader for descent). Coarser
than Lehman-Yao but correct. Postgres uses full Lehman-Yao; LMDB uses full
copy-on-write instead. For your scale, coarse is fine.

Tests:

N goroutines inserting concurrently (some keys duplicate).
Verify no lost keys, no duplicates, tree invariants hold.
Run with -race.
Concurrent splits: multiple goroutines inserting keys that trigger splits.
Verify tree is consistent after.
4.7 — Unique constraints

Extend internal/lock/manager.go:

Add a new lock key type for index keys. Since the existing lock table is
keyed by common.RowId, either:

Option A: Extend the lock table to accept interface{} keys.

Option B: Add a parallel lock table for index keys, keyed by
(Rel, keyHash uint64).

Option B is cleaner. Add:

go
type indexKeyLock struct {
    rel     common.RelationID
    keyHash uint64
}

// In Manager:
indexKeyTable map[indexKeyLock]*indexKeyEntry

func (m *Manager) AcquireIndexKeyLock(ctx context.Context, txid TxID, rel RelationID, keyHash uint64) error
func (m *Manager) ReleaseIndexKeyLock(txid TxID, rel RelationID, keyHash uint64)
func (m *Manager) ReleaseAllIndexKeyLocks(txid TxID)
The FIDO problem: releasing on commit/abort. Wire ReleaseAllIndexKeyLocks
into TransactionManager.Commit and TransactionManager.Abort.

Tree.Insert unique path:

go
if t.unique && tx != nil {
    keyHash := hashKey(key)
    if err := t.locks.AcquireIndexKeyLock(tx.ctx, tx.Id, t.rel, keyHash); err != nil {
        return err
    }
    
    // Re-check for live duplicates.
    candidates, err := t.lookupAll(key)
    if err != nil { return err }
    for _, rid := range candidates {
        live, err := t.heapCheck(rid)
        if err != nil { return err }
        if live { return ErrDuplicateKey }
    }
}
heapCheck is provided by access.TableHeap — it calls GetTuple(tx, rid, schema) and returns true if no error (tuple is visible), false if
ErrTupleNotFound.

transaction.TransactionManager.Commit and Abort must call
m.locks.ReleaseAllIndexKeyLocks(tx.Id) before returning.

Tests:

Two goroutines insert the same unique key concurrently. Exactly one
succeeds, one returns ErrDuplicateKey.
Insert duplicate of a deleted (but not vacuumed) row: succeeds.
Insert duplicate of a live row: fails.
Lock released on commit: second transaction can then insert.
Lock released on abort: same.
4.8 — HOT updates

Modify internal/storage/page/heap/heap_page.go:

Add UpdateHot:

go
func (h *HeapPage) UpdateHot(
    oldSlot common.SlotIndex,
    newTupleBytes []byte,
    oldXmax common.TransactionID,
    hotCid common.CommandID,
) (common.RecordId, error) {
    // 1. Install new tuple at fresh slot.
    newSlot, err := h.NextSlot()
    if err != nil { return RecordId{}, err }
    rid, err := h.InstallTuple(newSlot, newTupleBytes)
    if err != nil { return RecordId{}, err }
    
    // 2. Rewrite old tuple's header.
    oldRaw := h.GetTupleWithSlot(oldSlot)
    ByteOrder.PutUint32(oldRaw[TupleHeaderOffsetXmax:], uint32(oldXmax))
    ByteOrder.PutUint32(oldRaw[TupleHeaderOffsetCid:], uint32(hotCid))
    ByteOrder.PutUint16(oldRaw[TupleHeaderOffsetCtid+4:], uint16(newSlot))
    
    // 3. Convert old ItemId to redirect.
    oldSlotOffset := getSlotOffset(oldSlot)
    oldV := ByteOrder.Uint32(h.Page[oldSlotOffset:])
    _, _, oldSize := h.UnpackItemId(oldV)
    newV := packItemId(uint16(newSlot), uint8(ItemIdFlagRedirect), oldSize)
    ByteOrder.PutUint32(h.Page[oldSlotOffset:], newV)
    
    return rid, nil
}
Add FetchForSnapshot (or modify GetTupleHeader to follow redirects):

go
func (h *HeapPage) FetchForSnapshot(
    slot common.SlotIndex,
    snapshot *Snapshot,
    tm *TransactionManager,
) (TupleHeader, []byte, error) {
    cur := slot
    for {
        v := ByteOrder.Uint32(h.Page[getSlotOffset(cur):])
        targetOffset, flags, _ := h.UnpackItemId(v)
        
        if flags == uint8(ItemIdFlagRedirect) {
            cur = SlotIndex(targetOffset)
            continue
        }
        if flags == uint8(ItemIdFlagUnused) {
            return TupleHeader{}, nil, ErrTupleNotFound
        }
        if flags != uint8(ItemIdFlagNormal) {
            return TupleHeader{}, nil, ErrTupleNotFound
        }
        
        raw := h.GetTupleWithSlot(cur)
        header := decodeHeader(raw)
        if visibleTo(header, snapshot, tm) {
            return header, raw, nil
        }
        
        if header.Xmax == 0 {
            return TupleHeader{}, nil, ErrTupleNotFound
        }
        nextSlot := SlotIndex(ByteOrder.Uint16(raw[TupleHeaderOffsetCtid+4:]))
        if nextSlot == cur {
            return TupleHeader{}, nil, ErrTupleNotFound
        }
        cur = nextSlot
    }
}
Modify internal/access/table_heap.go:

Add UpdateTupleHOT:

go
func (th *TableHeap) UpdateTupleHOT(
    tx *Transaction, oldRid RowId, newTuple *Tuple, schema *Schema,
) (RowId, error) {
    tag := BufferTag{RelationID: th.rel, ForkID: th.fork, BlockID: oldRid.BlockID}
    frame, err, _ := th.bp.GetPage(tag)
    if err != nil { return RowId{}, err }
    frame.WLatch()
    defer func() { frame.WUnlatch(); frame.Unpin() }()
    
    hp := &HeapPage{Page: frame.Page}
    
    newSlot, err := hp.NextSlot()
    if err != nil { return RowId{}, err }
    
    data, nulls := newTuple.Serialize(schema)
    tupleBytes := hp.BuildTupleBytes(data, nulls, oldRid.BlockID, newSlot,
        tx.Id, 0, tx.NextCommandID())
    
    lsn, err := tx.Log(&wal.Record{
        Type:  wal.RecHotUpdate,
        Flags: wal.FlagHasBefore | wal.FlagHasAfter,
        Data:  wal.EncodeHotUpdate(oldRid, newSlot, tupleBytes),
    })
    if err != nil { return RowId{}, err }
    
    if _, err := hp.UpdateHot(oldRid.Slot, tupleBytes, tx.Id, tx.CurrentCommandID()); err != nil {
        return RowId{}, err
    }
    
    frame.Page.SetLSN(lsn)
    th.bp.MarkDirtyWithLSN(frame, lsn)
    
    return RowId{RelationID: th.rel, BlockID: oldRid.BlockID, Slot: newSlot}, nil
}
Add RecHotUpdate record type and codec to WAL (encode oldRid, newRid,
tupleBytes).

Modify UpdateTuple to choose HOT vs non-HOT:

go
func (th *TableHeap) UpdateTuple(tx, rid, newTuple, schema) (RowId, error) {
    if err := th.checkUpdateConflict(tx, rid); err != nil { return RowId{}, err }
    
    if th.canHOT(rid, newTuple, schema) {
        return th.UpdateTupleHOT(tx, rid, newTuple, schema)
    }
    return th.UpdateTupleNonHOT(tx, rid, newTuple, schema)
}
Modify VacuumPage and VacuumRelation to handle redirect chains:

When a slot is a redirect, follow the chain. If the end tuple is dead
(committed xmax, below oldestXmin), reclaim the entire chain. If the end is
live, leave the intermediate versions.

Tests:

Update same row 100 times via HOT, verify the index has 1 entry.
Concurrent read during HOT chain, verify correct version seen.
Abort a HOT update, verify the chain rolls back correctly.
Delete + vacuum the chain, verify the whole chain reclaimed.
HOT when page has no room: falls back to non-HOT.
4.9 — Index integration

New file internal/catalog/index.go:

go
type Index struct {
    Name       string
    TableID    common.RelationID
    IndexRelID common.RelationID
    Columns    []int
    Unique     bool
    PrimaryKey bool
}
Persist to a heap relation with a fixed schema. Load on db.Open.

Modify internal/catalog: add Catalog type with Load, CreateTable,
CreateIndex, Persist.

New file internal/access/index.go:

go
type Index struct {
    tree *btree.Tree
    meta *catalog.Index
}

func (idx *Index) EncodeKey(tuple, schema) []byte
func (idx *Index) Insert(tx, tuple, schema, rid) error
func (idx *Index) Delete(tx, tuple, schema, rid) error
Modify TableHeap: add indexes []*Index. Modify InsertTuple to insert
into every index after the heap insert. Modify UpdateTuple to check
indexedColumnsChanged and choose HOT vs non-HOT.

Modify vacuum.Vacuumer.take: after VacuumRelation, call
th.VacuumIndexes(reclaimedTuples, schema) for each relation. This removes
dead index entries and triggers merges.

New file internal/access/index_scan.go: IndexScanNode implementing the
executor interface (Phase 5's interface, but usable directly in tests).

Modify db.Open: after recovery, load catalog, register indexes with heaps.

Add db.CreateIndex(rel, name, cols, unique): allocate index relation,
scan heap, insert into B-tree, save catalog.

Tests:

db.Open → no indexes → db.CreateIndex → insert 100 rows → index scan
finds all.
Crash mid-insert → recover → index has all committed rows.
Update 100 rows → vacuum → index shrinks.
Primary key constraint enforced: duplicate insert fails.
PART 4 — Phase 5 plan (SQL layer)

Status: NOT STARTED. Begins after Phase 4 completes.

Scope: ~3-5 weeks. Delivers: full SQL parsing, planning, execution,
Postgres wire protocol.

5.1 — Catalog extension

Extend internal/catalog:

Table type (name, relID, schema, indexes).
Manager with Load, CreateTable, CreateIndex, DropTable, Persist.
Catalog is a heap relation with schema:

text
(kind uint8, name string, relID uint64, schemaBytes []byte, indexMetaBytes []byte)
kind: 1 = table, 2 = index.

5.2 — Lexer and parser

New package internal/sql/parser.

Lexer: Tokenize SQL.
Token types: keywords (CREATE, TABLE, INDEX, SELECT, INSERT,
UPDATE, DELETE, FROM, WHERE, AND, OR, NOT, ORDER, BY,
LIMIT, VALUES, INTO, SET, BEGIN, COMMIT, ROLLBACK, NULL, INT,
TEXT, etc.), identifiers, numbers, strings, operators (=, <, >, <=,
>=, <>, +, -, *, /), punctuation ((, ), ,, ;).

Parser: Recursive descent. Produces AST types:
CreateTableStmt, CreateIndexStmt, DropTableStmt, InsertStmt,
SelectStmt, UpdateStmt, DeleteStmt, BeginStmt, CommitStmt,
RollbackStmt.

Expression AST: ColumnRef, Literal, BinaryOp, UnaryOp, FunctionCall,
Star.

Tests: Parse every statement form. Error messages for malformed input.

5.3 — Binder

New package internal/sql/binder.

Resolve names to catalog objects. Type-check expressions.

Tests: Bind each statement. Verify type errors caught. Verify column
refs resolve.

5.4 — Plans

New packages internal/sql/plan, internal/sql/physical.

Logical plan: LogicalScan, LogicalFilter, LogicalProject,
LogicalJoin, LogicalSort, LogicalAggregate, LogicalLimit.

Physical plan: PhysicalScan(tableID, indexID *Index),
PhysicalFilter, PhysicalProject, PhysicalHashJoin, PhysicalSort,
PhysicalHashAggregate, PhysicalLimit.

Optimizer (rule-based):

Push filters down to scans.
Convert PhysicalScan to index scan if a filter on the scan column
exists and an index on that column exists.
Hash join for all joins.
5.5 — Executor

New package internal/sql/executor.

Volcano model. Each node implements:

go
type Executor interface {
    Open(ctx, tx) error
    Next() (*Tuple, error)  // io.EOF at end
    Close() error
}
Nodes: SeqScan, IndexScan, Filter, Project, HashJoin, Sort,
HashAggregate, Limit.

Expression evaluation: evalExpr(expr, tuple) (Value, error).

Executor root: Execute(stmt, tx) (Result, error).

DML operations call TableHeap methods. DDL operations modify the catalog.

5.6 — Postgres wire protocol

New package internal/pgwire.

Handle:

Startup message.
Authentication (trust).
Query (simple protocol).
Parse/Bind/Execute (extended protocol, if pgx is supported).
Terminate.
Send:

RowDescription.
DataRow.
CommandComplete.
ReadyForQuery.
ErrorResponse.
Tests: Connect with psql, run basic queries.

5.7 — Session management

New package internal/sql/session.

Session per connection. Tracks current transaction. Autocommit mode.
Statement retry for ErrSerializationFailure.

5.8 — Server entry point

Rewrite cmd/toydb/main.go: listen on TCP, accept pgwire connections,
serve queries.

PART 5 — Phase 6 plan (production hardening)

Status: NOT STARTED. Begins after Phase 5.

Scope: ~3-6 weeks. Turns a working DB into a production-usable one.

6.1 — Hint bits

Purpose: Cache CLOG status on tuple headers. Avoid CLOG lookup per check.

Add infomask bits: HEAP_XMIN_COMMITTED, HEAP_XMIN_INVALID,
HEAP_XMAX_COMMITTED, HEAP_XMAX_INVALID.

Set on first visibility check. Never set to a wrong value — a hint bit must
only be set once the CLOG answer is durable.

Safety: Hint bits can be lost on crash (they're cached). Recovery / next
access re-derives them. The invariant: a hint bit must never be wrong.

Tests: Verify hint bits set after first read, CLOG lookup skipped on
subsequent reads.

6.2 — SSI (Serializable Snapshot Isolation)

Purpose: True SERIALIZABLE isolation via rw-dependency tracking.

Prerequisite: Hint bits (fast "has this tuple been read?" check).

Mechanism:

Each transaction records its reads (rw-conflicts).
Each transaction records its writes (ww-conflicts).
At commit, check for "dangerous structures" (cycles in the rw-graph).
Abort on detection.
Cost: Postgres's SSI is ~5000 lines of C. For a learning DB, do a simplified
version — only track rw-conflicts between concurrent transactions, detect
simple cycles, ignore the more complex cases.

Tests: Classic write-skew examples abort under SSI, commit under SI.
Performance under SSI should not be catastrophic.

6.3 — Real deadlock detection

Purpose: Replace waitTimeout with wait-for graph cycle detection.

Mechanism:

When a transaction blocks on a lock, add an edge to waitFor map.
Periodically check for cycles.
On cycle detection, abort the youngest transaction in the cycle.
Tests: Two transactions in deadlock, one aborted, the other completes.

6.4 — VACUUM FULL

Purpose: Physically rewrite a relation to reclaim space left by regular
VACUUM.

Mechanism:

Create a new relation file.
Copy all live tuples to the new relation.
Atomically rename the new file over the old (via control-file-like protocol).
Rebuild all indexes on the new relation.
WAL-log the whole operation.
Cost: Very expensive (doubles disk I/O during VACUUM FULL). Not automatic;
triggered by explicit maintenance command or on-demand.

Tests: Relation grows to 100MB, VACUUM FULL, verify size shrunk, all data
still present.

6.5 — CLOG freezing

Purpose: Prevent xid wraparound. CLOG grows one slot per xid forever;
freezing rewrites old xids in tuple headers to FrozenTransactionID.

Mechanism:

Find tuples whose xmin and xmax are both below oldestActiveSnapshot.XMin.
Rewrite those tuple headers to use FrozenTransactionID = 2.
Record the highest frozen xid in a "CLOG frontier" (in the checkpoint record).
CLOG slots below the frontier can be reclaimed (zeroed).
Tests: Insert rows, let xid counter advance 1000 times, run freezing,
verify CLOG slots reclaimed.

6.6 — WAL recycling

Mechanism: Instead of unlinking old segments in TruncateBefore, rename
them to .recycle. When rotation needs a new segment, reuse a recycled one.

Benefit: Avoids unlink + create churn. O_DIRECT friendly.

6.7 — Background writer

Purpose: Decouple page flushing from the checkpoint. A background writer
flushes dirty pages continuously, keeping the dirty page table small.

Mechanism: Background loop that calls bp.FlushPage(tag) for the oldest
dirty page, rate-limited by disk throughput.

6.8 — Metrics

Purpose: Prometheus / expvar for operational visibility.

Metrics:

WAL: batch size, fsync latency, bytes written, segment rotations.
Buffer pool: hit rate, eviction rate, dirty page count.
Transactions: committed, aborted, active, average duration.
Recovery: analyze/redo/undo times, record counts.
Vacuum: pages reclaimed, tuples removed, bloat ratio.
B-tree: height, split rate, entry count.
6.9 — Subprocess crash tests at scale

Extend internal/db/crash_test.go: run with many seeds, verify each
recovery.

New test: 10,000 transactions, random commit/abort mix, random crash time,
verify committed set survives.

PART 6 — Optional phases (7, 8)

Phase 7 — Distributed / replicated

Scope: 2-3 months minimum.

Raft integration: The WAL becomes the Raft log. AppendEntries replicates
records; quorum fsync determines commit. Followers replay the log into their
own B-trees and heaps.

Metadata: A leader-tracking mechanism (Raft leader is the DB primary).
Fencing tokens on every operation.

Failover: Leader dies → Raft election → new leader resumes from quorum-committed
LSN.

Tests: Multi-node cluster, kill leaders, verify no data loss.

Phase 8 — OLAP / vector

Scope: 1-2 months each (independent add-ons).

Columnar store: Separate storage format (column-major, compressed) fed by
WAL replay. Vectorized execution engine. Column pruning. Batch processing.

Vector index: HNSW or IVF index for embedding queries. ORDER BY embedding <-> $1 LIMIT k. Integrates with B-tree indexes as another index type.

HTAP integration: Query planner routes to columnar store or row store based
on the query shape.

PART 7 — Handoff checklist

The agent should:

Read every file in internal/ and every *_test.go file. The tests
are the specification.
Run the full test suite before starting any work:

bash
go test ./internal/... -race -v
All tests should pass. If not, find out why before proceeding.
Verify the subprocess crash test works:

bash
go test ./internal/db/... -race -v -run TestCrashRecovery -timeout 60s
Do the Phase 4 pre-work first (Pre-1 and Pre-2 from Part 3). Both are
small and unblock Phase 4.9.
Start Phase 4.1. Build the key encoding. Fuzz-test it. Do not proceed
until the fuzz test is green.
Follow the plan in order. Each sub-phase's tests must pass before the
next sub-phase starts. Do not skip ahead.
Commit after each sub-phase. Tag commits with the phase number
(phase-4.1-key-encoding, phase-4.4-btree-algorithm, etc.).
Update this document as phases complete. Record:

What was built.
Any deviations from the plan.
Tests that were added.
Known bugs deferred to the next phase.
When stuck, ask. The human (the project owner) is available. Don't spend
hours on a mystery — instrument, trace, then ask.
Never weaken a test to make it pass. If a test is failing, the code is
wrong. If the test is wrong (rare), explain why before changing it.
When stuck, use this pattern

Reproduce the failure deterministically. If it's intermittent, that's
more important than the failure itself — investigate the intermittence.
Read the failure message literally. It contains the specific line, the
assertion, and the actual vs. expected values.
Add instrumentation. println at branch points. t.Logf in tests. Run
the specific test with -v.
Bisect. Comment out half the code, see if the test passes. Narrow down.
Check for the common unsigned-underflow bugs. TransactionID and other
ID types are uint32/uint64. Subtracting past zero wraps to a huge value.
If a test does xid - N, verify N <= xid.
Check for stale builds. go clean -cache -testcache then re-run.
Ask. Include: the failing test, the failure message, the code path traced,
and the specific question.
Current date context

Phases 0-3: complete.
Phase 4: next. Plan is detailed in Part 3.
Phases 5-8: planned, waiting on Phase 4.
The project is at ~60% of total work. The remaining 40% is:

Phase 4: ~25% (largest single phase).
Phase 5: ~15% (large but mechanical).
Phase 6: ~10% (many small pieces).
Phases 7-8: optional, ~10% each.
Get Phase 4 done, then Phase 5. After that, you have a working database.
Everything beyond is production hardening and optional add-ons.

