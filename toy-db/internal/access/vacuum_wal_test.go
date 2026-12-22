package access

import (
	"context"
	"io"
	"testing"

	"github.com/surajjagdev/ToyDB/internal/common"
	"github.com/surajjagdev/ToyDB/internal/storage/buffer"
	"github.com/surajjagdev/ToyDB/internal/storage/page/heap"
	"github.com/surajjagdev/ToyDB/internal/transaction"
	"github.com/surajjagdev/ToyDB/internal/types"
	"github.com/surajjagdev/ToyDB/internal/wal"
)

// TestVacuumPage_ReturnsTupleBytes verifies that VacuumPage captures the
// raw tuple bytes for every reclaimed tuple (pre-deletion image).
func TestVacuumPage_ReturnsTupleBytes(t *testing.T) {
	env := setupEnv(t, 2, 8)
	defer env.Shutdown(t)

	schema := intSchema(t)
	ctx := context.Background()

	tx0 := beginTx(t, env)
	rid := insertInt(t, env, tx0, schema, 12345)
	if err := env.tm.Commit(tx0); err != nil {
		t.Fatal(err)
	}

	tx1, _ := env.tm.Begin(ctx, transaction.BeginOptions{})
	tx1.NextCommandID()
	if err := env.heap.MarkTupleAsDeleted(tx1, rid); err != nil {
		t.Fatal(err)
	}
	if err := env.tm.Commit(tx1); err != nil {
		t.Fatal(err)
	}

	oldest := env.tm.OldestActiveSnapshot()
	removed, reclaimed, _, err := env.heap.VacuumPage(rid.BlockID, oldest)
	if err != nil {
		t.Fatalf("VacuumPage: %v", err)
	}
	if removed != 1 || len(reclaimed) != 1 {
		t.Fatalf("removed=%d reclaimed=%d, want 1,1", removed, len(reclaimed))
	}
	rt := reclaimed[0]
	if !(rt.Rid.BlockID == rid.BlockID && rt.Rid.Slot == rid.Slot) {
		t.Errorf("Rid=%+v, want %+v", rt.Rid, rid)
	}
	if len(rt.TupleBytes) == 0 {
		t.Fatal("TupleBytes empty")
	}
	tuple, err := DeserializeTuple(rt.TupleBytes, schema)
	if err != nil {
		t.Fatalf("deserialize: %v", err)
	}
	v, ok := tuple.Values[0].(types.Fixed4ByteValue)
	if !ok || int32(v.Value) != 12345 {
		t.Errorf("value=%v, want 12345", tuple.Values[0])
	}
}

// TestVacuumPage_LogsWALRecord verifies that VacuumPage writes a RecVacuum
// record with the post-vacuum page image.
func TestVacuumPage_LogsWALRecord(t *testing.T) {
	env := setupEnv(t, 2, 8)
	defer env.Shutdown(t)

	schema := intSchema(t)
	ctx := context.Background()

	tx0 := beginTx(t, env)
	rid := insertInt(t, env, tx0, schema, 42)
	if err := env.tm.Commit(tx0); err != nil {
		t.Fatal(err)
	}

	tx1, _ := env.tm.Begin(ctx, transaction.BeginOptions{})
	tx1.NextCommandID()
	if err := env.heap.MarkTupleAsDeleted(tx1, rid); err != nil {
		t.Fatal(err)
	}
	if err := env.tm.Commit(tx1); err != nil {
		t.Fatal(err)
	}

	lastBefore := env.wal.LastLSN()
	oldest := env.tm.OldestActiveSnapshot()
	if _, _, _, err := env.heap.VacuumPage(rid.BlockID, oldest); err != nil {
		t.Fatal(err)
	}

	// The vacuum record's LSN is whatever VacuumPage set on the page header.
	// This is the exact value Append returned, guaranteed flushable.
	tag := buffer.BufferTag{
		RelationID: env.heap.rel,
		ForkID:     env.heap.fork,
		BlockID:    rid.BlockID,
	}
	frame, err, _ := env.bp.GetPage(tag)
	if err != nil {
		t.Fatal(err)
	}
	frame.RLatch()
	vacuumLSN := frame.Page.GetLSN()
	frame.RUnlatch()
	frame.Unpin()

	// WAL must have advanced: a record was appended.
	lastAfter := env.wal.LastLSN()
	if lastAfter == lastBefore {
		t.Fatal("WAL did not advance — no record was logged")
	}

	if err := env.wal.FlushUpTo(vacuumLSN); err != nil {
		t.Fatal(err)
	}

	it, err := env.wal.IterateFrom(0)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()

	var found *wal.Record
	for {
		rec, err := it.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if rec.Type == wal.RecVacuum {
			r := rec
			found = &r
		}
	}
	if found == nil {
		t.Fatal("no RecVacuum record in WAL")
	}
	if found.TxID != 0 {
		t.Errorf("TxID=%d, want 0", found.TxID)
	}
	if found.Flags&wal.FlagHasAfter == 0 {
		t.Error("missing FlagHasAfter")
	}
	if found.Flags&wal.FlagHasBefore != 0 {
		t.Error("unexpected FlagHasBefore")
	}
	if found.LSN != vacuumLSN {
		t.Errorf("record LSN=%v, want page LSN %v", found.LSN, vacuumLSN)
	}

	rel, _, blockID, pageBytes, err := wal.DecodeFPW(found.Data)
	if err != nil {
		t.Fatalf("DecodeFPW: %v", err)
	}
	if rel != env.heap.rel || blockID != rid.BlockID {
		t.Errorf("payload rel=%d block=%d, want %d,%d",
			rel, blockID, env.heap.rel, rid.BlockID)
	}
	hp := &heap.HeapPage{Page: pageBytes}
	if hp.DoesTupleInSlotExist(rid.Slot) {
		t.Errorf("slot %d still occupied in logged page", rid.Slot)
	}
}

// TestVacuum_RecoveryReplaysWAL verifies ApplyAfterImage replays a RecVacuum.
// TestVacuum_RecoveryReplaysWAL verifies ApplyAfterImage replays a RecVacuum.
func TestVacuum_RecoveryReplaysWAL(t *testing.T) {
	env := setupEnv(t, 2, 8)
	defer env.Shutdown(t)

	schema := intSchema(t)
	ctx := context.Background()

	tx0 := beginTx(t, env)
	rid := insertInt(t, env, tx0, schema, 7)
	if err := env.tm.Commit(tx0); err != nil {
		t.Fatal(err)
	}

	tx1, _ := env.tm.Begin(ctx, transaction.BeginOptions{})
	tx1.NextCommandID()
	if err := env.heap.MarkTupleAsDeleted(tx1, rid); err != nil {
		t.Fatal(err)
	}
	if err := env.tm.Commit(tx1); err != nil {
		t.Fatal(err)
	}

	// Capture pre-vacuum page bytes.
	tag := buffer.BufferTag{
		RelationID: env.heap.rel,
		ForkID:     env.heap.fork,
		BlockID:    rid.BlockID,
	}
	frame, err, _ := env.bp.GetPage(tag)
	if err != nil {
		t.Fatal(err)
	}
	frame.RLatch()
	preVacuum := append([]byte(nil), frame.Page...)
	frame.RUnlatch()
	frame.Unpin()

	oldest := env.tm.OldestActiveSnapshot()
	if _, _, _, err := env.heap.VacuumPage(rid.BlockID, oldest); err != nil {
		t.Fatal(err)
	}

	// Capture the vacuum record's LSN from the page header. This is the
	// exact value Append returned and is the correct argument for
	// FlushUpTo. Using env.wal.LastLSN() here would pass a tail position,
	// which FlushUpTo would wait on forever (no record exists there yet).
	frame, err, _ = env.bp.GetPage(tag)
	if err != nil {
		t.Fatal(err)
	}
	frame.RLatch()
	vacLSN := frame.Page.GetLSN()
	frame.RUnlatch()
	frame.Unpin()

	if vacLSN == 0 {
		t.Fatal("vacuum did not set page LSN — no WAL record written")
	}

	if err := env.wal.FlushUpTo(vacLSN); err != nil {
		t.Fatal(err)
	}

	it, err := env.wal.IterateFrom(0)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()

	var vacRec *wal.Record
	for {
		rec, err := it.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if rec.Type == wal.RecVacuum {
			r := rec
			vacRec = &r
		}
	}
	if vacRec == nil {
		t.Fatal("no RecVacuum record")
	}
	if vacRec.LSN != vacLSN {
		t.Fatalf("vacRec.LSN=%v, want page LSN %v", vacRec.LSN, vacLSN)
	}

	// Simulate crash: reset frame to pre-vacuum bytes, LSN 0.
	frame, err, _ = env.bp.GetPage(tag)
	if err != nil {
		t.Fatal(err)
	}
	frame.WLatch()
	copy(frame.Page, preVacuum)
	frame.Page.SetLSN(0)
	frame.WUnlatch()
	frame.Unpin()

	// Replay.
	applier := NewHeapApplier(map[common.RelationID]*TableHeap{
		env.heap.rel: env.heap,
	})
	if err := applier.ApplyAfterImage(vacRec); err != nil {
		t.Fatalf("ApplyAfterImage: %v", err)
	}

	frame, err, _ = env.bp.GetPage(tag)
	if err != nil {
		t.Fatal(err)
	}
	defer frame.Unpin()
	frame.RLatch()
	defer frame.RUnlatch()
	hp := &heap.HeapPage{Page: frame.Page}
	if hp.DoesTupleInSlotExist(rid.Slot) {
		t.Errorf("slot %d still occupied after replay", rid.Slot)
	}
	if frame.Page.GetLSN() != vacRec.LSN {
		t.Errorf("page LSN=%v, want %v", frame.Page.GetLSN(), vacRec.LSN)
	}
}
