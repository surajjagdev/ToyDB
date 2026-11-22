package wal

import (
	"hash/crc32"

	"github.com/surajjagdev/ToyDB/internal/common"
)

// record for WAL to be recorded

type RecordType uint8

const (
	RecBegin RecordType = iota + 1
	RecCommit
	RecAbort
	RecInsert
	RecUpdate
	RecDelete
	RecFPW // full page write
	RecCheckpoint
	RecClear
	// logs full page after vacuum
	RecVacuum
)

// 8 total flags for recovery passes and undos
const (
	FlagHasBefore uint8 = 1 << 0 // = 0b0000_0001 = 1
	FlagHasAfter  uint8 = 1 << 1 // = 0b0000_0010 = 2
)

const (
	MaxPayload = 64 << 20
)

// offset 0:  TotalLen(4)
// offset 4:  LSN(8)
// offset 12: PrevLSN(8)
// offset 20: TxID(4)
// offset 24: Type(1)
// offset 25: Flags(1)
// offset 26: Reserved(2)  ← padding
// offset 28: CRC(4)
const RecordHeaderSize = 32

// Record represents a single durable entry in the WAL.
type Record struct {
	LSN     LSN                  // Assigned by the writer at append time
	PrevLSN LSN                  // The previous record of the same transaction (Undo Chain)
	TxID    common.TransactionID // Which txn wrote this
	Type    RecordType
	Flags   uint8
	Data    []byte
}

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// EncodedSize returns the total size of the record once serialized.
func (r *Record) EncodedSize() int {
	return RecordHeaderSize + len(r.Data)
}

func calculateChecksum(headerPrefix, payload []byte) uint32 {
	crc := crc32.Update(0, crcTable, headerPrefix)
	crc = crc32.Update(crc, crcTable, payload)
	return crc
}

// Serialize data to dst buffer and calc the checksum
func (r *Record) MarshalTo(dst []byte) {
	if len(dst) < r.EncodedSize() {
		panic("Dst buffer too small for payload to serialize to")
	}

	totalLen := uint32(r.EncodedSize())

	// write headers
	common.ByteOrder.PutUint32(dst[0:4], totalLen)
	common.ByteOrder.PutUint64(dst[4:12], uint64(r.LSN))
	common.ByteOrder.PutUint64(dst[12:20], uint64(r.PrevLSN))
	common.ByteOrder.PutUint32(dst[20:24], uint32(r.TxID))

	dst[24] = uint8(r.Type)
	dst[25] = r.Flags

	// 26 and 27 are padding (explicitly zeroed for deterministic CRC)
	dst[26] = 0
	dst[27] = 0

	// zero out crc and everything else before calculating
	common.ByteOrder.PutUint32(dst[28:], 0)

	checksum := calculateChecksum(dst[0:28], r.Data)

	common.ByteOrder.PutUint32(dst[28:32], checksum)

	// cp payload to data
	copy(dst[32:], r.Data)
}

// Read record from byte array
func (r *Record) Unmarshal(data []byte) (int, error) {
	if len(data) < RecordHeaderSize {
		return len(data), ErrShortRead
	}

	totalLen := common.ByteOrder.Uint32(data[0:4])
	dataLen := totalLen - RecordHeaderSize

	if totalLen < RecordHeaderSize || totalLen > RecordHeaderSize+MaxPayload {
		return 0, ErrCorrupt
	}
	if uint32(len(data)) < totalLen {
		return len(data), ErrShortRead
	}

	// verify checksum
	expectedCRC := common.ByteOrder.Uint32(data[28:32])
	calculatedCheckSum := calculateChecksum(data[0:28], data[32:totalLen])

	if calculatedCheckSum != expectedCRC {
		return 0, ErrCorrupt
	}

	// read the fields and populate them
	r.LSN = LSN(common.ByteOrder.Uint64(data[4:12]))
	r.PrevLSN = LSN(common.ByteOrder.Uint64(data[12:20]))
	r.TxID = common.TransactionID(common.ByteOrder.Uint32(data[20:24]))
	r.Type = RecordType(data[24])
	r.Flags = data[25]

	r.Data = make([]byte, dataLen)
	copy(r.Data, data[32:totalLen])

	return int(totalLen), nil
}

// Read total len of record on disk
func PeekRecordLen(buf []byte) (uint32, error) {
	if len(buf) < 4 {
		return 0, ErrShortRead
	}
	total := common.ByteOrder.Uint32(buf[0:4])
	if total < RecordHeaderSize || total > RecordHeaderSize+MaxPayload {
		return 0, ErrCorrupt
	}
	return total, nil
}

// -----------------------------------------------------------------------------
// Payload codecs (add per record type as you go)
// -----------------------------------------------------------------------------

// EncodeInsert builds the payload for a RecInsert record.
//
// Layout:
//
//	rel(4) | block(8) | slot(2) | tupleLen(4) | tuple(tupleLen)
//
// The relation is included because recovery has to know which table to
// apply the insert to. A WAL segment can contain records for many relations.
func EncodeInsert(row common.RowId, tuple []byte) []byte {
	buf := make([]byte, 18+len(tuple))
	common.ByteOrder.PutUint32(buf[0:], uint32(row.RelationID))
	common.ByteOrder.PutUint64(buf[4:], uint64(row.BlockID))
	common.ByteOrder.PutUint16(buf[12:], uint16(row.Slot))
	common.ByteOrder.PutUint32(buf[14:], uint32(len(tuple)))
	copy(buf[18:], tuple)
	return buf
}

// DecodeInsert parses a RecInsert payload. The returned tuple slice aliases
// the input buffer.
func DecodeInsert(b []byte) (common.RowId, []byte, error) {
	if len(b) < 18 {
		return common.RowId{}, nil, ErrCorrupt
	}
	row := common.RowId{
		RelationID: common.RelationID(common.ByteOrder.Uint32(b[0:])),
		BlockID:    common.BlockID(common.ByteOrder.Uint64(b[4:])),
		Slot:       common.SlotIndex(common.ByteOrder.Uint16(b[12:])),
	}
	tupleLen := common.ByteOrder.Uint32(b[14:])
	if uint32(len(b)) < 18+tupleLen {
		return common.RowId{}, nil, ErrCorrupt
	}
	return row, b[18 : 18+tupleLen], nil
}

// EncodeDelete builds the payload for a RecDelete record.
//
// Layout:
//
//	rel(4) | block(8) | slot(2) | beforeLen(4) | before(beforeLen)
func EncodeDelete(row common.RowId, before []byte) []byte {
	buf := make([]byte, 18+len(before))
	common.ByteOrder.PutUint32(buf[0:], uint32(row.RelationID))
	common.ByteOrder.PutUint64(buf[4:], uint64(row.BlockID))
	common.ByteOrder.PutUint16(buf[12:], uint16(row.Slot))
	common.ByteOrder.PutUint32(buf[14:], uint32(len(before)))
	copy(buf[18:], before)
	return buf
}

func DecodeDelete(b []byte) (common.RowId, []byte, error) {
	if len(b) < 18 {
		return common.RowId{}, nil, ErrCorrupt
	}
	row := common.RowId{
		RelationID: common.RelationID(common.ByteOrder.Uint32(b[0:])),
		BlockID:    common.BlockID(common.ByteOrder.Uint64(b[4:])),
		Slot:       common.SlotIndex(common.ByteOrder.Uint16(b[12:])),
	}
	beforeLen := common.ByteOrder.Uint32(b[14:])
	if uint32(len(b)) < 18+beforeLen {
		return common.RowId{}, nil, ErrCorrupt
	}
	return row, b[18 : 18+beforeLen], nil
}

// EncodeUpdate builds the payload for a RecUpdate record. If you always model
// updates as delete+insert at the heap level, this is optional. But if you
// ever want a single record describing both the old and new versions of a
// row, keep it.
//
// Layout:
//
//	rel(4) | block(8) | slot(2) | beforeLen(4) | afterLen(4)
//	| before(beforeLen) | after(afterLen)
func EncodeUpdate(row common.RowId, before, after []byte) []byte {
	buf := make([]byte, 22+len(before)+len(after))
	common.ByteOrder.PutUint32(buf[0:], uint32(row.RelationID))
	common.ByteOrder.PutUint64(buf[4:], uint64(row.BlockID))
	common.ByteOrder.PutUint16(buf[12:], uint16(row.Slot))
	common.ByteOrder.PutUint32(buf[14:], uint32(len(before)))
	common.ByteOrder.PutUint32(buf[18:], uint32(len(after)))
	copy(buf[22:], before)
	copy(buf[22+len(before):], after)
	return buf
}

func DecodeUpdate(b []byte) (common.RowId, []byte, []byte, error) {
	if len(b) < 22 {
		return common.RowId{}, nil, nil, ErrCorrupt
	}
	row := common.RowId{
		RelationID: common.RelationID(common.ByteOrder.Uint32(b[0:])),
		BlockID:    common.BlockID(common.ByteOrder.Uint64(b[4:])),
		Slot:       common.SlotIndex(common.ByteOrder.Uint16(b[12:])),
	}
	beforeLen := common.ByteOrder.Uint32(b[14:])
	afterLen := common.ByteOrder.Uint32(b[18:])
	if uint32(len(b)) < 22+beforeLen+afterLen {
		return common.RowId{}, nil, nil, ErrCorrupt
	}
	before := b[22 : 22+beforeLen]
	after := b[22+beforeLen : 22+beforeLen+afterLen]
	return row, before, after, nil
}

// EncodeFPW builds the payload for a RecFPW (full-page write) record.
//
// Layout:
//
//	rel(4) | fork(2) | blockID(8) | pageBytes
//
// The relation and fork are included so redo can construct the full
// BufferTag and locate the page. An earlier version carried only blockID,
// which was sufficient to *name* a page but not to fetch it.
func EncodeFPW(
	rel common.RelationID,
	fork common.ForkID,
	blockID common.BlockID,
	pageBytes []byte,
) []byte {
	buf := make([]byte, 14+len(pageBytes))
	common.ByteOrder.PutUint32(buf[0:], uint32(rel))
	common.ByteOrder.PutUint16(buf[4:], uint16(fork))
	common.ByteOrder.PutUint64(buf[6:], uint64(blockID))
	copy(buf[14:], pageBytes)
	return buf
}

// DecodeFPW parses a RecFPW payload. The returned page slice aliases b.
func DecodeFPW(b []byte) (common.RelationID, common.ForkID, common.BlockID, []byte, error) {
	if len(b) < 14 {
		return 0, 0, 0, nil, ErrCorrupt
	}
	rel := common.RelationID(common.ByteOrder.Uint32(b[0:]))
	fork := common.ForkID(common.ByteOrder.Uint16(b[4:]))
	blockID := common.BlockID(common.ByteOrder.Uint64(b[6:]))
	return rel, fork, blockID, b[14:], nil
}

// -----------------------------------------------------------------------------
// RecCheckpoint payload
// -----------------------------------------------------------------------------

// CheckpointDirtyPage is one row of the dirty page table embedded in a
// checkpoint record. The slot field of RowId is always zero — dirty page
// tracking is at page granularity, not tuple granularity.
type CheckpointDirtyPage struct {
	Row    common.RowId
	RecLSN LSN
}

// CheckpointPayload is the payload of a RecCheckpoint record. It is what
// recovery reads at startup to seed the transaction table and dirty page
// table before scanning forward from RedoLSN.
type CheckpointPayload struct {
	// RedoLSN is where recovery must begin scanning the WAL. It equals
	// min(DirtyPages[i].RecLSN), or the checkpoint record's own LSN if the
	// dirty page table is empty.
	RedoLSN LSN

	// ActiveTxIDs is the set of transactions running at checkpoint time.
	// Recovery seeds its transaction table with these as "active" before
	// scanning forward. Any that committed or aborted afterward will be
	// resolved by the scan.
	ActiveTxIDs []common.TransactionID

	// DirtyPages is the set of pages with unflushed changes at checkpoint
	// time, along with the earliest LSN that dirtied each.
	DirtyPages []CheckpointDirtyPage
}

// EncodeCheckpoint builds the payload for a RecCheckpoint record.
//
// Layout:
//
//	redoLSN(8)
//	| txCount(4) | tx_0(4) ... tx_n(4)
//	| pgCount(4)
//	| page_0{rel(4), block(8), slot(2), recLSN(8)} ...
func EncodeCheckpoint(cp CheckpointPayload) []byte {
	size := 8 + 4 + 4*len(cp.ActiveTxIDs) + 4 + 22*len(cp.DirtyPages)
	buf := make([]byte, size)

	off := 0
	common.ByteOrder.PutUint64(buf[off:], uint64(cp.RedoLSN))
	off += 8

	common.ByteOrder.PutUint32(buf[off:], uint32(len(cp.ActiveTxIDs)))
	off += 4
	for _, id := range cp.ActiveTxIDs {
		common.ByteOrder.PutUint32(buf[off:], uint32(id))
		off += 4
	}

	common.ByteOrder.PutUint32(buf[off:], uint32(len(cp.DirtyPages)))
	off += 4
	for _, p := range cp.DirtyPages {
		common.ByteOrder.PutUint32(buf[off:], uint32(p.Row.RelationID))
		common.ByteOrder.PutUint64(buf[off+4:], uint64(p.Row.BlockID))
		common.ByteOrder.PutUint16(buf[off+12:], uint16(p.Row.Slot))
		common.ByteOrder.PutUint64(buf[off+14:], uint64(p.RecLSN))
		off += 22
	}

	return buf
}

// DecodeCheckpoint parses a RecCheckpoint payload.
//
// Returns ErrCorrupt if the buffer is malformed (too short, or a count that
// would require more bytes than the buffer holds). The returned slices
// alias b — the caller should copy them if they outlive the record.
func DecodeCheckpoint(b []byte) (CheckpointPayload, error) {
	var cp CheckpointPayload

	if len(b) < 12 {
		return cp, ErrCorrupt
	}

	off := 0
	cp.RedoLSN = LSN(common.ByteOrder.Uint64(b[off:]))
	off += 8

	txCount := int(common.ByteOrder.Uint32(b[off:]))
	off += 4
	if txCount < 0 || off+4*txCount > len(b) {
		return cp, ErrCorrupt
	}
	if txCount > 0 {
		cp.ActiveTxIDs = make([]common.TransactionID, txCount)
		for i := 0; i < txCount; i++ {
			cp.ActiveTxIDs[i] = common.TransactionID(common.ByteOrder.Uint32(b[off:]))
			off += 4
		}
	}

	if off+4 > len(b) {
		return cp, ErrCorrupt
	}
	pgCount := int(common.ByteOrder.Uint32(b[off:]))
	off += 4
	if pgCount < 0 || off+22*pgCount > len(b) {
		return cp, ErrCorrupt
	}
	if pgCount > 0 {
		cp.DirtyPages = make([]CheckpointDirtyPage, pgCount)
		for i := 0; i < pgCount; i++ {
			cp.DirtyPages[i] = CheckpointDirtyPage{
				Row: common.RowId{
					RelationID: common.RelationID(common.ByteOrder.Uint32(b[off:])),
					BlockID:    common.BlockID(common.ByteOrder.Uint64(b[off+4:])),
					Slot:       common.SlotIndex(common.ByteOrder.Uint16(b[off+12:])),
				},
				RecLSN: LSN(common.ByteOrder.Uint64(b[off+14:])),
			}
			off += 22
		}
	}

	return cp, nil
}
