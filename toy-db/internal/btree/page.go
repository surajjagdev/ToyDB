// implements base page's layout
package btree

import (
	"fmt"
	"math"

	"github.com/surajjagdev/ToyDB/internal/common"
	"github.com/surajjagdev/ToyDB/internal/storage/page"
)

// Layout (all offsets absolute from page start):
//
// offset 32  1  Level
// offset 33  3  padding
// offset 36  4  RightLink      ← 4
// offset 40  4  padding        ← preserves HighKeyLen at 44
// offset 44  2  HighKeyLen
// offset 46  2  padding
// offset 48  N  HighKey
//

type BTreePage struct {
	page.Page
}

const (
	BTreeOffsetLevel = page.PageHeaderSize + 0 // 32
	RightLinkOffset  = BTreeOffsetLevel + 4    // 36
	HighKeyLenOffset = RightLinkOffset + 12    // 44
	HighKeyOffset    = HighKeyLenOffset + 16   // 48
)

const (
	// 4 bytes per slot: size, flags, offset
	BTreeItemIdSize = 4

	// just need one flag
	ItemIdFlagNormal = 1 << 1
)

// Aligns to next multiple of 8
func alignTo8(x int) int {
	return page.AlignTo(x, 8)
}

// packBTreeItemId encodes (offset, flags, size) into a 4-byte ItemId
// 32 bit number
// offset - 13 bits used max value 0 - 8191
// flags - max value of 63
// size max value of 0 - 8191
func packBTreeItemId(offset uint16, flags uint8, size uint16) uint32 {
	var v uint32
	v |= uint32(offset) << 19 // bits 31–19: top 13 bits = offset
	//   << 13 moves them to positions 18 -> 13.
	v |= (uint32(flags) & 0b111111) << 13 // bits 18–13: 6 bits = flags
	//   & 0b1111111111111 (=0x1FFF) keeps only the low 13 bits.
	v |= uint32(size) & 0b1111111111111
	return v
}

func unpackBTreeItemId(v uint32) (offset uint16, flags uint8, size uint16) {
	offset = uint16(v >> 19)
	flags = uint8((v >> 13) & 0b111111)
	size = uint16(v & 0b1111111111111)

	return offset, flags, size
}

// Header Accessors

// Returns 0 for leaf pages and >0 for internal pages
func (p *BTreePage) GetOffSetLevel() uint8 {
	return p.Page[BTreeOffsetLevel]
}

// Sets the level, but not the flags for page leaf and page internal
func (p *BTreePage) SetOffSetLevel(lvl uint8) {
	p.Page[BTreeOffsetLevel] = lvl
}

func (p *BTreePage) GetRightLink() common.BlockID {
	b := common.ByteOrder.Uint32(p.Page[RightLinkOffset : RightLinkOffset+4])
	return common.BlockID(b)
}

// Set the right sibling block id
func (p *BTreePage) SetRightLink(rightLink common.BlockID) {
	common.ByteOrder.PutUint32(
		p.Page[RightLinkOffset:RightLinkOffset+4],
		uint32(rightLink),
	)
}

// returns the length of the high key (0 = no high key)
func (p *BTreePage) GetHighKeyLen() uint16 {
	return common.ByteOrder.Uint16(p.Page[HighKeyLenOffset : HighKeyLenOffset+2])
}

// Return copy of high key or nil
func (p *BTreePage) HighKey() []byte {
	n := int(p.GetHighKeyLen())

	if n == 0 {
		return nil
	}

	out := make([]byte, n)
	copy(out, p.Page[HighKeyLenOffset:HighKeyLenOffset+n])
	return out
}

// SetHighKey writes the high key. Only allowed when the page has no entries,
// because slotsOffset() depends on HighKeyLen — changing it on a populated
// page would shift the slot array and invalidate every slot's position.
func (p *BTreePage) SetHighKey(k []byte) error {
	// If there are enteries, cant set high key
	if p.EntryCount() > 0 {
		return fmt.Errorf("btree: SetHighKey: page has %d enteries", p.EntryCount())
	}

	// if len of key is too high throw err
	if len(k) > math.MaxUint16 {
		return fmt.Errorf("btree: SetHighKey: high key is too high (%d bytes)", len(k))
	}

	// if setting the key goes beyond page size, throw err
	if HighKeyLenOffset+len(k) > int(common.PageSize) {
		return fmt.Errorf(
			"btree: SetHighKey: high key would exceed page (%d + %d > %d)",
			HighKeyLenOffset, len(k), common.PageSize)
	}

	common.ByteOrder.PutUint16(
		p.Page[HighKeyLenOffset:HighKeyLenOffset+2],
		uint16(len(k)),
	)

	if len(k) > 0 {
		copy(p.Page[HighKeyOffset:HighKeyOffset+len(k)], k)
	}

	return nil
}

// slotsOffset returns the byte offset of the first slot. It is
// align8(HighKeyOffset + HighKeyLen). Recomputed from HighKeyOffset every call;
// not cached, because SetHighKey changes it.
func (p *BTreePage) slotsOffset() int {
	return alignTo8(HighKeyOffset + int(p.GetHighKeyLen()))
}

// freeSpace returns the number of free bytes (Upper - Lower).
func (p *BTreePage) freeSpace() int {
	return int(p.GetUpper()) - int(p.GetLower())
}

// EntryCount returns the number of slots allocated on the page.
//
// Returns 0 for an uninitialized page (Lower == 0, which is < slotsOffset).
func (p *BTreePage) EntryCount() int {
	lower := p.GetLower()
	slotsOff := uint16(p.slotsOffset())
	if lower < slotsOff {
		return 0
	}
	return int((lower - slotsOff) / BTreeItemIdSize)
}

// Returns whether we can store key without splitting
// Requires freeSpace >= 4 (slot) + 2 bytes (key length) + len(key) + 2  bytes(payload length) + len(payload).
func (p *BTreePage) HasRoomFor(key, payload []byte) bool {
	entrySize := 2 + len(key) + 2 + len(payload)

	return p.freeSpace() >= BTreeItemIdSize+entrySize
}

// Enteries

// Returns key and payload at index
func (p *BTreePage) EntryAt(idx int) (key []byte, payload []byte, err error) {
	count := p.EntryCount()

	if idx < 0 || idx >= count {
		return nil, nil, fmt.Errorf("btree: EntryAt: idx %d out of range [0,%d]", idx, count)
	}

	// get the slot
	slotOffset := p.slotsOffset() + idx*BTreeItemIdSize

	// read the slot payload to get the entry offset, flags and entry size
	v := common.ByteOrder.Uint32(p.Page[slotOffset : slotOffset : slotOffset+BTreeItemIdSize])

	entryOffset, flags, entrySize := unpackBTreeItemId(v)

	// check the flags
	if flags != ItemIdFlagNormal {
		return nil, nil, fmt.Errorf("btree: EntryAt: slot %d has non-normal flags %d", idx, flags)
	}

	// check if entry size is less than 4
	if entrySize < 4 {
		return nil, nil, fmt.Errorf("btree: EntryAt: entry size %d < 4 (corrupt)", entrySize)
	}

	// 	┌────────────────────────────────────────────────────────────────┐
	// │  keyLen  │        key        │ payloadLen │     payload        │
	// │ 2 bytes  │   keyLen bytes    │  2 bytes   │  payloadLen bytes  │
	// └────────────────────────────────────────────────────────────────┘

	off := int(entryOffset)
	end := off + int(entrySize)

	if end > int(common.PageSize) || off < p.slotsOffset() {
		return nil, nil, fmt.Errorf("btree: EntryAt: entry [%d,%d) out of bounds", off, end)
	}

	// get key len and inc by 2 to get key data
	keyLen := int(common.ByteOrder.Uint16(p.Page[off:]))
	off += 2

	// check if where key begins + length of key (variable) + 2 (payload len) is strictly less than end
	if off+keyLen+2 > end {
		return nil, nil, fmt.Errorf("btree: EntryAt: key length %d overflows entry", keyLen)
	}

	// copy key and move past it
	key = make([]byte, keyLen)
	copy(key, p.Page[off:off+keyLen])
	off += keyLen

	// read and move past next 2 bytes to figure out how much payload size is
	payloadLen := int(common.ByteOrder.Uint16(p.Page[off:]))
	off += 2

	if off+payloadLen != end {
		return nil, nil, fmt.Errorf("btree: EntryAt: payload length %d does not fill entry (%d vs %d)", payloadLen, off+payloadLen, end)
	}

	payload = make([]byte, payloadLen)
	copy(payload, p.Page[off:off+payloadLen])
	return key, payload, nil
}

// InsertEntry inserts at position index with key, payload
// Existing entry at index gets shifted over
//
// Returnd an error if page does not have space. Call HasRoom if about to split
func (p *BTreePage) InsertEntry(idx int, key, payload []byte) error {
	count := p.EntryCount()

	if idx < 0 || idx > count {
		return fmt.Errorf("btree: InsertEntry: idx %d is out of range [0,%d]", idx, count)
	}

	if !p.HasRoomFor(key, payload) {
		entrySize := 2 + len(key) + 2 + len(payload)

		return fmt.Errorf(
			"btree: InsertAt: no room (need %d, have %d)",
			BTreeItemIdSize+entrySize, p.freeSpace(),
		)
	}

	// allocate entry at upper section
	entrySize := 2 + len(key) + 2 + len(payload)
	newUpper := int(p.GetUpper()) - entrySize
	entryOffset := uint16(newUpper)

	// store the keylen and payload at end of page
	common.ByteOrder.PutUint16(p.Page[entryOffset:], uint16(len(key)))
	copy(p.Page[entryOffset+2:], key)

	// add the payload length and the payload after key
	payloadOffset := newUpper + 2 + len(key)
	common.ByteOrder.PutUint16(p.Page[payloadOffset:], uint16(len(payload)))
	copy(p.Page[payloadOffset+2:], payload)

	// Shift slots [idx, count] right by one position
	slotsOffset := p.slotsOffset()

	if idx < count {
		copy(
			p.Page[slotsOffset+(idx+1)*BTreeItemIdSize:slotsOffset+(count+1)*BTreeItemIdSize],
			p.Page[slotsOffset+(idx)*BTreeItemIdSize:slotsOffset+(count)*BTreeItemIdSize],
		)
	}

	// write new slot at idx
	slotV := packBTreeItemId(entryOffset, ItemIdFlagNormal, uint16(entrySize))
	common.ByteOrder.PutUint16(p.Page[slotsOffset+idx*BTreeItemIdSize:], uint16(slotV))

	p.SetUpper(uint16(newUpper))
	p.SetLower(uint16(slotsOffset + (count+1)*BTreeItemIdSize))

	return nil
}
