package btree

import (
	"errors"
	"fmt"
	"math"

	"github.com/surajjagdev/ToyDB/internal/common"
)

// b tree only

type KeyType uint8

const (
	KeyTypeNull KeyType = iota
	KeyTypeInt32
	KeyTypeInt64
	KeyTypeFloat64
	KeyTypeBool
	KeyTypeText
)

const (
	UINIT32_SIGN_MASK uint32 = 1 << 31
	UINIT64_SIGN_MASK uint64 = 1 << 63
	NAN_CAN           uint64 = UINIT64_SIGN_MASK | (0x7FF << 52) | (1 << 51)
)

// Union of values
type KeyValue struct {
	Type    KeyType
	IsNull  bool
	Int32   int32
	Int64   int64
	Float64 float64
	Bool    bool
	Text    []byte
}

// constructors
func NullValue() KeyValue             { return KeyValue{IsNull: true} }
func Int32Value(v int32) KeyValue     { return KeyValue{Type: KeyTypeInt32, Int32: v} }
func Int64Value(v int64) KeyValue     { return KeyValue{Type: KeyTypeInt64, Int64: v} }
func Float64Value(v float64) KeyValue { return KeyValue{Type: KeyTypeFloat64, Float64: v} }
func BoolValue(v bool) KeyValue       { return KeyValue{Type: KeyTypeBool, Bool: v} }
func TextValue(v []byte) KeyValue     { return KeyValue{Type: KeyTypeText, Text: v} }

// Encoders to destination

// Keep as big endian for lexigraphical comparisons for uint32
func EncodeInt32(dst []byte, v int32) []byte {
	// convert int32 to uint32, w/o sign
	u := uint32(v) ^ UINIT32_SIGN_MASK

	return common.ByteOrderBigEndian.AppendUint32(dst, u)
}

// Decode int32 from key
func DecodeInt32(src []byte) (int32, error) {
	if len(src) < 4 {
		return 0, fmt.Errorf("btree: DecodeInt32: short buffer (%d < 4)", len(src))
	}

	u := common.ByteOrderBigEndian.Uint32(src)

	return int32(u ^ UINIT32_SIGN_MASK), nil
}

// Keep as big endian for lexigraphical comparisons for uint64
func EncodeInt64(dst []byte, v int64) []byte {
	// convert int32 to uint32, w/o sign
	u := uint64(v) ^ UINIT64_SIGN_MASK

	return common.ByteOrderBigEndian.AppendUint64(dst, u)
}

// Decode int64 from key
func DecodeInt64(src []byte) (int64, error) {
	if len(src) < 8 {
		return 0, fmt.Errorf("btree: DecodeInt64: short buffer (%d < 8)", len(src))
	}

	u := common.ByteOrderBigEndian.Uint64(src)

	return int64(u ^ UINIT64_SIGN_MASK), nil
}

func EncodeFloat64(dst []byte, v float64) []byte {
	var bits uint64

	switch {
	case math.IsNaN(v):
		bits = NAN_CAN
	case v == 0:
		bits = UINIT64_SIGN_MASK
	default:
		raw := math.Float64bits(v)
		if raw&UINIT64_SIGN_MASK != 0 {
			bits = ^raw
		} else {
			bits = raw | UINIT64_SIGN_MASK
		}
	}

	return common.ByteOrderBigEndian.AppendUint64(dst, bits)
}

func DecodeFloat64(src []byte) (float64, error) {
	if len(src) < 8 {
		return 0, fmt.Errorf("btree: DecodeFloat64: short buffer (%d < 8)", len(src))
	}
	bits := common.ByteOrderBigEndian.Uint64(src)
	// Reverse the encoding.
	var raw uint64
	switch {
	case bits == NAN_CAN:
		return math.NaN(), nil
	case bits == UINIT64_SIGN_MASK:
		return 0, nil
	case bits&UINIT64_SIGN_MASK != 0:
		// Was positive: flip sign bit only.
		raw = bits &^ UINIT64_SIGN_MASK
	default:
		// Was negative: flip all bits.
		raw = ^bits
	}
	return math.Float64frombits(raw), nil
}

func EncodeBool(dst []byte, v bool) []byte {
	if v {
		return append(dst, 0x1)
	}

	return append(dst, 0x00)
}

func DecodeBool(src []byte) (bool, error) {
	if len(src) < 1 {
		return false, fmt.Errorf("btree: DecodeBool: empty buffer")
	}
	switch src[0] {
	case 0x00:
		return false, nil
	case 0x01:
		return true, nil
	}
	return false, fmt.Errorf("btree: DecodeBool: invalid byte 0x%02x", src[0])
}

// Change every 0x00 byte in text to 0xFF
// mark end of text with 0x00
func EncodeText(dst []byte, text []byte) []byte {
	for _, s := range text {
		if s == 0x00 {
			dst = append(dst, 0x00, 0xFF)
		} else {
			dst = append(dst, s)
		}
	}

	return append(dst, 0x00, 0x00)
}

func DecodeText(src []byte) ([]byte, int, error) {
	var out []byte
	i := 0
	for {
		if i >= len(src) {
			return nil, 0, errors.New("btree: DecodeText: truncated (no terminator)")
		}
		b := src[i]
		if b != 0x00 {
			out = append(out, b)
			i++
			continue
		}
		// b == 0x00: must be followed by 0xFF (escaped null) or
		// 0x00 (terminator).
		if i+1 >= len(src) {
			return nil, 0, errors.New("btree: DecodeText: truncated escape")
		}
		next := src[i+1]
		switch next {
		case 0x00:
			return out, i + 2, nil
		case 0xFF:
			out = append(out, 0x00)
			i += 2
		default:
			return nil, 0, fmt.Errorf(
				"btree: DecodeText: invalid escape 0x00%02x at offset %d", next, i)
		}
	}
}

// Comparision functions
func compareInt32(a, b int32) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}

	return 0
}

func compareInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}

	return 0
}

func compareFloat64(a, b float64) int {
	aNaN, bNaN := math.IsNaN(a), math.IsNaN(b)
	switch {
	case aNaN && bNaN:
		return 0
	case aNaN:
		return 1
	case bNaN:
		return -1
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func compareBool(a, b bool) int {
	if a == b {
		return 0
	}
	if !a && b {
		return -1
	}

	return 1
}

func compareText(a, b []byte) int {
	n := min(len(a), len(b))

	// traverse both strings using smallest length
	for i := range n {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}

	// both strings are equal, but may not in length
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	}

	// both strings are equal in length and every char
	return 0
}

// CompareKeyValues compares two KeyValues with the same total order as
// bytes.Compare(EncodeKeyValues(a), EncodeKeyValues(b)). Returns -1, 0,
// or 1.
//
// NULLs sort before all non-NULLs.
func CompareKeyValues(a, b KeyValue) int {
	// handle null first
	switch {
	case a.IsNull && b.IsNull:
		return 0
	case a.IsNull:
		return -1
	case b.IsNull:
		return 1
	}

	if a.Type != b.Type {
		// Shouldnt happen, but if it does compare types
		if a.Type < b.Type {
			return -1
		}

		return 1
	}

	switch a.Type {
	case KeyTypeInt32:
		return compareInt32(a.Int32, b.Int32)
	case KeyTypeInt64:
		return compareInt64(a.Int64, b.Int64)
	case KeyTypeFloat64:
		return compareFloat64(a.Float64, b.Float64)
	case KeyTypeBool:
		return compareBool(a.Bool, b.Bool)
	case KeyTypeText:
		return compareText(a.Text, b.Text)
	}

	// KeyType null
	return 0
}

// Composite encodings
// EncodeKeyValues appends the encoding of kvs to dst. Each element is
// encoded as:
//
//   - NULL:  single byte 0x00
//   - value: single byte 0x01, then the type-specific encoding
//
// The 0x00/0x01 prefix makes NULLs sort before all non-NULLs, and makes
// multi-column concatenation unambiguous (each column contributes a
// self-delimiting fragment).
//
// Order preservation across columns: since every fragment has a unique
// leading byte (0x00 vs 0x01) and a self-delimiting body, byte-wise
// lexicographic comparison of the concatenation matches the lexicographic
// comparison of the KeyValue sequences.
func EncodeKeyValues(dst []byte, kvs []KeyValue) []byte {
	for _, kv := range kvs {
		if kv.IsNull {
			dst = append(dst, 0x00)
			continue
		}

		// append a delimeter
		dst = append(dst, 0x01)
		switch kv.Type {
		case KeyTypeInt32:
			dst = EncodeInt32(dst, kv.Int32)
		case KeyTypeInt64:
			dst = EncodeInt64(dst, kv.Int64)
		case KeyTypeFloat64:
			dst = EncodeFloat64(dst, kv.Float64)
		case KeyTypeBool:
			dst = EncodeBool(dst, kv.Bool)
		case KeyTypeText:
			dst = EncodeText(dst, kv.Text)
		}
	}

	return dst
}

// DecodeKeyValues decodes a composite key produced by EncodeKeyValues.
// The types slice tells the decoder how to interpret each column.
// Returns an error if src is malformed or truncated.
func DecodeKeyValues(src []byte, types []KeyType) ([]KeyValue, error) {
	out := make([]KeyValue, 0, len(types))

	i := 0

	for _, typ := range types {
		if i >= len(src) {
			return nil, fmt.Errorf("btree: DecodeKeyValues: truncated at column %d", len(out))
		}

		switch src[i] {
		case 0x00:
			out = append(out, NullValue())
			i++
			continue
		case 0x01:
			i++
		default:
			return nil, fmt.Errorf(
				"btree: DecodeKeyValues: invalid column prefix 0x%02x at offset %d",
				src[i], i)
		}

		var kv KeyValue

		switch typ {
		case KeyTypeInt32:
			v, err := DecodeInt32(src[i:])

			if err != nil {
				return nil, err
			}

			kv = Int32Value(v)
			i += 4
		case KeyTypeInt64:
			v, err := DecodeInt64(src[i:])

			if err != nil {
				return nil, err
			}

			kv = Int64Value(v)
			i += 8
		case KeyTypeFloat64:
			v, err := DecodeFloat64(src[i:])

			if err != nil {
				return nil, err
			}

			kv = Float64Value(v)
			i += 8
		case KeyTypeBool:
			v, err := DecodeBool(src[i:])

			if err != nil {
				return nil, err
			}

			kv = BoolValue(v)
			i += 1
		case KeyTypeText:
			v, n, err := DecodeText(src[i:])

			if err != nil {
				return nil, err
			}

			kv = TextValue(v)
			i += n
		default:
			return nil, fmt.Errorf("btree: DecodeKeyValues: unknown type %d", typ)
		}

		out = append(out, kv)
	}

	return out, nil
}
