package btree

import (
	"bytes"
	"math"
	"math/rand"
	"testing"
)

const fuzzIterations = 100_000

// -----------------------------------------------------------------------------
// Int32
// -----------------------------------------------------------------------------

func TestEncodeInt32_EdgeCases(t *testing.T) {
	cases := []int32{
		math.MinInt32, math.MinInt32 + 1, -100, -2, -1, 0, 1, 2, 100,
		math.MaxInt32 - 1, math.MaxInt32,
	}
	for i := 0; i < len(cases)-1; i++ {
		a, b := cases[i], cases[i+1]
		encA := EncodeInt32(nil, a)
		encB := EncodeInt32(nil, b)
		if len(encA) != 4 || len(encB) != 4 {
			t.Fatalf("encoded length = %d/%d, want 4/4", len(encA), len(encB))
		}
		if c := bytes.Compare(encA, encB); c >= 0 {
			t.Errorf("%d < %d but enc compare = %d (encA=%x encB=%x)",
				a, b, c, encA, encB)
		}
	}

	for _, v := range cases {
		enc := EncodeInt32(nil, v)
		got, err := DecodeInt32(enc)
		if err != nil {
			t.Fatalf("DecodeInt32(%d): %v", v, err)
		}
		if got != v {
			t.Errorf("round-trip: got %d, want %d", got, v)
		}
	}
}

func TestEncodeInt32_Fuzz(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < fuzzIterations; i++ {
		a := int32(rng.Uint32())
		b := int32(rng.Uint32())
		assertOrderInt32(t, a, b)
	}
}

func assertOrderInt32(t *testing.T, a, b int32) {
	t.Helper()
	encA := EncodeInt32(nil, a)
	encB := EncodeInt32(nil, b)
	want := compareInt32(a, b)
	got := bytes.Compare(encA, encB)
	if sign(want) != sign(got) {
		t.Fatalf("int32 (%d, %d): want sign=%d, got sign=%d\n  encA=%x\n  encB=%x",
			a, b, sign(want), sign(got), encA, encB)
	}
}

// -----------------------------------------------------------------------------
// Int64
// -----------------------------------------------------------------------------

func TestEncodeInt64_EdgeCases(t *testing.T) {
	cases := []int64{
		math.MinInt64, math.MinInt64 + 1, -1 << 32, -1, 0, 1, 1 << 32,
		math.MaxInt64 - 1, math.MaxInt64,
	}
	for i := 0; i < len(cases)-1; i++ {
		a, b := cases[i], cases[i+1]
		encA := EncodeInt64(nil, a)
		encB := EncodeInt64(nil, b)
		if len(encA) != 8 || len(encB) != 8 {
			t.Fatalf("encoded length = %d/%d, want 8/8", len(encA), len(encB))
		}
		if c := bytes.Compare(encA, encB); c >= 0 {
			t.Errorf("%d < %d but enc compare = %d", a, b, c)
		}
	}
	for _, v := range cases {
		got, err := DecodeInt64(EncodeInt64(nil, v))
		if err != nil {
			t.Fatalf("DecodeInt64: %v", err)
		}
		if got != v {
			t.Errorf("round-trip: got %d, want %d", got, v)
		}
	}
}

func TestEncodeInt64_Fuzz(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < fuzzIterations; i++ {
		a := int64(rng.Uint64())
		b := int64(rng.Uint64())
		encA := EncodeInt64(nil, a)
		encB := EncodeInt64(nil, b)
		want := compareInt64(a, b)
		got := bytes.Compare(encA, encB)
		if sign(want) != sign(got) {
			t.Fatalf("int64 (%d, %d): want sign=%d, got sign=%d", a, b, sign(want), sign(got))
		}
	}
}

// -----------------------------------------------------------------------------
// Float64
// -----------------------------------------------------------------------------

// TestEncodeFloat64_EdgeCases verifies the encoding is a strict total order
// on the float value space. The cases slice MUST be sorted ascending; the
// test asserts each consecutive pair is ordered correctly.
//
// Ascending order: -Inf < -Max < -1 < -0.5 < -SmallestNonzero < 0 <
// SmallestNonzero < 0.5 < 1 < Max < +Inf < NaN.
func TestEncodeFloat64_EdgeCases(t *testing.T) {
	cases := []float64{
		math.Inf(-1),
		-math.MaxFloat64,
		-1.0,
		-0.5,
		-math.SmallestNonzeroFloat64, // ≈ -4.94e-324, tiny negative
		0,                            // +0.0
		math.SmallestNonzeroFloat64,  // ≈ +4.94e-324, tiny positive
		0.5,
		1.0,
		math.MaxFloat64,
		math.Inf(1),
		math.NaN(),
	}
	for i := 0; i < len(cases)-1; i++ {
		a, b := cases[i], cases[i+1]
		encA := EncodeFloat64(nil, a)
		encB := EncodeFloat64(nil, b)
		if len(encA) != 8 || len(encB) != 8 {
			t.Fatalf("encoded length = %d/%d, want 8/8", len(encA), len(encB))
		}
		if c := bytes.Compare(encA, encB); c >= 0 {
			t.Errorf("%v < %v but enc compare = %d (encA=%x encB=%x)",
				a, b, c, encA, encB)
		}
	}

	// -0.0 and +0.0 must encode identically.
	encNeg := EncodeFloat64(nil, math.Copysign(0, -1))
	encPos := EncodeFloat64(nil, 0)
	if !bytes.Equal(encNeg, encPos) {
		t.Errorf("-0.0 vs +0.0 encodings differ: %x vs %x", encNeg, encPos)
	}

	// All NaN bit patterns encode identically.
	nanA := math.NaN()
	nanB := math.Float64frombits(0x7FF8000000000001)
	nanC := math.Float64frombits(0xFFF8000000000000)
	if !bytes.Equal(EncodeFloat64(nil, nanA), EncodeFloat64(nil, nanB)) ||
		!bytes.Equal(EncodeFloat64(nil, nanA), EncodeFloat64(nil, nanC)) {
		t.Error("distinct NaN bit patterns encode to distinct bytes")
	}

	// Decode round-trip (skip NaN, which we canonicalize).
	for _, v := range cases {
		if math.IsNaN(v) {
			continue
		}
		got, err := DecodeFloat64(EncodeFloat64(nil, v))
		if err != nil {
			t.Fatalf("DecodeFloat64: %v", err)
		}
		if v == 0 {
			// -0.0 canonicalized to +0.0.
			if got != 0 {
				t.Errorf("round-trip: got %v, want 0", got)
			}
			continue
		}
		if got != v {
			t.Errorf("round-trip: got %v, want %v", got, v)
		}
	}
}

func TestEncodeFloat64_Fuzz(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < fuzzIterations; i++ {
		a := math.Float64frombits(rng.Uint64())
		b := math.Float64frombits(rng.Uint64())
		encA := EncodeFloat64(nil, a)
		encB := EncodeFloat64(nil, b)
		want := compareFloat64(a, b)
		got := bytes.Compare(encA, encB)
		if sign(want) != sign(got) {
			t.Fatalf("float64 (bits=%016x, bits=%016x): want sign=%d, got sign=%d",
				math.Float64bits(a), math.Float64bits(b), sign(want), sign(got))
		}
	}
}

// -----------------------------------------------------------------------------
// Bool
// -----------------------------------------------------------------------------

func TestEncodeBool(t *testing.T) {
	encF := EncodeBool(nil, false)
	encT := EncodeBool(nil, true)
	if !bytes.Equal(encF, []byte{0x00}) {
		t.Errorf("false encoded as %x, want 00", encF)
	}
	if !bytes.Equal(encT, []byte{0x01}) {
		t.Errorf("true encoded as %x, want 01", encT)
	}
	if c := bytes.Compare(encF, encT); c >= 0 {
		t.Errorf("false < true violated: enc compare = %d", c)
	}
	for _, v := range []bool{false, true} {
		got, err := DecodeBool(EncodeBool(nil, v))
		if err != nil {
			t.Fatalf("DecodeBool: %v", err)
		}
		if got != v {
			t.Errorf("round-trip: got %v, want %v", got, v)
		}
	}
}

// -----------------------------------------------------------------------------
// Text
// -----------------------------------------------------------------------------

func TestEncodeText_EdgeCases(t *testing.T) {
	cases := [][]byte{
		{},
		[]byte("a"),
		[]byte("ab"),
		[]byte("abc"),
		{0x00},
		{0x00, 0x00},
		[]byte("a\x00b"),
		[]byte("a\x00"),
		{0x00, 'b'},
		[]byte("abc\xff"),
	}
	for i := 0; i < len(cases)-1; i++ {
		a, b := cases[i], cases[i+1]
		encA := EncodeText(nil, a)
		encB := EncodeText(nil, b)
		want := compareText(a, b)
		got := bytes.Compare(encA, encB)
		if sign(want) != sign(got) {
			t.Errorf("text (%x, %x): want sign=%d, got sign=%d\n  encA=%x\n  encB=%x",
				a, b, sign(want), sign(got), encA, encB)
		}
	}

	for _, s := range cases {
		enc := EncodeText(nil, s)
		got, n, err := DecodeText(enc)
		if err != nil {
			t.Fatalf("DecodeText(%x): %v", s, err)
		}
		if n != len(enc) {
			t.Errorf("DecodeText(%x): consumed %d of %d", s, n, len(enc))
		}
		if !bytes.Equal(got, s) {
			t.Errorf("round-trip: got %x, want %x", got, s)
		}
	}
}

func TestEncodeText_Fuzz(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < fuzzIterations; i++ {
		a := randBytes(rng, 0, 20)
		b := randBytes(rng, 0, 20)
		encA := EncodeText(nil, a)
		encB := EncodeText(nil, b)
		want := compareText(a, b)
		got := bytes.Compare(encA, encB)
		if sign(want) != sign(got) {
			t.Fatalf("text (%x, %x): want sign=%d, got sign=%d", a, b, sign(want), sign(got))
		}

		dec, n, err := DecodeText(encA)
		if err != nil {
			t.Fatalf("DecodeText: %v", err)
		}
		if n != len(encA) {
			t.Fatalf("DecodeText consumed %d of %d", n, len(encA))
		}
		if !bytes.Equal(dec, a) {
			t.Fatalf("text round-trip: got %x, want %x", dec, a)
		}
	}
}

// -----------------------------------------------------------------------------
// Composite
// -----------------------------------------------------------------------------

func TestEncodeKeyValues_MultiColumn(t *testing.T) {
	// Two columns: (int32, text). Smaller first column wins; equal first
	// column falls through to second.
	cases := [][]KeyValue{
		{Int32Value(1), TextValue([]byte("a"))},
		{Int32Value(1), TextValue([]byte("b"))},
		{Int32Value(2), TextValue([]byte("a"))},
		{Int32Value(2), TextValue([]byte("b"))},
	}
	for i := 0; i < len(cases)-1; i++ {
		a, b := cases[i], cases[i+1]
		encA := EncodeKeyValues(nil, a)
		encB := EncodeKeyValues(nil, b)
		want := sign(compareSlices(a, b))
		got := sign(bytes.Compare(encA, encB))
		if want != got {
			t.Errorf("multi-column (%v, %v): want sign=%d, got sign=%d",
				a, b, want, got)
		}
	}
}

func TestEncodeKeyValues_NullOrdering(t *testing.T) {
	null := NullValue()
	nonNull := Int32Value(0)

	encNull := EncodeKeyValues(nil, []KeyValue{null})
	encNonNull := EncodeKeyValues(nil, []KeyValue{nonNull})
	if c := bytes.Compare(encNull, encNonNull); c >= 0 {
		t.Errorf("NULL must encode before non-NULL; enc compare = %d", c)
	}

	if !bytes.Equal(EncodeKeyValues(nil, []KeyValue{null}),
		EncodeKeyValues(nil, []KeyValue{null})) {
		t.Error("NULL encodes non-deterministically")
	}

	// NULL in second column: (1, NULL) < (1, 0).
	a := EncodeKeyValues(nil, []KeyValue{Int32Value(1), NullValue()})
	b := EncodeKeyValues(nil, []KeyValue{Int32Value(1), Int32Value(0)})
	if c := bytes.Compare(a, b); c >= 0 {
		t.Errorf("(1, NULL) must encode before (1, 0); enc compare = %d", c)
	}
}

func TestEncodeKeyValues_RoundTrip(t *testing.T) {
	kvs := []KeyValue{
		Int32Value(-42),
		Int64Value(1 << 40),
		Float64Value(3.14),
		BoolValue(true),
		TextValue([]byte("hello\x00world")),
		NullValue(),
	}
	types := []KeyType{
		KeyTypeInt32, KeyTypeInt64, KeyTypeFloat64,
		KeyTypeBool, KeyTypeText, KeyTypeNull,
	}
	enc := EncodeKeyValues(nil, kvs)
	dec, err := DecodeKeyValues(enc, types)
	if err != nil {
		t.Fatalf("DecodeKeyValues: %v", err)
	}
	if len(dec) != len(kvs) {
		t.Fatalf("decoded %d, want %d", len(dec), len(kvs))
	}
	for i := range kvs {
		if !kvEqual(kvs[i], dec[i]) {
			t.Errorf("column %d: got %+v, want %+v", i, dec[i], kvs[i])
		}
	}
}

// TestEncodeKeyValues_Fuzz verifies order preservation on multi-column
// composite keys.
//
// Contract: both keys in a comparison share the SAME type sequence per
// column. This is what a schema guarantees (each column has one declared
// type). Values may be NULL or non-NULL independently. The encoder
// requires this contract because it has no schema access — it trusts the
// caller to have consistent types across the two keys being compared.
//
// The prior version of this test generated keys with independent random
// types per column, which broke the contract and produced false
// failures. See the git history for details.
func TestEncodeKeyValues_Fuzz(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < fuzzIterations; i++ {
		n := 1 + rng.Intn(4)
		types := make([]KeyType, n)
		for j := range types {
			types[j] = randomKeyType(rng)
		}
		a := randKeyValuesOfTypes(rng, types)
		b := randKeyValuesOfTypes(rng, types)

		encA := EncodeKeyValues(nil, a)
		encB := EncodeKeyValues(nil, b)

		want := sign(compareSlices(a, b))
		got := sign(bytes.Compare(encA, encB))
		if want != got {
			t.Fatalf("composite (%v, %v) types=%v: want sign=%d, got sign=%d\n  encA=%x\n  encB=%x",
				a, b, types, want, got, encA, encB)
		}
	}
}

// TestCompareMatchesEncoding is a meta-test: for the same fuzz corpus,
// CompareKeyValues and bytes.Compare(encoding) must agree on every pair.
// If this fails, there's a mismatch between the canonical order and the
// encoded order — a bug that would manifest as silent B-tree corruption.
func TestCompareMatchesEncoding(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < fuzzIterations; i++ {
		a := randKeyValue(rng)
		b := randKeyValue(rng)
		// Skip cross-type comparisons: CompareKeyValues falls back to
		// type-order for those, which the encoder can't replicate (it
		// assumes same-typed columns within a single key).
		if !a.IsNull && !b.IsNull && a.Type != b.Type {
			continue
		}
		encA := EncodeKeyValues(nil, []KeyValue{a})
		encB := EncodeKeyValues(nil, []KeyValue{b})
		want := sign(CompareKeyValues(a, b))
		got := sign(bytes.Compare(encA, encB))
		if want != got {
			t.Fatalf("a=%+v b=%+v: CompareKeyValues sign=%d, encoding sign=%d",
				a, b, want, got)
		}
	}
}

func TestDecodeKeyValues_Malformed(t *testing.T) {
	cases := []struct {
		name  string
		src   []byte
		types []KeyType
	}{
		{"empty", nil, []KeyType{KeyTypeInt32}},
		{"truncated prefix", []byte{}, []KeyType{KeyTypeInt32}},
		{"truncated int32", []byte{0x01, 0x00}, []KeyType{KeyTypeInt32}},
		{"invalid prefix", []byte{0x42}, []KeyType{KeyTypeInt32}},
		{"truncated text", []byte{0x01, 0x61}, []KeyType{KeyTypeText}},
		{"invalid escape", []byte{0x01, 0x61, 0x00, 0x42}, []KeyType{KeyTypeText}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := DecodeKeyValues(c.src, c.types); err == nil {
				t.Errorf("expected error, got nil")
			}
		})
	}
}

// -----------------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------------

func sign(x int) int {
	switch {
	case x < 0:
		return -1
	case x > 0:
		return 1
	}
	return 0
}

func randBytes(rng *rand.Rand, minLen, maxLen int) []byte {
	n := minLen
	if maxLen > minLen {
		n += rng.Intn(maxLen - minLen + 1)
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(rng.Intn(256))
	}
	return b
}

// randomKeyType returns a non-NULL KeyType.
//
// KeyTypeNull (0) is deliberately excluded. It's a sentinel for "NULL
// slot in a typed composite key", not a value type. NullValue() (with
// IsNull=true) is how callers express NULL. If a KeyValue has
// Type=KeyTypeNull but IsNull=false, the encoder emits only the 0x01
// prefix byte with no body, and CompareKeyValues returns 0 for that
// column — creating ambiguity. Excluding it keeps the fuzz contract
// clean.
func randomKeyType(rng *rand.Rand) KeyType {
	return KeyType(1 + rng.Intn(5)) // 1..5: Int32, Int64, Float64, Bool, Text
}

// randKeyValuesOfTypes builds one composite key with the given per-column
// types. Each column is independently NULL (10% chance) or a random value
// of its declared type.
func randKeyValuesOfTypes(rng *rand.Rand, types []KeyType) []KeyValue {
	out := make([]KeyValue, len(types))
	for i, typ := range types {
		if rng.Intn(10) == 0 {
			out[i] = NullValue()
		} else {
			out[i] = randomValueOfType(rng, typ)
		}
	}
	return out
}

func randomValueOfType(rng *rand.Rand, typ KeyType) KeyValue {
	switch typ {
	case KeyTypeInt32:
		return Int32Value(int32(rng.Uint32()))
	case KeyTypeInt64:
		return Int64Value(int64(rng.Uint64()))
	case KeyTypeFloat64:
		return Float64Value(math.Float64frombits(rng.Uint64()))
	case KeyTypeBool:
		return BoolValue(rng.Intn(2) == 0)
	case KeyTypeText:
		return TextValue(randBytes(rng, 0, 10))
	}
	// Unreachable — randomKeyType never returns KeyTypeNull.
	return NullValue()
}

// randKeyValue returns a single KeyValue with a random type (or NULL).
// Used by TestCompareMatchesEncoding, which has its own cross-type skip
// guard.
func randKeyValue(rng *rand.Rand) KeyValue {
	if rng.Intn(10) == 0 {
		return NullValue()
	}
	return randomValueOfType(rng, randomKeyType(rng))
}

func compareSlices(a, b []KeyValue) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if c := CompareKeyValues(a[i], b[i]); c != 0 {
			return c
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	}
	return 0
}

func kvEqual(a, b KeyValue) bool {
	if a.IsNull != b.IsNull {
		return false
	}
	if a.IsNull {
		return true
	}
	if a.Type != b.Type {
		return false
	}
	switch a.Type {
	case KeyTypeInt32:
		return a.Int32 == b.Int32
	case KeyTypeInt64:
		return a.Int64 == b.Int64
	case KeyTypeFloat64:
		// Canonicalized: NaN == NaN, -0 == +0.
		return compareFloat64(a.Float64, b.Float64) == 0
	case KeyTypeBool:
		return a.Bool == b.Bool
	case KeyTypeText:
		return bytes.Equal(a.Text, b.Text)
	}
	return false
}
