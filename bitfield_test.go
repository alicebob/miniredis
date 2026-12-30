package miniredis

import (
	"math"
	"math/rand"
	"testing"
)

// Compare the overflow checks with plain arithmetic, for every value of the
// small widths.
func TestBitfieldOverflowSmall(t *testing.T) {
	for bits := uint(1); bits <= 8; bits++ {
		umax := int64(1)<<bits - 1
		smax := int64(1)<<(bits-1) - 1
		smin := -smax - 1
		for incr := int64(-300); incr <= 300; incr++ {
			for v := int64(0); v <= umax; v++ {
				sum := v + incr
				wantDir := 0
				if sum > umax {
					wantDir = 1
				} else if sum < 0 {
					wantDir = -1
				}
				dir, wrapped := checkUnsignedBitfieldOverflow(uint64(v), incr, bits, bitfieldWrap)
				if dir != wantDir {
					t.Fatalf("u%d %d%+d: overflow %d, want %d", bits, v, incr, dir, wantDir)
				}
				if dir != 0 {
					if want := uint64(((sum % (umax + 1)) + umax + 1) % (umax + 1)); wrapped != want {
						t.Fatalf("u%d %d%+d: wrapped to %d, want %d", bits, v, incr, wrapped, want)
					}
					_, sat := checkUnsignedBitfieldOverflow(uint64(v), incr, bits, bitfieldSat)
					if want := uint64(clamp(sum, 0, umax)); sat != want {
						t.Fatalf("u%d %d%+d: saturated to %d, want %d", bits, v, incr, sat, want)
					}
				}
			}

			for v := smin; v <= smax; v++ {
				sum := v + incr
				wantDir := 0
				if sum > smax {
					wantDir = 1
				} else if sum < smin {
					wantDir = -1
				}
				dir, wrapped := checkSignedBitfieldOverflow(v, incr, bits, bitfieldWrap)
				if dir != wantDir {
					t.Fatalf("i%d %d%+d: overflow %d, want %d", bits, v, incr, dir, wantDir)
				}
				if dir != 0 {
					span := umax + 1
					want := ((sum-smin)%span+span)%span + smin
					if wrapped != want {
						t.Fatalf("i%d %d%+d: wrapped to %d, want %d", bits, v, incr, wrapped, want)
					}
					_, sat := checkSignedBitfieldOverflow(v, incr, bits, bitfieldSat)
					if want := clamp(sum, smin, smax); sat != want {
						t.Fatalf("i%d %d%+d: saturated to %d, want %d", bits, v, incr, sat, want)
					}
				}
			}
		}
	}
}

func clamp(v, lo, hi int64) int64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func TestBitfieldOverflowWide(t *testing.T) {
	type check struct {
		value, incr int64
		dir         int
		wrap, sat   int64
	}
	for _, c := range []check{
		{math.MaxInt64, 1, 1, math.MinInt64, math.MaxInt64},
		{math.MaxInt64, math.MaxInt64, 1, -2, math.MaxInt64},
		{math.MinInt64, -1, -1, math.MaxInt64, math.MinInt64},
		{math.MinInt64, math.MinInt64, -1, 0, math.MinInt64},
		{math.MinInt64, math.MaxInt64, 0, 0, 0},
		{-1, math.MinInt64, -1, math.MaxInt64, math.MinInt64},
		{0, math.MinInt64, 0, 0, 0},
		{1, math.MaxInt64, 1, math.MinInt64, math.MaxInt64},
	} {
		dir, wrap := checkSignedBitfieldOverflow(c.value, c.incr, 64, bitfieldWrap)
		_, sat := checkSignedBitfieldOverflow(c.value, c.incr, 64, bitfieldSat)
		if dir != c.dir || (dir != 0 && (wrap != c.wrap || sat != c.sat)) {
			t.Errorf("i64 %d%+d: got %d/%d/%d, want %d/%d/%d", c.value, c.incr, dir, wrap, sat, c.dir, c.wrap, c.sat)
		}
	}

	const u63max = uint64(math.MaxInt64)
	for _, c := range []struct {
		value     uint64
		incr      int64
		dir       int
		wrap, sat uint64
	}{
		{u63max, 1, 1, 0, u63max},
		{0, -1, -1, u63max, 0},
		{0, math.MaxInt64, 0, 0, 0},
		{0, math.MinInt64, -1, 0, 0},
		{1, math.MaxInt64, 1, 0, u63max},
	} {
		dir, wrap := checkUnsignedBitfieldOverflow(c.value, c.incr, 63, bitfieldWrap)
		_, sat := checkUnsignedBitfieldOverflow(c.value, c.incr, 63, bitfieldSat)
		if dir != c.dir || (dir != 0 && (wrap != c.wrap || sat != c.sat)) {
			t.Errorf("u63 %d%+d: got %d/%d/%d, want %d/%d/%d", c.value, c.incr, dir, wrap, sat, c.dir, c.wrap, c.sat)
		}
	}
}

// Writing a field and reading it back gives the same value, and leaves the
// bits around it alone.
func TestBitfieldGetSet(t *testing.T) {
	rnd := rand.New(rand.NewSource(42))
	for i := 0; i < 20000; i++ {
		bits := uint(rnd.Intn(64) + 1)
		offset := uint64(rnd.Intn(40))
		buf := make([]byte, 16)
		rnd.Read(buf)
		orig := append([]byte(nil), buf...)

		value := rnd.Uint64()
		setUnsignedBitfield(buf, offset, bits, value)

		mask := uint64(math.MaxUint64)
		if bits < 64 {
			mask = 1<<bits - 1
		}
		if got := getUnsignedBitfield(buf, offset, bits); got != value&mask {
			t.Fatalf("u%d at %d: got %x, want %x", bits, offset, got, value&mask)
		}
		wantSigned := int64(value<<(64-bits)) >> (64 - bits)
		if got := getSignedBitfield(buf, offset, bits); got != wantSigned {
			t.Fatalf("i%d at %d: got %d, want %d", bits, offset, got, wantSigned)
		}
		for b := uint64(0); b < 128; b++ {
			if b >= offset && b < offset+uint64(bits) {
				continue
			}
			if getUnsignedBitfield(buf, b, 1) != getUnsignedBitfield(orig, b, 1) {
				t.Fatalf("u%d at %d: changed bit %d", bits, offset, b)
			}
		}
	}

	// Reading past the end gives zeros.
	equals(t, uint64(0xa0), getUnsignedBitfield([]byte{0xa}, 4, 8))
	equals(t, int64(-96), getSignedBitfield([]byte{0xa}, 4, 8))
	equals(t, uint64(0), getUnsignedBitfield(nil, 1000, 64))
}

func TestParseBitfieldInt(t *testing.T) {
	for s, want := range map[string]int64{
		"0":                    0,
		"1":                    1,
		"-1":                   -1,
		"9223372036854775807":  math.MaxInt64,
		"-9223372036854775808": math.MinInt64,
	} {
		got, ok := parseBitfieldInt(s)
		if !ok || got != want {
			t.Errorf("%q: got %d/%v, want %d", s, got, ok, want)
		}
	}
	for _, s := range []string{"", "-", "+1", "01", "-0", "00", "1 ", " 1", "1e3", "0x10", "1_000", "9223372036854775808"} {
		if _, ok := parseBitfieldInt(s); ok {
			t.Errorf("%q: should not parse", s)
		}
	}
}
