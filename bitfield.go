package miniredis

import (
	"math"
	"strconv"
	"strings"
)

// Helpers for BITFIELD and BITFIELD_RO. These follow bitfieldGeneric() and
// friends in Redis' src/bitops.c.

const (
	msgBitfieldType     = "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is."
	msgBitfieldOverflow = "ERR Invalid OVERFLOW type specified"
	msgBitfieldRO       = "ERR BITFIELD_RO only supports the GET subcommand"
	msgBitOffset        = "ERR bit offset is not an integer or out of range"
)

type bitfieldOpcode int

const (
	bitfieldGet bitfieldOpcode = iota
	bitfieldSet
	bitfieldIncrby
)

type bitfieldOverflow int

const (
	bitfieldWrap bitfieldOverflow = iota
	bitfieldSat
	bitfieldFail
)

type bitfieldOp struct {
	opcode   bitfieldOpcode
	signed   bool
	bits     uint
	offset   uint64
	value    int64 // SET value or INCRBY increment
	overflow bitfieldOverflow
}

// parseBitfield parses the subcommands of BITFIELD. It returns the operations,
// whether they are all GETs, and an error message if the arguments are invalid.
func parseBitfield(args []string) ([]bitfieldOp, bool, string) {
	var (
		ops      []bitfieldOp
		overflow = bitfieldWrap
		readonly = true
	)
	for i := 0; i < len(args); i++ {
		rem := len(args) - i - 1
		var op bitfieldOp
		switch sub := strings.ToUpper(args[i]); {
		case sub == "GET" && rem >= 2:
			op.opcode = bitfieldGet
		case sub == "SET" && rem >= 3:
			op.opcode = bitfieldSet
		case sub == "INCRBY" && rem >= 3:
			op.opcode = bitfieldIncrby
		case sub == "OVERFLOW" && rem >= 1:
			i++
			switch strings.ToUpper(args[i]) {
			case "WRAP":
				overflow = bitfieldWrap
			case "SAT":
				overflow = bitfieldSat
			case "FAIL":
				overflow = bitfieldFail
			default:
				return nil, false, msgBitfieldOverflow
			}
			continue
		default:
			return nil, false, msgSyntaxError
		}

		signed, bits, ok := parseBitfieldType(args[i+1])
		if !ok {
			return nil, false, msgBitfieldType
		}
		offset, ok := parseBitfieldOffset(args[i+2], bits)
		if !ok {
			return nil, false, msgBitOffset
		}
		op.signed, op.bits, op.offset, op.overflow = signed, bits, offset, overflow

		if op.opcode != bitfieldGet {
			readonly = false
			v, ok := parseBitfieldInt(args[i+3])
			if !ok {
				return nil, false, msgInvalidInt
			}
			op.value = v
			i++
		}
		ops = append(ops, op)
		i += 2
	}
	return ops, readonly, ""
}

// parseBitfieldType parses "i<bits>" (1-64 bits) or "u<bits>" (1-63 bits).
func parseBitfieldType(s string) (bool, uint, bool) {
	if len(s) < 2 || (s[0] != 'i' && s[0] != 'u') {
		return false, 0, false
	}
	signed := s[0] == 'i'
	n, ok := parseBitfieldInt(s[1:])
	if !ok || n < 1 || (signed && n > 64) || (!signed && n > 63) {
		return false, 0, false
	}
	return signed, uint(n), true
}

// parseBitfieldOffset parses a bit offset. "#<n>" means n times the width of
// the type.
func parseBitfieldOffset(s string, bits uint) (uint64, bool) {
	hash := strings.HasPrefix(s, "#")
	if hash {
		s = s[1:]
	}
	n, ok := parseBitfieldInt(s)
	if !ok {
		return 0, false
	}
	if hash {
		// Overflow wraps, as it does in Redis.
		n *= int64(bits)
	}
	if n < 0 || n>>3 >= maxStringLength {
		return 0, false
	}
	return uint64(n), true
}

// parseBitfieldInt parses an int64 the way Redis' string2ll() does, which
// rejects a leading '+', leading zeros, and "-0".
func parseBitfieldInt(s string) (int64, bool) {
	if s == "0" {
		return 0, true
	}
	digits := strings.TrimPrefix(s, "-")
	if digits == "" || digits[0] < '1' || digits[0] > '9' {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

// getUnsignedBitfield reads a big-endian unsigned integer of 'bits' bits,
// starting at bit 'offset'. Bits past the end of v read as 0.
func getUnsignedBitfield(v []byte, offset uint64, bits uint) uint64 {
	var res uint64
	for j := uint64(0); j < uint64(bits); j++ {
		byteNr := (offset + j) >> 3
		res <<= 1
		if byteNr < uint64(len(v)) && v[byteNr]&(0x80>>((offset+j)&7)) != 0 {
			res |= 1
		}
	}
	return res
}

// getSignedBitfield is getUnsignedBitfield, sign extended.
func getSignedBitfield(v []byte, offset uint64, bits uint) int64 {
	u := getUnsignedBitfield(v, offset, bits)
	if bits < 64 && u&(1<<(bits-1)) != 0 {
		u |= math.MaxUint64 << bits
	}
	return int64(u)
}

// setUnsignedBitfield writes the lowest 'bits' bits of 'value', big-endian,
// starting at bit 'offset'. v must be long enough.
func setUnsignedBitfield(v []byte, offset uint64, bits uint, value uint64) {
	for j := uint64(0); j < uint64(bits); j++ {
		byteNr := (offset + j) >> 3
		mask := byte(0x80 >> ((offset + j) & 7))
		if value&(1<<(uint64(bits)-1-j)) != 0 {
			v[byteNr] |= mask
		} else {
			v[byteNr] &^= mask
		}
	}
}

// checkUnsignedBitfieldOverflow returns 1 on overflow, -1 on underflow, and 0
// otherwise. On overflow and underflow it also returns the value to store for
// WRAP and SAT.
func checkUnsignedBitfieldOverflow(value uint64, incr int64, bits uint, ow bitfieldOverflow) (int, uint64) {
	max := uint64(1)<<bits - 1 // bits is at most 63
	maxincr := int64(max - value)
	minincr := -int64(value)
	wrap := func() uint64 {
		return (value + uint64(incr)) &^ (math.MaxUint64 << bits)
	}

	if value > max || (incr > 0 && incr > maxincr) {
		switch ow {
		case bitfieldWrap:
			return 1, wrap()
		case bitfieldSat:
			return 1, max
		}
		return 1, 0
	}
	if incr < 0 && incr < minincr {
		switch ow {
		case bitfieldWrap:
			return -1, wrap()
		case bitfieldSat:
			return -1, 0
		}
		return -1, 0
	}
	return 0, 0
}

// checkSignedBitfieldOverflow is checkUnsignedBitfieldOverflow for signed
// fields.
func checkSignedBitfieldOverflow(value, incr int64, bits uint, ow bitfieldOverflow) (int, int64) {
	max := int64(math.MaxInt64)
	if bits < 64 {
		max = int64(1)<<(bits-1) - 1
	}
	min := -max - 1
	// These can overflow, but they're only used after checking the range of
	// value, when they don't. Go integer overflow wraps, same as the cast in
	// Redis.
	maxincr := int64(uint64(max) - uint64(value))
	minincr := min - value
	wrap := func() int64 {
		c := uint64(value) + uint64(incr)
		if bits < 64 {
			mask := uint64(math.MaxUint64) << bits
			if c&(1<<(bits-1)) != 0 {
				c |= mask
			} else {
				c &^= mask
			}
		}
		return int64(c)
	}

	if value > max || (bits != 64 && incr > maxincr) || (value >= 0 && incr > 0 && incr > maxincr) {
		switch ow {
		case bitfieldWrap:
			return 1, wrap()
		case bitfieldSat:
			return 1, max
		}
		return 1, 0
	}
	if value < min || (bits != 64 && incr < minincr) || (value < 0 && incr < 0 && incr < minincr) {
		switch ow {
		case bitfieldWrap:
			return -1, wrap()
		case bitfieldSat:
			return -1, min
		}
		return -1, 0
	}
	return 0, 0
}

// bitfieldResult is the reply for a single BITFIELD operation. Failed is set
// when OVERFLOW FAIL prevented a write; the reply is then a null.
type bitfieldResult struct {
	value  int64
	failed bool
}

// runBitfield executes ops on v, which must be long enough for every write.
// It returns the replies, and whether any write changed v.
func runBitfield(v []byte, ops []bitfieldOp) ([]bitfieldResult, bool) {
	res := make([]bitfieldResult, 0, len(ops))
	changed := false
	for _, op := range ops {
		if op.opcode == bitfieldGet {
			if op.signed {
				res = append(res, bitfieldResult{value: getSignedBitfield(v, op.offset, op.bits)})
			} else {
				res = append(res, bitfieldResult{value: int64(getUnsignedBitfield(v, op.offset, op.bits))})
			}
			continue
		}

		var (
			overflow   int
			oldU, newU uint64
			reply      int64
		)
		if op.signed {
			old := getSignedBitfield(v, op.offset, op.bits)
			var nv, wrapped int64
			if op.opcode == bitfieldIncrby {
				overflow, wrapped = checkSignedBitfieldOverflow(old, op.value, op.bits, op.overflow)
				nv = old + op.value
				if overflow != 0 {
					nv = wrapped
				}
				reply = nv
			} else {
				nv = op.value
				overflow, wrapped = checkSignedBitfieldOverflow(nv, 0, op.bits, op.overflow)
				if overflow != 0 {
					nv = wrapped
				}
				reply = old
			}
			oldU, newU = uint64(old), uint64(nv)
		} else {
			old := getUnsignedBitfield(v, op.offset, op.bits)
			var nv, wrapped uint64
			if op.opcode == bitfieldIncrby {
				overflow, wrapped = checkUnsignedBitfieldOverflow(old, op.value, op.bits, op.overflow)
				nv = old + uint64(op.value)
				if overflow != 0 {
					nv = wrapped
				}
				reply = int64(nv)
			} else {
				nv = uint64(op.value)
				overflow, wrapped = checkUnsignedBitfieldOverflow(nv, 0, op.bits, op.overflow)
				if overflow != 0 {
					nv = wrapped
				}
				reply = int64(old)
			}
			oldU, newU = old, nv
		}

		if overflow != 0 && op.overflow == bitfieldFail {
			res = append(res, bitfieldResult{failed: true})
			continue
		}
		res = append(res, bitfieldResult{value: reply})
		setUnsignedBitfield(v, op.offset, op.bits, newU)
		if oldU != newU {
			changed = true
		}
	}
	return res, changed
}
