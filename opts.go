package miniredis

import (
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/alicebob/miniredis/v2/server"
)

// errNotCanonical is returned by parseInt64 for a number which isn't written
// the way Redis writes it.
var errNotCanonical = errors.New("integer is not canonical")

// parseInt64 parses an integer argument the way Redis does (string2ll()). Go's
// strconv also accepts "+1", "01", "-0" and "0x10"-like forms with base
// prefixes, which Redis rejects.
func parseInt64(src string) (int64, error) {
	if src == "0" {
		return 0, nil
	}
	digits := src
	if len(digits) > 0 && digits[0] == '-' {
		digits = digits[1:]
	}
	if len(digits) == 0 || digits[0] < '1' || digits[0] > '9' {
		return 0, errNotCanonical
	}
	return strconv.ParseInt(src, 10, 64)
}

// parseInt is parseInt64 for an int, which is smaller on 32-bit platforms.
func parseInt(src string) (int, error) {
	n, err := parseInt64(src)
	if err != nil {
		return 0, err
	}
	if n < math.MinInt || n > math.MaxInt {
		return 0, strconv.ErrRange
	}
	return int(n), nil
}

// optInt parses an int option in a command.
// Writes "invalid integer" error to c if it's not a valid integer. Returns
// whether or not things were okay.
func optInt(c *server.Peer, src string, dest *int) bool {
	return optIntErr(c, src, dest, msgInvalidInt)
}

func optIntErr(c *server.Peer, src string, dest *int, errMsg string) bool {
	n, err := parseInt(src)
	if err != nil {
		setDirty(c)
		c.WriteError(errMsg)
		return false
	}
	*dest = n
	return true
}

// optInt64 parses an int64 option in a command.
func optInt64(c *server.Peer, src string, dest *int64) bool {
	return optInt64Err(c, src, dest, msgInvalidInt)
}

func optInt64Err(c *server.Peer, src string, dest *int64, errMsg string) bool {
	n, err := parseInt64(src)
	if err != nil {
		setDirty(c)
		c.WriteError(errMsg)
		return false
	}
	*dest = n
	return true
}

// optIntSimple sets dest or returns an error
func optIntSimple(src string, dest *int) error {
	n, err := parseInt(src)
	if err != nil {
		return errors.New(msgInvalidInt)
	}
	*dest = n
	return nil
}

// optInt64Simple sets dest or returns an error
func optInt64Simple(src string, dest *int64) error {
	n, err := parseInt64(src)
	if err != nil {
		return errors.New(msgInvalidInt)
	}
	*dest = n
	return nil
}

func optDuration(c *server.Peer, src string, dest *time.Duration) bool {
	n, err := strconv.ParseFloat(src, 64)
	if err != nil {
		setDirty(c)
		c.WriteError(msgInvalidTimeout)
		return false
	}
	if n < 0 {
		setDirty(c)
		c.WriteError(msgTimeoutNegative)
		return false
	}
	if math.IsInf(n, 0) {
		setDirty(c)
		c.WriteError(msgTimeoutIsOutOfRange)
		return false
	}

	*dest = time.Duration(n*1_000_000) * time.Microsecond
	return true
}
