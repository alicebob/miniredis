package miniredis

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/proto"
)

// Test XADD / XLEN / XRANGE
func TestStream(t *testing.T) {
	s, c := runWithClient(t)

	mustDo(t, c,
		"XADD", "s", "1234567-89", "one", "1", "two", "2",
		proto.String("1234567-89"),
	)

	must1(t, c,
		"XLEN", "s",
	)

	t.Run("TYPE", func(t *testing.T) {
		mustDo(t, c,
			"TYPE", "s",
			proto.Inline("stream"),
		)
	})

	mustDo(t, c,
		"XINFO", "STREAM", "s",
		proto.Array(proto.String("length"), proto.Int(1), proto.String("last-generated-id"), proto.String("1234567-89")),
	)

	now := time.Date(2001, 1, 1, 4, 4, 5, 4000000, time.UTC)
	s.SetTime(now)

	t.Run("direct usage", func(t *testing.T) {
		_, err := s.XAdd("s1", "0-0", []string{"name", "foo"})
		mustFail(t, err, msgStreamIDZero)

		id, err := s.XAdd("s1", "12345-67", []string{"name", "bar"})
		ok(t, err)
		equals(t, "12345-67", id)

		_, err = s.XAdd("s1", "12345-0", []string{"name", "foo"})
		mustFail(t, err, msgStreamIDTooSmall)

		id, err = s.XAdd("s1", "*", []string{"name", "baz"})
		ok(t, err)
		equals(t, "978321845004-0", id)

		id, err = s.XAdd("s1", "978321845004-*", []string{"name", "bazz"})
		ok(t, err)
		equals(t, "978321845004-1", id)

		stream, err := s.Stream("s1")
		ok(t, err)
		equals(t, 3, len(stream))
		equals(t, StreamEntry{
			ID:     "12345-67",
			Values: []string{"name", "bar"},
		}, stream[0])
		equals(t, StreamEntry{
			ID:     "978321845004-0",
			Values: []string{"name", "baz"},
		}, stream[1])
		equals(t, StreamEntry{
			ID:     "978321845004-1",
			Values: []string{"name", "bazz"},
		}, stream[2])
	})

	useRESP3(t, c)
	t.Run("resp3", func(t *testing.T) {
		mustDo(t, c,
			"XINFO", "STREAM", "s",
			proto.Map(proto.String("length"), proto.Int(1), proto.String("last-generated-id"), proto.String("1234567-89")),
		)
	})
}

// Test XADD
func TestStreamAdd(t *testing.T) {
	s, c := runWithClient(t)

	t.Run("XADD", func(t *testing.T) {
		mustDo(t, c,
			"XADD", "s", "123456", "one", "11", "two", "22",
			proto.String("123456-0"),
		)

		res, err := c.Do("XADD", "s", "*", "one", "1", "two", "2")
		ok(t, err)
		exp := `\d+-0`
		matched, err := regexp.MatchString(exp, res)
		ok(t, err)
		assert(t, matched, "expected: %#v got: %#v", exp, res)

		k := fmt.Sprintf("%d-0", uint64(math.MaxUint64-100))
		mustDo(t, c,
			"XADD", "s", k, "one", "11", "two", "22",
			proto.String(k),
		)

		mustDo(t, c,
			"XADD", "s", "*", "one", "111", "two", "222",
			proto.String(fmt.Sprintf("%d-1", uint64(math.MaxUint64-100))),
		)
	})

	t.Run("XADD SetTime", func(t *testing.T) {
		now := time.Date(2001, 1, 1, 4, 4, 5, 4000000, time.UTC)
		s.SetTime(now)
		mustDo(t, c,
			"XADD", "now", "*", "one", "1",
			proto.String("978321845004-0"),
		)

		mustDo(t, c,
			"XADD", "now", "*", "two", "2",
			proto.String("978321845004-1"),
		)
	})

	t.Run("XADD <ms>-*", func(t *testing.T) {
		mustDo(t, c,
			"XADD", "seq", "0-*", "one", "1",
			proto.String("0-1"),
		)
		mustDo(t, c,
			"XADD", "seq", "3-*", "two", "2",
			proto.String("3-0"),
		)
		mustDo(t, c,
			"XADD", "seq", "3-*", "three", "3",
			proto.String("3-1"),
		)
		mustDo(t, c,
			"XADD", "seq", "2-*", "four", "4",
			proto.Error(msgStreamIDTooSmall),
		)
		mustDo(t, c,
			"XADD", "seq", "0-*", "four", "4",
			proto.Error(msgStreamIDTooSmall),
		)
		mustDo(t, c,
			"XLEN", "seq",
			proto.Int(3),
		)

		_, err := s.XAdd("seq", "2-*", []string{"four", "4"})
		mustFail(t, err, msgStreamIDTooSmall)
	})

	t.Run("XADD MAXLEN", func(t *testing.T) {
		now := time.Date(2001, 1, 1, 4, 4, 5, 4000000, time.UTC)
		s.SetTime(now)

		for i := 0; i < 100; i++ {
			_, err := c.Do("XADD", "nowy", "MAXLEN", "10", "*", "one", "1")
			ok(t, err)
			nowy, _ := s.Stream("nowy")
			assert(t, len(nowy) <= 10, "deleted entries")
		}
		nowy, _ := s.Stream("nowy")
		equals(t, 10, len(nowy))

		for i := 0; i < 100; i++ {
			_, err := c.Do("XADD", "nowz", "MAXLEN", "~", "10", "*", "one", "1")
			ok(t, err)
			nowz, _ := s.Stream("nowz")
			assert(t, len(nowz) <= 10, "deleted entries")
		}
		nowz, _ := s.Stream("nowz")
		equals(t, 10, len(nowz))

		for i := 0; i < 100; i++ {
			_, err := c.Do("XADD", "nowexact", "MAXLEN", "=", "10", "*", "one", "1")
			ok(t, err)
			nowexact, _ := s.Stream("nowexact")
			assert(t, len(nowexact) <= 10, "deleted entries")
		}
		nowexact, _ := s.Stream("nowexact")
		equals(t, 10, len(nowexact))
	})

	t.Run("XADD MINID", func(t *testing.T) {
		now := time.Date(2023, 1, 1, 4, 4, 5, 4000000, time.UTC)
		s.SetTime(now)

		minID := strconv.FormatInt(now.Add(-time.Second).UnixNano()/time.Millisecond.Nanoseconds(), 10)
		_, err := c.Do("XADD", "mid", "MINID", minID, "*", "one", "1")
		ok(t, err)
		_, err = c.Do("XADD", "mid", "MINID", minID, "*", "two", "2")
		ok(t, err)
		now = now.Add(time.Second)
		s.SetTime(now)
		_, err = c.Do("XADD", "mid", "MINID", minID, "*", "three", "3")
		ok(t, err)
		now = now.Add(time.Second)
		s.SetTime(now)
		// advance the minID, older entries will be dropped
		minID = strconv.FormatInt(now.Add(-time.Second).UnixNano()/time.Millisecond.Nanoseconds(), 10)
		_, err = c.Do("XADD", "mid", "MINID", minID, "*", "four", "4")
		ok(t, err)

		mustDo(t, c,
			"XRANGE", "mid", "-", "+",
			proto.Array(
				proto.Array(proto.String("1672545846004-0"), proto.Strings("three", "3")),
				proto.Array(proto.String("1672545847004-0"), proto.Strings("four", "4")),
			),
		)
		// advance now & minID and test with ~
		now = now.Add(time.Second)
		s.SetTime(now)
		minID = strconv.FormatInt(now.Add(-time.Second).UnixNano()/time.Millisecond.Nanoseconds(), 10)
		_, err = c.Do("XADD", "mid", "MINID", "~", minID, "*", "five", "5")
		ok(t, err)

		mustDo(t, c,
			"XRANGE", "mid", "-", "+",
			proto.Array(
				proto.Array(proto.String("1672545847004-0"), proto.Strings("four", "4")),
				proto.Array(proto.String("1672545848004-0"), proto.Strings("five", "5")),
			),
		)

		now = now.Add(time.Second)
		s.SetTime(now)
		minID = strconv.FormatInt(now.Add(-time.Second).UnixNano()/time.Millisecond.Nanoseconds(), 10)
		_, err = c.Do("XADD", "mid", "MINID", "=", minID, "*", "six", "6")
		ok(t, err)

		mustDo(t, c,
			"XRANGE", "mid", "-", "+",
			proto.Array(
				proto.Array(proto.String("1672545848004-0"), proto.Strings("five", "5")),
				proto.Array(proto.String("1672545849004-0"), proto.Strings("six", "6")),
			),
		)
	})

	t.Run("XADD NOMKSTREAM", func(t *testing.T) {
		mustDo(t, c,
			"XADD", "reallynosuchkey", "NOMKSTREAM", "*", "one", "1",
			proto.Nil,
		)
		mustDo(t, c,
			"XADD", "reallynosuchkey", "NOMKSTREAM", "MINID", "1672545848004-0", "*", "one", "1",
			proto.Nil,
		)
		mustDo(t, c,
			"XADD", "reallynosuchkey", "NOMKSTREAM", "MAXLEN", "~", "10", "*", "one", "1",
			proto.Nil,
		)
	})

	t.Run("error cases", func(t *testing.T) {
		// Wrong type of key
		mustOK(t, c,
			"SET", "str", "value",
		)
		_, err := s.XAdd("str", "*", []string{"hi", "1"})
		mustFail(t, err, msgWrongType)
		mustDo(t, c,
			"XADD", "str", "*", "hi", "1",
			proto.Error(msgWrongType),
		)

		mustDo(t, c,
			"XADD",
			proto.Error(errWrongNumber("xadd")),
		)
		mustDo(t, c,
			"XADD", "s",
			proto.Error(errWrongNumber("xadd")),
		)
		mustDo(t, c,
			"XADD", "s", "*",
			proto.Error(errWrongNumber("xadd")),
		)
		mustDo(t, c,
			"XADD", "s", "*", "key",
			proto.Error(errWrongNumber("xadd")),
		)
		mustDo(t, c,
			"XADD", "s", "MAXLEN", "!!!", "1000", "*", "key",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"XADD", "s", "MAXLEN", "~", "thousand", "*", "key",
			proto.Error(msgInvalidInt),
		)

		mustDo(t, c,
			"XADD", "s", "a-b", "one", "111", "two", "222",
			proto.Error("ERR Invalid stream ID specified as stream command argument"),
		)
		mustDo(t, c,
			"XADD", "s", "0-0", "one", "111", "two", "222",
			proto.Error("ERR The ID specified in XADD must be greater than 0-0"),
		)
		mustDo(t, c,
			"XADD", "s", "1234567-89", "one", "111", "two", "222",
			proto.Error("ERR The ID specified in XADD is equal or smaller than the target stream top item"),
		)
		mustDo(t, c,
			"XADD", "s", fmt.Sprintf("%d-0", uint64(math.MaxUint64-100)),
			proto.Error(errWrongNumber("xadd")),
		)
	})
}

// Test XLEN
func TestStreamLen(t *testing.T) {
	_, c := runWithClient(t)

	_, err := c.Do("XADD", "s", "*", "one", "1", "two", "2")
	ok(t, err)
	_, err = c.Do("XADD", "s", "*", "one", "11", "two", "22")
	ok(t, err)

	t.Run("XLEN", func(t *testing.T) {
		mustDo(t, c,
			"XLEN", "s",
			proto.Int(2),
		)

		must0(t, c,
			"XLEN", "s3",
		)
	})

	t.Run("error cases", func(t *testing.T) {
		mustDo(t, c,
			"XLEN",
			proto.Error(errWrongNumber("xlen")),
		)

		mustOK(t, c,
			"SET", "str", "value",
		)
		mustDo(t, c,
			"XLEN", "str",
			proto.Error(msgWrongType),
		)
		// the error is the only reply
		mustDo(t, c,
			"XLEN", "s",
			proto.Int(2),
		)
	})
}

// Test XRANGE / XREVRANGE
func TestStreamRange(t *testing.T) {
	_, c := runWithClient(t)

	_, err := c.Do("XADD", "planets", "0-1", "name", "Mercury", "greek-god", "Hermes", "idx", "1")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "1-0", "name", "Venus", "greek-god", "Aphrodite", "idx", "2")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "2-1", "name", "Earth", "greek-god", "", "idx", "3")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "3-0", "greek-god", "Ares", "name", "Mars", "idx", "4")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "4-1", "name", "Jupiter", "greek-god", "Dias", "idx", "5")
	ok(t, err)

	t.Run("XRANGE", func(t *testing.T) {
		mustDo(t, c,
			"XRANGE", "planets", "1", "+",
			proto.Array(
				proto.Array(proto.String("1-0"), proto.Strings("name", "Venus", "greek-god", "Aphrodite", "idx", "2")),
				proto.Array(proto.String("2-1"), proto.Strings("name", "Earth", "greek-god", "", "idx", "3")),
				proto.Array(proto.String("3-0"), proto.Strings("greek-god", "Ares", "name", "Mars", "idx", "4")),
				proto.Array(proto.String("4-1"), proto.Strings("name", "Jupiter", "greek-god", "Dias", "idx", "5")),
			),
		)

		mustDo(t, c,
			"XREVRANGE", "planets", "3", "1",
			proto.Array(
				proto.Array(proto.String("3-0"), proto.Strings("greek-god", "Ares", "name", "Mars", "idx", "4")),
				proto.Array(proto.String("2-1"), proto.Strings("name", "Earth", "greek-god", "", "idx", "3")),
				proto.Array(proto.String("1-0"), proto.Strings("name", "Venus", "greek-god", "Aphrodite", "idx", "2")),
			),
		)
	})

	t.Run("XRANGE exclusive ranges", func(t *testing.T) {
		mustDo(t, c,
			"XRANGE", "planets", "(1", "+",
			proto.Array(
				proto.Array(proto.String("2-1"), proto.Strings("name", "Earth", "greek-god", "", "idx", "3")),
				proto.Array(proto.String("3-0"), proto.Strings("greek-god", "Ares", "name", "Mars", "idx", "4")),
				proto.Array(proto.String("4-1"), proto.Strings("name", "Jupiter", "greek-god", "Dias", "idx", "5")),
			),
		)

		mustDo(t, c,
			"XREVRANGE", "planets", "3", "(1",
			proto.Array(
				proto.Array(proto.String("3-0"), proto.Strings("greek-god", "Ares", "name", "Mars", "idx", "4")),
				proto.Array(proto.String("2-1"), proto.Strings("name", "Earth", "greek-god", "", "idx", "3")),
			),
		)
	})

	t.Run("COUNT", func(t *testing.T) {
		mustDo(t, c,
			"XRANGE", "planets", "-", "+", "COUNT", "1",
			proto.Array(
				proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury", "greek-god", "Hermes", "idx", "1")),
			),
		)
		mustDo(t, c,
			"XRANGE", "planets", "-", "+", "COUNT", "0",
			proto.NilList,
		)
		mustDo(t, c,
			"XRANGE", "planets", "-", "+", "COUNT", "-1",
			proto.NilList,
		)
		mustDo(t, c,
			"XREVRANGE", "planets", "+", "-", "COUNT", "0",
			proto.NilList,
		)
		mustDo(t, c,
			"XRANGE", "nosuch", "-", "+", "COUNT", "0",
			proto.Array(),
		)
	})

	t.Run("error cases", func(t *testing.T) {
		mustOK(t, c, "SET", "str", "value")
		mustDo(t, c,
			"XRANGE", "str", "-", "+",
			proto.Error(msgWrongType),
		)

		mustDo(t, c,
			"XRANGE",
			proto.Error(errWrongNumber("xrange")),
		)
		mustDo(t, c,
			"XRANGE", "foo",
			proto.Error(errWrongNumber("xrange")),
		)
		mustDo(t, c,
			"XRANGE", "foo", "1",
			proto.Error(errWrongNumber("xrange")),
		)
		mustDo(t, c,
			"XRANGE", "foo", "2", "3", "toomany",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"XRANGE", "foo", "2", "3", "COUNT", "noint",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"XRANGE", "foo", "2", "3", "COUNT", "1", "toomany",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"XRANGE", "foo", "-", "noint",
			proto.Error(msgInvalidStreamID),
		)
		mustDo(t, c,
			"XRANGE", "foo", "(-", "+",
			proto.Error(msgInvalidStreamID),
		)
		mustDo(t, c,
			"XRANGE", "foo", "-", "(+",
			proto.Error(msgInvalidStreamID),
		)
	})
}

// Test XREAD
func TestStreamRead(t *testing.T) {
	s, c := runWithClient(t)

	_, err := c.Do("XADD", "planets", "0-1", "name", "Mercury", "greek-god", "Hermes", "idx", "1")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "1-0", "name", "Venus", "greek-god", "Aphrodite", "idx", "2")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "2-1", "name", "Earth", "greek-god", "", "idx", "3")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "3-0", "greek-god", "Ares", "name", "Mars", "idx", "4")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "4-1", "name", "Jupiter", "greek-god", "Dias", "idx", "5")
	ok(t, err)

	_, err = c.Do("XADD", "planets2", "0-1", "name", "Mercury", "greek-god", "Hermes", "idx", "1")
	ok(t, err)
	_, err = c.Do("XADD", "planets2", "1-0", "name", "Venus", "greek-god", "Aphrodite", "idx", "2")
	ok(t, err)
	_, err = c.Do("XADD", "planets2", "2-1", "name", "Earth", "greek-god", "", "idx", "3")
	ok(t, err)
	_, err = c.Do("XADD", "planets2", "3-0", "greek-god", "Ares", "name", "Mars", "idx", "4")
	ok(t, err)
	_, err = c.Do("XADD", "planets2", "4-1", "name", "Jupiter", "greek-god", "Dias", "idx", "5")
	ok(t, err)

	t.Run("XREAD", func(t *testing.T) {
		mustDo(t, c,
			"XREAD", "STREAMS", "planets", "1",
			proto.Array(
				proto.Array(proto.String("planets"),
					proto.Array(
						proto.Array(proto.String("2-1"), proto.Strings("name", "Earth", "greek-god", "", "idx", "3")),
						proto.Array(proto.String("3-0"), proto.Strings("greek-god", "Ares", "name", "Mars", "idx", "4")),
						proto.Array(proto.String("4-1"), proto.Strings("name", "Jupiter", "greek-god", "Dias", "idx", "5")),
					),
				),
			),
		)

		mustDo(t, c,
			"XREAD", "STREAMS", "planets", "planets2", "1", "3",
			proto.Array(
				proto.Array(proto.String("planets"),
					proto.Array(
						proto.Array(proto.String("2-1"), proto.Strings("name", "Earth", "greek-god", "", "idx", "3")),
						proto.Array(proto.String("3-0"), proto.Strings("greek-god", "Ares", "name", "Mars", "idx", "4")),
						proto.Array(proto.String("4-1"), proto.Strings("name", "Jupiter", "greek-god", "Dias", "idx", "5")),
					),
				),
				proto.Array(proto.String("planets2"),
					proto.Array(
						proto.Array(proto.String("4-1"), proto.Strings("name", "Jupiter", "greek-god", "Dias", "idx", "5")),
					),
				),
			),
		)

		t.Run("blocking async", func(t *testing.T) {
			// XREAD blocking test using latest ID
			ctx, cancel := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				xaddClient, err := proto.Dial(s.Addr())
				ok(t, err)
				defer xaddClient.Close()
				for {
					select {
					case <-time.After(10 * time.Millisecond):
					case <-ctx.Done():
						return
					}
					_, err = xaddClient.Do("XADD", "planets", "5-1", "name", "block", "idx", "6")
					ok(t, err)
				}
			}()

			mustDo(t, c,
				"XREAD", "BLOCK", "0", "STREAMS", "planets", "$",
				proto.Array(
					proto.Array(proto.String("planets"),
						proto.Array(
							proto.Array(proto.String("5-1"), proto.Strings("name", "block", "idx", "6")),
						),
					),
				),
			)
			cancel()
			wg.Wait()
		})
	})

	t.Run("same stream twice", func(t *testing.T) {
		all := proto.Array(
			proto.Array(proto.String("1-1"), proto.Strings("name", "Io")),
			proto.Array(proto.String("1-2"), proto.Strings("name", "Europa")),
		)
		last := proto.Array(
			proto.Array(proto.String("1-2"), proto.Strings("name", "Europa")),
		)
		mustDo(t, c, "XADD", "twice", "1-1", "name", "Io", proto.String("1-1"))
		mustDo(t, c, "XADD", "twice", "1-2", "name", "Europa", proto.String("1-2"))

		both := proto.Array(
			proto.Array(proto.String("twice"), all),
			proto.Array(proto.String("twice"), last),
		)
		mustDo(t, c, "XREAD", "STREAMS", "twice", "twice", "0", "1-1", both)
		mustDo(t, c, "XREAD", "BLOCK", "10", "STREAMS", "twice", "twice", "0", "1-1", both)
		// only one has new entries
		mustDo(t, c,
			"XREAD", "STREAMS", "twice", "twice", "1-1", "1-2",
			proto.Array(proto.Array(proto.String("twice"), last)),
		)
		// nothing left in the connection
		mustDo(t, c, "PING", proto.Inline("PONG"))
	})

	t.Run("MULTI", func(t *testing.T) {
		s, c := runWithClient(t)
		_, err := s.XAdd("planets", "1-1", []string{"name", "Mercury"})
		ok(t, err)
		_, err = s.XAdd("planets2", "1-1", []string{"name", "Venus"})
		ok(t, err)

		// '$' is resolved when the transaction runs, so it never finds anything
		mustOK(t, c, "MULTI")
		mustDo(t, c, "XREAD", "BLOCK", "0", "STREAMS", "planets", "$", proto.Inline("QUEUED"))
		mustDo(t, c, "XREAD", "BLOCK", "10", "STREAMS", "planets", "planets2", "$", "0", proto.Inline("QUEUED"))
		mustDo(t, c, "XREAD", "STREAMS", "planets", "$", proto.Inline("QUEUED"))
		mustDo(t, c, "XADD", "planets", "2-1", "name", "Earth", proto.Inline("QUEUED"))
		mustDo(t, c, "XREAD", "BLOCK", "0", "STREAMS", "planets", "nosuch", "$", "$", proto.Inline("QUEUED"))
		mustDo(t, c,
			"EXEC",
			proto.Array(
				proto.NilList,
				proto.Array(
					proto.Array(proto.String("planets2"),
						proto.Array(
							proto.Array(proto.String("1-1"), proto.Strings("name", "Venus")),
						),
					),
				),
				proto.NilList,
				proto.String("2-1"),
				proto.NilList,
			),
		)
	})

	t.Run("error cases", func(t *testing.T) {
		mustOK(t, c, "SET", "str", "value")
		mustDo(t, c,
			"XREAD",
			proto.Error(errWrongNumber("xread")),
		)
		mustDo(t, c,
			"XREAD", "STREAMS", "foo",
			proto.Error(errWrongNumber("xread")),
		)
		mustDo(t, c,
			"XREAD", "STREAMS", "foo", "bar", "1",
			proto.Error(msgXreadUnbalanced),
		)
		mustDo(t, c,
			"XREAD", "COUNT",
			proto.Error(errWrongNumber("xread")),
		)
		mustDo(t, c,
			"XREAD", "COUNT", "notint",
			proto.Error(errWrongNumber("xread")),
		)
		mustDo(t, c,
			"XREAD", "COUNT", "10", // no STREAMS
			proto.Error(errWrongNumber("xread")),
		)
		mustDo(t, c,
			"XREAD", "STREAMS", "foo", "noint",
			proto.Error(msgInvalidStreamID),
		)
		mustDo(t, c,
			"XREAD", "STREAMS", "str", "noint",
			proto.Error(msgInvalidStreamID),
		)
		mustDo(t, c,
			"XREAD", "STREAMS", "foo", "2", "noint",
			proto.Error(msgXreadUnbalanced),
		)
	})

	t.Run("RESP3", func(t *testing.T) {
		useRESP3(t, c)
		mustDo(t, c,
			"XREAD", "STREAMS", "planets", "99",
			proto.NilResp3,
		)
		mustDo(t, c,
			"XREAD", "BLOCK", "10", "STREAMS", "planets", "99",
			proto.NilResp3,
		)

		// The streams are a map in RESP3.
		mustDo(t, c,
			"XADD", "moons", "1-1", "name", "Moon",
			proto.String("1-1"),
		)
		mustDo(t, c,
			"XADD", "moons2", "1-1", "name", "Phobos",
			proto.String("1-1"),
		)
		moon := proto.Array(proto.Array(proto.String("1-1"), proto.Strings("name", "Moon")))
		phobos := proto.Array(proto.Array(proto.String("1-1"), proto.Strings("name", "Phobos")))
		mustDo(t, c,
			"XREAD", "STREAMS", "moons", "0",
			proto.Map(proto.String("moons"), moon),
		)
		mustDo(t, c,
			"XREAD", "STREAMS", "moons", "moons2", "0", "0",
			proto.Map(proto.String("moons"), moon, proto.String("moons2"), phobos),
		)
		mustDo(t, c,
			"XREAD", "BLOCK", "10", "STREAMS", "moons", "0",
			proto.Map(proto.String("moons"), moon),
		)
	})
}

// Test XINFO
func TestStreamInfo(t *testing.T) {
	_, c := runWithClient(t)

	mustDo(t, c,
		"XINFO", "STREAM", "planets",
		proto.Error("ERR no such key"),
	)

	mustDo(t, c,
		"XADD", "planets", "0-1", "name", "Mercury", "greek-god", "Hermes", "idx", "1",
		proto.String("0-1"),
	)

	mustDo(t, c,
		"XINFO", "STREAM", "planets",
		proto.Array(proto.String("length"), proto.Int(1), proto.String("last-generated-id"), proto.String("0-1")),
	)

	mustDo(t, c,
		"XINFO", "GROUPS", "planets", "foo", "bar",
		proto.Error("ERR wrong number of arguments for 'groups' command"),
	)
	mustDo(t, c,
		"XINFO", "GROUPS", "foo",
		proto.Error("ERR no such key"),
	)
	mustDo(t, c,
		"XINFO", "GROUPS", "planets",
		proto.Array(),
	)

	mustDo(t, c,
		"XINFO", "CONSUMERS", "foo", "bar",
		proto.Error("ERR no such key"),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Error("NOGROUP No such consumer group 'processing' for key name 'planets'"),
	)
}

// Test XGROUP
func TestStreamGroup(t *testing.T) {
	_, c := runWithClient(t)

	mustDo(t, c,
		"XGROUP", "CREATE", "s", "processing", "$",
		proto.Error(msgXgroupKeyNotFound),
	)
	mustDo(t, c,
		"XGROUP", "DESTROY", "s", "processing",
		proto.Error(msgXgroupKeyNotFound),
	)
	mustDo(t, c,
		"XGROUP", "DELCONSUMER", "s", "processing", "foo",
		proto.Error(msgXgroupKeyNotFound),
	)

	mustOK(t, c,
		"XGROUP", "CREATE", "s", "processing", "$", "MKSTREAM",
	)
	mustDo(t, c,
		"XGROUP", "DESTROY", "s", "foo",
		proto.Int(0),
	)

	mustDo(t, c,
		"XINFO", "GROUPS", "s",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("processing"),
				proto.String("consumers"), proto.Int(0),
				proto.String("pending"), proto.Int(0),
				proto.String("last-delivered-id"), proto.String("0-0"),
				proto.String("entries-read"), proto.Nil,
				proto.String("lag"), proto.Int(0),
			),
		),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "s", "processing",
		proto.Array(),
	)

	mustDo(t, c,
		"XGROUP", "CREATECONSUMER", "s", "processing", "alice",
		proto.Int(1),
	)
	mustDo(t, c,
		"XINFO", "GROUPS", "s",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("processing"),
				proto.String("consumers"), proto.Int(1),
				proto.String("pending"), proto.Int(0),
				proto.String("last-delivered-id"), proto.String("0-0"),
				proto.String("entries-read"), proto.Nil,
				proto.String("lag"), proto.Int(0),
			),
		),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "s", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(0),
				proto.String("idle"), proto.Int(-1),
				proto.String("inactive"), proto.Int(-1),
			),
		),
	)

	mustDo(t, c,
		"XGROUP", "DELCONSUMER", "s", "processing", "foo",
		proto.Int(0),
	)
	mustDo(t, c,
		"XGROUP", "DELCONSUMER", "s", "processing", "alice",
		proto.Int(0),
	)
	mustDo(t, c,
		"XINFO", "GROUPS", "s",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("processing"),
				proto.String("consumers"), proto.Int(0),
				proto.String("pending"), proto.Int(0),
				proto.String("last-delivered-id"), proto.String("0-0"),
				proto.String("entries-read"), proto.Nil,
				proto.String("lag"), proto.Int(0),
			),
		),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "s", "processing",
		proto.Array(),
	)

	mustDo(t, c,
		"XGROUP", "DESTROY", "s", "processing",
		proto.Int(1),
	)
	must0(t, c,
		"XLEN", "s",
	)
	mustDo(t, c,
		"XINFO", "GROUPS", "s",
		proto.Array(),
	)

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"XGROUP",
			proto.Error("ERR wrong number of arguments for 'xgroup' command"),
		)
		mustDo(t, c,
			"XGROUP", "HELP",
			proto.Error("ERR 'XGROUP help' not supported"),
		)
		mustDo(t, c,
			"XGROUP", "foo",
			proto.Error("ERR unknown subcommand 'foo'. Try XGROUP HELP."),
		)
		mustDo(t, c,
			"XGROUP", "SETID",
			proto.Error("ERR 'XGROUP setid' not supported"),
		)
	})
}

// Test the ID and the options of XGROUP CREATE
func TestStreamGroupCreate(t *testing.T) {
	_, c := runWithClient(t)

	mustDo(t, c, "XADD", "planets", "1-0", "name", "Mercury", proto.String("1-0"))
	mustDo(t, c, "XADD", "planets", "2-0", "name", "Venus", proto.String("2-0"))

	t.Run("full IDs", func(t *testing.T) {
		for id, want := range map[string]string{
			"0":    "0-0",
			"1":    "1-0",
			"01-0": "1-0",
			"2-1":  "2-1",
		} {
			mustOK(t, c, "XGROUP", "CREATE", "planets", "processing", id)
			mustDo(t, c,
				"XINFO", "GROUPS", "planets",
				proto.Array(
					proto.Array(
						proto.String("name"), proto.String("processing"),
						proto.String("consumers"), proto.Int(0),
						proto.String("pending"), proto.Int(0),
						proto.String("last-delivered-id"), proto.String(want),
						proto.String("entries-read"), proto.Nil,
						proto.String("lag"), proto.Int(2),
					),
				),
			)
			mustDo(t, c, "XGROUP", "DESTROY", "planets", "processing", proto.Int(1))
		}
	})

	t.Run("invalid IDs", func(t *testing.T) {
		for _, id := range []string{"abc", "1-abc", "2-", "-", "+", "-1", "18446744073709551616"} {
			mustDo(t, c,
				"XGROUP", "CREATE", "planets", "processing", id,
				proto.Error(msgInvalidStreamID),
			)
		}
		mustDo(t, c, "XINFO", "GROUPS", "planets", proto.Array())

		// the stream isn't created
		mustDo(t, c,
			"XGROUP", "CREATE", "moons", "processing", "abc", "MKSTREAM",
			proto.Error(msgInvalidStreamID),
		)
		must0(t, c, "EXISTS", "moons")

		// the key is checked first, the group last
		mustDo(t, c,
			"XGROUP", "CREATE", "moons", "processing", "abc",
			proto.Error(msgXgroupKeyNotFound),
		)
		mustOK(t, c, "SET", "str", "value")
		mustDo(t, c,
			"XGROUP", "CREATE", "str", "processing", "abc", "MKSTREAM",
			proto.Error(msgWrongType),
		)
		mustOK(t, c, "XGROUP", "CREATE", "planets", "processing", "$")
		mustDo(t, c,
			"XGROUP", "CREATE", "planets", "processing", "abc",
			proto.Error(msgInvalidStreamID),
		)
		mustDo(t, c, "XGROUP", "DESTROY", "planets", "processing", proto.Int(1))
	})

	t.Run("options", func(t *testing.T) {
		mustDo(t, c,
			"XGROUP", "CREATE", "planets", "processing", "0", "FOO",
			proto.Error("ERR unknown subcommand or wrong number of arguments for 'CREATE'. Try XGROUP HELP."),
		)
		mustDo(t, c, "XINFO", "GROUPS", "planets", proto.Array())
		mustDo(t, c,
			"XGROUP", "CREATE", "moons", "processing", "$", "MKSTREEM",
			proto.Error("ERR unknown subcommand or wrong number of arguments for 'CREATE'. Try XGROUP HELP."),
		)
		must0(t, c, "EXISTS", "moons")
		mustOK(t, c, "XGROUP", "CREATE", "moons", "processing", "0", "mkstream")
		must1(t, c, "EXISTS", "moons")
	})
}

// Test XREADGROUP
func TestStreamReadGroup(t *testing.T) {
	_, c := runWithClient(t)

	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
		proto.Error("NOGROUP No such key 'planets' or consumer group 'processing' in XREADGROUP with GROUP option"),
	)

	mustOK(t, c,
		"XGROUP", "CREATE", "planets", "processing", "$", "MKSTREAM",
	)

	mustNilList(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
	)

	mustDo(t, c,
		"XINFO", "GROUPS", "planets",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("processing"),
				proto.String("consumers"), proto.Int(0),
				proto.String("pending"), proto.Int(0),
				proto.String("last-delivered-id"), proto.String("0-0"),
				proto.String("entries-read"), proto.Nil,
				proto.String("lag"), proto.Int(0),
			),
		),
	)

	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(),
	)

	mustDo(t, c,
		"XADD", "planets", "0-1", "name", "Mercury",
		proto.String("0-1"),
	)

	must1(t, c,
		"XLEN", "planets",
	)

	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
		proto.Array(
			proto.Array(proto.String("planets"), proto.Array(proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")))),
		),
	)

	mustDo(t, c,
		"XINFO", "GROUPS", "planets",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("processing"),
				proto.String("consumers"), proto.Int(1),
				proto.String("pending"), proto.Int(1),
				proto.String("last-delivered-id"), proto.String("0-1"),
				proto.String("entries-read"), proto.Nil,
				proto.String("lag"), proto.Int(1),
			),
		),
	)

	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(1),
				proto.String("idle"), proto.Int(-1),
				proto.String("inactive"), proto.Int(-1),
			),
		),
	)

	mustNilList(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
	)

	// Read from PEL
	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", "0-0",
		proto.Array(
			proto.Array(proto.String("planets"), proto.Array(proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")))),
		),
	)

	t.Run("PEL with COUNT", func(t *testing.T) {
		mustDo(t, c,
			"XADD", "planets", "0-2", "name", "Venus",
			proto.String("0-2"),
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
			proto.Array(
				proto.Array(proto.String("planets"), proto.Array(proto.Array(proto.String("0-2"), proto.Strings("name", "Venus")))),
			),
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "COUNT", "1", "STREAMS", "planets", "0-0",
			proto.Array(
				proto.Array(proto.String("planets"), proto.Array(proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")))),
			),
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "COUNT", "1", "STREAMS", "planets", "0-1",
			proto.Array(
				proto.Array(proto.String("planets"), proto.Array(proto.Array(proto.String("0-2"), proto.Strings("name", "Venus")))),
			),
		)
	})

	t.Run("same stream twice", func(t *testing.T) {
		mustOK(t, c, "XGROUP", "CREATE", "twice", "processing", "$", "MKSTREAM")
		mustDo(t, c, "XADD", "twice", "1-1", "name", "Io", proto.String("1-1"))
		mustDo(t, c, "XADD", "twice", "1-2", "name", "Europa", proto.String("1-2"))
		io := proto.Array(proto.String("1-1"), proto.Strings("name", "Io"))
		europa := proto.Array(proto.String("1-2"), proto.Strings("name", "Europa"))

		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "COUNT", "1", "STREAMS", "twice", ">",
			proto.Array(proto.Array(proto.String("twice"), proto.Array(io))),
		)
		// first the pending entries, then the new ones
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "twice", "twice", "0", ">",
			proto.Array(
				proto.Array(proto.String("twice"), proto.Array(io)),
				proto.Array(proto.String("twice"), proto.Array(europa)),
			),
		)
		// no new entries
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "twice", "twice", "0", ">",
			proto.Array(proto.Array(proto.String("twice"), proto.Array(io, europa))),
		)
		// nothing left in the connection
		mustDo(t, c, "PING", proto.Inline("PONG"))
	})

	t.Run("RESP3", func(t *testing.T) {
		useRESP3(t, c)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
			proto.NilResp3,
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "BLOCK", "10", "STREAMS", "planets", ">",
			proto.NilResp3,
		)

		// The streams are a map in RESP3.
		mustOK(t, c,
			"XGROUP", "CREATE", "moons", "processing", "$", "MKSTREAM",
		)
		mustDo(t, c,
			"XADD", "moons", "1-1", "name", "Moon",
			proto.String("1-1"),
		)
		moon := proto.Array(proto.Array(proto.String("1-1"), proto.Strings("name", "Moon")))
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "moons", ">",
			proto.Map(proto.String("moons"), moon),
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "BLOCK", "10", "STREAMS", "moons", "0",
			proto.Map(proto.String("moons"), moon),
		)
	})
}

// Test XDEL
func TestStreamDelete(t *testing.T) {
	_, c := runWithClient(t)

	mustOK(t, c,
		"XGROUP", "CREATE", "planets", "processing", "$", "MKSTREAM",
	)

	mustDo(t, c,
		"XADD", "planets", "0-1", "name", "Mercury",
		proto.String("0-1"),
	)

	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
		proto.Array(
			proto.Array(
				proto.String("planets"),
				proto.Array(
					proto.Array(
						proto.String("0-1"),
						proto.Strings("name", "Mercury"),
					),
				),
			),
		),
	)

	mustDo(t, c,
		"XADD", "planets", "0-2", "name", "Mercury",
		proto.String("0-2"),
	)

	must1(t, c,
		"XDEL", "planets", "0-1",
	)

	must1(t, c,
		"XDEL", "planets", "0-2",
	)

	// 0-1 is still pending, but its values are gone
	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", "0-0",
		proto.Array(
			proto.Array(
				proto.String("planets"),
				proto.Array(
					proto.Array(proto.String("0-1"), proto.NilList),
				),
			),
		),
	)

	t.Run("ID without a sequence number", func(t *testing.T) {
		_, c := runWithClient(t)

		mustDo(t, c,
			"XADD", "planets", "1-0", "name", "Mercury",
			proto.String("1-0"),
		)
		must1(t, c,
			"XDEL", "planets", "1",
		)
		must0(t, c,
			"XLEN", "planets",
		)
	})

	t.Run("invalid ID", func(t *testing.T) {
		_, c := runWithClient(t)

		mustDo(t, c,
			"XADD", "planets", "1-0", "name", "Mercury",
			proto.String("1-0"),
		)
		mustDo(t, c,
			"XDEL", "planets", "1-0", "invalid",
			proto.Error(msgInvalidStreamID),
		)
		// nothing is deleted
		must1(t, c,
			"XLEN", "planets",
		)
	})
}

// The last ID of a stream doesn't change when its last entries are deleted
func TestStreamDeletedLastID(t *testing.T) {
	_, c := runWithClient(t)

	mustDo(t, c, "XADD", "planets", "1-0", "name", "Mercury", proto.String("1-0"))
	mustDo(t, c, "XADD", "planets", "2-0", "name", "Venus", proto.String("2-0"))
	must1(t, c, "XDEL", "planets", "2-0")

	mustDo(t, c,
		"XADD", "planets", "2-0", "name", "Earth",
		proto.Error(msgStreamIDTooSmall),
	)
	mustDo(t, c,
		"XADD", "planets", "1-5", "name", "Earth",
		proto.Error(msgStreamIDTooSmall),
	)
	mustDo(t, c,
		"XINFO", "STREAM", "planets",
		proto.Array(proto.String("length"), proto.Int(1), proto.String("last-generated-id"), proto.String("2-0")),
	)

	mustOK(t, c, "XGROUP", "CREATE", "planets", "processing", "$")
	mustDo(t, c,
		"XINFO", "GROUPS", "planets",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("processing"),
				proto.String("consumers"), proto.Int(0),
				proto.String("pending"), proto.Int(0),
				proto.String("last-delivered-id"), proto.String("2-0"),
				proto.String("entries-read"), proto.Nil,
				proto.String("lag"), proto.Int(1),
			),
		),
	)
	mustDo(t, c, "XADD", "planets", "2-1", "name", "Earth", proto.String("2-1"))
	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
		proto.Array(
			proto.Array(
				proto.String("planets"),
				proto.Array(
					proto.Array(proto.String("2-1"), proto.Strings("name", "Earth")),
				),
			),
		),
	)

	t.Run("trimmed", func(t *testing.T) {
		mustDo(t, c, "XADD", "moons", "MAXLEN", "0", "5-0", "name", "Io", proto.String("5-0"))
		must0(t, c, "XLEN", "moons")
		mustDo(t, c,
			"XADD", "moons", "4-0", "name", "Europa",
			proto.Error(msgStreamIDTooSmall),
		)
		mustDo(t, c,
			"XINFO", "STREAM", "moons",
			proto.Array(proto.String("length"), proto.Int(0), proto.String("last-generated-id"), proto.String("5-0")),
		)
	})

	t.Run("new stream", func(t *testing.T) {
		mustOK(t, c, "XGROUP", "CREATE", "comets", "processing", "$", "MKSTREAM")
		mustDo(t, c,
			"XINFO", "STREAM", "comets",
			proto.Array(proto.String("length"), proto.Int(0), proto.String("last-generated-id"), proto.String("0-0")),
		)
	})
}

// Test XACK
func TestStreamAck(t *testing.T) {
	_, c := runWithClient(t)

	mustOK(t, c,
		"XGROUP", "CREATE", "planets", "processing", "$", "MKSTREAM",
	)

	mustDo(t, c,
		"XADD", "planets", "0-1", "name", "Mercury",
		proto.String("0-1"),
	)

	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
		proto.Array(
			proto.Array(proto.String("planets"), proto.Array(proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")))),
		),
	)

	must1(t, c,
		"XACK", "planets", "processing", "0-1",
	)
	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", "0-0",
		proto.Array(
			proto.Array(
				proto.String("planets"),
				proto.Array(),
			),
		),
	)
	mustDo(t, c,
		"XINFO", "GROUPS", "planets",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("processing"),
				proto.String("consumers"), proto.Int(1),
				proto.String("pending"), proto.Int(0),
				proto.String("last-delivered-id"), proto.String("0-1"),
				proto.String("entries-read"), proto.Nil,
				proto.String("lag"), proto.Int(1),
			),
		),
	)

	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(0),
				proto.String("idle"), proto.Int(-1),
				proto.String("inactive"), proto.Int(-1),
			),
		),
	)

	mustDo(t, c,
		"XGROUP", "DELCONSUMER", "planets", "processing", "alice",
		proto.Int(0),
	)

	readMercury := func(t *testing.T, c *proto.Client) {
		t.Helper()
		mustOK(t, c,
			"XGROUP", "CREATE", "planets", "processing", "$", "MKSTREAM",
		)
		mustDo(t, c,
			"XADD", "planets", "1-0", "name", "Mercury",
			proto.String("1-0"),
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
			proto.Array(
				proto.Array(proto.String("planets"), proto.Array(proto.Array(proto.String("1-0"), proto.Strings("name", "Mercury")))),
			),
		)
	}

	t.Run("ID without a sequence number", func(t *testing.T) {
		_, c := runWithClient(t)
		readMercury(t, c)

		must1(t, c,
			"XACK", "planets", "processing", "1",
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing",
			proto.Array(proto.Int(0), proto.Nil, proto.Nil, proto.NilList),
		)
	})

	t.Run("invalid ID", func(t *testing.T) {
		_, c := runWithClient(t)
		readMercury(t, c)

		mustDo(t, c,
			"XACK", "planets", "processing", "1-0", "invalid",
			proto.Error(msgInvalidStreamID),
		)
		// nothing is acknowledged
		mustDo(t, c,
			"XPENDING", "planets", "processing",
			proto.Array(
				proto.Int(1),
				proto.String("1-0"),
				proto.String("1-0"),
				proto.Array(proto.Strings("alice", "1")),
			),
		)
	})
}

func TestStreamAckDeletedEntries(t *testing.T) {
	for _, remove := range [][]string{
		{"XDEL", "stream", "1-0"},
		{"XTRIM", "stream", "MINID", "2-0"},
	} {
		t.Run(remove[0], func(t *testing.T) {
			_, c := runWithClient(t)
			mustOK(t, c, "XGROUP", "CREATE", "stream", "group", "0", "MKSTREAM")
			mustDo(t, c, "XADD", "stream", "1-0", "field", "deleted", proto.String("1-0"))
			mustDo(t, c, "XADD", "stream", "2-0", "field", "retained", proto.String("2-0"))
			mustDo(t, c, "XREADGROUP", "GROUP", "group", "alice", "STREAMS", "stream", ">",
				proto.Array(proto.Array(proto.String("stream"), proto.Array(
					proto.Array(proto.String("1-0"), proto.Strings("field", "deleted")),
					proto.Array(proto.String("2-0"), proto.Strings("field", "retained")),
				))),
			)
			mustDo(t, c, append(remove, proto.Int(1))...)
			mustDo(t, c, "XACK", "stream", "group", "1-0", "1-0", "2-0", "3-0", proto.Int(2))
			mustDo(t, c, "XPENDING", "stream", "group",
				proto.Array(proto.Int(0), proto.Nil, proto.Nil, proto.NilList))
			mustDo(t, c, "XGROUP", "DELCONSUMER", "stream", "group", "alice", proto.Int(0))
			mustDo(t, c, "XACK", "stream", "group", "1-0", "2-0", proto.Int(0))
		})
	}
}

// Test XPENDING
func TestStreamXpending(t *testing.T) {
	s, c := runWithClient(t)
	now := time.Now()
	s.SetTime(now)

	mustOK(t, c, "XGROUP", "CREATE", "planets", "processing", "$", "MKSTREAM")
	mustDo(t, c, "XADD", "planets", "99-1", "name", "Mercury",
		proto.String("99-1"),
	)
	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
		proto.Array(
			proto.Array(
				proto.String("planets"),
				proto.Array(proto.Array(proto.String("99-1"), proto.Strings("name", "Mercury"))),
			),
		),
	)

	t.Run("summary mode", func(t *testing.T) {
		mustDo(t, c,
			"XPENDING", "planets", "processing",
			proto.Array(
				proto.Int(1),
				proto.String("99-1"),
				proto.String("99-1"),
				proto.Array(
					proto.Array(proto.String("alice"), proto.String("1")),
				),
			),
		)
		mustDo(t, c,
			"XPENDING", "nosuch", "processing",
			proto.Error("NOGROUP No such key 'nosuch' or consumer group 'processing'"),
		)
		mustDo(t, c,
			"XPENDING", "planets", "nosuch",
			proto.Error("NOGROUP No such key 'planets' or consumer group 'nosuch'"),
		)
	})

	t.Run("full mode", func(t *testing.T) {
		s.SetTime(now.Add(3 * time.Second))
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "999",
			proto.Array(
				proto.Array(
					proto.String("99-1"),
					proto.String("alice"),
					proto.Int(3000),
					proto.Int(1),
				),
			),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "-99",
			proto.Array(),
		)

		// Increase delivery count
		s.SetTime(now.Add(5 * time.Second))
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", "99-0",
			proto.Array(
				proto.Array(proto.String("planets"), proto.Array(proto.Array(proto.String("99-1"), proto.Strings("name", "Mercury")))),
			),
		)
		s.SetTime(now.Add(9 * time.Second))
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "999",
			proto.Array(
				proto.Array(
					proto.String("99-1"),
					proto.String("alice"),
					proto.Int(4000),
					proto.Int(2),
				),
			),
		)

		mustDo(t, c,
			"XPENDING", "planets", "processing", "IDLE", "5000", "-", "+", "999",
			proto.Array(),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "999", "bob",
			proto.Array(),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "IDLE", "4000", "-", "+", "999", "alice",
			proto.Array(
				proto.Array(
					proto.String("99-1"),
					proto.String("alice"),
					proto.Int(4000),
					proto.Int(2),
				),
			),
		)

		mustDo(t, c,
			"XGROUP", "DELCONSUMER", "planets", "processing", "alice",
			proto.Int(1),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "999",
			proto.Array(),
		)
	})

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"XPENDING",
			proto.Error("ERR wrong number of arguments for 'xpending' command"),
		)
		mustDo(t, c,
			"XPENDING", "planets",
			proto.Error("ERR wrong number of arguments for 'xpending' command"),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "toomany",
			proto.Error("ERR syntax error"),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "IDLE", "1000",
			proto.Error("ERR syntax error"),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "cons", "nine",
			proto.Error("ERR value is not an integer or out of range"),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "99", "cons", "foo",
			proto.Error("ERR syntax error"),
		)
	})

	t.Run("RESP3", func(t *testing.T) {
		useRESP3(t, c)
		mustOK(t, c, "XGROUP", "CREATE", "empty", "processing", "$", "MKSTREAM")
		mustDo(t, c,
			"XPENDING", "empty", "processing",
			proto.Array(
				proto.Int(0),
				proto.NilResp3,
				proto.NilResp3,
				proto.NilResp3,
			),
		)
	})
}

// Test XTRIM
func TestStreamTrim(t *testing.T) {
	_, c := runWithClient(t)

	t.Run("error cases", func(t *testing.T) {
		mustDo(t, c,
			"XTRIM", "planets", "UNKNOWN_STRATEGY", "4",
			proto.Error(msgXtrimInvalidStrategy))
		mustDo(t, c,
			"XTRIM", "planets",
			proto.Error(errWrongNumber("xtrim")))
		mustDo(t, c,
			"XTRIM", "planets", "MAXLEN", "notANumber",
			proto.Error(msgXtrimInvalidMaxLen))
	})

	_, err := c.Do("XADD", "planets", "0-1", "name", "Mercury")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "1-0", "name", "Venus")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "2-1", "name", "Earth")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "3-0", "name", "Mars")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "4-1", "name", "Jupiter")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "5-1", "name", "Saturn")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "5-2", "name", "Uranus")
	ok(t, err)
	_, err = c.Do("XADD", "planets", "5-11", "name", "Pluto")
	ok(t, err)

	mustDo(t, c,
		"XTRIM", "planets", "MAXLEN", "-1",
		proto.Error("ERR The MAXLEN argument must be >= 0."))

	mustDo(t, c,
		"XTRIM", "planets", "MAXLEN", "=", "5", proto.Int(3))

	mustDo(t, c,
		"XRANGE", "planets", "-", "+",
		proto.Array(
			proto.Array(proto.String("3-0"), proto.Strings("name", "Mars")),
			proto.Array(proto.String("4-1"), proto.Strings("name", "Jupiter")),
			proto.Array(proto.String("5-1"), proto.Strings("name", "Saturn")),
			proto.Array(proto.String("5-2"), proto.Strings("name", "Uranus")),
			proto.Array(proto.String("5-11"), proto.Strings("name", "Pluto")),
		))

	mustDo(t, c,
		"XTRIM", "planets", "MINID", "~", "4", "LIMIT", "50", proto.Int(1))

	mustDo(t, c,
		"XRANGE", "planets", "-", "+",
		proto.Array(
			proto.Array(proto.String("4-1"), proto.Strings("name", "Jupiter")),
			proto.Array(proto.String("5-1"), proto.Strings("name", "Saturn")),
			proto.Array(proto.String("5-2"), proto.Strings("name", "Uranus")),
			proto.Array(proto.String("5-11"), proto.Strings("name", "Pluto")),
		))

	mustDo(t, c,
		"XTRIM", "planets", "MINID", "5", proto.Int(1))

	mustDo(t, c,
		"XRANGE", "planets", "-", "+",
		proto.Array(
			proto.Array(proto.String("5-1"), proto.Strings("name", "Saturn")),
			proto.Array(proto.String("5-2"), proto.Strings("name", "Uranus")),
			proto.Array(proto.String("5-11"), proto.Strings("name", "Pluto")),
		))

	mustDo(t, c,
		"XTRIM", "planets", "MINID", "5-11", proto.Int(2))

	mustDo(t, c,
		"XRANGE", "planets", "-", "+",
		proto.Array(
			proto.Array(proto.String("5-11"), proto.Strings("name", "Pluto")),
		))
}

func TestStreamAutoClaim(t *testing.T) {
	s, c := runWithClient(t)

	now := time.Now()
	s.SetTime(now)

	mustDo(t, c,
		"XAUTOCLAIM", "planets", "processing", "alice", "0", "0",
		proto.Error("NOGROUP No such key 'planets' or consumer group 'processing'"),
	)

	mustOK(t, c,
		"XGROUP", "CREATE", "planets", "processing", "$", "MKSTREAM",
	)

	mustDo(t, c,
		"XAUTOCLAIM", "planets", "processing", "alice", "0", "0",
		proto.Array(
			proto.String("0-0"),
			proto.Array(),
			proto.Array(),
		),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(),
	)

	mustDo(t, c,
		"XADD", "planets", "0-1", "name", "Mercury",
		proto.String("0-1"),
	)

	must1(t, c,
		"XLEN", "planets",
	)

	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
		proto.Array(
			proto.Array(proto.String("planets"), proto.Array(proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")))),
		),
	)

	// Read message already claimed
	mustDo(t, c,
		"XAUTOCLAIM", "planets", "processing", "alice", "0", "0",
		proto.Array(
			proto.String("0-0"),
			proto.Array(proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury"))),
			proto.Array(),
		),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(1),
				proto.String("idle"), proto.Int(-1),
				proto.String("inactive"), proto.Int(-1),
			),
		),
	)

	// Add an additional item to pending
	s.SetTime(now.Add(5000 * time.Millisecond))
	mustDo(t, c,
		"XADD", "planets", "0-2", "name", "Venus",
		proto.String("0-2"),
	)
	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
		proto.Array(
			proto.Array(proto.String("planets"), proto.Array(proto.Array(proto.String("0-2"), proto.Strings("name", "Venus")))),
		),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(2),
				proto.String("idle"), proto.Int(-1),
				proto.String("inactive"), proto.Int(-1),
			),
		),
	)

	// Autoclaim with a min idle time that should not catch any items
	s.SetTime(now.Add(10000 * time.Millisecond))
	mustDo(t, c,
		"XAUTOCLAIM", "planets", "processing", "alice", "15000", "0",
		proto.Array(
			proto.String("0-0"),
			proto.Array(),
			proto.Array(),
		),
	)

	// Set time further in the future where autoclaim with min idle time should
	// return only one result
	s.SetTime(now.Add(15000 * time.Millisecond))
	mustDo(t, c,
		"XAUTOCLAIM", "planets", "processing", "alice", "15000", "0",
		proto.Array(
			proto.String("0-0"),
			proto.Array(
				proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")),
			),
			proto.Array(),
		),
	)

	// Further in the future we should return Venus but not Mercury since it is
	// claimed more recently
	s.SetTime(now.Add(25000 * time.Millisecond))
	mustDo(t, c,
		"XAUTOCLAIM", "planets", "processing", "alice", "15000", "0",
		proto.Array(
			proto.String("0-0"),
			proto.Array(
				proto.Array(proto.String("0-2"), proto.Strings("name", "Venus")),
			),
			proto.Array(),
		),
	)

	// Even further in the future we should return both
	s.SetTime(now.Add(40000 * time.Millisecond))
	mustDo(t, c,
		"XAUTOCLAIM", "planets", "processing", "alice", "15000", "0",
		proto.Array(
			proto.String("0-0"),
			proto.Array(
				proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")),
				proto.Array(proto.String("0-2"), proto.Strings("name", "Venus")),
			),
			proto.Array(),
		),
	)

	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(2),
				proto.String("idle"), proto.Int(-1),
				proto.String("inactive"), proto.Int(-1),
			),
		),
	)

	s.SetTime(now.Add(60000 * time.Millisecond))
	mustDo(t, c,
		"XAUTOCLAIM", "planets", "processing", "bob", "15000", "0",
		proto.Array(
			proto.String("0-0"),
			proto.Array(
				proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")),
				proto.Array(proto.String("0-2"), proto.Strings("name", "Venus")),
			),
			proto.Array(),
		),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(0),
				proto.String("idle"), proto.Int(-1),
				proto.String("inactive"), proto.Int(-1),
			),
			proto.Array(
				proto.String("name"), proto.String("bob"),
				proto.String("pending"), proto.Int(2),
				proto.String("idle"), proto.Int(-1),
				proto.String("inactive"), proto.Int(-1),
			),
		),
	)

	s.SetTime(now.Add(80000 * time.Millisecond))
	mustDo(t, c,
		"XAUTOCLAIM", "planets", "processing", "alice", "15000", "0", "COUNT", "1",
		proto.Array(
			proto.String("0-2"),
			proto.Array(
				proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")),
			),
			proto.Array(),
		),
	)

	// read again using the ID returned from the last XAUTOCLAIM call as 'start'.
	// the results include that starting message. unlike XREADGROUP, the results of XAUTOCLAIM
	// are INCLUSIVE of the start ID.
	mustDo(t, c,
		"XAUTOCLAIM", "planets", "processing", "bob", "15000", "0-2", "COUNT", "1",
		proto.Array(
			proto.String("0-0"),
			proto.Array(
				proto.Array(proto.String("0-2"), proto.Strings("name", "Venus")),
			),
			proto.Array(),
		),
	)

	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(1),
				proto.String("idle"), proto.Int(-1),
				proto.String("inactive"), proto.Int(-1),
			),
			proto.Array(
				proto.String("name"), proto.String("bob"),
				proto.String("pending"), proto.Int(1),
				proto.String("idle"), proto.Int(-1),
				proto.String("inactive"), proto.Int(-1),
			),
		),
	)

	mustDo(t, c,
		"XGROUP", "DELCONSUMER", "planets", "processing", "alice",
		proto.Int(1),
	)
	mustDo(t, c,
		"XPENDING", "planets", "processing", "-", "+", "999",
		proto.Array(
			proto.Array(
				proto.String("0-2"),
				proto.String("bob"),
				proto.Int(0),
				proto.Int(5),
			),
		),
	)

	mustDo(t, c,
		"XGROUP", "DELCONSUMER", "planets", "processing", "bob",
		proto.Int(1),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(),
	)
	mustDo(t, c,
		"XINFO", "GROUPS", "planets",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("processing"),
				proto.String("consumers"), proto.Int(0),
				proto.String("pending"), proto.Int(0),
				proto.String("last-delivered-id"), proto.String("0-2"),
				proto.String("entries-read"), proto.Nil,
				proto.String("lag"), proto.Int(2),
			),
		),
	)

	t.Run("JUSTID keeps the delivery count", func(t *testing.T) {
		s, c := runWithClient(t)
		s.SetTime(time.Now())

		mustDo(t, c,
			"XADD", "planets", "0-1", "name", "Mercury",
			proto.String("0-1"),
		)
		mustOK(t, c,
			"XGROUP", "CREATE", "planets", "processing", "0",
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
			proto.Array(
				proto.Array(
					proto.String("planets"),
					proto.Array(
						proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")),
					),
				),
			),
		)

		mustDo(t, c,
			"XAUTOCLAIM", "planets", "processing", "bob", "0", "0", "JUSTID",
			proto.Array(proto.String("0-0"), proto.Strings("0-1"), proto.Array()),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "999",
			proto.Array(
				proto.Array(proto.String("0-1"), proto.String("bob"), proto.Int(0), proto.Int(1)),
			),
		)
	})
}

func TestStreamClaim(t *testing.T) {
	s, c := runWithClient(t)

	now := time.Now()
	s.SetTime(now)

	mustDo(t, c,
		"XCLAIM", "planets", "processing", "alice", "0", "0-0",
		proto.Error("NOGROUP No such key 'planets' or consumer group 'processing'"),
	)

	mustOK(t, c,
		"XGROUP", "CREATE", "planets", "processing", "$", "MKSTREAM",
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(),
	)

	mustDo(t, c,
		"XCLAIM", "planets", "processing", "alice", "0", "0-0",
		proto.Array(),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(0),
				proto.String("idle"), proto.Int(0),
				proto.String("inactive"), proto.Int(-1),
			),
		),
	)

	mustDo(t, c,
		"XADD", "planets", "0-1", "name", "Mercury",
		proto.String("0-1"),
	)
	mustDo(t, c,
		"XADD", "planets", "0-2", "name", "Venus",
		proto.String("0-2"),
	)

	mustDo(t, c,
		"XCLAIM", "planets", "processing", "alice", "0", "0-1",
		proto.Array(),
	)
	mustDo(t, c,
		"XPENDING", "planets", "processing", "-", "+", "999",
		proto.Array(),
	)

	mustDo(t, c,
		"XCLAIM", "planets", "processing", "alice", "0", "0-1", "0-2", "FORCE",
		proto.Array(
			proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")),
			proto.Array(proto.String("0-2"), proto.Strings("name", "Venus")),
		),
	)
	mustDo(t, c,
		"XINFO", "GROUPS", "planets",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("processing"),
				proto.String("consumers"), proto.Int(1),
				proto.String("pending"), proto.Int(2),
				proto.String("last-delivered-id"), proto.String("0-0"),
				proto.String("entries-read"), proto.Nil,
				proto.String("lag"), proto.Int(2),
			),
		),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(2),
				proto.String("idle"), proto.Int(0),
				proto.String("inactive"), proto.Int(0),
			),
		),
	)
	mustDo(t, c,
		"XPENDING", "planets", "processing", "-", "+", "999",
		proto.Array(
			proto.Array(
				proto.String("0-1"),
				proto.String("alice"),
				proto.Int(0),
				proto.Int(2),
			),
			proto.Array(
				proto.String("0-2"),
				proto.String("alice"),
				proto.Int(0),
				proto.Int(2),
			),
		),
	)

	s.SetTime(now.Add(20000 * time.Millisecond))
	mustDo(t, c,
		"XDEL", "planets", "0-1",
		proto.Int(1),
	)
	mustDo(t, c,
		"XCLAIM", "planets", "processing", "bob", "0", "0-1",
		proto.Array(),
	)
	mustDo(t, c,
		"XINFO", "GROUPS", "planets",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("processing"),
				proto.String("consumers"), proto.Int(2),
				proto.String("pending"), proto.Int(1),
				proto.String("last-delivered-id"), proto.String("0-0"),
				proto.String("entries-read"), proto.Nil,
				proto.String("lag"), proto.Int(1),
			),
		),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(1),
				proto.String("idle"), proto.Int(20000),
				proto.String("inactive"), proto.Int(20000),
			),
			proto.Array(
				proto.String("name"), proto.String("bob"),
				proto.String("pending"), proto.Int(0),
				proto.String("idle"), proto.Int(0),
				proto.String("inactive"), proto.Int(-1),
			),
		),
	)
	mustDo(t, c,
		"XPENDING", "planets", "processing", "-", "+", "999",
		proto.Array(
			proto.Array(
				proto.String("0-2"),
				proto.String("alice"),
				proto.Int(20000),
				proto.Int(2),
			),
		),
	)

	mustDo(t, c,
		"XADD", "planets", "0-3", "name", "Earth",
		proto.String("0-3"),
	)
	mustDo(t, c,
		"XADD", "planets", "0-4", "name", "Mars",
		proto.String("0-4"),
	)
	mustDo(t, c,
		"XCLAIM", "planets", "processing", "bob", "0", "0-4", "FORCE",
		proto.Array(
			proto.Array(proto.String("0-4"), proto.Strings("name", "Mars")),
		),
	)
	mustDo(t, c,
		"XCLAIM", "planets", "processing", "bob", "0", "0-4",
		proto.Array(
			proto.Array(proto.String("0-4"), proto.Strings("name", "Mars")),
		),
	)
	mustDo(t, c,
		"XPENDING", "planets", "processing", "-", "+", "999",
		proto.Array(
			proto.Array(
				proto.String("0-2"),
				proto.String("alice"),
				proto.Int(20000),
				proto.Int(2),
			),
			proto.Array(
				proto.String("0-4"),
				proto.String("bob"),
				proto.Int(0),
				proto.Int(3),
			),
		),
	)

	mustDo(t, c,
		"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
		proto.Array(
			proto.Array(
				proto.String("planets"),
				proto.Array(
					proto.Array(proto.String("0-2"), proto.Strings("name", "Venus")),
					proto.Array(proto.String("0-3"), proto.Strings("name", "Earth")),
					proto.Array(proto.String("0-4"), proto.Strings("name", "Mars")),
				),
			),
		),
	)
	mustDo(t, c,
		"XPENDING", "planets", "processing", "-", "+", "999",
		proto.Array(
			proto.Array(
				proto.String("0-2"),
				proto.String("alice"),
				proto.Int(0),
				proto.Int(1),
			),
			proto.Array(
				proto.String("0-3"),
				proto.String("alice"),
				proto.Int(0),
				proto.Int(1),
			),
			proto.Array(
				proto.String("0-4"),
				proto.String("alice"),
				proto.Int(0),
				proto.Int(1),
			),
		),
	)
	mustDo(t, c,
		"XINFO", "CONSUMERS", "planets", "processing",
		proto.Array(
			proto.Array(
				proto.String("name"), proto.String("alice"),
				proto.String("pending"), proto.Int(3),
				proto.String("idle"), proto.Int(20000),
				proto.String("inactive"), proto.Int(20000),
			),
			proto.Array(
				proto.String("name"), proto.String("bob"),
				proto.String("pending"), proto.Int(0), // deleted
				proto.String("idle"), proto.Int(0),
				proto.String("inactive"), proto.Int(0),
			),
		),
	)

	mustDo(t, c,
		"XCLAIM", "planets", "processing", "alice", "0", "0-3", "RETRYCOUNT", "10", "IDLE", "5000", "JUSTID",
		proto.Array(proto.String("0-3")),
	)
	newTime := s.effectiveNow().Add(time.Millisecond * time.Duration(-10000))
	newTimeString := strconv.FormatInt(newTime.UnixNano()/time.Millisecond.Nanoseconds(), 10)
	mustDo(t, c,
		"XCLAIM", "planets", "processing", "alice", "0", "0-1", "RETRYCOUNT", "1", "TIME", newTimeString, "JUSTID",
		proto.Array(),
	)
	mustDo(t, c,
		"XPENDING", "planets", "processing", "-", "+", "999",
		proto.Array(
			proto.Array(
				proto.String("0-2"),
				proto.String("alice"),
				proto.Int(0),
				proto.Int(1),
			),
			proto.Array(
				proto.String("0-3"),
				proto.String("alice"),
				proto.Int(5000),
				proto.Int(10),
			),
			proto.Array(
				proto.String("0-4"),
				proto.String("alice"),
				proto.Int(0),
				proto.Int(1),
			),
		),
	)

	mustDo(t, c,
		"XACK", "planets", "processing", "0-1", "0-2", "0-3", "0-4",
		proto.Int(3),
	)
	mustDo(t, c,
		"XPENDING", "planets", "processing", "-", "+", "999",
		proto.Array(),
	)

	t.Run("min-idle-time", func(t *testing.T) {
		s, c := runWithClient(t)

		now := time.Now()
		s.SetTime(now)

		mustDo(t, c,
			"XADD", "planets", "0-1", "name", "Mercury",
			proto.String("0-1"),
		)
		mustOK(t, c,
			"XGROUP", "CREATE", "planets", "processing", "0",
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
			proto.Array(
				proto.Array(
					proto.String("planets"),
					proto.Array(
						proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")),
					),
				),
			),
		)

		// alice got it 5 seconds ago
		s.SetTime(now.Add(5000 * time.Millisecond))
		mustDo(t, c,
			"XCLAIM", "planets", "processing", "bob", "10000", "0-1",
			proto.Array(),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "999",
			proto.Array(
				proto.Array(
					proto.String("0-1"),
					proto.String("alice"),
					proto.Int(5000),
					proto.Int(1),
				),
			),
		)

		s.SetTime(now.Add(10000 * time.Millisecond))
		mustDo(t, c,
			"XCLAIM", "planets", "processing", "bob", "10000", "0-1",
			proto.Array(
				proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")),
			),
		)

		// bob just claimed it
		mustDo(t, c,
			"XCLAIM", "planets", "processing", "eve", "10000", "0-1",
			proto.Array(),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "999",
			proto.Array(
				proto.Array(
					proto.String("0-1"),
					proto.String("bob"),
					proto.Int(0),
					proto.Int(2),
				),
			),
		)
	})

	t.Run("same ID twice", func(t *testing.T) {
		_, c := runWithClient(t)

		mustDo(t, c,
			"XADD", "planets", "0-1", "name", "Mercury",
			proto.String("0-1"),
		)
		mustOK(t, c,
			"XGROUP", "CREATE", "planets", "processing", "0",
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "STREAMS", "planets", ">",
			proto.Array(
				proto.Array(
					proto.String("planets"),
					proto.Array(
						proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")),
					),
				),
			),
		)

		// bob isn't a consumer yet
		mustDo(t, c,
			"XCLAIM", "planets", "processing", "bob", "0", "0-1", "0-1", "JUSTID",
			proto.Strings("0-1", "0-1"),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing",
			proto.Array(
				proto.Int(1),
				proto.String("0-1"),
				proto.String("0-1"),
				proto.Array(
					proto.Array(proto.String("bob"), proto.String("1")),
				),
			),
		)
	})

	t.Run("option without a value", func(t *testing.T) {
		_, c := runWithClient(t)

		mustDo(t, c,
			"XADD", "planets", "0-1", "name", "Mercury",
			proto.String("0-1"),
		)
		mustOK(t, c,
			"XGROUP", "CREATE", "planets", "processing", "0",
		)
		for _, option := range []string{"IDLE", "TIME", "RETRYCOUNT"} {
			mustDo(t, c,
				"XCLAIM", "planets", "processing", "bob", "0", "0-1", option,
				proto.Error(fmt.Sprintf("ERR Unrecognized XCLAIM option '%s'", option)),
			)
		}
	})

	t.Run("JUSTID keeps the delivery count", func(t *testing.T) {
		s, c := runWithClient(t)
		s.SetTime(time.Now())

		mustDo(t, c,
			"XADD", "planets", "0-1", "name", "Mercury",
			proto.String("0-1"),
		)
		mustDo(t, c,
			"XADD", "planets", "0-2", "name", "Venus",
			proto.String("0-2"),
		)
		mustOK(t, c,
			"XGROUP", "CREATE", "planets", "processing", "0",
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "COUNT", "1", "STREAMS", "planets", ">",
			proto.Array(
				proto.Array(
					proto.String("planets"),
					proto.Array(
						proto.Array(proto.String("0-1"), proto.Strings("name", "Mercury")),
					),
				),
			),
		)

		mustDo(t, c,
			"XCLAIM", "planets", "processing", "bob", "0", "0-1", "JUSTID",
			proto.Strings("0-1"),
		)
		// 0-2 wasn't delivered, FORCE adds it to the pending entries
		mustDo(t, c,
			"XCLAIM", "planets", "processing", "bob", "0", "0-2", "FORCE", "JUSTID",
			proto.Strings("0-2"),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing", "-", "+", "999",
			proto.Array(
				proto.Array(proto.String("0-1"), proto.String("bob"), proto.Int(0), proto.Int(1)),
				proto.Array(proto.String("0-2"), proto.String("bob"), proto.Int(0), proto.Int(1)),
			),
		)
	})

	// alice gets Mercury and Venus, Earth isn't delivered
	deliverTwo := func(t *testing.T, c *proto.Client) {
		t.Helper()
		mustDo(t, c,
			"XADD", "planets", "1-0", "name", "Mercury",
			proto.String("1-0"),
		)
		mustDo(t, c,
			"XADD", "planets", "2-0", "name", "Venus",
			proto.String("2-0"),
		)
		mustDo(t, c,
			"XADD", "planets", "3-0", "name", "Earth",
			proto.String("3-0"),
		)
		mustOK(t, c,
			"XGROUP", "CREATE", "planets", "processing", "0",
		)
		mustDo(t, c,
			"XREADGROUP", "GROUP", "processing", "alice", "COUNT", "2", "STREAMS", "planets", ">",
			proto.Array(
				proto.Array(
					proto.String("planets"),
					proto.Array(
						proto.Array(proto.String("1-0"), proto.Strings("name", "Mercury")),
						proto.Array(proto.String("2-0"), proto.Strings("name", "Venus")),
					),
				),
			),
		)
	}

	t.Run("ID without a sequence number", func(t *testing.T) {
		_, c := runWithClient(t)
		deliverTwo(t, c)

		mustDo(t, c,
			"XCLAIM", "planets", "processing", "bob", "0", "1", "JUSTID",
			proto.Strings("1-0"),
		)
	})

	t.Run("LASTID", func(t *testing.T) {
		_, c := runWithClient(t)
		deliverTwo(t, c)

		// 2-0 is the value of LASTID, not an ID to claim
		mustDo(t, c,
			"XCLAIM", "planets", "processing", "bob", "0", "1-0", "LASTID", "2-0", "JUSTID",
			proto.Strings("1-0"),
		)
		mustDo(t, c,
			"XPENDING", "planets", "processing",
			proto.Array(
				proto.Int(2),
				proto.String("1-0"),
				proto.String("2-0"),
				proto.Array(proto.Strings("alice", "1"), proto.Strings("bob", "1")),
			),
		)

		// a greater LASTID moves the last delivered ID
		mustDo(t, c,
			"XCLAIM", "planets", "processing", "bob", "0", "1-0", "LASTID", "3-0", "JUSTID",
			proto.Strings("1-0"),
		)
		mustNilList(t, c,
			"XREADGROUP", "GROUP", "processing", "carol", "STREAMS", "planets", ">",
		)
	})

	t.Run("unknown option", func(t *testing.T) {
		_, c := runWithClient(t)
		deliverTwo(t, c)

		mustDo(t, c,
			"XCLAIM", "planets", "processing", "bob", "0", "1-0", "JUSTIDD",
			proto.Error("ERR Unrecognized XCLAIM option 'JUSTIDD'"),
		)
		mustDo(t, c,
			"XCLAIM", "planets", "processing", "bob", "0", "1-0", "LASTID", "invalid",
			proto.Error(msgInvalidStreamID),
		)
		// nothing is claimed
		mustDo(t, c,
			"XPENDING", "planets", "processing",
			proto.Array(
				proto.Int(2),
				proto.String("1-0"),
				proto.String("2-0"),
				proto.Array(proto.Strings("alice", "2")),
			),
		)
	})
}

func TestStreamAutoClaimDeletedEntries(t *testing.T) {
	for _, justID := range []bool{false, true} {
		name := "entries"
		if justID {
			name = "justid"
		}
		t.Run(name, func(t *testing.T) {
			_, c := runWithClient(t)
			mustDo(t, c, "XADD", "stream", "1-0", "field", "deleted", proto.String("1-0"))
			mustDo(t, c, "XADD", "stream", "2-0", "field", "live", proto.String("2-0"))
			mustOK(t, c, "XGROUP", "CREATE", "stream", "group", "0")
			mustDo(t, c, "XREADGROUP", "GROUP", "group", "old", "STREAMS", "stream", ">", proto.Array(
				proto.Array(proto.String("stream"), proto.Array(
					proto.Array(proto.String("1-0"), proto.Strings("field", "deleted")),
					proto.Array(proto.String("2-0"), proto.Strings("field", "live")),
				)),
			))
			must1(t, c, "XDEL", "stream", "1-0")
			args := []string{"XAUTOCLAIM", "stream", "group", "new", "0", "0"}
			claimed := proto.Array(proto.Array(proto.String("2-0"), proto.Strings("field", "live")))
			if justID {
				args = append(args, "JUSTID")
				claimed = proto.Strings("2-0")
			}
			mustDo(t, c, append(args, proto.Array(proto.String("0-0"), claimed, proto.Strings("1-0")))...)
			mustDo(t, c, append(args, proto.Array(proto.String("0-0"), claimed, proto.Array()))...)
			must1(t, c, "XACK", "stream", "group", "2-0")
			mustDo(t, c, append(args, proto.Array(proto.String("0-0"), proto.Array(), proto.Array()))...)
		})
	}
}

func TestXackdel(t *testing.T) {
	_, c := runWithClient(t)
	mustDo(t, c, "XADD", "orders", "1-0", "id", "42", proto.String("1-0"))
	mustOK(t, c, "XGROUP", "CREATE", "orders", "stock", "0")
	mustOK(t, c, "XGROUP", "CREATE", "orders", "notify", "0")
	entry := proto.Array(proto.String("orders"), proto.Array(proto.Array(proto.String("1-0"), proto.Strings("id", "42"))))
	mustDo(t, c, "XREADGROUP", "GROUP", "stock", "worker", "STREAMS", "orders", ">", proto.Array(entry))
	mustDo(t, c, "XACKDEL", "orders", "stock", "ACKED", "IDS", "1", "1-0", proto.Array(proto.Int(2)))
	mustDo(t, c, "XREADGROUP", "GROUP", "notify", "worker", "STREAMS", "orders", ">", proto.Array(entry))
	mustDo(t, c, "XACKDEL", "orders", "notify", "ACKED", "IDS", "1", "1-0", proto.Array(proto.Int(1)))
	mustDo(t, c, "XRANGE", "orders", "-", "+", proto.Array())
}

func TestXackdelValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		err  string
	}{
		{"syntax", []string{"unknown", "IDS", "1", "1-0"}, msgSyntaxError},
		{"missing IDS", []string{"KEEPREF", "1", "1-0"}, msgSyntaxError},
		{"duplicate policy", []string{"KEEPREF", "ACKED", "IDS", "1", "1-0"}, msgSyntaxError},
		{"positive sign", []string{"IDS", "+1", "1-0"}, "ERR Number of IDs must be a positive integer"},
		{"leading zero", []string{"IDS", "01", "1-0"}, "ERR Number of IDs must be a positive integer"},
		{"zero", []string{"IDS", "0", "1-0"}, "ERR Number of IDs must be a positive integer"},
		{"negative", []string{"IDS", "-1", "1-0"}, "ERR Number of IDs must be a positive integer"},
		{"overflow", []string{"IDS", "9223372036854775808", "1-0"}, "ERR Number of IDs must be a positive integer"},
		{"count mismatch", []string{"IDS", "2", "1-0"}, "ERR The `numids` parameter must match the number of arguments"},
		{"invalid ID", []string{"IDS", "2", "1-0", "invalid"}, msgInvalidStreamID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, c := runWithClient(t)
			mustDo(t, c, "XADD", "orders", "1-0", "id", "42", proto.String("1-0"))
			mustOK(t, c, "XGROUP", "CREATE", "orders", "stock", "0")
			entry := proto.Array(proto.Array(proto.String("orders"), proto.Array(proto.Array(proto.String("1-0"), proto.Strings("id", "42")))))
			mustDo(t, c, "XREADGROUP", "GROUP", "stock", "worker", "STREAMS", "orders", ">", entry)
			args := append([]string{"XACKDEL", "orders", "stock"}, tc.args...)
			mustDo(t, c, append(args, proto.Error(tc.err))...)

			mustOK(t, c, "MULTI")
			mustDo(t, c, "SET", "marker", "before", proto.Inline("QUEUED"))
			mustDo(t, c, append(args, proto.Inline("QUEUED"))...)
			mustDo(t, c, "SET", "marker", "after", proto.Inline("QUEUED"))
			mustDo(t, c, "EXEC", proto.Array(proto.Inline("OK"), proto.Error(tc.err), proto.Inline("OK")))
			mustDo(t, c, "GET", "marker", proto.String("after"))
			must1(t, c, "XLEN", "orders")
			mustDo(t, c, "XPENDING", "orders", "stock", proto.Array(proto.Int(1), proto.String("1-0"), proto.String("1-0"), proto.Array(proto.Strings("worker", "1"))))
			mustDo(t, c, "XACKDEL", "orders", "stock", "IDS", "1", "1-0", proto.Array(proto.Int(1)))
			must0(t, c, "XLEN", "orders")
		})
	}
}

// XADD which fails doesn't create the key.
func TestStreamAddError(t *testing.T) {
	s, c := runWithClient(t)

	for _, args := range [][]string{
		{"+", "f", "v"},
		{"0-0", "f", "v"},
		{"x", "f", "v"},
		{"MINID", "x", "1-1", "f", "v"},
		{"MINID", "=", "1-x", "1-1", "f", "v"},
	} {
		res, err := c.Do(append([]string{"XADD", "s"}, args...)...)
		ok(t, err)
		assert(t, strings.HasPrefix(res, "-ERR"), "XADD %v: %q", args, res)
		assert(t, !s.Exists("s"), "XADD %v made a key", args)
	}

	// still works
	mustDo(t, c, "XADD", "s", "MINID", "2", "1-1", "f", "v", proto.String("1-1"))
	mustDo(t, c, "XLEN", "s", proto.Int(0))
	mustDo(t, c, "XADD", "s", "+", "f", "v", proto.Error(msgInvalidStreamID))
	mustDo(t, c, "TYPE", "s", proto.Inline("stream"))
}
