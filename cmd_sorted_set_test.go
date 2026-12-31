package miniredis

import (
	"math"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/proto"
)

// Test ZADD / ZCARD / ZRANK / ZREVRANK.
func TestSortedSet(t *testing.T) {
	s, c := runWithClient(t)

	{
		mustDo(t, c,
			"ZADD", "z", "1", "one", "2", "two", "3", "three",
			proto.Int(3),
		)

		mustDo(t, c,
			"ZCARD", "z",
			proto.Int(3),
		)

		must0(t, c,
			"ZRANK", "z", "one",
		)
		mustDo(t, c,
			"ZRANK", "z", "three",
			proto.Int(2),
		)

		mustDo(t, c,
			"ZRANK", "z", "three", "withscore",
			proto.Array(
				proto.Int(2),
				proto.String("3"),
			),
		)

		mustDo(t, c,
			"ZREVRANK", "z", "one",
			proto.Int(2),
		)

		mustDo(t, c,
			"ZREVRANK", "z", "one", "withscore",
			proto.Array(
				proto.Int(2),
				proto.String("1"),
			),
		)

		must0(t, c,
			"ZREVRANK", "z", "three",
		)
	}

	// TYPE of our zset
	mustDo(t, c,
		"TYPE", "z",
		proto.Inline("zset"),
	)

	// Replace a key
	{
		must0(t, c,
			"ZADD", "z", "2.1", "two",
		)

		mustDo(t, c,
			"ZCARD", "z",
			proto.Int(3),
		)
	}

	// To infinity!
	{
		mustDo(t, c,
			"ZADD", "zinf", "inf", "plus inf", "-inf", "minus inf", "10", "ten",
			proto.Int(3),
		)

		mustDo(t, c,
			"ZCARD", "zinf",
			proto.Int(3),
		)

		smap, err := s.SortedSet("zinf")
		ok(t, err)
		equals(t, map[string]float64{
			"plus inf":  math.Inf(+1),
			"minus inf": math.Inf(-1),
			"ten":       10.0,
		}, smap)
	}

	// Invalid score
	{
		mustDo(t, c,
			"ZADD", "z", "noint", "two",
			proto.Error("ERR value is not a valid float"),
		)
	}

	// ZRANK on non-existing key/member
	{
		mustNil(t, c,
			"ZRANK", "z", "nosuch",
		)

		mustNil(t, c,
			"ZRANK", "nosuch", "nosuch",
		)

		mustNilList(t, c,
			"ZRANK", "z", "nosuch", "withscore",
		)

		mustNilList(t, c,
			"ZREVRANK", "nosuch", "nosuch", "withscore",
		)
	}

	// Direct usage
	{
		added, err := s.ZAdd("s1", 12.4, "aap")
		ok(t, err)
		equals(t, true, added)
		added, err = s.ZAdd("s1", 3.4, "noot")
		ok(t, err)
		equals(t, true, added)
		added, err = s.ZAdd("s1", 3.5, "noot")
		ok(t, err)
		equals(t, false, added)

		members, err := s.ZMembers("s1")
		ok(t, err)
		equals(t, []string{"noot", "aap"}, members)
	}

	t.Run("errors", func(t *testing.T) {
		// Wrong type of key
		mustOK(t, c, "SET", "str", "value")
		mustDo(t, c,
			"ZRANK", "str", "foo",
			proto.Error(msgWrongType),
		)
		mustDo(t, c,
			"ZRANK",
			proto.Error(errWrongNumber("zrank")),
		)
		mustDo(t, c,
			"ZRANK", "set", "spurious", "args",
			proto.Error(msgSyntaxError),
		)

		mustDo(t, c,
			"ZREVRANK",
			proto.Error(errWrongNumber("zrevrank")),
		)

		mustDo(t, c,
			"ZCARD", "str",
			proto.Error(msgWrongType),
		)
		mustDo(t, c,
			"ZCARD",
			proto.Error(errWrongNumber("zcard")),
		)
		mustDo(t, c,
			"ZCARD", "set", "spurious",
			proto.Error(errWrongNumber("zcard")),
		)
	})

	t.Run("RESP3", func(t *testing.T) {
		useRESP3(t, c)
		mustDo(t, c,
			"ZRANK", "z", "nosuch", "withscore",
			proto.NilResp3,
		)
		mustDo(t, c,
			"ZRANK", "nosuch", "nosuch", "withscore",
			proto.NilResp3,
		)
		mustDo(t, c,
			"ZREVRANK", "z", "nosuch", "withscore",
			proto.NilResp3,
		)
		mustDo(t, c,
			"ZREVRANK", "nosuch", "nosuch", "withscore",
			proto.NilResp3,
		)
	})
}

// Test ZADD
func TestSortedSetAdd(t *testing.T) {
	s, c := runWithClient(t)

	{
		mustDo(t, c,
			"ZADD", "z", "1", "one", "2", "two", "3", "three",
			proto.Int(3),
		)

		must0(t, c,
			"ZADD", "z", "1", "one", "2.1", "two", "3", "three",
		)

		must1(t, c,
			"ZADD", "z", "CH", "1", "one", "2.2", "two", "3", "three",
		)

		must0(t, c,
			"ZADD", "z", "NX", "1", "one", "2.2", "two", "3", "three",
		)

		must0(t, c,
			"ZADD", "z", "GT", "1", "one",
		)

		must0(t, c,
			"ZADD", "z", "GT", "2", "one",
		)

		must1(t, c,
			"ZADD", "z", "NX", "1", "one", "4", "four",
		)

		must0(t, c,
			"ZADD", "z", "XX", "1.1", "one", "4", "four",
		)

		must1(t, c,
			"ZADD", "z", "XX", "CH", "1.2", "one", "4", "four",
		)

		mustDo(t, c,
			"ZADD", "z", "INCR", "1.2", "one",
			proto.String("2.4"),
		)

		mustNil(t, c,
			"ZADD", "z", "INCR", "NX", "1.2", "one",
		)

		mustDo(t, c,
			"ZADD", "z", "INCR", "XX", "1.2", "one",
			proto.String("3.5999999999999996"),
		)

		mustNil(t, c,
			"ZADD", "q", "INCR", "XX", "1.2", "one",
		)

		mustDo(t, c,
			"ZADD", "q", "INCR", "NX", "1.2", "one",
			proto.String("1.2"),
		)

		mustNil(t, c,
			"ZADD", "q", "INCR", "NX", "1.2", "one",
		)

		// CH is ignored with INCR
		mustDo(t, c,
			"ZADD", "z", "INCR", "CH", "1.2", "one",
			proto.String("4.8"),
		)
	}

	t.Run("LT and GT options", func(t *testing.T) {
		must1(t, c, "ZADD", "zlt", "LT", "1", "one")
		must0(t, c, "ZADD", "zlt", "LT", "2", "one")
		must1(t, c, "ZADD", "zgt", "GT", "-1", "one")
		must0(t, c, "ZADD", "zgt", "GT", "-2", "one")
	})

	t.Run("errors", func(t *testing.T) {
		// Wrong type of key
		mustOK(t, c, "SET", "str", "value")

		_, err := s.ZAdd("str", 1.0, "hi")
		mustFail(t, err, msgWrongType)

		mustDo(t, c,
			"ZADD", "str", "1.0", "hi",
			proto.Error(msgWrongType),
		)
		mustDo(t, c,
			"ZADD",
			proto.Error(errWrongNumber("zadd")),
		)
		mustDo(t, c,
			"ZADD", "set",
			proto.Error(errWrongNumber("zadd")),
		)
		mustDo(t, c,
			"ZADD", "set", "1.0",
			proto.Error(errWrongNumber("zadd")),
		)
		mustDo(t, c,
			"ZADD", "set", "1.0", "foo", "1.0",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZADD", "set", "MX", "1.0",
			proto.Error("ERR value is not a valid float"),
		)
		mustDo(t, c,
			"ZADD", "set", "1.0", "key", "MX",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZADD", "set", "MX", "XX", "1.0", "foo",
			proto.Error("ERR value is not a valid float"),
		)
		mustDo(t, c,
			"ZADD", "set", "INCR", "1.0", "foo", "2.3", "bar",
			proto.Error("ERR INCR option supports a single increment-element pair"),
		)
		mustDo(t, c,
			"ZADD", "set", "GT", "LT", "1.0", "foo",
			proto.Error(msgGTLTandNX),
		)
	})

	useRESP3(t, c)
	t.Run("RESP3", func(t *testing.T) {
		mustDo(t, c,
			"ZADD", "foo", "INCR", "1.2", "bar",
			proto.Float(1.2),
		)
	})
}

func TestSortedSetRange(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")
	s.ZAdd("z", 3, "three")
	s.ZAdd("z", 3, "drei")
	s.ZAdd("z", math.Inf(+1), "inf")

	t.Run("basic", func(t *testing.T) {
		mustDo(t, c,
			"ZRANGE", "z", "0", "-1",
			proto.Strings("one", "two", "zwei", "drei", "three", "inf"),
		)
		mustDo(t, c,
			"ZRANGE", "z", "0", "1",
			proto.Strings("one", "two"),
		)
		mustDo(t, c,
			"ZRANGE", "z", "-1", "-1",
			proto.Strings("inf"),
		)
		// weird cases.
		mustDo(t, c,
			"ZRANGE", "z", "-100", "-100",
			proto.Strings(),
		)
		mustDo(t, c,
			"ZRANGE", "z", "100", "400",
			proto.Strings(),
		)

		// Nonexistent key
		mustDo(t, c,
			"ZRANGE", "nosuch", "1", "4",
			proto.Strings(),
		)
	})

	t.Run("withscores", func(t *testing.T) {
		mustDo(t, c,
			"ZRANGE", "z", "1", "2", "WITHSCORES",
			proto.Strings("two", "2", "zwei", "2"),
		)
		// INF in WITHSCORES
		mustDo(t, c,
			"ZRANGE", "z", "4", "-1", "WITHSCORES",
			proto.Strings("three", "3", "inf", "inf"),
		)
	})

	t.Run("reverse", func(t *testing.T) {
		mustDo(t, c,
			"ZRANGE", "z", "0", "-1", "REV",
			proto.Strings("inf", "three", "drei", "zwei", "two", "one"),
		)
	})

	t.Run("limit", func(t *testing.T) {
		mustDo(t, c,
			"ZRANGE", "z", "0", "+inf", "BYSCORE", "LIMIT", "1", "2",
			proto.Strings("two", "zwei"),
		)
		mustDo(t, c,
			"ZRANGE", "z", "0", "+inf", "BYSCORE", "LIMIT", "1", "-1",
			proto.Strings("two", "zwei", "drei", "three", "inf"),
		)
		mustDo(t, c,
			"ZRANGE", "z", "0", "+inf", "BYSCORE", "LIMIT", "1", "9999",
			proto.Strings("two", "zwei", "drei", "three", "inf"),
		)
	})

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZRANGE",
			proto.Error(errWrongNumber("zrange")),
		)
		mustDo(t, c,
			"ZRANGE", "set",
			proto.Error(errWrongNumber("zrange")),
		)
		mustDo(t, c,
			"ZRANGE", "set", "1",
			proto.Error(errWrongNumber("zrange")),
		)
		mustDo(t, c,
			"ZRANGE", "set", "noint", "1",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZRANGE", "set", "1", "noint",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZRANGE", "set", "1", "2", "toomany",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZRANGE", "set", "1", "2", "LIMIT", "1", "2",
			proto.Error(msgLimitCombination),
		)
		// Wrong type of key
		s.Set("str", "value")
		mustDo(t, c,
			"ZRANGE", "str", "1", "2",
			proto.Error(msgWrongType),
		)
	})

	useRESP3(t, c)
	t.Run("RESP3", func(t *testing.T) {
		mustDo(t, c,
			"ZRANGE", "z", "1", "2",
			proto.Strings("two", "zwei"),
		)
		mustDo(t, c,
			"ZRANGE", "z", "1", "2", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("two"), proto.Float(2)),
				proto.Array(proto.String("zwei"), proto.Float(2)),
			),
		)
		mustDo(t, c,
			"ZRANGE", "z", "(3", "2", "BYSCORE", "REV", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("zwei"), proto.Float(2)),
				proto.Array(proto.String("two"), proto.Float(2)),
			),
		)
		mustDo(t, c,
			"ZRANGE", "nosuch", "0", "-1", "WITHSCORES",
			proto.Array(),
		)
	})
}

// Test ZREVRANGE
func TestSortedSetRevRange(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")
	s.ZAdd("z", 3, "three")
	s.ZAdd("z", 3, "drei")
	s.ZAdd("z", math.Inf(+1), "inf")

	mustDo(t, c,
		"ZREVRANGE", "z", "0", "-1",
		proto.Strings("inf", "three", "drei", "zwei", "two", "one"),
	)
	mustDo(t, c,
		"ZREVRANGE", "z", "0", "1",
		proto.Strings("inf", "three"),
	)
	mustDo(t, c,
		"ZREVRANGE", "z", "-1", "-1",
		proto.Strings("one"),
	)

	// weird cases.
	mustDo(t, c,
		"ZREVRANGE", "z", "-100", "-100",
		proto.Strings(),
	)
	mustDo(t, c,
		"ZREVRANGE", "z", "100", "400",
		proto.Strings(),
	)

	// Nonexistent key
	mustDo(t, c,
		"ZREVRANGE", "nosuch", "1", "4",
		proto.Strings(),
	)

	// With scores
	mustDo(t, c,
		"ZREVRANGE", "z", "1", "2", "WITHSCORES",
		proto.Strings("three", "3", "drei", "3"),
	)

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZREVRANGE",
			proto.Error(errWrongNumber("zrevrange")),
		)
		mustDo(t, c,
			"ZREVRANGE", "set",
			proto.Error(errWrongNumber("zrevrange")),
		)
		mustDo(t, c,
			"ZREVRANGE", "set", "1",
			proto.Error(errWrongNumber("zrevrange")),
		)
		mustDo(t, c,
			"ZREVRANGE", "set", "noint", "1",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZREVRANGE", "set", "1", "noint",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZREVRANGE", "set", "1", "2", "toomany",
			proto.Error(msgSyntaxError),
		)
		// Wrong type of key
		s.Set("str", "value")
		mustDo(t, c,
			"ZREVRANGE", "str", "1", "2",
			proto.Error(msgWrongType),
		)
	})

	useRESP3(t, c)
	t.Run("RESP3", func(t *testing.T) {
		mustDo(t, c,
			"ZREVRANGE", "z", "1", "2", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("three"), proto.Float(3)),
				proto.Array(proto.String("drei"), proto.Float(3)),
			),
		)
	})
}

// Test ZRANGEBYSCORE,  ZREVRANGEBYSCORE, and ZCOUNT
func TestSortedSetRangeByScore(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", -273.15, "zero kelvin")
	s.ZAdd("z", -4, "minusfour")
	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")
	s.ZAdd("z", 3, "three")
	s.ZAdd("z", 3, "drei")
	s.ZAdd("z", math.Inf(+1), "inf")

	// Normal cases
	{
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "-inf", "inf",
			proto.Strings("zero kelvin", "minusfour", "one", "two", "zwei", "drei", "three", "inf"),
		)

		mustDo(t, c,
			"ZREVRANGEBYSCORE", "z", "inf", "-inf",
			proto.Strings("inf", "three", "drei", "zwei", "two", "one", "minusfour", "zero kelvin"),
		)

		mustDo(t, c,
			"ZCOUNT", "z", "-inf", "inf",
			proto.Int(8),
		)
	}
	{
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "2", "3",
			proto.Strings("two", "zwei", "drei", "three"),
		)

		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "4", "4",
			proto.Strings(),
		)

		mustDo(t, c,
			"ZREVRANGEBYSCORE", "z", "3", "2",
			proto.Strings("three", "drei", "zwei", "two"),
		)

		mustDo(t, c,
			"ZREVRANGEBYSCORE", "z", "4", "4",
			proto.Strings(),
		)

		mustDo(t, c,
			"ZCOUNT", "z", "2", "3",
			proto.Int(4),
		)
	}
	// Exclusive min
	{
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "(2", "3",
			proto.Strings("drei", "three"),
		)

		mustDo(t, c,
			"ZCOUNT", "z", "(2", "3",
			proto.Int(2),
		)
	}
	// Exclusive max
	mustDo(t, c,
		"ZRANGEBYSCORE", "z", "2", "(3",
		proto.Strings("two", "zwei"),
	)

	// Exclusive both
	mustDo(t, c,
		"ZRANGEBYSCORE", "z", "(2", "(3",
		proto.Strings(),
	)

	// Wrong ranges
	{
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "+inf", "-inf",
			proto.Strings(),
		)

		mustDo(t, c,
			"ZREVRANGEBYSCORE", "z", "-inf", "+inf",
			proto.Strings(),
		)
	}

	// No such key
	mustDo(t, c,
		"ZRANGEBYSCORE", "nosuch", "-inf", "inf",
		proto.Strings(),
	)

	// With scores
	mustDo(t, c,
		"ZRANGEBYSCORE", "z", "(1", "2", "WITHSCORES",
		proto.Strings("two", "2", "zwei", "2"),
	)

	// With LIMIT
	// (note, this is SQL like logic, not the redis RANGE logic)
	{
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "-inf", "inf", "LIMIT", "1", "2",
			proto.Strings("minusfour", "one"),
		)

		mustDo(t, c,
			"ZREVRANGEBYSCORE", "z", "inf", "-inf", "LIMIT", "1", "2",
			proto.Strings("three", "drei"),
		)

		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "1", "inf", "LIMIT", "1", "2000",
			proto.Strings("two", "zwei", "drei", "three", "inf"),
		)

		mustDo(t, c,
			"ZREVRANGEBYSCORE", "z", "inf", "1", "LIMIT", "1", "2000",
			proto.Strings("three", "drei", "zwei", "two", "one"),
		)

		// Negative start limit. No go.
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "-inf", "inf", "LIMIT", "-1", "2",
			proto.Strings(),
		)

		// Negative end limit. Is fine but ignored.
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "-inf", "inf", "LIMIT", "1", "-2",
			proto.Strings("minusfour", "one", "two", "zwei", "drei", "three", "inf"),
		)
	}
	// Everything
	{
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "-inf", "inf", "WITHSCORES", "LIMIT", "1", "2",
			proto.Strings("minusfour", "-4", "one", "1"),
		)

		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "-inf", "inf", "LIMIT", "1", "2", "WITHSCORES",
			proto.Strings("minusfour", "-4", "one", "1"),
		)
	}

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZRANGEBYSCORE",
			proto.Error(errWrongNumber("zrangebyscore")),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "set",
			proto.Error(errWrongNumber("zrangebyscore")),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "set", "1",
			proto.Error(errWrongNumber("zrangebyscore")),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "set", "nofloat", "1",
			proto.Error("ERR min or max is not a float"),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "set", "1", "nofloat",
			proto.Error("ERR min or max is not a float"),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "set", "1", "2", "toomany",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "set", "[1", "2",
			proto.Error("ERR min or max is not a float"),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "set", "1", "[2",
			proto.Error("ERR min or max is not a float"),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "set", "[1", "2", "LIMIT", "noint", "1",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "set", "[1", "2", "LIMIT", "1", "noint",
			proto.Error(msgInvalidInt),
		)
		// Wrong type of key
		s.Set("str", "value")
		mustDo(t, c,
			"ZRANGEBYSCORE", "str", "1", "2",
			proto.Error(msgWrongType),
		)

		mustDo(t, c,
			"ZREVRANGEBYSCORE",
			proto.Error(errWrongNumber("zrevrangebyscore")),
		)

		mustDo(t, c,
			"ZCOUNT",
			proto.Error(errWrongNumber("zcount")),
		)
	})

	useRESP3(t, c)
	t.Run("RESP3", func(t *testing.T) {
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "(1", "2",
			proto.Strings("two", "zwei"),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "(1", "2", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("two"), proto.Float(2)),
				proto.Array(proto.String("zwei"), proto.Float(2)),
			),
		)
		mustDo(t, c,
			"ZRANGEBYSCORE", "z", "-inf", "inf", "WITHSCORES", "LIMIT", "1", "2",
			proto.Array(
				proto.Array(proto.String("minusfour"), proto.Float(-4)),
				proto.Array(proto.String("one"), proto.Float(1)),
			),
		)
		mustDo(t, c,
			"ZREVRANGEBYSCORE", "z", "inf", "-inf", "WITHSCORES", "LIMIT", "1", "2",
			proto.Array(
				proto.Array(proto.String("three"), proto.Float(3)),
				proto.Array(proto.String("drei"), proto.Float(3)),
			),
		)
	})
}

func TestIssue10(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("key", 3.3, "element")

	mustDo(t, c,
		"ZRANGEBYSCORE", "key", "3.3", "3.3",
		proto.Strings("element"),
	)

	mustDo(t, c,
		"ZRANGEBYSCORE", "key", "4.3", "4.3",
		proto.Strings(),
	)
}

// Test ZREM
func TestSortedSetRem(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")

	// Simple delete
	{
		mustDo(t, c,
			"ZREM", "z", "two", "zwei", "nosuch",
			proto.Int(2),
		)
		assert(t, s.Exists("z"), "key is there")
	}
	// Delete the last member
	{
		must1(t, c,
			"ZREM", "z", "one",
		)
		assert(t, !s.Exists("z"), "key is gone")
	}
	// Nonexistent key
	must0(t, c,
		"ZREM", "nosuch", "member",
	)

	// Direct
	{
		s.ZAdd("z2", 1, "one")
		s.ZAdd("z2", 2, "two")
		s.ZAdd("z2", 2, "zwei")
		gone, err := s.ZRem("z2", "two")
		ok(t, err)
		assert(t, gone, "member gone")
		members, err := s.ZMembers("z2")
		ok(t, err)
		equals(t, []string{"one", "zwei"}, members)
	}

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZREM",
			proto.Error(errWrongNumber("zrem")),
		)
		mustDo(t, c,
			"ZREM", "set",
			proto.Error(errWrongNumber("zrem")),
		)
		// Wrong type of key
		s.Set("str", "value")
		mustDo(t, c,
			"ZREM", "str", "aap",
			proto.Error(msgWrongType),
		)
	})
}

// Test ZREMRANGEBYLEX
func TestSortedSetRemRangeByLex(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 12, "zero kelvin")
	s.ZAdd("z", 12, "minusfour")
	s.ZAdd("z", 12, "one")
	s.ZAdd("z", 12, "oneone")
	s.ZAdd("z", 12, "two")
	s.ZAdd("z", 12, "zwei")
	s.ZAdd("z", 12, "three")
	s.ZAdd("z", 12, "drei")
	s.ZAdd("z", 12, "inf")

	// Inclusive range
	{
		mustDo(t, c,
			"ZREMRANGEBYLEX", "z", "[o", "[three",
			proto.Int(3),
		)

		members, err := s.ZMembers("z")
		ok(t, err)
		equals(t,
			[]string{"drei", "inf", "minusfour", "two", "zero kelvin", "zwei"},
			members,
		)
	}

	// Wrong ranges
	must0(t, c,
		"ZREMRANGEBYLEX", "z", "+", "(z",
	)

	// No such key
	must0(t, c,
		"ZREMRANGEBYLEX", "nosuch", "-", "+",
	)

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZREMRANGEBYLEX",
			proto.Error(errWrongNumber("zremrangebylex")),
		)
		mustDo(t, c,
			"ZREMRANGEBYLEX", "set",
			proto.Error(errWrongNumber("zremrangebylex")),
		)
		mustDo(t, c,
			"ZREMRANGEBYLEX", "set", "1", "[a",
			proto.Error("ERR min or max not valid string range item"),
		)
		mustDo(t, c,
			"ZREMRANGEBYLEX", "set", "[a", "1",
			proto.Error("ERR min or max not valid string range item"),
		)
		mustDo(t, c,
			"ZREMRANGEBYLEX", "set", "[a", "!a",
			proto.Error("ERR min or max not valid string range item"),
		)
		mustDo(t, c,
			"ZREMRANGEBYLEX", "set", "-", "+", "toomany",
			proto.Error(errWrongNumber("zremrangebylex")),
		)

		// Wrong type of key
		s.Set("str", "value")
		mustDo(t, c,
			"ZREMRANGEBYLEX", "str", "-", "+",
			proto.Error(msgWrongType),
		)
	})
}

// Test ZREMRANGEBYRANK
func TestSortedSetRemRangeByRank(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")
	s.ZAdd("z", 3, "three")
	s.ZAdd("z", 3, "drei")
	s.ZAdd("z", math.Inf(+1), "inf")

	{
		mustDo(t, c,
			"ZREMRANGEBYRANK", "z", "-2", "-1",
			proto.Int(2),
		)

		mustDo(t, c,
			"ZRANGE", "z", "0", "-1",
			proto.Strings("one", "two", "zwei", "drei"),
		)
	}

	// weird cases.
	must0(t, c,
		"ZREMRANGEBYRANK", "z", "-100", "-100",
	)
	must0(t, c,
		"ZREMRANGEBYRANK", "z", "100", "400",
	)

	// Nonexistent key
	must0(t, c,
		"ZREMRANGEBYRANK", "nosuch", "1", "4",
	)

	// Delete all. Key should be gone.
	{
		mustDo(t, c,
			"ZREMRANGEBYRANK", "z", "0", "-1",
			proto.Int(4),
		)
		equals(t, false, s.Exists("z"))
	}

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZREMRANGEBYRANK",
			proto.Error(errWrongNumber("zremrangebyrank")),
		)
		mustDo(t, c,
			"ZREMRANGEBYRANK", "set",
			proto.Error(errWrongNumber("zremrangebyrank")),
		)
		mustDo(t, c,
			"ZREMRANGEBYRANK", "set", "1",
			proto.Error(errWrongNumber("zremrangebyrank")),
		)
		mustDo(t, c,
			"ZREMRANGEBYRANK", "set", "noint", "1",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZREMRANGEBYRANK", "set", "1", "noint",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZREMRANGEBYRANK", "set", "1", "2", "toomany",
			proto.Error(errWrongNumber("zremrangebyrank")),
		)
		// Wrong type of key
		s.Set("str", "value")
		mustDo(t, c,
			"ZREMRANGEBYRANK", "str", "1", "2",
			proto.Error(msgWrongType),
		)
	})
}

// Test ZREMRANGEBYSCORE
func TestSortedSetRangeRemByScore(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", -273.15, "zero kelvin")
	s.ZAdd("z", -4, "minusfour")
	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")
	s.ZAdd("z", 3, "three")
	s.ZAdd("z", 3, "drei")
	s.ZAdd("z", math.Inf(+1), "inf")

	// Normal cases
	{
		mustDo(t, c,
			"ZREMRANGEBYSCORE", "z", "-inf", "1",
			proto.Int(3),
		)

		mustDo(t, c,
			"ZRANGE", "z", "0", "-1",
			proto.Strings("two", "zwei", "drei", "three", "inf"),
		)
	}
	// Exclusive min
	{
		mustDo(t, c,
			"ZREMRANGEBYSCORE", "z", "(2", "(4",
			proto.Int(2),
		)

		mustDo(t, c,
			"ZRANGE", "z", "0", "-1",
			proto.Strings("two", "zwei", "inf"),
		)
	}

	// Wrong ranges
	must0(t, c,
		"ZREMRANGEBYSCORE", "z", "+inf", "-inf",
	)

	// No such key
	must0(t, c,
		"ZREMRANGEBYSCORE", "nosuch", "-inf", "inf",
	)

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZREMRANGEBYSCORE",
			proto.Error(errWrongNumber("zremrangebyscore")),
		)
		mustDo(t, c,
			"ZREMRANGEBYSCORE", "set",
			proto.Error(errWrongNumber("zremrangebyscore")),
		)
		mustDo(t, c,
			"ZREMRANGEBYSCORE", "set", "1",
			proto.Error(errWrongNumber("zremrangebyscore")),
		)
		mustDo(t, c,
			"ZREMRANGEBYSCORE", "set", "nofloat", "1",
			proto.Error(msgInvalidMinMax),
		)
		mustDo(t, c,
			"ZREMRANGEBYSCORE", "set", "1", "nofloat",
			proto.Error(msgInvalidMinMax),
		)
		mustDo(t, c,
			"ZREMRANGEBYSCORE", "set", "1", "2", "toomany",
			proto.Error(errWrongNumber("zremrangebyscore")),
		)
		// Wrong type of key
		s.Set("str", "value")
		mustDo(t, c,
			"ZREMRANGEBYSCORE", "str", "1", "2",
			proto.Error(msgWrongType),
		)
	})
}

// Test ZSCORE
func TestSortedSetScore(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")

	// Simple case
	mustDo(t, c,
		"ZSCORE", "z", "two",
		proto.String("2"),
	)

	// no such member
	mustNil(t, c,
		"ZSCORE", "z", "nosuch",
	)

	// no such key
	mustNil(t, c,
		"ZSCORE", "nosuch", "nosuch",
	)

	// Direct
	{
		s.ZAdd("z2", 1, "one")
		s.ZAdd("z2", 2, "two")
		s.ZAdd("z2", 0.000000000000000000000000000000000000000000000000000000000000000025339988685347402, "small")
		score, err := s.ZScore("z2", "two")
		ok(t, err)
		equals(t, 2.0, score)

		score, err = s.ZScore("z2", "small")
		ok(t, err)
		equals(t, 0.000000000000000000000000000000000000000000000000000000000000000025339988685347402, score)

	}

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZSCORE",
			proto.Error(errWrongNumber("zscore")),
		)
		mustDo(t, c,
			"ZSCORE", "key",
			proto.Error(errWrongNumber("zscore")),
		)
		mustDo(t, c,
			"ZSCORE", "too", "many", "arguments",
			proto.Error(errWrongNumber("zscore")),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZSCORE", "str", "aap",
			proto.Error(msgWrongType),
		)
	})
}

// Test ZMSCORE
func TestSortedSetMultiScore(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")

	// One member only
	mustDo(t, c,
		"ZMSCORE", "z", "two",
		proto.Strings("2"),
	)

	// Two members
	mustDo(t, c,
		"ZMSCORE", "z", "one", "two",
		proto.Strings("1", "2"),
	)

	// Three members
	mustDo(t, c,
		"ZMSCORE", "z", "one", "two", "zwei",
		proto.Strings("1", "2", "2"),
	)

	// No such member
	mustDo(t, c, "ZMSCORE", "z", "nosuch",
		proto.Array(proto.Nil),
	)

	// One member exists, one doesn't
	mustDo(t, c, "ZMSCORE", "z", "nosuch", "two",
		proto.Array(proto.Nil, proto.String("2")),
	)

	// No such key
	mustNil(t, c,
		"ZSCORE", "nosuch", "nosuch",
	)

	// Direct
	{
		s.ZAdd("z2", 1, "one")
		s.ZAdd("z2", 2, "two")
		scores, err := s.ZMScore("z2", "one", "two")
		ok(t, err)
		equals(t, []float64{1.0, 2.0}, scores)
	}

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZMSCORE",
			proto.Error(errWrongNumber("zmscore")),
		)
		mustDo(t, c,
			"ZMSCORE", "key",
			proto.Error(errWrongNumber("zmscore")),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZMSCORE", "str", "aap",
			proto.Error(msgWrongType),
		)
	})
}

// Test ZRANGEBYLEX, ZREVRANGEBYLEX, ZLEXCOUNT
func TestSortedSetRangeByLex(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 12, "zero kelvin")
	s.ZAdd("z", 12, "minusfour")
	s.ZAdd("z", 12, "one")
	s.ZAdd("z", 12, "oneone")
	s.ZAdd("z", 12, "two")
	s.ZAdd("z", 12, "zwei")
	s.ZAdd("z", 12, "three")
	s.ZAdd("z", 12, "drei")
	s.ZAdd("z", 12, "inf")

	// Normal cases
	{
		mustDo(t, c,
			"ZRANGEBYLEX", "z", "-", "+",
			proto.Strings(
				"drei",
				"inf",
				"minusfour",
				"one",
				"oneone",
				"three",
				"two",
				"zero kelvin",
				"zwei",
			),
		)

		mustDo(t, c,
			"ZRANGEBYLEX", "z", "[zz", "+",
			proto.Strings(),
		)

		mustDo(t, c,
			"ZREVRANGEBYLEX", "z", "+", "-",
			proto.Strings(
				"zwei",
				"zero kelvin",
				"two",
				"three",
				"oneone",
				"one",
				"minusfour",
				"inf",
				"drei",
			),
		)

		mustDo(t, c,
			"ZLEXCOUNT", "z", "-", "+",
			proto.Int(9),
		)
	}

	// Inclusive range
	{
		mustDo(t, c,
			"ZRANGEBYLEX", "z", "[o", "[three",
			proto.Strings("one", "oneone", "three"),
		)

		mustDo(t, c,
			"ZREVRANGEBYLEX", "z", "[three", "[o",
			proto.Strings("three", "oneone", "one"),
		)

		mustDo(t, c,
			"ZLEXCOUNT", "z", "[o", "[three",
			proto.Int(3),
		)
	}

	// Exclusive range
	{
		mustDo(t, c,
			"ZRANGEBYLEX", "z", "(o", "(z",
			proto.Strings("one", "oneone", "three", "two"),
		)

		mustDo(t, c,
			"ZREVRANGEBYLEX", "z", "(z", "(o",
			proto.Strings("two", "three", "oneone", "one"),
		)

		mustDo(t, c,
			"ZLEXCOUNT", "z", "(o", "(z",
			proto.Int(4),
		)
	}

	// Wrong ranges
	{
		mustDo(t, c,
			"ZRANGEBYLEX", "z", "+", "(z",
			proto.Strings(),
		)

		mustDo(t, c,
			"ZREVRANGEBYLEX", "z", "(z", "+",
			proto.Strings(),
		)

		mustDo(t, c,
			"ZRANGEBYLEX", "z", "(a", "-",
			proto.Strings(),
		)

		mustDo(t, c,
			"ZREVRANGEBYLEX", "z", "-", "(a",
			proto.Strings(),
		)

		mustDo(t, c,
			"ZRANGEBYLEX", "z", "(z", "(a",
			proto.Strings(),
		)

		must0(t, c,
			"ZLEXCOUNT", "z", "(z", "(z",
		)
	}

	// No such key
	{
		mustDo(t, c,
			"ZRANGEBYLEX", "nosuch", "-", "+",
			proto.Strings(),
		)

		must0(t, c,
			"ZLEXCOUNT", "nosuch", "-", "+",
		)
	}

	// With LIMIT
	// (note, this is SQL like logic, not the redis RANGE logic)
	{
		mustDo(t, c,
			"ZRANGEBYLEX", "z", "-", "+", "LIMIT", "1", "2",
			proto.Strings("inf", "minusfour"),
		)

		// Negative start limit. No go.
		mustDo(t, c,
			"ZRANGEBYLEX", "z", "-", "+", "LIMIT", "-1", "2",
			proto.Strings(),
		)

		// Negative end limit. Is fine but ignored.
		mustDo(t, c,
			"ZRANGEBYLEX", "z", "-", "+", "LIMIT", "1", "-2",
			proto.Strings("inf", "minusfour", "one", "oneone", "three", "two", "zero kelvin", "zwei"),
		)
	}

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZRANGEBYLEX",
			proto.Error(errWrongNumber("zrangebylex")),
		)
		mustDo(t, c,
			"ZRANGEBYLEX", "set",
			proto.Error(errWrongNumber("zrangebylex")),
		)
		mustDo(t, c,
			"ZRANGEBYLEX", "set", "1", "[a",
			proto.Error(msgInvalidRangeItem),
		)
		mustDo(t, c,
			"ZRANGEBYLEX", "set", "[a", "1",
			proto.Error(msgInvalidRangeItem),
		)
		mustDo(t, c,
			"ZRANGEBYLEX", "set", "[a", "!a",
			proto.Error(msgInvalidRangeItem),
		)
		mustDo(t, c,
			"ZRANGEBYLEX", "set", "-", "+", "toomany",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZRANGEBYLEX", "set", "[1", "(1", "LIMIT", "noint", "1",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZRANGEBYLEX", "set", "[1", "(1", "LIMIT", "1", "noint",
			proto.Error(msgInvalidInt),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZRANGEBYLEX", "str", "-", "+",
			proto.Error(msgWrongType),
		)

		mustDo(t, c,
			"ZLEXCOUNT",
			proto.Error(errWrongNumber("zlexcount")),
		)
		mustDo(t, c,
			"ZLEXCOUNT", "k",
			proto.Error(errWrongNumber("zlexcount")),
		)
		mustDo(t, c,
			"ZLEXCOUNT", "k", "[a", "a",
			proto.Error(msgInvalidRangeItem),
		)
		mustDo(t, c,
			"ZLEXCOUNT", "k", "a", "(a",
			proto.Error(msgInvalidRangeItem),
		)
		mustDo(t, c,
			"ZLEXCOUNT", "k", "(a", "(a", "toomany",
			proto.Error(errWrongNumber("zlexcount")),
		)
	})
}

// Test ZINCRBY
func TestSortedSetIncrby(t *testing.T) {
	s, c := runWithClient(t)

	// Normal cases
	{
		// New key
		mustDo(t, c,
			"ZINCRBY", "z", "1", "member",
			proto.String("1"),
		)

		// Existing key
		mustDo(t, c,
			"ZINCRBY", "z", "2.5", "member",
			proto.String("3.5"),
		)

		// New member
		mustDo(t, c,
			"ZINCRBY", "z", "1", "othermember",
			proto.String("1"),
		)
	}

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZINCRBY",
			proto.Error(errWrongNumber("zincrby")),
		)
		mustDo(t, c,
			"ZINCRBY", "set",
			proto.Error(errWrongNumber("zincrby")),
		)
		mustDo(t, c,
			"ZINCRBY", "set", "nofloat", "a",
			proto.Error(msgInvalidFloat),
		)
		mustDo(t, c,
			"ZINCRBY", "set", "1.0", "too", "many",
			proto.Error(errWrongNumber("zincrby")),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZINCRBY", "str", "1.0", "member",
			proto.Error(msgWrongType),
		)
	})
}

func TestZscan(t *testing.T) {
	s, c := runWithClient(t)

	// We cheat with zscan. It always returns everything.

	s.ZAdd("h", 1.0, "field1")
	s.ZAdd("h", 2.0, "field2")

	// No problem
	mustDo(t, c,
		"ZSCAN", "h", "0",
		proto.Array(
			proto.String("0"),
			proto.Array(
				proto.String("field1"),
				proto.String("1"),
				proto.String("field2"),
				proto.String("2"),
			),
		),
	)

	// Invalid cursor
	mustDo(t, c,
		"ZSCAN", "h", "42",
		proto.Array(
			proto.String("0"),
			proto.Array(),
		),
	)

	// COUNT (ignored)
	mustDo(t, c,
		"ZSCAN", "h", "0", "COUNT", "200",
		proto.Array(
			proto.String("0"),
			proto.Array(
				proto.String("field1"),
				proto.String("1"),
				proto.String("field2"),
				proto.String("2"),
			),
		),
	)

	// MATCH
	s.ZAdd("h", 3.0, "aap")
	s.ZAdd("h", 4.0, "noot")
	s.ZAdd("h", 5.0, "mies")
	mustDo(t, c,
		"ZSCAN", "h", "0", "MATCH", "mi*",
		proto.Array(
			proto.String("0"),
			proto.Array(
				proto.String("mies"),
				proto.String("5"),
			),
		),
	)

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZSCAN",
			proto.Error(errWrongNumber("zscan")),
		)
		mustDo(t, c,
			"ZSCAN", "set",
			proto.Error(errWrongNumber("zscan")),
		)
		mustDo(t, c,
			"ZSCAN", "set", "noint",
			proto.Error("ERR invalid cursor"),
		)
		mustDo(t, c,
			"ZSCAN", "set", "0", "MATCH",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZSCAN", "set", "0", "COUNT",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZSCAN", "set", "0", "COUNT", "0",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZSCAN", "set", "0", "COUNT", "noint",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZSCAN", "set", "0", "COUNT", "-3",
			proto.Error(msgSyntaxError),
		)
		s.Set("str", "value")
		mustDo(t, c,
			"ZSCAN", "str", "0",
			proto.Error(msgWrongType),
		)
	})

	s.ZAdd("largeset", 1.0, "v1")
	s.ZAdd("largeset", 2.0, "v2")
	s.ZAdd("largeset", 3.0, "v3")
	s.ZAdd("largeset", 4.0, "v4")
	s.ZAdd("largeset", 5.0, "v5")
	s.ZAdd("largeset", 6.0, "v6")
	s.ZAdd("largeset", 7.0, "v7")
	s.ZAdd("largeset", 8.0, "v8")

	mustDo(t, c,
		"ZSCAN", "largeset", "0", "COUNT", "3",
		proto.Array(
			proto.String("3"),
			proto.Array(
				proto.String("v1"),
				proto.String("1"),
				proto.String("v2"),
				proto.String("2"),
				proto.String("v3"),
				proto.String("3"),
			),
		),
	)
	mustDo(t, c,
		"ZSCAN", "largeset", "3", "COUNT", "3",
		proto.Array(
			proto.String("6"),
			proto.Array(
				proto.String("v4"),
				proto.String("4"),
				proto.String("v5"),
				proto.String("5"),
				proto.String("v6"),
				proto.String("6"),
			),
		),
	)
	mustDo(t, c,
		"ZSCAN", "largeset", "6", "COUNT", "3",
		proto.Array(
			proto.String("0"),
			proto.Array(
				proto.String("v7"),
				proto.String("7"),
				proto.String("v8"),
				proto.String("8"),
			),
		),
	)
}

func TestZunionstore(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("h1", 1.0, "field1")
	s.ZAdd("h1", 2.0, "field2")
	s.ZAdd("h2", 1.0, "field1")
	s.ZAdd("h2", 2.0, "field2")

	t.Run("simple case", func(t *testing.T) {
		mustDo(t, c,
			"ZUNIONSTORE", "new", "2", "h1", "h2",
			proto.Int(2),
		)

		ss, err := s.SortedSet("new")
		ok(t, err)
		equals(t, map[string]float64{"field1": 2, "field2": 4}, ss)
	})

	t.Run("merge destination with itself", func(t *testing.T) {
		s.ZAdd("h3", 1.0, "field1")
		s.ZAdd("h3", 3.0, "field3")

		mustDo(t, c,
			"ZUNIONSTORE", "h3", "2", "h1", "h3",
			proto.Int(3),
		)

		ss, err := s.SortedSet("h3")
		ok(t, err)
		equals(t, map[string]float64{"field1": 2, "field2": 2, "field3": 3}, ss)
	})

	t.Run("empty result deletes destination", func(t *testing.T) {
		s.ZAdd("dest", 1.0, "field1")
		mustDo(t, c,
			"ZUNIONSTORE", "dest", "2", "nosuch", "nosuch2",
			proto.Int(0),
		)
		equals(t, false, s.Exists("dest"))
	})

	t.Run("destination is also a source", func(t *testing.T) {
		s.ZAdd("ttl", 1.0, "field1")
		s.SetTTL("ttl", time.Minute)
		mustDo(t, c,
			"ZUNIONSTORE", "ttl", "2", "ttl", "h1",
			proto.Int(2),
		)
		equals(t, time.Duration(0), s.TTL("ttl"))

		// a normal set gets replaced by a sorted set
		s.SAdd("src", "field1")
		mustDo(t, c,
			"ZUNIONSTORE", "src", "1", "src",
			proto.Int(1),
		)
		ss, err := s.SortedSet("src")
		ok(t, err)
		equals(t, map[string]float64{"field1": 1}, ss)

		// nothing of the old set is left
		s.Del("src")
		s.SAdd("src", "field2")
		members, err := s.Members("src")
		ok(t, err)
		equals(t, []string{"field2"}, members)
	})

	t.Run("error keeps destination", func(t *testing.T) {
		s.ZAdd("keep", 1.0, "field1")
		s.SetTTL("keep", time.Minute)
		s.Set("wrong", "value")
		mustDo(t, c,
			"ZUNIONSTORE", "keep", "2", "h1", "wrong",
			proto.Error(msgWrongType),
		)
		ss, err := s.SortedSet("keep")
		ok(t, err)
		equals(t, map[string]float64{"field1": 1}, ss)
		equals(t, time.Minute, s.TTL("keep"))
	})

	t.Run("WEIGHTS", func(t *testing.T) {
		mustDo(t, c,
			"ZUNIONSTORE", "weighted", "2", "h1", "h2", "WeIgHtS", "4.5", "12",
			proto.Int(2),
		)

		ss, err := s.SortedSet("weighted")
		ok(t, err)
		equals(t, map[string]float64{"field1": 16.5, "field2": 33}, ss)
	})

	t.Run("AGGREGATE", func(t *testing.T) {
		mustDo(t, c,
			"ZUNIONSTORE", "aggr", "2", "h1", "h2", "AgGrEgAtE", "min",
			proto.Int(2),
		)

		ss, err := s.SortedSet("aggr")
		ok(t, err)
		equals(t, map[string]float64{"field1": 1.0, "field2": 2.0}, ss)
	})

	t.Run("normal set", func(t *testing.T) {
		mustDo(t, c,
			"SADD", "set", "aap", "noot", "mies",
			proto.Int(3),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "aggr", "1", "set",
			proto.Int(3),
		)
	})

	t.Run("wrong usage", func(t *testing.T) {
		mustDo(t, c,
			"ZUNIONSTORE",
			proto.Error(errWrongNumber("zunionstore")),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "set",
			proto.Error(errWrongNumber("zunionstore")),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "set", "noint",
			proto.Error(errWrongNumber("zunionstore")),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "set", "0", "key",
			proto.Error("ERR at least 1 input key is needed for ZUNIONSTORE/ZINTERSTORE"),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "set", "-1", "key",
			proto.Error("ERR at least 1 input key is needed for ZUNIONSTORE/ZINTERSTORE"),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "set", "1", "too", "many",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "set", "2", "key",
			proto.Error(msgSyntaxError),
		)

		mustDo(t, c,
			"ZUNIONSTORE", "set", "2", "k1", "k2", "WEIGHTS",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "set", "2", "k1", "k2", "WEIGHTS", "1", "2", "3",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "set", "2", "k1", "k2", "WEIGHTS", "1", "nof",
			proto.Error("ERR weight value is not a float"),
		)

		mustDo(t, c,
			"ZUNIONSTORE", "set", "2", "k1", "k2", "AGGREGATE",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "set", "2", "k1", "k2", "AGGREGATE", "foo",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZUNIONSTORE", "set", "2", "k1", "k2", "AGGREGATE", "sum", "foo",
			proto.Error(msgSyntaxError),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZUNIONSTORE", "set", "1", "str",
			proto.Error(msgWrongType),
		)
	})
}

func TestZunion(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("h1", 1.0, "field1")
	s.ZAdd("h1", 2.0, "field2")
	s.ZAdd("h2", 1.0, "field1")
	s.ZAdd("h2", 2.0, "field2")

	t.Run("simple case", func(t *testing.T) {
		mustDo(t, c,
			"ZUNION", "2", "h1", "h2", proto.Strings("field1", "field2"),
		)
	})

	t.Run("WITHSCORES", func(t *testing.T) {
		mustDo(t, c,
			"ZUNION", "2", "h1", "h2", "WITHSCORES", proto.Strings("field1", "2", "field2", "4"),
		)
	})

	t.Run("WEIGHTS", func(t *testing.T) {
		mustDo(t, c,
			"ZUNION", "2", "h1", "h2", "WeiGHtS", "4.5", "12", "WITHSCORES",
			proto.Strings("field1", "16.5", "field2", "33"),
		)
	})

	t.Run("AGGREGATE", func(t *testing.T) {
		mustDo(t, c,
			"ZUNION", "2", "h1", "h2", "AgGrEgAtE", "min", "WITHSCORES",
			proto.Strings("field1", "1", "field2", "2"),
		)
	})

	t.Run("wrong usage", func(t *testing.T) {
		mustDo(t, c,
			"ZUNION",
			proto.Error(errWrongNumber("zunion")),
		)
		mustDo(t, c,
			"ZUNION", "2",
			proto.Error(errWrongNumber("zunion")),
		)
		mustDo(t, c,
			"ZUNION", "noint",
			proto.Error(errWrongNumber("zunion")),
		)
		mustDo(t, c,
			"ZUNION", "0", "key",
			proto.Error("ERR at least 1 input key is needed for ZUNION"),
		)
		mustDo(t, c,
			"ZUNION", "-1", "key",
			proto.Error("ERR at least 1 input key is needed for ZUNION"),
		)
		mustDo(t, c,
			"ZUNION", "1", "too", "many",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZUNION", "2", "key",
			proto.Error(msgSyntaxError),
		)

		mustDo(t, c,
			"ZUNION", "2", "k1", "k2", "WEIGHTS",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZUNION", "2", "k1", "k2", "WEIGHTS", "1", "2", "3",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZUNION", "2", "k1", "k2", "WEIGHTS", "1", "nof",
			proto.Error("ERR weight value is not a float"),
		)

		mustDo(t, c,
			"ZUNION", "2", "k1", "k2", "AGGREGATE",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZUNION", "2", "k1", "k2", "AGGREGATE", "foo",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZUNION", "2", "k1", "k2", "AGGREGATE", "sum", "foo",
			proto.Error(msgSyntaxError),
		)
	})

	useRESP3(t, c)
	t.Run("RESP3", func(t *testing.T) {
		mustDo(t, c,
			"ZUNION", "2", "h1", "h2",
			proto.Strings("field1", "field2"),
		)
		mustDo(t, c,
			"ZUNION", "2", "h1", "h2", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("field1"), proto.Float(2)),
				proto.Array(proto.String("field2"), proto.Float(4)),
			),
		)
		mustDo(t, c,
			"ZUNION", "2", "h1", "nosuch", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("field1"), proto.Float(1)),
				proto.Array(proto.String("field2"), proto.Float(2)),
			),
		)
		mustDo(t, c,
			"ZUNION", "1", "nosuch", "WITHSCORES",
			proto.Array(),
		)
	})
}

func TestZinter(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("h1", 1.0, "field1")
	s.ZAdd("h1", 2.0, "field2")
	s.ZAdd("h1", 3.0, "field3")
	s.ZAdd("h2", 1.0, "field1")
	s.ZAdd("h2", 2.0, "field2")
	s.ZAdd("h2", 4.0, "field4")
	s.SAdd("s2", "field1")

	// Simple case
	{
		mustDo(t, c,
			"ZINTER", "2", "h1", "h2",
			proto.Strings("field1", "field2"),
		)
		mustDo(t, c,
			"ZINTER", "2", "h1", "h2", "WITHSCORES",
			proto.Strings("field1", "2", "field2", "4"),
		)
	}
	// it's the same code as ZINTERSTORE, so see TestZinterstore()

	t.Run("order", func(t *testing.T) {
		s.ZAdd("o1", 3, "a")
		s.ZAdd("o1", 1, "b")
		s.ZAdd("o1", 1, "c")
		s.ZAdd("o2", 1, "a")
		s.ZAdd("o2", 1, "b")
		s.ZAdd("o2", 1, "c")
		// by score, then by member
		mustDo(t, c,
			"ZINTER", "2", "o1", "o2",
			proto.Strings("b", "c", "a"),
		)
		mustDo(t, c,
			"ZINTER", "2", "o1", "o2", "WITHSCORES",
			proto.Strings("b", "2", "c", "2", "a", "4"),
		)
		mustDo(t, c,
			"ZINTER", "2", "o1", "o2", "WEIGHTS", "1", "-1", "WITHSCORES",
			proto.Strings("b", "0", "c", "0", "a", "2"),
		)
	})

	useRESP3(t, c)
	t.Run("RESP3", func(t *testing.T) {
		mustDo(t, c,
			"ZINTER", "2", "h1", "h2",
			proto.Strings("field1", "field2"),
		)
		mustDo(t, c,
			"ZINTER", "2", "h1", "h2", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("field1"), proto.Float(2)),
				proto.Array(proto.String("field2"), proto.Float(4)),
			),
		)
		mustDo(t, c,
			"ZINTER", "2", "o1", "o2", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("b"), proto.Float(2)),
				proto.Array(proto.String("c"), proto.Float(2)),
				proto.Array(proto.String("a"), proto.Float(4)),
			),
		)
		mustDo(t, c,
			"ZINTER", "2", "h1", "nosuch", "WITHSCORES",
			proto.Array(),
		)
	})
}

func TestZintercard(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("h1", 1.0, "field1")
	s.ZAdd("h1", 2.0, "field2")
	s.ZAdd("h1", 3.0, "field3")
	s.ZAdd("h1", 4.0, "field4")
	s.ZAdd("h2", 1.0, "field1")
	s.ZAdd("h2", 5.0, "field2")
	s.ZAdd("h2", 6.0, "field3")
	s.SAdd("s1", "field1", "field2", "other")

	t.Run("simple case", func(t *testing.T) {
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2",
			proto.Int(3),
		)
		mustDo(t, c,
			"ZINTERCARD", "1", "h1",
			proto.Int(4),
		)
		mustDo(t, c,
			"ZINTERCARD", "3", "h1", "h2", "s1",
			proto.Int(2),
		)
		mustDo(t, c,
			"ZINTERCARD", "1", "s1",
			proto.Int(3),
		)
	})

	t.Run("LIMIT", func(t *testing.T) {
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2", "LIMIT", "0",
			proto.Int(3),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2", "limit", "1",
			proto.Int(1),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2", "LIMIT", "2",
			proto.Int(2),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2", "LIMIT", "10",
			proto.Int(3),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2", "LIMIT", "1", "LIMIT", "2",
			proto.Int(2),
		)
	})

	t.Run("missing keys", func(t *testing.T) {
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "nosuch",
			proto.Int(0),
		)
		mustDo(t, c,
			"ZINTERCARD", "1", "nosuch",
			proto.Int(0),
		)
	})

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZINTERCARD",
			proto.Error(errWrongNumber("zintercard")),
		)
		mustDo(t, c,
			"ZINTERCARD", "1",
			proto.Error(errWrongNumber("zintercard")),
		)
		mustDo(t, c,
			"ZINTERCARD", "noint", "h1",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZINTERCARD", "0", "h1",
			proto.Error("ERR at least 1 input key is needed for 'zintercard' command"),
		)
		mustDo(t, c,
			"ZINTERCARD", "-1", "h1",
			proto.Error("ERR at least 1 input key is needed for 'zintercard' command"),
		)
		mustDo(t, c,
			"ZINTERCARD", "3", "h1", "h2",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2", "LIMIT",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2", "foo",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2", "WITHSCORES",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2", "LIMIT", "-1",
			proto.Error(msgLimitIsNegative),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "h2", "LIMIT", "noint",
			proto.Error(msgLimitIsNegative),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZINTERCARD", "1", "str",
			proto.Error(msgWrongType),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "h1", "str",
			proto.Error(msgWrongType),
		)
		mustDo(t, c,
			"ZINTERCARD", "2", "nosuch", "str",
			proto.Error(msgWrongType),
		)
	})
}

func TestZinterstore(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("h1", 1.0, "field1")
	s.ZAdd("h1", 2.0, "field2")
	s.ZAdd("h1", 3.0, "field3")
	s.ZAdd("h2", 1.0, "field1")
	s.ZAdd("h2", 2.0, "field2")
	s.ZAdd("h2", 4.0, "field4")
	s.SAdd("s2", "field1")

	// Simple case
	{
		mustDo(t, c,
			"ZINTERSTORE", "new", "2", "h1", "h2",
			proto.Int(2),
		)

		ss, err := s.SortedSet("new")
		ok(t, err)
		equals(t, map[string]float64{"field1": 2, "field2": 4}, ss)
	}

	// WEIGHTS
	{
		mustDo(t, c,
			"ZINTERSTORE", "weighted", "2", "h1", "h2", "WeIgHtS", "4.5", "12",
			proto.Int(2),
		)

		ss, err := s.SortedSet("weighted")
		ok(t, err)
		equals(t, map[string]float64{"field1": 16.5, "field2": 33}, ss)
	}

	// AGGREGATE
	{
		mustDo(t, c,
			"ZINTERSTORE", "aggr", "2", "h1", "h2", "AgGrEgAtE", "min",
			proto.Int(2),
		)

		ss, err := s.SortedSet("aggr")
		ok(t, err)
		equals(t, map[string]float64{"field1": 1.0, "field2": 2.0}, ss)
	}

	// compatible set
	{
		mustDo(t, c,
			"ZINTERSTORE", "cnew", "2", "h1", "s2",
			proto.Int(1),
		)

		ss, err := s.SortedSet("cnew")
		ok(t, err)
		equals(t, map[string]float64{"field1": 2}, ss)
	}

	t.Run("empty result deletes destination", func(t *testing.T) {
		s.ZAdd("dest", 1.0, "field1")
		mustDo(t, c,
			"ZINTERSTORE", "dest", "2", "h1", "nosuch",
			proto.Int(0),
		)
		equals(t, false, s.Exists("dest"))
	})

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZINTERSTORE",
			proto.Error(errWrongNumber("zinterstore")),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set",
			proto.Error(errWrongNumber("zinterstore")),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set", "noint",
			proto.Error(errWrongNumber("zinterstore")),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set", "0", "key",
			proto.Error("ERR at least 1 input key is needed for ZUNIONSTORE/ZINTERSTORE"),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set", "-1", "key",
			proto.Error("ERR at least 1 input key is needed for ZUNIONSTORE/ZINTERSTORE"),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set", "1", "too", "many",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set", "2", "key",
			proto.Error(msgSyntaxError),
		)

		mustDo(t, c,
			"ZINTERSTORE", "set", "2", "k1", "k2", "WEIGHTS",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set", "2", "k1", "k2", "WEIGHTS", "1", "2", "3",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set", "2", "k1", "k2", "WEIGHTS", "1", "nof",
			proto.Error("ERR weight value is not a float"),
		)

		mustDo(t, c,
			"ZINTERSTORE", "set", "2", "k1", "k2", "AGGREGATE",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set", "2", "k1", "k2", "AGGREGATE", "foo",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set", "2", "k1", "k2", "AGGREGATE", "sum", "foo",
			proto.Error(msgSyntaxError),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZINTERSTORE", "set", "1", "str",
			proto.Error(msgWrongType),
		)
		mustDo(t, c,
			"ZINTERSTORE", "set", "2", "set", "str",
			proto.Error(msgWrongType),
		)
	})
}

func TestZdiff(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("h1", 1.0, "field1")
	s.ZAdd("h1", 2.0, "field2")
	s.ZAdd("h1", 3.0, "field3")
	s.ZAdd("h1", 3.0, "field0")
	s.ZAdd("h2", 1.0, "field1")
	s.SAdd("s1", "field2")

	t.Run("simple case", func(t *testing.T) {
		mustDo(t, c,
			"ZDIFF", "2", "h1", "h2",
			proto.Strings("field2", "field0", "field3"),
		)
		mustDo(t, c,
			"ZDIFF", "3", "h1", "h2", "s1",
			proto.Strings("field0", "field3"),
		)
		mustDo(t, c,
			"ZDIFF", "1", "h1",
			proto.Strings("field1", "field2", "field0", "field3"),
		)
	})

	t.Run("WITHSCORES", func(t *testing.T) {
		mustDo(t, c,
			"ZDIFF", "2", "h1", "h2", "WiThScOrEs",
			proto.Strings("field2", "2", "field0", "3", "field3", "3"),
		)
		mustDo(t, c,
			"ZDIFF", "1", "s1", "WITHSCORES",
			proto.Strings("field2", "1"),
		)
	})

	t.Run("missing keys", func(t *testing.T) {
		mustDo(t, c,
			"ZDIFF", "2", "nosuch", "h1",
			proto.Strings(),
		)
		mustDo(t, c,
			"ZDIFF", "2", "h2", "nosuch",
			proto.Strings("field1"),
		)
		mustDo(t, c,
			"ZDIFF", "2", "h2", "h1",
			proto.Strings(),
		)
	})

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZDIFF",
			proto.Error(errWrongNumber("zdiff")),
		)
		mustDo(t, c,
			"ZDIFF", "1",
			proto.Error(errWrongNumber("zdiff")),
		)
		mustDo(t, c,
			"ZDIFF", "noint", "h1",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZDIFF", "0", "h1",
			proto.Error("ERR at least 1 input key is needed for 'zdiff' command"),
		)
		mustDo(t, c,
			"ZDIFF", "-1", "h1",
			proto.Error("ERR at least 1 input key is needed for 'zdiff' command"),
		)
		mustDo(t, c,
			"ZDIFF", "2", "h1",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZDIFF", "1", "h1", "h2",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZDIFF", "1", "h1", "WEIGHTS", "1",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZDIFF", "1", "h1", "AGGREGATE", "sum",
			proto.Error(msgSyntaxError),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZDIFF", "1", "str",
			proto.Error(msgWrongType),
		)
		mustDo(t, c,
			"ZDIFF", "2", "h1", "str",
			proto.Error(msgWrongType),
		)
		mustDo(t, c,
			"ZDIFF", "2", "nosuch", "str",
			proto.Error(msgWrongType),
		)
	})

	useRESP3(t, c)
	t.Run("RESP3", func(t *testing.T) {
		mustDo(t, c,
			"ZDIFF", "2", "h1", "h2",
			proto.Strings("field2", "field0", "field3"),
		)
		mustDo(t, c,
			"ZDIFF", "2", "h1", "h2", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("field2"), proto.Float(2)),
				proto.Array(proto.String("field0"), proto.Float(3)),
				proto.Array(proto.String("field3"), proto.Float(3)),
			),
		)
	})
}

func TestZdiffstore(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("h1", 1.0, "field1")
	s.ZAdd("h1", 2.0, "field2")
	s.ZAdd("h1", 3.0, "field3")
	s.ZAdd("h2", 1.0, "field1")
	s.SAdd("s1", "field2")

	t.Run("simple case", func(t *testing.T) {
		mustDo(t, c,
			"ZDIFFSTORE", "new", "2", "h1", "h2",
			proto.Int(2),
		)
		ss, err := s.SortedSet("new")
		ok(t, err)
		equals(t, map[string]float64{"field2": 2, "field3": 3}, ss)

		mustDo(t, c,
			"ZDIFFSTORE", "new", "3", "h1", "h2", "s1",
			proto.Int(1),
		)
		ss, err = s.SortedSet("new")
		ok(t, err)
		equals(t, map[string]float64{"field3": 3}, ss)
	})

	t.Run("normal set", func(t *testing.T) {
		mustDo(t, c,
			"ZDIFFSTORE", "fromset", "1", "s1",
			proto.Int(1),
		)
		ss, err := s.SortedSet("fromset")
		ok(t, err)
		equals(t, map[string]float64{"field2": 1}, ss)
	})

	t.Run("overwrite", func(t *testing.T) {
		s.Set("str", "value")
		s.SetTTL("str", time.Minute)
		mustDo(t, c,
			"ZDIFFSTORE", "str", "2", "h1", "h2",
			proto.Int(2),
		)
		ss, err := s.SortedSet("str")
		ok(t, err)
		equals(t, map[string]float64{"field2": 2, "field3": 3}, ss)
		equals(t, time.Duration(0), s.TTL("str"))
	})

	t.Run("empty result deletes destination", func(t *testing.T) {
		s.ZAdd("dest", 1.0, "field1")
		mustDo(t, c,
			"ZDIFFSTORE", "dest", "2", "h2", "h1",
			proto.Int(0),
		)
		equals(t, false, s.Exists("dest"))

		mustDo(t, c,
			"ZDIFFSTORE", "dest", "1", "nosuch",
			proto.Int(0),
		)
		equals(t, false, s.Exists("dest"))
	})

	t.Run("store into source", func(t *testing.T) {
		s.ZAdd("src", 1.0, "field1")
		s.ZAdd("src", 5.0, "field5")
		mustDo(t, c,
			"ZDIFFSTORE", "src", "2", "src", "h2",
			proto.Int(1),
		)
		ss, err := s.SortedSet("src")
		ok(t, err)
		equals(t, map[string]float64{"field5": 5}, ss)
	})

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZDIFFSTORE",
			proto.Error(errWrongNumber("zdiffstore")),
		)
		mustDo(t, c,
			"ZDIFFSTORE", "dest", "1",
			proto.Error(errWrongNumber("zdiffstore")),
		)
		mustDo(t, c,
			"ZDIFFSTORE", "dest", "noint", "h1",
			proto.Error(msgInvalidInt),
		)
		mustDo(t, c,
			"ZDIFFSTORE", "dest", "0", "h1",
			proto.Error("ERR at least 1 input key is needed for 'zdiffstore' command"),
		)
		mustDo(t, c,
			"ZDIFFSTORE", "dest", "2", "h1",
			proto.Error(msgSyntaxError),
		)
		mustDo(t, c,
			"ZDIFFSTORE", "dest", "1", "h1", "WITHSCORES",
			proto.Error(msgSyntaxError),
		)

		s.Set("string", "value")
		mustDo(t, c,
			"ZDIFFSTORE", "dest", "2", "h1", "string",
			proto.Error(msgWrongType),
		)
	})
}

func TestSSRange(t *testing.T) {
	ss := newSortedSet()
	ss.set(1.0, "key1")
	ss.set(5.0, "key5")
	elems := ss.byScore(asc)
	type cas struct {
		min, max       float64
		minInc, maxInc bool
		want           []string
	}
	for _, c := range []cas{
		{
			min:    2.0,
			minInc: true,
			max:    3.0,
			maxInc: true,
			want:   []string(nil),
		},
		{
			min:    -2.0,
			minInc: true,
			max:    -3.0,
			maxInc: true,
			want:   []string(nil),
		},
		{
			min:    12.0,
			minInc: true,
			max:    13.0,
			maxInc: true,
			want:   []string(nil),
		},
		{
			min:    1.0,
			minInc: false,
			max:    3.0,
			maxInc: true,
			want:   []string(nil),
		},
		{
			min:    2.0,
			minInc: true,
			max:    5.0,
			maxInc: false,
			want:   []string(nil),
		},
		{
			min:  0.0,
			max:  2.0,
			want: []string{"key1"},
		},
		{
			min:  2.0,
			max:  7.0,
			want: []string{"key5"},
		},
		{
			min:  0.0,
			max:  7.0,
			want: []string{"key1", "key5"},
		},
		{
			min:    1.0,
			minInc: false,
			max:    5.0,
			maxInc: false,
			want:   []string(nil),
		},
	} {
		var have []string
		for _, v := range withSSRange(elems, c.min, c.minInc, c.max, c.maxInc) {
			have = append(have, v.member)
		}
		equals(t, have, c.want)
	}
}

// Test ZPOPMIN
func TestSortedSetPopMin(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")
	s.ZAdd("z", 3, "three")
	s.ZAdd("z", 3, "drei")
	s.ZAdd("z", math.Inf(+1), "inf")

	mustDo(t, c,
		"ZPOPMIN", "z", "2",
		proto.Strings("one", "1", "two", "2"),
	)

	// Get one - without count
	mustDo(t, c,
		"ZPOPMIN", "z",
		proto.Strings("zwei", "2"),
	)

	// Zero count pops nothing
	mustDo(t, c,
		"ZPOPMIN", "z", "0",
		proto.Strings(),
	)

	// Nonexistent key
	mustDo(t, c,
		"ZPOPMIN", "nosuch", "1",
		proto.Strings(),
	)

	// Get more than exist
	mustDo(t, c,
		"ZPOPMIN", "z", "100",
		proto.Strings("drei", "3", "three", "3", "inf", "inf"),
	)

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZPOPMIN",
			proto.Error(errWrongNumber("zpopmin")),
		)
		mustDo(t, c,
			"ZPOPMIN", "z", "-100",
			proto.Error(msgInvalidRange),
		)
		mustDo(t, c,
			"ZPOPMIN", "set", "noint",
			proto.Error(msgInvalidRange),
		)
		mustDo(t, c,
			"ZPOPMIN", "set", "1", "toomany",
			proto.Error(msgSyntaxError),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZPOPMIN", "str", "1",
			proto.Error(msgWrongType),
		)
	})

	t.Run("RESP3", func(t *testing.T) {
		useRESP3(t, c)
		s.ZAdd("z", 1, "one")
		s.ZAdd("z", 2, "two")
		s.ZAdd("z", 3, "three")

		mustDo(t, c,
			"ZPOPMIN", "z", "1",
			proto.Array(
				proto.Array(proto.String("one"), proto.Float(1)),
			),
		)
		// without count it's still a flat reply
		mustDo(t, c,
			"ZPOPMIN", "z",
			proto.Array(proto.String("two"), proto.Float(2)),
		)
		mustDo(t, c,
			"ZPOPMIN", "z", "0",
			proto.Array(),
		)
		mustDo(t, c,
			"ZPOPMIN", "nosuch", "1",
			proto.Array(),
		)
		mustDo(t, c,
			"ZPOPMIN", "z", "100",
			proto.Array(
				proto.Array(proto.String("three"), proto.Float(3)),
			),
		)
	})
}

// Test ZPOPMAX
func TestSortedSetPopMax(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")
	s.ZAdd("z", 3, "three")
	s.ZAdd("z", 3, "drei")
	s.ZAdd("z", math.Inf(+1), "inf")

	mustDo(t, c,
		"ZPOPMAX", "z", "2",
		proto.Strings("inf", "inf", "three", "3"),
	)

	// Get one - without count
	mustDo(t, c,
		"ZPOPMAX", "z",
		proto.Strings("drei", "3"),
	)

	// Zero count pops nothing
	mustDo(t, c,
		"ZPOPMAX", "z", "0",
		proto.Strings(),
	)

	// Nonexistent key
	mustDo(t, c,
		"ZPOPMAX", "nosuch", "1",
		proto.Strings(),
	)

	// Get more than exist
	mustDo(t, c,
		"ZPOPMAX", "z", "100",
		proto.Strings("zwei", "2", "two", "2", "one", "1"),
	)

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZPOPMAX",
			proto.Error(errWrongNumber("zpopmax")),
		)

		mustDo(t, c,
			"ZPOPMAX", "z", "-100",
			proto.Error(msgInvalidRange),
		)

		mustDo(t, c,
			"ZPOPMAX", "set", "noint",
			proto.Error(msgInvalidRange),
		)
		mustDo(t, c,
			"ZPOPMAX", "set", "1", "toomany",
			proto.Error(msgSyntaxError),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZPOPMAX", "str", "1",
			proto.Error(msgWrongType),
		)
	})

	t.Run("RESP3", func(t *testing.T) {
		useRESP3(t, c)
		s.ZAdd("z", 1, "one")
		s.ZAdd("z", 2, "two")
		s.ZAdd("z", 3, "three")

		mustDo(t, c,
			"ZPOPMAX", "z", "1",
			proto.Array(
				proto.Array(proto.String("three"), proto.Float(3)),
			),
		)
		// without count it's still a flat reply
		mustDo(t, c,
			"ZPOPMAX", "z",
			proto.Array(proto.String("two"), proto.Float(2)),
		)
		mustDo(t, c,
			"ZPOPMAX", "z", "0",
			proto.Array(),
		)
		mustDo(t, c,
			"ZPOPMAX", "nosuch", "1",
			proto.Array(),
		)
		mustDo(t, c,
			"ZPOPMAX", "z", "100",
			proto.Array(
				proto.Array(proto.String("one"), proto.Float(1)),
			),
		)
	})
}

func TestZmpop(t *testing.T) {
	t.Run("min with default count", func(t *testing.T) {
		s, c := runWithClient(t)
		s.ZAdd("z", 1, "one")
		s.ZAdd("z", 2, "two")

		mustDo(t, c,
			"ZMPOP", "1", "z", "min",
			proto.Array(
				proto.String("z"),
				proto.Array(proto.Array(proto.String("one"), proto.String("1"))),
			),
		)
	})

	t.Run("max with default count", func(t *testing.T) {
		s, c := runWithClient(t)
		s.ZAdd("z", 1, "one")
		s.ZAdd("z", 2, "two")

		mustDo(t, c,
			"ZMPOP", "1", "z", "MAX",
			proto.Array(
				proto.String("z"),
				proto.Array(proto.Array(proto.String("two"), proto.String("2"))),
			),
		)
	})

	t.Run("count", func(t *testing.T) {
		s, c := runWithClient(t)
		s.ZAdd("z", 1, "one")
		s.ZAdd("z", 2, "two")
		s.ZAdd("z", 3, "three")

		mustDo(t, c,
			"ZMPOP", "1", "z", "MIN", "COUNT", "1",
			proto.Array(
				proto.String("z"),
				proto.Array(proto.Array(proto.String("one"), proto.String("1"))),
			),
		)
		mustDo(t, c,
			"ZMPOP", "1", "z", "MIN", "COUNT", "2",
			proto.Array(
				proto.String("z"),
				proto.Array(
					proto.Array(proto.String("two"), proto.String("2")),
					proto.Array(proto.String("three"), proto.String("3")),
				),
			),
		)
	})

	t.Run("count larger than cardinality", func(t *testing.T) {
		s, c := runWithClient(t)
		s.ZAdd("z", 1, "one")
		s.ZAdd("z", 2, "two")

		mustDo(t, c,
			"ZMPOP", "1", "z", "MAX", "COUNT", "10",
			proto.Array(
				proto.String("z"),
				proto.Array(
					proto.Array(proto.String("two"), proto.String("2")),
					proto.Array(proto.String("one"), proto.String("1")),
				),
			),
		)
		equals(t, false, s.Exists("z"))
	})

	t.Run("first non-empty key", func(t *testing.T) {
		s, c := runWithClient(t)
		s.ZAdd("z1", 1, "one")
		s.ZAdd("z2", 2, "two")

		mustDo(t, c,
			"ZMPOP", "3", "missing", "z1", "z2", "MIN",
			proto.Array(
				proto.String("z1"),
				proto.Array(proto.Array(proto.String("one"), proto.String("1"))),
			),
		)
		equals(t, true, s.Exists("z2"))
	})

	t.Run("no members", func(t *testing.T) {
		_, c := runWithClient(t)
		mustDo(t, c, "ZMPOP", "2", "missing1", "missing2", "MIN", proto.NilList)
	})

	t.Run("wrong type", func(t *testing.T) {
		s, c := runWithClient(t)
		s.Set("str", "value")
		s.ZAdd("z", 1, "one")
		mustDo(t, c, "ZMPOP", "2", "str", "z", "MIN", proto.Error(msgWrongType))

		s.ZAdd("first", 1, "one")
		mustDo(t, c,
			"ZMPOP", "2", "first", "str", "MIN",
			proto.Array(
				proto.String("first"),
				proto.Array(proto.Array(proto.String("one"), proto.String("1"))),
			),
		)
	})

	t.Run("errors", func(t *testing.T) {
		_, c := runWithClient(t)
		for _, args := range [][]string{
			{"ZMPOP", "0", "z", "MIN"},
			{"ZMPOP", "-1", "z", "MIN"},
			{"ZMPOP", "nope", "z", "MIN"},
		} {
			mustDo(t, c, append(args, proto.Error("ERR numkeys should be greater than 0"))...)
		}
		mustDo(t, c, "ZMPOP", "2", "z", "MIN", proto.Error(msgSyntaxError))
		mustDo(t, c, "ZMPOP", "1", "z", "MIDDLE", proto.Error(msgSyntaxError))
		mustDo(t, c, "ZMPOP", "1", "z", "MIN", "COUNT", "0", proto.Error("ERR count should be greater than 0"))
		mustDo(t, c, "ZMPOP", "1", "z", "MIN", "COUNT", "-1", proto.Error("ERR count should be greater than 0"))
		mustDo(t, c, "ZMPOP", "1", "z", "MIN", "COUNT", "nope", proto.Error("ERR count should be greater than 0"))
		mustDo(t, c, "ZMPOP", "1", "z", "MIN", "COUNT", proto.Error(msgSyntaxError))
		mustDo(t, c, "ZMPOP", "1", "z", "MIN", "trailing", proto.Error(msgSyntaxError))
	})

	t.Run("RESP3", func(t *testing.T) {
		_, c := runWithClient(t)
		useRESP3(t, c)
		mustDo(t, c, "ZMPOP", "2", "missing1", "missing2", "MIN", proto.NilResp3)

		mustOK(t, c, "MULTI")
		mustDo(t, c, "ZMPOP", "1", "missing", "MAX", proto.Inline("QUEUED"))
		mustDo(t, c, "EXEC", proto.Array(proto.NilResp3))
	})
}

func TestZmpopWatch(t *testing.T) {
	s, c := runWithClient(t)
	c2, err := proto.Dial(s.Addr())
	ok(t, err)
	defer c2.Close()

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	mustOK(t, c, "WATCH", "z")
	mustDo(t, c2,
		"ZMPOP", "1", "z", "MIN",
		proto.Array(
			proto.String("z"),
			proto.Array(proto.Array(proto.String("one"), proto.String("1"))),
		),
	)

	mustOK(t, c, "MULTI")
	mustDo(t, c, "SET", "transaction", "value", proto.Inline("QUEUED"))
	mustNilList(t, c, "EXEC")
}

func TestBzmpop(t *testing.T) {
	t.Run("immediate min", func(t *testing.T) {
		s, c := runWithClient(t)
		s.ZAdd("z", 1, "one")
		s.ZAdd("z", 2, "two")

		mustDo(t, c,
			"BZMPOP", "1", "1", "z", "MIN",
			proto.Array(
				proto.String("z"),
				proto.Array(proto.Array(proto.String("one"), proto.String("1"))),
			),
		)
	})

	t.Run("immediate max", func(t *testing.T) {
		s, c := runWithClient(t)
		s.ZAdd("z", 1, "one")
		s.ZAdd("z", 2, "two")

		mustDo(t, c,
			"BZMPOP", "1", "1", "z", "MAX",
			proto.Array(
				proto.String("z"),
				proto.Array(proto.Array(proto.String("two"), proto.String("2"))),
			),
		)
	})

	t.Run("count", func(t *testing.T) {
		s, c := runWithClient(t)
		s.ZAdd("z", 1, "one")
		s.ZAdd("z", 2, "two")
		s.ZAdd("z", 3, "three")

		mustDo(t, c,
			"BZMPOP", "1", "1", "z", "MIN", "COUNT", "2",
			proto.Array(
				proto.String("z"),
				proto.Array(
					proto.Array(proto.String("one"), proto.String("1")),
					proto.Array(proto.String("two"), proto.String("2")),
				),
			),
		)
	})

	t.Run("first non-empty key", func(t *testing.T) {
		s, c := runWithClient(t)
		s.ZAdd("z1", 1, "one")
		s.ZAdd("z2", 2, "two")

		mustDo(t, c,
			"BZMPOP", "1", "3", "missing", "z1", "z2", "MIN",
			proto.Array(
				proto.String("z1"),
				proto.Array(proto.Array(proto.String("one"), proto.String("1"))),
			),
		)
		equals(t, true, s.Exists("z2"))
	})

	t.Run("blocking", func(t *testing.T) {
		s, c := runWithClient(t)
		got := goStrings(t, s, "BZMPOP", "0", "2", "z1", "z2", "MIN", "COUNT", "2")
		mustDo(t, c, "ZADD", "z2", "1", "one", "2", "two", proto.Int(2))

		select {
		case have := <-got:
			equals(t,
				proto.Array(
					proto.String("z2"),
					proto.Array(
						proto.Array(proto.String("one"), proto.String("1")),
						proto.Array(proto.String("two"), proto.String("2")),
					),
				),
				have,
			)
		case <-time.After(500 * time.Millisecond):
			t.Error("BZMPOP took too long")
		}
	})

	t.Run("timeout", func(t *testing.T) {
		s := RunT(t)
		got := goStrings(t, s, "BZMPOP", "0.1", "1", "z", "MIN")

		select {
		case have := <-got:
			equals(t, proto.NilList, have)
		case <-time.After(500 * time.Millisecond):
			t.Error("BZMPOP took too long")
		}
	})

	t.Run("lua", func(t *testing.T) {
		t.Run("no members", func(t *testing.T) {
			s := RunT(t)
			got := goStrings(t, s,
				"EVAL", `return redis.call("BZMPOP", "0", "1", "z", "MIN")`, "0",
			)

			select {
			case have := <-got:
				equals(t, proto.Nil, have)
			case <-time.After(500 * time.Millisecond):
				t.Error("BZMPOP in Lua took too long")
			}
		})

		t.Run("member", func(t *testing.T) {
			s, c := runWithClient(t)
			s.ZAdd("z", 1, "one")

			mustDo(t, c,
				"EVAL", `return redis.call("BZMPOP", "0", "1", "z", "MIN")`, "0",
				proto.Array(
					proto.String("z"),
					proto.Array(proto.Array(proto.String("one"), proto.String("1"))),
				),
			)
		})
	})

	t.Run("wrong type", func(t *testing.T) {
		s, c := runWithClient(t)
		s.Set("str", "value")
		s.ZAdd("z", 1, "one")
		mustDo(t, c, "BZMPOP", "1", "2", "str", "z", "MIN", proto.Error(msgWrongType))

		s.ZAdd("first", 1, "one")
		mustDo(t, c,
			"BZMPOP", "1", "2", "first", "str", "MIN",
			proto.Array(
				proto.String("first"),
				proto.Array(proto.Array(proto.String("one"), proto.String("1"))),
			),
		)
	})

	t.Run("errors", func(t *testing.T) {
		_, c := runWithClient(t)
		mustDo(t, c, "BZMPOP", "notafloat", "1", "z", "MIN", proto.Error(msgInvalidTimeout))
		for _, numkeys := range []string{"0", "-1", "nope"} {
			mustDo(t, c, "BZMPOP", "1", numkeys, "z", "MIN", proto.Error("ERR numkeys should be greater than 0"))
		}
		mustDo(t, c, "BZMPOP", "1", "1", "z", "MIN", "COUNT", "0", proto.Error("ERR count should be greater than 0"))
		mustDo(t, c, "BZMPOP", "1", "1", "z", "MIN", "COUNT", "nope", proto.Error("ERR count should be greater than 0"))
	})

	t.Run("transaction", func(t *testing.T) {
		s, c := runWithClient(t)
		mustOK(t, c, "MULTI")
		mustDo(t, c, "BZMPOP", "1", "1", "z", "MIN", proto.Inline("QUEUED"))
		mustDo(t, c, "EXEC", proto.Array(proto.NilList))

		s.ZAdd("z", 1, "one")
		mustOK(t, c, "MULTI")
		mustDo(t, c, "BZMPOP", "1", "1", "z", "MIN", proto.Inline("QUEUED"))
		mustDo(t, c,
			"EXEC",
			proto.Array(
				proto.Array(
					proto.String("z"),
					proto.Array(proto.Array(proto.String("one"), proto.String("1"))),
				),
			),
		)
	})

	t.Run("RESP3", func(t *testing.T) {
		_, c := runWithClient(t)
		useRESP3(t, c)
		mustDo(t, c, "BZMPOP", "0.01", "1", "z", "MIN", proto.NilResp3)

		mustOK(t, c, "MULTI")
		mustDo(t, c, "BZMPOP", "1", "1", "z", "MIN", proto.Inline("QUEUED"))
		mustDo(t, c, "EXEC", proto.Array(proto.NilResp3))
	})
}

// Test ZRANDMEMBER
func TestSortedSetRandmember(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 2, "zwei")
	s.ZAdd("z", 3, "three")
	s.ZAdd("z", 3, "drei")

	t.Run("no count", func(t *testing.T) {
		s.Seed(12)
		mustDo(t, c,
			"ZRANDMEMBER", "z",
			proto.String("three"),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "nosuch",
			proto.Nil,
		)
	})

	t.Run("positive count", func(t *testing.T) {
		s.Seed(81)
		mustDo(t, c,
			"ZRANDMEMBER", "z", "2",
			proto.Strings("one", "two"),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "z", "2", "WITHSCORES",
			proto.Strings("drei", "3", "zwei", "2"),
		)

		s.Seed(81)
		mustDo(t, c,
			"ZRANDMEMBER", "z", "7",
			proto.Strings("one", "two", "zwei", "three", "drei"),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "z", "0",
			proto.Strings(),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "nosuch", "40",
			proto.Array(),
		)
	})

	t.Run("negative count", func(t *testing.T) {
		s.Seed(-12)
		mustDo(t, c,
			"ZRANDMEMBER", "z", "-2",
			proto.Strings("one", "one"),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "z", "-2", "WITHSCORES",
			proto.Strings("zwei", "2", "two", "2"),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "z", "-7",
			proto.Strings("two", "two", "one", "drei", "drei", "two", "two"),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "z", "-0",
			proto.Strings(),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "nosuch", "-33",
			proto.Array(),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "nosuch", "-33", "WITHSCORES",
			proto.Array(),
		)
	})

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"ZRANDMEMBER",
			proto.Error(errWrongNumber("zrandmember")),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "z", "noint",
			proto.Error(msgInvalidInt),
		)

		mustDo(t, c,
			"ZRANDMEMBER", "z", "WITHSCORES",
			proto.Error(msgInvalidInt),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"ZRANDMEMBER", "str", "1",
			proto.Error(msgWrongType),
		)
	})

	t.Run("RESP3", func(t *testing.T) {
		s, c := runWithClient(t)
		useRESP3(t, c)
		s.ZAdd("z", 1, "one")

		mustDo(t, c,
			"ZRANDMEMBER", "z", "1", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("one"), proto.Float(1)),
			),
		)
		mustDo(t, c,
			"ZRANDMEMBER", "z", "-2", "WITHSCORES",
			proto.Array(
				proto.Array(proto.String("one"), proto.Float(1)),
				proto.Array(proto.String("one"), proto.Float(1)),
			),
		)
		mustDo(t, c,
			"ZRANDMEMBER", "z", "0", "WITHSCORES",
			proto.Array(),
		)
		mustDo(t, c,
			"ZRANDMEMBER", "nosuch", "1", "WITHSCORES",
			proto.Array(),
		)
	})
}

// Test BZPOPMIN
func TestBzpopmin(t *testing.T) {
	s, c := runWithClient(t)

	t.Run("basic", func(t *testing.T) {
		s.ZAdd("z", 1, "one")
		s.ZAdd("z", 2, "two")
		s.ZAdd("z", 3, "three")

		mustDo(t, c,
			"BZPOPMIN", "z", "1",
			proto.Strings("z", "one", "1"),
		)
		mustDo(t, c,
			"BZPOPMIN", "z", "1",
			proto.Strings("z", "two", "2"),
		)
	})

	t.Run("multiple keys", func(t *testing.T) {
		// The first non-empty key is used, in order.
		s.ZAdd("z2", 4, "vier")
		mustDo(t, c,
			"BZPOPMIN", "nosuch", "z2", "1",
			proto.Strings("z2", "vier", "4"),
		)
	})

	t.Run("errors", func(t *testing.T) {
		mustDo(t, c,
			"BZPOPMIN",
			proto.Error(errWrongNumber("bzpopmin")),
		)
		mustDo(t, c,
			"BZPOPMIN", "z",
			proto.Error(errWrongNumber("bzpopmin")),
		)
		mustDo(t, c,
			"BZPOPMIN", "z", "-1",
			proto.Error(msgTimeoutNegative),
		)
		mustDo(t, c,
			"BZPOPMIN", "z", "inf",
			proto.Error(msgTimeoutIsOutOfRange),
		)
		mustDo(t, c,
			"BZPOPMIN", "z", "notafloat",
			proto.Error(msgInvalidTimeout),
		)

		s.Set("str", "value")
		mustDo(t, c,
			"BZPOPMIN", "str", "1",
			proto.Error(msgWrongType),
		)
	})

	t.Run("RESP3", func(t *testing.T) {
		useRESP3(t, c)
		mustDo(t, c,
			"BZPOPMIN", "nosuch", "0.01",
			proto.NilResp3,
		)
		mustDo(t, c,
			"BZPOPMAX", "nosuch", "0.01",
			proto.NilResp3,
		)
	})
}

// Test BZPOPMAX
func TestBzpopmax(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("z", 1, "one")
	s.ZAdd("z", 2, "two")
	s.ZAdd("z", 3, "three")

	mustDo(t, c,
		"BZPOPMAX", "z", "1",
		proto.Strings("z", "three", "3"),
	)
	mustDo(t, c,
		"BZPOPMAX", "z", "1",
		proto.Strings("z", "two", "2"),
	)
}

func TestBzpopBlocking(t *testing.T) {
	s, c := runWithClient(t)

	got := goStrings(t, s, "BZPOPMIN", "z1", "z2", "0")
	must1(t, c, "ZADD", "z2", "5", "aap")

	select {
	case have := <-got:
		equals(t, proto.Strings("z2", "aap", "5"), have)
	case <-time.After(500 * time.Millisecond):
		t.Error("BZPOPMIN took too long")
	}
}

func TestBzpopTimeout(t *testing.T) {
	s := RunT(t)

	got := goStrings(t, s, "BZPOPMIN", "z1", "0.1")
	select {
	case have := <-got:
		equals(t, proto.NilList, have)
	case <-time.After(200 * time.Millisecond):
		t.Error("BZPOPMIN took too long")
	}
}

func TestBzpopTx(t *testing.T) {
	// BZPOPMIN in a transaction behaves as if the timeout triggers right away.
	s, c := runWithClient(t)

	{
		mustOK(t, c, "MULTI")
		mustDo(t, c,
			"BZPOPMIN", "z1", "3",
			proto.Inline("QUEUED"),
		)
		mustDo(t, c,
			"SET", "foo", "bar",
			proto.Inline("QUEUED"),
		)
		mustDo(t, c,
			"EXEC",
			proto.Array(
				proto.NilList,
				proto.Inline("OK"),
			),
		)
	}

	// Now with a member present.
	s.ZAdd("z1", 1, "e1")
	{
		mustOK(t, c, "MULTI")
		mustDo(t, c,
			"BZPOPMIN", "z1", "3",
			proto.Inline("QUEUED"),
		)
		mustDo(t, c,
			"SET", "foo", "bar",
			proto.Inline("QUEUED"),
		)
		mustDo(t, c,
			"EXEC",
			proto.Array(
				proto.Strings("z1", "e1", "1"),
				proto.Inline("OK"),
			),
		)
	}
}

func TestSortedSetRejectNaNScores(t *testing.T) {
	s, c := runWithClient(t)
	for _, args := range [][]string{
		{"ZADD", "missing", "NaN", "member"},
		{"ZINCRBY", "missing", "NaN", "member"},
	} {
		mustDo(t, c, args[0], args[1], args[2], args[3], proto.Error(msgInvalidFloat))
		equals(t, false, s.Exists("missing"))
	}
	must1(t, c, "ZADD", "z", "1", "member")
	mustDo(t, c, "ZADD", "z", "2", "other", "NaN", "member", proto.Error(msgInvalidFloat))
	mustDo(t, c, "ZINCRBY", "z", "NaN", "member", proto.Error(msgInvalidFloat))
	mustDo(t, c, "ZCARD", "z", proto.Int(1))
	mustDo(t, c, "ZSCORE", "z", "member", proto.String("1"))
	must1(t, c, "ZADD", "infinite", "+inf", "member")
	mustDo(t, c, "ZINCRBY", "infinite", "-inf", "member", proto.Error("ERR resulting score is not a number (NaN)"))
	mustDo(t, c, "ZADD", "infinite", "INCR", "-inf", "member", proto.Error("ERR resulting score is not a number (NaN)"))
	mustDo(t, c, "ZSCORE", "infinite", "member", proto.String("inf"))
	for _, option := range []string{"GT", "LT"} {
		mustDo(t, c, "ZADD", "infinite", "INCR", option, "-inf", "member", proto.Error("ERR resulting score is not a number (NaN)"))
		mustDo(t, c, "ZSCORE", "infinite", "member", proto.String("inf"))
	}
}

func TestZaddIncrConditions(t *testing.T) {
	for _, option := range []string{"GT", "LT"} {
		t.Run(option, func(t *testing.T) {
			_, c := runWithClient(t)
			must1(t, c, "ZADD", "z", "10", "member")
			rejected, accepted := "-2", "2"
			if option == "LT" {
				rejected, accepted = "2", "-2"
			}
			mustNil(t, c, "ZADD", "z", "INCR", option, rejected, "member")
			mustNil(t, c, "ZADD", "z", "INCR", option, "0", "member")
			mustDo(t, c, "ZSCORE", "z", "member", proto.String("10"))
			want := "12"
			if option == "LT" {
				want = "8"
			}
			mustDo(t, c, "ZADD", "z", "INCR", option, accepted, "member", proto.String(want))
			mustDo(t, c, "ZSCORE", "z", "member", proto.String(want))
			// GT/LT do not prevent insertion of a new member.
			mustDo(t, c, "ZADD", "z", "INCR", option, rejected, "new", proto.String(rejected))
		})
	}
}

func TestZaddRepeatedMembers(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options []string
		initial string
		scores  []string
		count   int
		score   string
	}{
		{"nx keeps first", []string{"NX"}, "", []string{"1", "2"}, 1, "1"},
		{"gt keeps highest", []string{"GT"}, "0", []string{"3", "2"}, 0, "3"},
		{"lt keeps lowest", []string{"LT"}, "4", []string{"1", "2"}, 0, "1"},
		{"ch counts changes", []string{"CH"}, "1", []string{"2", "1"}, 2, "1"},
		{"xx ch counts changes", []string{"XX", "CH"}, "1", []string{"2", "1"}, 2, "1"},
		{"new member counted once", nil, "", []string{"1", "2"}, 1, "2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, c := runWithClient(t)
			if tc.initial != "" {
				must1(t, c, "ZADD", "z", tc.initial, "a")
			}
			args := append([]string{"ZADD", "z"}, tc.options...)
			for _, score := range tc.scores {
				args = append(args, score, "a")
			}
			mustDo(t, c, append(args, proto.Int(tc.count))...)
			mustDo(t, c, "ZSCORE", "z", "a", proto.String(tc.score))
		})
	}
}

// Test ZRANGESTORE
func TestSortedSetRangeStore(t *testing.T) {
	s, c := runWithClient(t)

	s.ZAdd("src", 1.0, "one")
	s.ZAdd("src", 2.0, "two")
	s.ZAdd("src", 3.0, "three")
	s.ZAdd("src", 4.0, "four")
	s.ZAdd("lex", 5.0, "a")
	s.ZAdd("lex", 5.0, "b")
	s.ZAdd("lex", 5.0, "c")

	test := func(t *testing.T, want map[string]float64, args ...string) {
		t.Helper()
		mustDo(t, c, append(append([]string{"ZRANGESTORE", "dest"}, args...), proto.Int(len(want)))...)
		ss, err := s.SortedSet("dest")
		ok(t, err)
		equals(t, want, ss)
	}

	t.Run("by index", func(t *testing.T) {
		test(t, map[string]float64{"one": 1, "two": 2}, "src", "0", "1")
		test(t, map[string]float64{"three": 3, "four": 4}, "src", "-2", "-1")
		test(t, map[string]float64{"four": 4}, "src", "0", "0", "REV")
	})

	t.Run("by score", func(t *testing.T) {
		test(t, map[string]float64{"two": 2, "three": 3}, "src", "(1", "3", "BYSCORE")
		test(t, map[string]float64{"two": 2}, "src", "(1", "+inf", "byscore", "limit", "0", "1")
		test(t, map[string]float64{"three": 3}, "src", "+inf", "-inf", "BYSCORE", "REV", "LIMIT", "1", "1")
	})

	t.Run("by lex", func(t *testing.T) {
		test(t, map[string]float64{"b": 5, "c": 5}, "lex", "(a", "+", "BYLEX")
		test(t, map[string]float64{"c": 5}, "lex", "+", "-", "BYLEX", "REV", "LIMIT", "0", "1")
	})

	t.Run("overwrite", func(t *testing.T) {
		s.Set("str", "value")
		s.SetTTL("str", time.Minute)
		mustDo(t, c,
			"ZRANGESTORE", "str", "src", "0", "0",
			proto.Int(1),
		)
		ss, err := s.SortedSet("str")
		ok(t, err)
		equals(t, map[string]float64{"one": 1}, ss)
		equals(t, time.Duration(0), s.TTL("str"))
	})

	t.Run("empty result deletes destination", func(t *testing.T) {
		s.ZAdd("old", 1.0, "field1")
		mustDo(t, c,
			"ZRANGESTORE", "old", "src", "10", "20",
			proto.Int(0),
		)
		equals(t, false, s.Exists("old"))

		s.ZAdd("old", 1.0, "field1")
		mustDo(t, c,
			"ZRANGESTORE", "old", "nosuch", "0", "-1",
			proto.Int(0),
		)
		equals(t, false, s.Exists("old"))
	})

	t.Run("store into source", func(t *testing.T) {
		s.ZAdd("self", 1.0, "one")
		s.ZAdd("self", 2.0, "two")
		mustDo(t, c,
			"ZRANGESTORE", "self", "self", "1", "1",
			proto.Int(1),
		)
		ss, err := s.SortedSet("self")
		ok(t, err)
		equals(t, map[string]float64{"two": 2}, ss)
	})

	t.Run("errors", func(t *testing.T) {
		s.Set("wrong", "value")
		s.ZAdd("keep", 1.0, "one")
		for _, tc := range []struct {
			err  string
			args []string
		}{
			{errWrongNumber("zrangestore"), []string{"keep", "src", "0"}},
			{msgInvalidInt, []string{"keep", "src", "noint", "1"}},
			{msgInvalidMinMax, []string{"keep", "src", "nofloat", "1", "BYSCORE"}},
			{msgInvalidRangeItem, []string{"keep", "src", "a", "+", "BYLEX"}},
			{msgInvalidInt, []string{"keep", "src", "0", "1", "BYSCORE", "LIMIT", "noint", "1"}},
			{msgSyntaxError, []string{"keep", "src", "0", "1", "WITHSCORES"}},
			{msgSyntaxError, []string{"keep", "src", "0", "1", "BYSCORE", "LIMIT", "1"}},
			{msgSyntaxError, []string{"keep", "src", "0", "1", "BYSCORE", "BYLEX"}},
			{msgLimitCombination, []string{"keep", "src", "0", "1", "LIMIT", "0", "1"}},
			{msgWrongType, []string{"keep", "wrong", "0", "1"}},
		} {
			mustDo(t, c, append(append([]string{"ZRANGESTORE"}, tc.args...), proto.Error(tc.err))...)
		}
		equals(t, true, s.Exists("keep"))
	})
}
