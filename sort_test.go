package miniredis

import (
	"testing"

	"github.com/alicebob/miniredis/v2/proto"
)

func TestSort(t *testing.T) {
	s, c := runWithClient(t)

	s.Push("l", "10", "9", "-1", "2.5")
	s.SetAdd("s", "3", "1", "2")
	mustDo(t, c, "ZADD", "z", "1", "30", "2", "20", "3", "10", proto.Int(3))

	t.Run("basics", func(t *testing.T) {
		mustDo(t, c, "SORT", "l", proto.Strings("-1", "2.5", "9", "10"))
		mustDo(t, c, "SORT", "l", "ASC", proto.Strings("-1", "2.5", "9", "10"))
		mustDo(t, c, "SORT", "l", "DESC", proto.Strings("10", "9", "2.5", "-1"))
		mustDo(t, c, "SORT", "l", "ALPHA", proto.Strings("-1", "10", "2.5", "9"))
		mustDo(t, c, "SORT", "l", "alpha", "desc", proto.Strings("9", "2.5", "10", "-1"))
		mustDo(t, c, "SORT", "s", proto.Strings("1", "2", "3"))
		mustDo(t, c, "SORT", "z", proto.Strings("10", "20", "30"))
		mustDo(t, c, "SORT", "nosuch", proto.Strings())
		// it doesn't change the source
		mustDo(t, c, "LRANGE", "l", "0", "-1", proto.Strings("10", "9", "-1", "2.5"))
	})

	t.Run("limit", func(t *testing.T) {
		mustDo(t, c, "SORT", "l", "LIMIT", "1", "2", proto.Strings("2.5", "9"))
		mustDo(t, c, "SORT", "l", "LIMIT", "-5", "2", proto.Strings("-1", "2.5"))
		mustDo(t, c, "SORT", "l", "LIMIT", "2", "-1", proto.Strings("9", "10"))
		mustDo(t, c, "SORT", "l", "LIMIT", "2", "100", proto.Strings("9", "10"))
		mustDo(t, c, "SORT", "l", "LIMIT", "2", "0", proto.Strings())
		mustDo(t, c, "SORT", "l", "LIMIT", "4", "1", proto.Strings())
		mustDo(t, c, "SORT", "l", "LIMIT", "9223372036854775807", "9223372036854775807", proto.Strings())
	})

	t.Run("numbers", func(t *testing.T) {
		s.Push("floats", "inf", "1e3", ".5", "", "+1", "1e400", "-Infinity")
		mustDo(t, c, "SORT", "floats", proto.Strings("-Infinity", "", ".5", "+1", "1e3", "1e400", "inf"))
		for _, f := range []string{"nan", "1 ", " 1", "+-1", "0x10", "1_0", "1e"} {
			key := "notfloat" + f
			s.Push(key, f)
			mustDo(t, c, "SORT", key, proto.Error(msgSortNotDouble))
		}

		s.Push("ties", "1.0", "1", "01")
		mustDo(t, c, "SORT", "ties", proto.Strings("01", "1", "1.0"))
	})

	t.Run("errors", func(t *testing.T) {
		mustOK(t, c, "SET", "str", "value")
		s.Push("words", "1", "two")
		mustDo(t, c, "SORT", proto.Error(errWrongNumber("sort")))
		mustDo(t, c, "SORT", "str", proto.Error(msgWrongType))
		mustDo(t, c, "SORT", "words", proto.Error(msgSortNotDouble))
		mustDo(t, c, "SORT", "l", "foo", proto.Error(msgSyntaxError))
		mustDo(t, c, "SORT", "l", "BY", proto.Error(msgSyntaxError))
		mustDo(t, c, "SORT", "l", "GET", proto.Error(msgSyntaxError))
		mustDo(t, c, "SORT", "l", "STORE", proto.Error(msgSyntaxError))
		mustDo(t, c, "SORT", "l", "LIMIT", "1", proto.Error(msgSyntaxError))
		mustDo(t, c, "SORT", "l", "LIMIT", "1", "foo", proto.Error(msgInvalidInt))
		mustDo(t, c, "SORT", "l", "LIMIT", "foo", "1", proto.Error(msgInvalidInt))
	})
}

func TestSortByGet(t *testing.T) {
	s, c := runWithClient(t)

	s.Push("ids", "1", "2", "3")
	mustOK(t, c, "MSET", "weight_1", "30", "weight_2", "10", "weight_3", "20", "name_1", "a", "name_3", "c")
	s.HSet("obj_1", "w", "3", "name", "one")
	s.HSet("obj_2", "w", "2", "name", "two")
	s.HSet("obj_3", "w", "1")

	t.Run("BY", func(t *testing.T) {
		mustDo(t, c, "SORT", "ids", "BY", "weight_*", proto.Strings("2", "3", "1"))
		mustDo(t, c, "SORT", "ids", "BY", "weight_*", "DESC", proto.Strings("1", "3", "2"))
		mustDo(t, c, "SORT", "ids", "BY", "weight_*", "LIMIT", "1", "1", proto.Strings("3"))
		mustDo(t, c, "SORT", "ids", "BY", "obj_*->w", proto.Strings("3", "2", "1"))
		// Missing weights are 0 for numbers, and come first with ALPHA.
		mustDo(t, c, "SORT", "ids", "BY", "nosuch_*", "DESC", proto.Strings("3", "2", "1"))
		mustDo(t, c, "SORT", "ids", "BY", "name_*", "ALPHA", proto.Strings("2", "1", "3"))
		mustDo(t, c, "SORT", "ids", "BY", "name_*", "ALPHA", "DESC", proto.Strings("3", "1", "2"))
		mustDo(t, c, "SORT", "ids", "BY", "name_*", proto.Error(msgSortNotDouble))
	})

	t.Run("GET", func(t *testing.T) {
		mustDo(t, c, "SORT", "ids", "GET", "name_*", proto.Array(proto.String("a"), proto.Nil, proto.String("c")))
		mustDo(t, c, "SORT", "ids", "BY", "weight_*", "GET", "#", "GET", "obj_*->name",
			proto.Array(
				proto.String("2"), proto.String("two"),
				proto.String("3"), proto.Nil,
				proto.String("1"), proto.String("one"),
			),
		)
		// no '*', wrong types, and no field name
		mustDo(t, c, "SORT", "ids", "LIMIT", "0", "1",
			"GET", "name_1", "GET", "obj_*", "GET", "name_*->w", "GET", "obj_*->",
			proto.Array(proto.Nil, proto.Nil, proto.Nil, proto.Nil),
		)
	})

	t.Run("RESP3", func(t *testing.T) {
		useRESP3(t, c)
		mustDo(t, c, "SORT", "ids", "GET", "name_*", proto.Array(proto.String("a"), proto.NilResp3, proto.String("c")))
	})
}

func TestSortNosort(t *testing.T) {
	s, c := runWithClient(t)

	s.Push("l", "b", "c", "a")
	mustDo(t, c, "SORT", "l", "BY", "nosort", proto.Strings("b", "c", "a"))
	mustDo(t, c, "SORT", "l", "BY", "nosort", "DESC", proto.Strings("a", "c", "b"))
	mustDo(t, c, "SORT", "l", "BY", "nosort", "LIMIT", "1", "5", proto.Strings("c", "a"))
	mustDo(t, c, "SORT", "l", "BY", "nosort", "DESC", "LIMIT", "0", "2", proto.Strings("a", "c"))
	mustDo(t, c, "LRANGE", "l", "0", "-1", proto.Strings("b", "c", "a"))

	mustDo(t, c, "ZADD", "z", "1", "z", "2", "y", "3", "x", proto.Int(3))
	mustDo(t, c, "SORT", "z", "BY", "nosort", proto.Strings("z", "y", "x"))
	mustDo(t, c, "SORT", "z", "BY", "nosort", "DESC", "LIMIT", "0", "2", proto.Strings("x", "y"))

	// These do get sorted.
	s.SetAdd("s", "10", "9", "a")
	mustDo(t, c, "SORT", "s", "BY", "nosort", "DESC", "STORE", "res", proto.Int(3))
	mustDo(t, c, "LRANGE", "res", "0", "-1", proto.Strings("a", "9", "10"))
	mustDo(t, c, "EVAL", `return redis.call("SORT", KEYS[1], "BY", "nosort", "DESC")`, "1", "s", proto.Strings("a", "9", "10"))
}

func TestSortStore(t *testing.T) {
	s, c := runWithClient(t)

	s.Push("l", "3", "1", "2")
	mustOK(t, c, "MSET", "name_1", "a", "name_3", "c", "res", "old")
	must1(t, c, "EXPIRE", "res", "100")

	mustDo(t, c, "SORT", "l", "STORE", "res", proto.Int(3))
	mustDo(t, c, "LRANGE", "res", "0", "-1", proto.Strings("1", "2", "3"))
	mustDo(t, c, "TTL", "res", proto.Int(-1))

	mustDo(t, c, "SORT", "l", "GET", "#", "GET", "name_*", "STORE", "res", proto.Int(6))
	mustDo(t, c, "LRANGE", "res", "0", "-1", proto.Strings("1", "a", "2", "", "3", "c"))

	// Nothing changes on an error.
	mustDo(t, c, "SORT", "res", "STORE", "res", proto.Error(msgSortNotDouble))
	mustDo(t, c, "LLEN", "res", proto.Int(6))

	// An empty result deletes the key.
	mustDo(t, c, "SORT", "l", "LIMIT", "10", "1", "STORE", "res", proto.Int(0))
	assert(t, !s.Exists("res"), "res is gone")

	mustDo(t, c, "SORT", "l", "STORE", "l", proto.Int(3))
	s.CheckList(t, "l", "1", "2", "3")
}

func TestSortRO(t *testing.T) {
	s, c := runWithClient(t)

	s.Push("l", "3", "1", "2")
	mustDo(t, c, "SORT_RO", "l", "DESC", proto.Strings("3", "2", "1"))
	mustDo(t, c, "SORT_RO", "l", "STORE", "res", proto.Error(msgSyntaxError))
	mustDo(t, c, "SORT_RO", proto.Error(errWrongNumber("sort_ro")))
	mustDo(t, c, "EVAL_RO", `return redis.call("SORT_RO", KEYS[1])`, "1", "l", proto.Strings("1", "2", "3"))
}

func TestSortTx(t *testing.T) {
	s, c := runWithClient(t)

	s.Push("l", "3", "1", "2")
	mustOK(t, c, "MULTI")
	mustDo(t, c, "SORT", "l", proto.Inline("QUEUED"))
	mustDo(t, c, "SORT", "l", "foo", proto.Inline("QUEUED"))
	mustDo(t, c, "SORT", "l", "STORE", "res", proto.Inline("QUEUED"))
	mustDo(t, c, "EXEC", proto.Array(
		proto.Strings("1", "2", "3"),
		proto.Error(msgSyntaxError),
		proto.Int(3),
	))
	s.CheckList(t, "res", "1", "2", "3")
}
