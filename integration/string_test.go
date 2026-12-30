package main

import (
	"strconv"
	"testing"
)

func TestString(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "bar")
		c.Do("GET", "foo")
		c.Do("SET", "foo", "bar\bbaz")
		c.Do("GET", "foo")
		c.Do("SET", "foo", "bar", "EX", "100")
		c.Error("not an integer", "SET", "foo", "bar", "EX", "noint")
		c.Do("SET", "utf8", "❆❅❄☃")
		c.Do("SET", "foo", "baz", "KEEPTTL")
		c.Do("SET", "foo", "bar", "GET")
		c.Do("SET", "new", "bar", "GET")
		c.Do("SET", "empty", "", "GET")
		c.Do("SET", "empty", "filled", "GET")
		c.Do("SET", "empty", "", "GET")

		c.Do("SET", "fooexat", "bar", "EXAT", "2345678901")
		c.DoApprox(10, "TTL", "fooexat")
		c.Error("not an integer", "SET", "foo", "bar", "EXAT", "noint")
		c.Do("SET", "foopxat", "bar", "PXAT", "2345678901000")
		c.DoApprox(10, "TTL", "foopxat")
		c.Error("not an integer", "SET", "foo", "bar", "PXAT", "noint")
		// expires right away
		c.Do("SET", "gone", "bar", "EXAT", "123")
		c.Do("EXISTS", "gone")

		// SET NX GET
		c.Do("SET", "unique", "value1", "NX", "GET")
		c.Do("SET", "unique", "value2", "NX", "GET")
		c.Do("SET", "unique", "value3", "XX", "GET")
		c.Do("SET", "unique", "value4", "XX", "GET")
		c.Do("SET", "uniquer", "value5", "XX", "GET")

		// SET IFEQ / IFNE
		c.Do("SET", "cond", "value1")
		c.Do("SET", "cond", "value2", "IFEQ", "value1")
		c.Do("SET", "cond", "value3", "IFEQ", "value1")
		c.Do("SET", "cond", "value3", "IFNE", "value2")
		c.Do("SET", "cond", "value3", "IFNE", "value1")
		c.Do("SET", "cond", "value4", "IFEQ", "value1", "GET")
		c.Do("SET", "cond", "value4", "IFEQ", "value3", "GET")
		c.Do("SET", "cond", "value5", "IFEQ", "value4", "XX")
		c.Do("SET", "cond", "value6", "IFEQ", "value5", "NX")
		c.Do("GET", "cond")
		c.Do("SET", "nocond", "value1", "IFEQ", "value1")
		c.Do("SET", "nocond", "value1", "IFNE", "value1", "GET")
		c.Do("GET", "nocond")
		c.Do("SET", "cond", "value7", "EX", "100")
		c.Do("SET", "cond", "value8", "IFEQ", "value7")
		c.Do("TTL", "cond")

		// Failure cases
		c.Error("wrong number", "SET")
		c.Error("wrong number", "SET", "foo")
		c.Error("syntax error", "SET", "foo", "bar", "baz")
		c.Error("wrong number", "GET")
		c.Error("wrong number", "GET", "too", "many")
		c.Error("invalid expire", "SET", "foo", "bar", "EX", "0")
		c.Error("invalid expire", "SET", "foo", "bar", "EX", "-100")
		c.Error("syntax error", "SET", "both", "bar", "PXAT", "3345678901000", "EXAT", "2345678901")
		c.Error("invalid expire", "SET", "foo", "bar", "EXAT", "-100")
		c.Error("invalid expire", "SET", "foo", "bar", "PXAT", "-100")
		c.Error("syntax error", "SET", "both", "bar", "PX", "6", "EX", "6")
		c.Error("syntax error", "SET", "both", "bar", "PX", "6", "EX", "0")
		c.Error("syntax error", "SET", "both", "bar", "PX", "6", "PXAT", "2345678901")
		c.Error("syntax error", "SET", "foo", "bar", "IFEQ")
		// Wrong type
		c.Do("HSET", "hash", "key", "value")
		c.Error("wrong kind", "GET", "hash")
		c.Error("wrong kind", "SET", "hash", "foo", "GET")
		c.Error("wrong kind", "SET", "hash", "foo", "IFEQ", "value")
	})
}

func TestStringGetSet(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "bar")
		c.Do("GETSET", "foo", "new")
		c.Do("GET", "foo")
		c.Do("GET", "new")
		c.Do("GETSET", "nosuch", "new")
		c.Do("GET", "nosuch")

		// Failure cases
		c.Error("wrong number", "GETSET")
		c.Error("wrong number", "GETSET", "foo")
		c.Error("wrong number", "GETSET", "foo", "bar", "baz")
		// Wrong type
		c.Do("HSET", "hash", "key", "value")
		c.Error("wrong kind", "GETSET", "hash", "new")
	})
}

func TestStringGetex(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("GETEX", "missing")

		c.Do("SET", "foo", "bar")
		c.Do("GETEX", "foo")
		c.Do("TTL", "foo")

		c.Do("GETEX", "foo", "EX", "10")
		c.Do("TTL", "foo")

		// Failure cases
		c.Error("wrong number", "GETEX")
		c.Error("syntax error", "GETEX", "foo", "bar")
		c.Error("syntax error", "GETEX", "foo", "EX", "10", "PERSIST")
		c.Error("syntax error", "GETEX", "foo", "EX", "10", "PX", "10")
		c.Error("not an integer", "GETEX", "foo", "EX", "ten")

		// Wrong type
		c.Do("HSET", "hash", "key", "value")
		c.Error("wrong kind", "GETEX", "hash")

		c.Do("SET", "hittl", "bar")
		c.Do("PEXPIRE", "hittl", "999999")
		c.Do("GETEX", "hittl", "PERSIST")
		c.Do("TTL", "hittl")
	})
}

func TestStringGetdel(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("GETDEL", "missing")

		c.Do("SET", "foo", "bar")
		c.Do("GETDEL", "foo")
		c.Do("EXISTS", "foo")

		// Failure cases
		c.Error("wrong number", "GETDEL")
		c.Error("wrong number", "GETDEL", "foo", "bar")
		// Wrong type
		c.Do("HSET", "hash", "key", "value")
		c.Error("wrong kind", "GETDEL", "hash")
	})
}

func TestStringMget(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "bar")
		c.Do("SET", "foo2", "bar")
		c.Do("MGET", "foo")
		c.Do("MGET", "foo", "foo2")
		c.Do("MGET", "nosuch", "neither")
		c.Do("MGET", "nosuch", "neither", "foo")

		// Failure cases
		c.Error("wrong number", "MGET")
		// Wrong type
		c.Do("HSET", "hash", "key", "value")
		c.Do("MGET", "hash") // not an error.
	})
}

func TestStringSetnx(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SETNX", "foo", "bar")
		c.Do("GET", "foo")
		c.Do("SETNX", "foo", "bar2")
		c.Do("GET", "foo")

		// Failure cases
		c.Error("wrong number", "SETNX")
		c.Error("wrong number", "SETNX", "foo")
		c.Error("wrong number", "SETNX", "foo", "bar", "baz")
		// Wrong type
		c.Do("HSET", "hash", "key", "value")
		c.Do("SETNX", "hash", "value")
	})
}

func TestExpire(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("EXPIRETIME", "missing")
		c.Do("PEXPIRETIME", "missing")

		c.Do("SET", "foo", "bar")
		c.Do("EXPIRETIME", "foo")
		c.Do("PEXPIRETIME", "foo")

		c.Do("EXPIRE", "foo", "12")
		c.Do("TTL", "foo")
		c.Do("TTL", "nosuch")
		c.Do("SET", "foo", "bar")
		c.Do("PEXPIRE", "foo", "999999")
		c.Do("EXPIREAT", "foo", "2234567890")
		c.Do("PEXPIREAT", "foo", "2234567890123")
		c.Do("EXPIRETIME", "foo")
		c.DoApprox(100, "PEXPIRETIME", "foo")
		// c.Do("PTTL", "foo")
		c.Do("PTTL", "nosuch")

		c.Do("SET", "foo", "bar")
		c.Do("EXPIRE", "foo", "0")
		c.Do("EXISTS", "foo")
		c.Do("SET", "foo", "bar")
		c.Do("EXPIRE", "foo", "-12")
		c.Do("EXISTS", "foo")

		c.Do("SET", "gt", "nice day today, right?")
		c.Do("EXPIRE", "gt", "10", "GT")
		c.Do("TTL", "gt")
		c.Do("EXPIRE", "gt", "10", "LT")
		c.Do("TTL", "gt")
		c.Do("EXPIRE", "gt", "3", "GT")
		c.Do("TTL", "gt")
		c.Do("EXPIRE", "gt", "999", "NX")
		c.Do("TTL", "gt")
		c.Do("EXPIRE", "gt", "999", "XX")
		c.Do("TTL", "gt")
		c.Do("PEXPIRE", "gt", "999000", "XX")
		c.Do("TTL", "gt")

		c.Do("SET", "pgt", "indeed it is")
		c.Do("PEXPIRE", "pgt", "10000", "LT", "XX")
		c.Do("TTL", "pgt")

		c.Error("wrong number", "EXPIRE")
		c.Error("wrong number", "EXPIRE", "foo")
		c.Error("not an integer", "EXPIRE", "foo", "noint")
		c.Error("Unsupported", "EXPIRE", "foo", "12", "invaLID")
		c.Error("Unsupported", "EXPIRE", "foo", "12", "GT", "toomany")
		c.Error("at the same time", "EXPIRE", "foo", "12", "GT", "LT")
		c.Error("at the same time", "EXPIRE", "foo", "12", "LT", "NX")
		c.Error("wrong number", "EXPIREAT")
		c.Error("wrong number", "TTL")
		c.Error("wrong number", "TTL", "too", "many")
		c.Error("wrong number", "PEXPIRE")
		c.Error("wrong number", "PEXPIRE", "foo")
		c.Error("not an integer", "PEXPIRE", "foo", "noint")
		c.Error("Unsupported", "PEXPIRE", "foo", "12", "toomany")
		c.Error("Unsupported", "PEXPIREAT", "foo", "12", "NX", "toomany")
		c.Error("wrong number", "PEXPIREAT")
		c.Error("wrong number", "PTTL")
		c.Error("wrong number", "PTTL", "too", "many")

		c.Error("wrong number", "EXPIRETIME")
		c.Error("wrong number", "EXPIRETIME", "too", "many")
		c.Error("wrong number", "PEXPIRETIME")
		c.Error("wrong number", "PEXPIRETIME", "too", "many")
	})
}

func TestMset(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("MSET", "foo", "bar")
		c.Do("MSET", "foo", "bar", "baz", "?")
		c.Do("MSET", "foo", "bar", "foo", "baz") // double key
		c.Do("GET", "foo")
		// Error cases
		c.Error("wrong number", "MSET")
		c.Error("wrong number", "MSET", "foo")
		c.Error("wrong number", "MSET", "foo", "bar", "baz")

		c.Do("MSETNX", "foo", "bar", "aap", "noot")
		c.Do("MSETNX", "one", "two", "three", "four")
		c.Do("MSETNX", "11", "12", "11", "14") // double key
		c.Do("GET", "11")

		// Wrong type of key doesn't matter
		c.Do("HSET", "aap", "noot", "mies")
		c.Do("MSET", "aap", "again", "eight", "nine")
		c.Do("MSETNX", "aap", "again", "eight", "nine")

		// Error cases
		c.Error("wrong number", "MSETNX")
		c.Error("wrong number", "MSETNX", "one")
		c.Error("wrong number", "MSETNX", "one", "two", "three")
	})
}

func TestSetx(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SETEX", "foo", "12", "bar")
		c.Do("GET", "foo")
		c.Do("TTL", "foo")
		c.Error("wrong number", "SETEX", "foo")
		c.Error("not an integer", "SETEX", "foo", "noint", "bar")
		c.Error("wrong number", "SETEX", "foo", "12")
		c.Error("wrong number", "SETEX", "foo", "12", "bar", "toomany")
		c.Error("wrong number", "SETEX", "foo", "0")
		c.Error("wrong number", "SETEX", "foo", "-12")

		c.Do("PSETEX", "foo", "12", "bar")
		c.Do("GET", "foo")
		// c.Do("PTTL", "foo") // counts down too quickly to compare
		c.Error("wrong number", "PSETEX", "foo")
		c.Error("not an integer", "PSETEX", "foo", "noint", "bar")
		c.Error("wrong number", "PSETEX", "foo", "12")
		c.Error("wrong number", "PSETEX", "foo", "12", "bar", "toomany")
		c.Error("wrong number", "PSETEX", "foo", "0")
		c.Error("wrong number", "PSETEX", "foo", "-12")
	})
}

func TestGetrange(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "The quick brown fox jumps over the lazy dog")
		c.Do("GETRANGE", "foo", "0", "100")
		c.Do("GETRANGE", "foo", "0", "0")
		c.Do("GETRANGE", "foo", "0", "-4")
		c.Do("GETRANGE", "foo", "0", "-400")
		c.Do("GETRANGE", "foo", "-4", "-4")
		c.Do("GETRANGE", "foo", "4", "2")
		c.Error("not an integer", "GETRANGE", "foo", "aap", "2")
		c.Error("not an integer", "GETRANGE", "foo", "4", "aap")
		c.Error("wrong number", "GETRANGE", "foo", "4", "2", "aap")
		c.Error("wrong number", "GETRANGE", "foo")
		c.Do("HSET", "aap", "noot", "mies")
		c.Error("wrong kind", "GETRANGE", "aap", "4", "2")
	})
}

func TestStrlen(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "str", "The quick brown fox jumps over the lazy dog")
		c.Do("STRLEN", "str")
		// failure cases
		c.Error("wrong number", "STRLEN")
		c.Error("wrong number", "STRLEN", "str", "bar")
		c.Do("HSET", "hash", "key", "value")
		c.Error("wrong kind", "STRLEN", "hash")
	})
}

func TestSetrange(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "The quick brown fox jumps over the lazy dog")
		c.Do("SETRANGE", "foo", "0", "aap")
		c.Do("GET", "foo")
		c.Do("SETRANGE", "foo", "10", "noot")
		c.Do("GET", "foo")
		c.Do("SETRANGE", "foo", "40", "overtheedge")
		c.Do("GET", "foo")
		c.Do("SETRANGE", "foo", "400", "oh, hey there")
		c.Do("GET", "foo")
		// Non existing key
		c.Do("SETRANGE", "nosuch", "2", "aap")
		c.Do("GET", "nosuch")
		// Empty value
		c.Do("SETRANGE", "empty", "2", "")
		c.Do("EXISTS", "empty")
		c.Do("SETRANGE", "foo", "1000", "")
		c.Do("GET", "foo")

		// Error cases
		c.Error("wrong number", "SETRANGE", "foo")
		c.Error("wrong number", "SETRANGE", "foo", "1")
		c.Error("not an integer", "SETRANGE", "foo", "aap", "bar")
		c.Error("not an integer", "SETRANGE", "foo", "noint", "bar")
		c.Error("out of range", "SETRANGE", "foo", "-1", "bar")
		c.Error("maximum allowed size", "SETRANGE", "foo", "536870911", "xy")
		c.Error("maximum allowed size", "SETRANGE", "foo", "9223372036854775807", "bar")
		c.Do("HSET", "aap", "noot", "mies")
		c.Error("wrong kind", "SETRANGE", "aap", "4", "bar")
	})
}

func TestIncrAndFriends(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("INCR", "aap")
		c.Do("INCR", "aap")
		c.Do("INCR", "aap")
		c.Do("GET", "aap")
		c.Do("DECR", "aap")
		c.Do("DECR", "noot")
		c.Do("DECR", "noot")
		c.Do("GET", "noot")
		c.Do("INCRBY", "noot", "100")
		c.Do("INCRBY", "noot", "200")
		c.Do("INCRBY", "noot", "300")
		c.Do("GET", "noot")
		c.Do("DECRBY", "noot", "100")
		c.Do("DECRBY", "noot", "200")
		c.Do("DECRBY", "noot", "300")
		c.Do("DECRBY", "noot", "400")
		c.Do("GET", "noot")
		c.Do("INCRBYFLOAT", "zus", "1.23")
		c.Do("INCRBYFLOAT", "zus", "3.1456")
		c.Do("INCRBYFLOAT", "zus", "987.65432")
		c.Do("GET", "zus")
		c.Do("INCRBYFLOAT", "whole", "300")
		c.Do("INCRBYFLOAT", "whole", "300")
		c.Do("INCRBYFLOAT", "whole", "300")
		c.Do("GET", "whole")
		c.Do("INCRBYFLOAT", "big", "12345e10")
		c.Do("GET", "big")

		// Floats are not ints.
		c.Do("SET", "float", "1.23")
		c.Error("not an integer", "INCR", "float")
		c.Error("not an integer", "INCRBY", "float", "12")
		c.Error("not an integer", "DECR", "float")
		c.Error("not an integer", "DECRBY", "float", "12")
		c.Do("SET", "str", "I'm a string")
		c.Error("not a valid float", "INCRBYFLOAT", "str", "123.5")

		// Error cases
		c.Do("HSET", "mies", "noot", "mies")
		c.Error("wrong kind", "INCR", "mies")
		c.Error("wrong kind", "INCRBY", "mies", "1")
		c.Error("not an integer", "INCRBY", "mies", "foo")
		c.Error("wrong kind", "DECR", "mies")
		c.Error("wrong kind", "DECRBY", "mies", "1")
		c.Error("wrong kind", "INCRBYFLOAT", "mies", "1")
		c.Error("not a valid float", "INCRBYFLOAT", "int", "foo")

		c.Error("wrong number", "INCR", "int", "err")
		c.Error("wrong number", "INCRBY", "int")
		c.Error("wrong number", "DECR", "int", "err")
		c.Error("wrong number", "DECRBY", "int")
		c.Error("wrong number", "INCRBYFLOAT", "int")

		// Rounding
		c.Do("INCRBYFLOAT", "zero", "12.3")
		c.Do("INCRBYFLOAT", "zero", "-13.1")

		// Overflow
		c.Do("SET", "overflow-up", "9223372036854775807")
		c.Error("increment or decrement would overflow", "INCR", "overflow-up")
		c.Error("increment or decrement would overflow", "INCRBY", "overflow-up", "1")
		c.Error("increment or decrement would overflow", "DECRBY", "overflow-up", "-1")

		c.Do("SET", "overflow-down", "-9223372036854775808")
		c.Error("increment or decrement would overflow", "DECR", "overflow-down")
		c.Error("increment or decrement would overflow", "INCRBY", "overflow-down", "-1")
		c.Error("increment or decrement would overflow", "DECRBY", "overflow-down", "1")

		// E
		c.Do("INCRBYFLOAT", "one", "12e12")
		// c.Do("INCRBYFLOAT", "one", "12e34") // FIXME
		c.Error("not a valid float", "INCRBYFLOAT", "one", "12e34.1")
		// c.Do("INCRBYFLOAT", "one", "0x12e12") // FIXME
		// c.Do("INCRBYFLOAT", "one", "012e12") // FIXME
		c.Do("INCRBYFLOAT", "two", "012")
		c.Error("not a valid float", "INCRBYFLOAT", "one", "0b12e12")
	})
}

func TestBitcount(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "str", "The quick brown fox jumps over the lazy dog")
		c.Do("SET", "utf8", "❆❅❄☃")
		c.Do("BITCOUNT", "str")
		c.Do("BITCOUNT", "utf8")
		c.Do("BITCOUNT", "str", "0", "0")
		c.Do("BITCOUNT", "str", "1", "2")
		c.Do("BITCOUNT", "str", "1", "-200")
		c.Do("BITCOUNT", "str", "-2", "-1")
		c.Do("BITCOUNT", "str", "-2", "-12")
		c.Do("BITCOUNT", "utf8", "0", "0")

		c.Do("SETBIT", "A", "10", "1")
		c.Do("BITCOUNT", "A", "0", "100000")
		c.Do("BITCOUNT", "A", "0", "9223372036854775806")
		c.Do("BITCOUNT", "A", "0", "9223372036854775807") // max int64
		c.Error("out of range", "BITCOUNT", "A", "0", "9223372036854775808")

		c.Error("wrong number", "BITCOUNT")
		c.Error("syntax error", "BITCOUNT", "wrong", "arguments")
		c.Error("syntax error", "BITCOUNT", "str", "4", "2", "2", "2", "2")
		c.Error("not an integer", "BITCOUNT", "str", "foo", "2")
		c.Do("HSET", "aap", "noot", "mies")
		c.Error("wrong kind", "BITCOUNT", "aap", "4", "2")
	})
}

func TestBitopTTL(t *testing.T) {
	skip(t)
	for _, op := range []string{"AND", "OR", "XOR", "NOT"} {
		t.Run(op, func(t *testing.T) {
			testRaw(t, func(c *client) {
				c.Do("SET", "target", "old", "EX", "100")
				c.Do("SET", "a", "\xff", "EX", "200")
				c.Do("SET", "b", "\x0f", "EX", "200")
				for _, target := range []string{"target", "a"} {
					args := []string{"BITOP", op, target, "a"}
					if op != "NOT" {
						args = append(args, "b")
					}
					c.Do(args[0], args[1:]...)
					c.Do("GET", target)
					c.Do("TTL", target)
					c.Do("TTL", "a")
					c.Do("TTL", "b")
				}
				c.Do("EXPIRE", "target", "100")
				c.Do("MULTI")
				c.Do("BITOP", op, "target", "b")
				c.Do("TTL", "target")
				c.Do("EXEC")
				c.Do("EXPIRE", "target", "100")
				c.Do("BITOP", op, "target", "missing")
				c.Do("EXISTS", "target")
				c.Do("TTL", "target")
			})
		})
	}
}

func TestBitop(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "a", "foo")
		c.Do("SET", "b", "aap")
		c.Do("SET", "c", "noot")
		c.Do("SET", "d", "mies")
		c.Do("SET", "e", "❆❅❄☃")

		// ANDs
		c.Do("BITOP", "AND", "target", "a", "b", "c", "d")
		c.Do("GET", "target")
		c.Do("BITOP", "AND", "target", "a", "nosuch", "c", "d")
		c.Do("GET", "target")
		c.Do("BITOP", "AND", "utf8", "e", "e")
		c.Do("GET", "utf8")
		c.Do("BITOP", "AND", "utf8", "b", "e")
		c.Do("GET", "utf8")
		// BITOP on only unknown keys:
		c.Do("BITOP", "AND", "bits", "nosuch", "nosucheither")
		c.Do("GET", "bits")

		// ORs
		c.Do("BITOP", "OR", "target", "a", "b", "c", "d")
		c.Do("GET", "target")
		c.Do("BITOP", "OR", "target", "a", "nosuch", "c", "d")
		c.Do("GET", "target")
		c.Do("BITOP", "OR", "utf8", "e", "e")
		c.Do("GET", "utf8")
		c.Do("BITOP", "OR", "utf8", "b", "e")
		c.Do("GET", "utf8")
		// BITOP on only unknown keys:
		c.Do("BITOP", "OR", "bits", "nosuch", "nosucheither")
		c.Do("GET", "bits")
		c.Do("SET", "empty", "")
		// BITOP on empty key
		c.Do("BITOP", "OR", "bits", "empty")
		c.Do("GET", "bits")

		// XORs
		c.Do("BITOP", "XOR", "target", "a", "b", "c", "d")
		c.Do("GET", "target")
		c.Do("BITOP", "XOR", "target", "a", "nosuch", "c", "d")
		c.Do("GET", "target")
		c.Do("BITOP", "XOR", "target", "a")
		c.Do("GET", "target")
		c.Do("BITOP", "XOR", "utf8", "e", "e")
		c.Do("GET", "utf8")
		c.Do("BITOP", "XOR", "utf8", "b", "e")
		c.Do("GET", "utf8")

		// NOTs
		c.Do("BITOP", "NOT", "target", "a")
		c.Do("GET", "target")
		c.Do("BITOP", "NOT", "target", "e")
		c.Do("GET", "target")
		c.Do("BITOP", "NOT", "bits", "nosuch")
		c.Do("GET", "bits")

		c.Error("wrong number", "BITOP", "AND", "utf8")
		c.Error("wrong number", "BITOP", "AND")
		c.Error("single source key", "BITOP", "NOT", "foo", "bar", "baz")
		c.Error("wrong number", "BITOP", "WRONGOP", "key")
		c.Error("wrong number", "BITOP", "WRONGOP")

		c.Do("HSET", "hash", "aap", "noot")
		c.Error("wrong kind", "BITOP", "AND", "t", "hash", "irrelevant")
		c.Error("wrong kind", "BITOP", "OR", "t", "hash", "irrelevant")
		c.Error("wrong kind", "BITOP", "XOR", "t", "hash", "irrelevant")
		c.Error("wrong kind", "BITOP", "NOT", "t", "hash")
	})
}

func TestBitpos(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "a", "\x00\x0f")
		c.Do("SET", "b", "\xf0\xf0")
		c.Do("SET", "c", "\x00\x00\x00\x0f")
		c.Do("SET", "d", "\x00\x00\x00")
		c.Do("SET", "e", "\xff\xff\xff")
		c.Do("SET", "empty", "")

		c.Do("BITPOS", "a", "1")
		c.Do("BITPOS", "a", "0")
		c.Do("BITPOS", "a", "1", "1")
		c.Do("BITPOS", "a", "0", "1")
		c.Do("BITPOS", "a", "1", "1", "2")
		c.Do("BITPOS", "a", "0", "1", "2")
		c.Do("BITPOS", "a", "0", "0", "0")
		c.Do("BITPOS", "a", "0", "0", "-1")
		c.Do("BITPOS", "a", "0", "0", "-2")
		c.Do("BITPOS", "a", "0", "0", "-2")
		c.Do("BITPOS", "a", "0", "0", "-999")
		c.Do("BITPOS", "a", "0", "-1", "-1")
		c.Do("BITPOS", "a", "0", "-2", "-1")
		c.Do("BITPOS", "a", "0", "-2", "-999")
		c.Do("BITPOS", "a", "0", "-999", "-999")
		c.Do("BITPOS", "b", "1")
		c.Do("BITPOS", "b", "0")
		c.Do("BITPOS", "c", "1")
		c.Do("BITPOS", "c", "0")
		c.Do("BITPOS", "d", "1")
		c.Do("BITPOS", "d", "0")
		c.Do("BITPOS", "e", "1")
		c.Do("BITPOS", "e", "0")
		c.Do("BITPOS", "e", "1", "1")
		c.Do("BITPOS", "e", "0", "1")
		c.Do("BITPOS", "e", "1", "1", "2")
		c.Do("BITPOS", "e", "0", "1", "2")
		c.Do("BITPOS", "e", "1", "100", "2")
		c.Do("BITPOS", "e", "0", "100", "2")
		c.Do("BITPOS", "e", "1", "1", "0")
		c.Do("BITPOS", "e", "1", "1", "-1")
		c.Do("BITPOS", "e", "1", "1", "-2")
		c.Do("BITPOS", "e", "1", "1", "-2000")
		c.Do("BITPOS", "e", "0", "0", "0")
		c.Do("BITPOS", "e", "0", "0", "-1")
		c.Do("BITPOS", "e", "0", "1", "2")
		c.Do("BITPOS", "empty", "0")
		c.Do("BITPOS", "empty", "0", "0")
		c.Do("BITPOS", "empty", "0", "0", "0")
		c.Do("BITPOS", "empty", "0", "0", "-1")
		c.Do("BITPOS", "empty", "0", "-1", "-1")
		c.Do("BITPOS", "empty", "1")
		c.Do("BITPOS", "empty", "1", "0")
		c.Do("BITPOS", "empty", "1", "0", "0")
		c.Do("BITPOS", "empty", "1", "0", "-1")
		c.Do("BITPOS", "empty", "1", "-1", "-1")
		c.Do("BITPOS", "nosuch", "0")
		c.Do("BITPOS", "nosuch", "0", "0")
		c.Do("BITPOS", "nosuch", "0", "0", "0")
		c.Do("BITPOS", "nosuch", "1")
		c.Do("BITPOS", "nosuch", "1", "0")
		c.Do("BITPOS", "nosuch", "1", "0", "0")

		c.Do("HSET", "hash", "aap", "noot")
		c.Error("wrong kind", "BITPOS", "hash", "1")
		c.Error("not an integer", "BITPOS", "a", "aap")
	})
}

func TestGetbit(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		for i := 0; i < 100; i++ {
			c.Do("SET", "a", "\x00\x0f")
			c.Do("SET", "e", "\xff\xff\xff")
			c.Do("GETBIT", "nosuch", "1")
			c.Do("GETBIT", "nosuch", "0")

			// Error cases
			c.Do("HSET", "hash", "aap", "noot")
			c.Error("wrong kind", "GETBIT", "hash", "1")
			c.Error("not an integer", "GETBIT", "a", "aap")
			c.Error("not an integer", "GETBIT", "a", "4294967296")
			c.Error("wrong number", "GETBIT", "a")
			c.Error("wrong number", "GETBIT", "too", "1", "many")

			c.Do("GETBIT", "a", strconv.Itoa(i))
			c.Do("GETBIT", "e", strconv.Itoa(i))
		}
	})
}

func TestSetbit(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		for i := 0; i < 100; i++ {
			c.Do("SET", "a", "\x00\x0f")
			c.Do("SETBIT", "a", "0", "1")
			c.Do("GET", "a")
			c.Do("SETBIT", "a", "0", "0")
			c.Do("GET", "a")
			c.Do("SETBIT", "a", "13", "0")
			c.Do("GET", "a")
			c.Do("SETBIT", "nosuch", "11111", "1")
			c.Do("GET", "nosuch")

			// Error cases
			c.Do("HSET", "hash", "aap", "noot")
			c.Error("wrong kind", "SETBIT", "hash", "1", "1")
			c.Error("not an integer", "SETBIT", "a", "aap", "0")
			c.Error("not an integer", "SETBIT", "a", "0", "aap")
			c.Error("not an integer", "SETBIT", "a", "-1", "0")
			c.Error("not an integer", "SETBIT", "a", "4294967296", "0")
			c.Error("not an integer", "SETBIT", "a", "1", "-1")
			c.Error("not an integer", "SETBIT", "a", "1", "2")
			c.Error("wrong number", "SETBIT", "too", "1", "2", "many")

			c.Do("GETBIT", "a", strconv.Itoa(i))
			c.Do("GETBIT", "e", strconv.Itoa(i))
		}
	})
}

func TestAppend(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "bar")
		c.Do("APPEND", "foo", "more")
		c.Do("GET", "foo")
		c.Do("APPEND", "nosuch", "more")
		c.Do("GET", "nosuch")

		// Failure cases
		c.Error("wrong number", "APPEND")
		c.Error("wrong number", "APPEND", "foo")
	})
}

func TestMove(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "bar")
		c.Do("EXPIRE", "foo", "12345")
		c.Do("MOVE", "foo", "2")
		c.Do("GET", "foo")
		c.Do("TTL", "foo")
		c.Do("SELECT", "2")
		c.Do("GET", "foo")
		c.Do("TTL", "foo")

		// Failure cases
		c.Error("wrong number", "MOVE")
		c.Error("wrong number", "MOVE", "foo")
		// c.Do("MOVE", "foo", "noint")
	})
	// hash key
	testRaw(t, func(c *client) {
		c.Do("HSET", "hash", "key", "value")
		c.Do("EXPIRE", "hash", "12345")
		c.Do("MOVE", "hash", "2")
		c.Do("MGET", "hash", "key")
		c.Do("TTL", "hash")
		c.Do("SELECT", "2")
		c.Do("MGET", "hash", "key")
		c.Do("TTL", "hash")
	})
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "bar")
		// to current DB.
		c.Error("the same", "MOVE", "foo", "0")
	})
}

func TestMoveInvalidDatabase(t *testing.T) {
	skip(t)
	for _, db := range []string{"noint", "", "-1", "9223372036854775808", "+1", "01", "-0", " 1"} {
		t.Run(db, func(t *testing.T) {
			testRaw(t, func(c *client) {
				c.Do("SELECT", "1")
				c.Do("SET", "key", "value", "EX", "100")
				message := "ERR value is not an integer or out of range"
				if db == "-1" {
					message = "ERR DB index is out of range"
				}
				c.ErrorTheSame(message, "MOVE", "key", db)
				c.Do("GET", "key")
				c.Do("TTL", "key")
				c.Do("SELECT", "0")
				c.Do("EXISTS", "key")
				c.ErrorTheSame(message, "MOVE", "missing", db)
				c.Do("SELECT", "1")
				c.Do("MULTI")
				c.Do("MOVE", "key", db)
				c.Do("PING")
				c.Do("EXEC")
				c.Do("GET", "key")
				c.Do("TTL", "key")
			})
		})
	}
}

func TestDelx(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "delex1", "value1")
		c.Do("DELEX", "delex1", "IFEQ", "value1")
		c.Do("GET", "delex1")

		c.Do("SET", "delex2", "value2")
		c.Do("DELEX", "delex2", "IFEQ", "wrongvalue")
		c.Do("GET", "delex2")

		c.Do("SET", "delex3", "value3")
		c.Do("DELEX", "delex3", "IFNE", "wrongvalue")
		c.Do("GET", "delex3")

		// DELEX IFNE - matching value should not delete key
		c.Do("SET", "delex4", "value4")
		c.Do("DELEX", "delex4", "IFNE", "value4")
		c.Do("GET", "delex4")

		c.Do("DELEX", "nonexistent", "IFEQ", "value")

		// without condition (behave like DEL)
		c.Do("SET", "delex5", "value5")
		c.Do("DELEX", "delex5")
		c.Do("GET", "delex5")

		// not supported in miniredis yet
		// c.Error("unsupported condition", "DELEX", "key6", "IFDEQ", "somehash")

		c.Do("LPUSH", "delexlist", "item")
		c.Error("of string type if conditions", "DELEX", "delexlist", "IFEQ", "item")
		c.Error("wrong number", "DELEX")
		c.Error("wrong number", "DELEX", "key", "IFEQ")
		c.Error("wrong number", "DELEX", "key", "IFEQ", "value", "extra")
	})
}

func TestFloatIncrementRejectsInfinity(t *testing.T) {
	skip(t)
	for _, delta := range []string{"inf", "+inf", "-inf"} {
		t.Run(delta, func(t *testing.T) {
			testRaw2(t, func(c, watcher *client) {
				c.Error("NaN or Infinity", "INCRBYFLOAT", "missing", delta)
				c.Do("EXISTS", "missing")
				c.Error("NaN or Infinity", "HINCRBYFLOAT", "missinghash", "field", delta)
				c.Do("EXISTS", "missinghash")
				c.Do("SET", "value", "1.5")
				c.Do("HSET", "hash", "field", "1.5")
				c.Do("EXPIRE", "value", "60")
				c.Do("EXPIRE", "hash", "60")
				watcher.Do("WATCH", "value", "hash")
				c.Error("NaN or Infinity", "INCRBYFLOAT", "value", delta)
				c.Error("NaN or Infinity", "HINCRBYFLOAT", "hash", "field", delta)
				c.Do("GET", "value")
				c.Do("HGET", "hash", "field")
				c.Do("TTL", "value")
				c.Do("TTL", "hash")
				watcher.Do("MULTI")
				watcher.Do("GET", "value")
				watcher.Do("EXEC")
			})
		})
	}
}

func TestGetexWrongTypePreservesTTL(t *testing.T) {
	skip(t)
	for _, option := range [][]string{{"EX", "10"}, {"PX", "10000"}, {"EXAT", "1"}, {"PXAT", "1"}, {"PERSIST"}} {
		t.Run(option[0], func(t *testing.T) {
			testRaw(t, func(c *client) {
				c.Do("HSET", "key", "field", "value")
				c.Do("EXPIRE", "key", "3600")
				c.Error("wrong kind", "GETEX", append([]string{"key"}, option...)...)
				c.DoApprox(10, "TTL", "key")
				c.Do("HGET", "key", "field")
			})
		})
	}
}

func TestStringExpireInThePast(t *testing.T) {
	skip(t)
	for _, option := range []string{"EXAT", "PXAT"} {
		testRaw(t, func(c *client) {
			c.Do("SET", "key", "value")
			c.Do("GETEX", "key", option, "1")
			c.Do("EXISTS", "key")

			c.Do("SET", "key", "value", option, "1")
			c.Do("EXISTS", "key")
			c.Do("SETNX", "key", "value")
			c.Do("TTL", "key")
		})
	}
}

func TestSetConflictingOptions(t *testing.T) {
	skip(t)
	for _, options := range [][]string{{"NX", "XX"}, {"XX", "NX"}, {"KEEPTTL", "EX", "10"}, {"EX", "10", "KEEPTTL"}, {"PX", "10000", "KEEPTTL"}, {"KEEPTTL", "EXAT", "2345678901"}, {"PXAT", "2345678901000", "KEEPTTL"}, {"NX", "IFEQ", "old"}, {"XX", "IFNE", "new"}, {"IFEQ", "old", "IFNE", "old"}} {
		testRaw(t, func(c *client) {
			c.Do("SET", "key", "old", "EX", "3600")
			args := append([]string{"SET", "key", "new"}, options...)
			c.Error("syntax error", args[0], args[1:]...)
			c.Do("GET", "key")
			c.DoApprox(10, "TTL", "key")
			c.Error("syntax error", "SET", append([]string{"missing", "new"}, options...)...)
			c.Do("EXISTS", "missing")
			c.Do("MULTI")
			c.Do(args[0], args[1:]...)
			c.Do("EXEC")
		})
	}
}

func TestBitposInvalidBit(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "str", "abc")
		c.Do("LPUSH", "list", "x")
		for _, bit := range []string{"-1", "2", "2147483647"} {
			for _, key := range []string{"missing", "str", "list"} {
				c.Error("bit argument must be 1 or 0", "BITPOS", key, bit)
			}
			c.Do("MULTI")
			c.Do("BITPOS", "str", bit)
			c.Do("EXEC")
		}
	})
}

func TestDecrbyMinimumInteger(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "counter", "-1")
		c.Error("decrement would overflow", "DECRBY", "counter", "-9223372036854775808")
		c.Do("GET", "counter")
		c.Error("decrement would overflow", "DECRBY", "missing", "-9223372036854775808")
		c.Do("EXISTS", "missing")
		c.Do("MULTI")
		c.Do("DECRBY", "missing", "-9223372036854775808")
		c.Do("EXEC")
		c.Do("DECRBY", "nearby", "-9223372036854775807")
		c.Do("HSET", "hash", "field", "value")
		c.Error("decrement would overflow", "DECRBY", "hash", "-9223372036854775808")
	})
}

func TestStringCountersRejectNoncanonicalValues(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		for _, args := range [][]string{{"INCR", "counter"}, {"DECR", "counter"}, {"INCRBY", "counter", "1"}, {"DECRBY", "counter", "1"}} {
			for _, value := range []string{"+1", "01", "-01", "-0", "+0", "00"} {
				c.Do("SET", "counter", value)
				c.Error("not an integer", args[0], args[1:]...)
				c.Do("GET", "counter")
			}
		}
		c.Do("SET", "counter", "01")
		c.Do("MULTI")
		c.Do("INCR", "counter")
		c.Do("EXEC")
		c.Do("GET", "counter")
		for _, value := range []string{"0", "1", "-1", "9223372036854775807", "-9223372036854775808"} {
			c.Do("SET", "counter", value)
			c.Do("INCRBY", "counter", "0")
			c.Do("GET", "counter")
		}
	})
}

func TestBitfield(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("BITFIELD", "mykey", "INCRBY", "i5", "100", "1", "GET", "u4", "0")
		c.Do("GET", "mykey")
		for i := 0; i < 5; i++ {
			c.Do("BITFIELD", "counters", "INCRBY", "u2", "100", "1", "OVERFLOW", "SAT", "INCRBY", "u2", "102", "1")
		}
		c.Do("BITFIELD", "counters", "OVERFLOW", "FAIL", "INCRBY", "u2", "102", "1")
		c.Do("GET", "counters")

		c.Do("SET", "be", "\x01\x02\xff\x80")
		c.Do("BITFIELD", "be", "GET", "u16", "0", "GET", "u4", "4", "GET", "u12", "4", "GET", "i3", "13", "GET", "i9", "16", "GET", "i64", "0", "GET", "u63", "1", "GET", "u8", "100")
		c.Do("BITFIELD", "be", "GET", "u8", "#1", "GET", "i4", "#3", "GET", "i1", "#16")
		c.Do("BITFIELD", "be")
		c.Do("BITFIELD", "be", "OVERFLOW", "SAT")
		c.Do("BITFIELD", "nosuch", "GET", "i64", "1000")
		c.Do("EXISTS", "nosuch")

		// SET, INCRBY, and every OVERFLOW mode
		c.Do("BITFIELD", "s", "SET", "i8", "0", "127", "INCRBY", "i8", "0", "1", "GET", "i8", "0")
		c.Do("BITFIELD", "s", "OVERFLOW", "SAT", "INCRBY", "i8", "0", "-1000", "INCRBY", "i8", "0", "1000")
		c.Do("BITFIELD", "s", "OVERFLOW", "FAIL", "INCRBY", "i8", "0", "1", "INCRBY", "i8", "0", "-1", "GET", "i8", "0")
		c.Do("BITFIELD", "s", "SET", "i8", "0", "200", "SET", "i8", "8", "-200", "GET", "i8", "0", "GET", "i8", "8")
		c.Do("BITFIELD", "s", "overflow", "sat", "set", "i8", "0", "200", "set", "i8", "8", "-200", "get", "i8", "0", "get", "i8", "8")
		c.Do("GET", "s")
		c.Do("BITFIELD", "u", "SET", "u8", "0", "256", "SET", "u8", "8", "-1", "GET", "u8", "0", "GET", "u8", "8")
		c.Do("BITFIELD", "u", "OVERFLOW", "SAT", "SET", "u8", "0", "300", "SET", "u8", "8", "-5", "INCRBY", "u8", "16", "-1")
		c.Do("BITFIELD", "u", "OVERFLOW", "FAIL", "SET", "u8", "0", "256", "INCRBY", "u8", "8", "1", "INCRBY", "u8", "0", "-1")
		c.Do("BITFIELD", "u", "OVERFLOW", "WRAP", "INCRBY", "u3", "0", "100", "INCRBY", "u3", "3", "-100")
		c.Do("GET", "u")
		c.Do("BITFIELD", "w", "SET", "i64", "0", "9223372036854775807", "INCRBY", "i64", "0", "1")
		c.Do("BITFIELD", "w", "OVERFLOW", "SAT", "INCRBY", "i64", "0", "-1", "INCRBY", "i64", "0", "9223372036854775807", "INCRBY", "i64", "0", "9223372036854775807", "INCRBY", "i64", "0", "9223372036854775807")
		c.Do("BITFIELD", "w", "OVERFLOW", "FAIL", "INCRBY", "i64", "0", "1", "INCRBY", "i64", "0", "-9223372036854775808")
		c.Do("BITFIELD", "w2", "SET", "u63", "1", "9223372036854775807", "INCRBY", "u63", "1", "1", "OVERFLOW", "SAT", "INCRBY", "u63", "1", "-1", "INCRBY", "u63", "1", "-9223372036854775808")
		c.Do("GET", "w")
		c.Do("GET", "w2")

		// growing
		c.Do("BITFIELD", "grow", "SET", "u4", "20", "15")
		c.Do("GET", "grow")
		c.Do("BITFIELD", "fail", "OVERFLOW", "FAIL", "SET", "u2", "8", "5")
		c.Do("GET", "fail")
		c.Do("SET", "ttl", "a", "EX", "100")
		c.Do("BITFIELD", "ttl", "SET", "u8", "8", "98")
		c.Do("GET", "ttl")
		c.DoApprox(2, "TTL", "ttl")

		// BITFIELD_RO
		c.Do("BITFIELD_RO", "be", "GET", "u8", "0", "GET", "i4", "#1")
		c.Do("BITFIELD_RO", "be")
		c.Do("BITFIELD_RO", "nosuch", "GET", "u8", "0")
		c.ErrorTheSame("ERR BITFIELD_RO only supports the GET subcommand", "BITFIELD_RO", "be", "GET", "u8", "0", "SET", "u8", "0", "1")
		c.ErrorTheSame("ERR BITFIELD_RO only supports the GET subcommand", "BITFIELD_RO", "new", "INCRBY", "u8", "0", "1")
		c.Do("EXISTS", "new")

		// errors
		c.Error("wrong number", "BITFIELD")
		c.Error("wrong number", "BITFIELD_RO")
		for _, typ := range []string{"u64", "i65", "i0", "u", "x8", "I8", "u-1", "u+8", "u08"} {
			c.ErrorTheSame("ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.", "BITFIELD", "k", "GET", typ, "0")
		}
		for _, offset := range []string{"-1", "abc", "#-1", "#", "+1", "01", "-0", "4294967296", "#536870912"} {
			c.ErrorTheSame("ERR bit offset is not an integer or out of range", "BITFIELD", "k", "GET", "u8", offset)
		}
		c.ErrorTheSame("ERR Invalid OVERFLOW type specified", "BITFIELD", "k", "OVERFLOW", "FOO")
		for _, args := range [][]string{{"FOO"}, {"GET", "u8"}, {"SET", "u8", "0"}, {"INCRBY", "u8", "0"}, {"OVERFLOW"}, {"GET", "u8", "0", "EXTRA"}} {
			c.ErrorTheSame("ERR syntax error", "BITFIELD", append([]string{"k"}, args...)...)
		}
		for _, value := range []string{"abc", "+1", "01", "-0", "1.0", "9223372036854775808"} {
			c.ErrorTheSame("ERR value is not an integer or out of range", "BITFIELD", "k", "SET", "u8", "0", value)
		}
		c.Error("Invalid bitfield type", "BITFIELD", "k", "SET", "u8", "0", "1", "GET", "u64", "0")
		c.Do("EXISTS", "k")

		c.Do("RPUSH", "list", "x")
		c.Error("wrong kind", "BITFIELD", "list", "GET", "u8", "0")
		c.Error("wrong kind", "BITFIELD", "list", "SET", "u8", "0", "1")
		c.Error("wrong kind", "BITFIELD", "list")
		c.Error("wrong kind", "BITFIELD_RO", "list", "GET", "u8", "0")
		c.ErrorTheSame("ERR BITFIELD_RO only supports the GET subcommand", "BITFIELD_RO", "list", "SET", "u8", "0", "1")

		// in a transaction
		c.Do("MULTI")
		c.Do("BITFIELD", "tx", "SET", "u8", "0", "65")
		c.Do("BITFIELD", "tx", "GET", "u64", "0")
		c.Do("BITFIELD_RO", "tx", "GET", "u8", "0")
		c.Do("EXEC")

		// from Lua
		c.Do("EVAL", `return redis.call("BITFIELD", KEYS[1], "INCRBY", "u8", "0", "1", "OVERFLOW", "FAIL", "SET", "u1", "0", "2")`, "1", "lua")
		c.Do("EVAL_RO", `return redis.call("BITFIELD_RO", KEYS[1], "GET", "u8", "0")`, "1", "lua")
	})

	testRESP3(t, func(c *client) {
		c.Do("BITFIELD", "k", "OVERFLOW", "FAIL", "SET", "u1", "0", "2", "GET", "u1", "0")
	})
}
