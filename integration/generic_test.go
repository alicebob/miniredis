package main

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func TestKeys(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "one", "1")
		c.Do("SET", "two", "2")
		c.Do("SET", "three", "3")
		c.Do("SET", "four", "4")
		c.DoSorted("KEYS", `*o*`)
		c.DoSorted("KEYS", `t??`)
		c.DoSorted("KEYS", `t?*`)
		c.DoSorted("KEYS", `*`)
		c.DoSorted("KEYS", `t*`)
		c.DoSorted("KEYS", `t\*`)
		c.DoSorted("KEYS", `[tf]*`)

		// zero length key
		c.Do("SET", "", "nothing")
		c.Do("GET", "")

		// Simple failure cases
		c.Error("wrong number", "KEYS")
		c.Error("wrong number", "KEYS", "foo", "bar")
	})

	testRaw(t, func(c *client) {
		c.Do("SET", "[one]", "1")
		c.Do("SET", "two", "2")
		c.DoSorted("KEYS", `[\[o]*`)
		c.DoSorted("KEYS", `\[*`)
		c.DoSorted("KEYS", `*o*`)
		c.DoSorted("KEYS", `[]*`) // nothing
	})

	testRaw(t, func(c *client) {
		c.Do("MSET", "a", "1", "b", "2", "d", "3", "7", "4", "\u00e9", "5", "a\xff", "6", `a\`, "7", `\Ex`, "8")
		c.DoSorted("KEYS", `[a-c]`)
		c.DoSorted("KEYS", `[c-a]`)
		c.DoSorted("KEYS", `[^a-c]`)
		c.DoSorted("KEYS", `[a-]`)
		c.DoSorted("KEYS", `[\d]`)
		c.DoSorted("KEYS", `[\8]`)
		c.DoSorted("KEYS", `[[:foo:]]`)
		c.DoSorted("KEYS", `[ab`)
		c.DoSorted("KEYS", `a\`)
		c.DoSorted("KEYS", `\\E?`)
		c.DoSorted("KEYS", `?`)
		c.DoSorted("KEYS", `??`)
		c.DoSorted("KEYS", "a\xff")
		c.DoSorted("KEYS", "*\xff*")
	})
}

func TestRandom(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("RANDOMKEY")
		// A random key from a DB with a single key. We can test that.
		c.Do("SET", "one", "1")
		c.Do("RANDOMKEY")

		// Simple failure cases
		c.Error("wrong number", "RANDOMKEY", "bar")
	})
}

func TestUnknownCommand(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Error("unknown", "nosuch")
		c.Error("unknown", "noSUCH")
		c.Error("unknown", "noSUCH", "1", "2", "3")
	})
}

func TestQuit(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("QUIT")
	})
}

func TestExists(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "a", "3")
		c.Do("HSET", "b", "c", "d")
		c.Do("EXISTS", "a", "b")
		c.Do("EXISTS", "a", "b", "q")
		c.Do("EXISTS", "a", "b", "b", "b", "a", "q")

		// Error cases
		c.Error("wrong number", "EXISTS")
	})
}

func TestRename(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		// No 'a' key
		c.Error("no such", "RENAME", "a", "b")

		// Move a key with the TTL.
		c.Do("SET", "a", "3")
		c.Do("EXPIRE", "a", "123")
		c.Do("SET", "b", "12")
		c.Do("RENAME", "a", "b")
		c.Do("EXISTS", "a")
		c.Do("GET", "a")
		c.Do("TYPE", "a")
		c.Do("TTL", "a")
		c.Do("EXISTS", "b")
		c.Do("GET", "b")
		c.Do("TYPE", "b")
		c.Do("TTL", "b")

		// move a key without TTL
		c.Do("SET", "nottl", "3")
		c.Do("RENAME", "nottl", "stillnottl")
		c.Do("TTL", "nottl")
		c.Do("TTL", "stillnottl")

		// Error cases
		c.Error("wrong number", "RENAME")
		c.Error("wrong number", "RENAME", "a")
		c.Error("wrong number", "RENAME", "a", "b", "toomany")
	})
}

func TestRenamenx(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		// No 'a' key
		c.Error("no such", "RENAMENX", "a", "b")

		c.Do("SET", "a", "value")
		c.Do("SET", "str", "value")
		c.Do("RENAMENX", "a", "str")
		c.Do("EXISTS", "a")
		c.Do("EXISTS", "str")
		c.Do("GET", "a")
		c.Do("GET", "str")

		c.Do("RENAMENX", "a", "nosuch")
		c.Do("EXISTS", "a")
		c.Do("EXISTS", "nosuch")

		// Error cases
		c.Error("wrong number", "RENAMENX")
		c.Error("wrong number", "RENAMENX", "a")
		c.Error("wrong number", "RENAMENX", "a", "b", "toomany")
	})
}

func TestScan(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		// No keys yet
		c.Do("SCAN", "0")

		c.Do("SET", "key", "value")
		c.Do("SCAN", "0")
		c.Do("SCAN", "0", "COUNT", "12")
		c.Do("SCAN", "0", "cOuNt", "12")

		c.Do("SET", "anotherkey", "value")
		c.Do("SCAN", "0", "MATCH", "anoth*")
		c.Do("SCAN", "0", "MATCH", "anoth*", "COUNT", "100")
		c.Do("SCAN", "0", "COUNT", "100", "MATCH", "anoth*")

		c.Do("SADD", "setkey", "setitem")
		c.Do("SCAN", "0", "TYPE", "set")
		c.Do("SCAN", "0", "tYpE", "sEt")
		c.Do("SCAN", "0", "TYPE", "not-a-type")
		c.Do("SCAN", "0", "TYPE", "set", "MATCH", "setkey")
		c.Do("SCAN", "0", "TYPE", "set", "COUNT", "100")
		c.Do("SCAN", "0", "TYPE", "set", "MATCH", "setkey", "COUNT", "100")

		// SCAN may return a higher count of items than requested (See https://redis.io/docs/manual/keyspace/), so we must query all items.
		c.DoLoosely("SCAN", "0", "COUNT", "100") // cursor differs

		// Can't really test multiple keys.
		// c.Do("SET", "key2", "value2")
		// c.Do("SCAN", "0")

		// Error cases
		c.Error("wrong number", "SCAN")
		c.Error("invalid cursor", "SCAN", "noint")
		c.Error("not an integer", "SCAN", "0", "COUNT", "noint")
		c.Error("syntax error", "SCAN", "0", "COUNT", "0")
		c.Error("syntax error", "SCAN", "0", "COUNT")
		c.Error("syntax error", "SCAN", "0", "MATCH")
		c.Error("syntax error", "SCAN", "0", "garbage")
		c.Error("syntax error", "SCAN", "0", "COUNT", "12", "MATCH", "foo", "garbage")
		c.Error("syntax error", "SCAN", "0", "TYPE")
	})
}

func TestFastForward(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "key1", "value")
		c.Do("SET", "key", "value", "PX", "100")
		c.DoSorted("KEYS", "*")
		time.Sleep(200 * time.Millisecond)
		c.miniredis.FastForward(200 * time.Millisecond)
		c.DoSorted("KEYS", "*")
	})

	testRaw(t, func(c *client) {
		c.Error("invalid expire", "SET", "key1", "value", "PX", "-100")
		c.Error("invalid expire", "SET", "key2", "value", "EX", "-100")
		c.Error("invalid expire", "SET", "key3", "value", "EX", "0")
		c.DoSorted("KEYS", "*")

		c.Do("SET", "key4", "value")
		c.DoSorted("KEYS", "*")
		c.Do("EXPIRE", "key4", "-100")
		c.DoSorted("KEYS", "*")

		c.Do("SET", "key4", "value")
		c.DoSorted("KEYS", "*")
		c.Do("EXPIRE", "key4", "0")
		c.DoSorted("KEYS", "*")
	})
}

func TestProto(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("ECHO", strings.Repeat("X", 1<<24))
	})
}

func TestSwapdb(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "key1", "val1")
		c.Do("SWAPDB", "0", "1")
		c.Do("SELECT", "1")
		c.Do("GET", "key1")

		c.Do("SWAPDB", "1", "1")
		c.Do("GET", "key1")

		c.Error("wrong number", "SWAPDB")
		c.Error("wrong number", "SWAPDB", "1")
		c.Error("wrong number", "SWAPDB", "1", "2", "3")
		c.Error("invalid first", "SWAPDB", "foo", "2")
		c.Error("invalid second", "SWAPDB", "1", "bar")
		c.Error("invalid first", "SWAPDB", "foo", "bar")
		c.Error("out of range", "SWAPDB", "-1", "2")
		c.Error("out of range", "SWAPDB", "1", "-2")
		// c.Do("SWAPDB", "1", "1000") // miniredis has no upperlimit
	})

	// SWAPDB with transactions
	testRaw2(t, func(c1, c2 *client) {
		c1.Do("SET", "foo", "foooooo")

		c1.Do("MULTI")
		c1.Do("SWAPDB", "0", "2")
		c1.Do("GET", "foo")
		c2.Do("GET", "foo")

		c1.Do("EXEC")
		c1.Do("GET", "foo")
		c2.Do("GET", "foo")
	})
}

func TestDel(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "one", "1")
		c.Do("SET", "two", "2")
		c.Do("SET", "three", "3")
		c.Do("SET", "four", "4")
		c.Do("DEL", "one")
		c.DoSorted("KEYS", "*")

		c.Do("DEL", "twoooo")
		c.DoSorted("KEYS", "*")

		c.Do("DEL", "two", "four")
		c.DoSorted("KEYS", "*")

		c.Error("wrong number", "DEL")
		c.DoSorted("KEYS", "*")
	})
}

func TestUnlink(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "one", "1")
		c.Do("SET", "two", "2")
		c.Do("SET", "three", "3")
		c.Do("SET", "four", "4")
		c.Do("UNLINK", "one")
		c.DoSorted("KEYS", "*")

		c.Do("UNLINK", "twoooo")
		c.DoSorted("KEYS", "*")

		c.Do("UNLINK", "two", "four")
		c.DoSorted("KEYS", "*")

		c.Error("wrong number", "UNLINK")
		c.DoSorted("KEYS", "*")
	})
}

func TestTouch(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "a", "some value")
		c.Do("TOUCH", "a")
		c.Do("GET", "a")
		c.Do("TTL", "a")

		c.Do("TOUCH", "a", "foobar", "a")

		c.Error("wrong number", "TOUCH")
	})
}

func TestPersist(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "bar")
		c.Do("EXPIRE", "foo", "12")
		c.Do("TTL", "foo")
		c.Do("PERSIST", "foo")
		c.Do("TTL", "foo")
	})
}

func TestCopy(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Error("wrong number", "COPY")
		c.Error("wrong number", "COPY", "a")
		c.Error("syntax", "COPY", "a", "b", "c")
		c.Error("syntax", "COPY", "a", "b", "DB")
		c.Error("range", "COPY", "a", "b", "DB", "-1")
		c.Error("integer", "COPY", "a", "b", "DB", "foo")
		c.Error("syntax", "COPY", "a", "b", "DB", "1", "REPLACE", "foo")

		c.Do("SET", "a", "1")
		c.Do("COPY", "a", "b") // returns 1 - successfully copied
		c.Do("EXISTS", "b")
		c.Do("GET", "b")
		c.Do("TYPE", "b")

		c.Do("COPY", "nonexistent", "c") // returns 1 - not successfully copied
		c.Do("RENAME", "b", "c")         // rename the copied key

		t.Run("replace option", func(t *testing.T) {
			c.Do("SET", "fromme", "1")
			c.Do("HSET", "replaceme", "foo", "bar")
			c.Do("COPY", "fromme", "replaceme", "REPLACE")
			c.Do("TYPE", "replaceme")
			c.Do("GET", "replaceme")
		})

		t.Run("replace drops the old value", func(t *testing.T) {
			c.Do("SET", "plain", "1")
			c.Do("HSET", "old", "f", "1")
			c.Do("EXPIRE", "old", "100")
			c.Do("COPY", "plain", "old", "REPLACE")
			c.Do("TTL", "old")
			c.Do("DEL", "old")
			c.Do("HSET", "old", "g", "2")
			c.Do("HGETALL", "old")
		})

		t.Run("hash field TTLs", func(t *testing.T) {
			c.Do("HSET", "ttl1", "f", "1")
			c.Do("HEXPIRE", "ttl1", "100", "FIELDS", "1", "f")
			c.Do("COPY", "ttl1", "ttl2")
			c.Do("HTTL", "ttl2", "FIELDS", "1", "f")
			c.Do("HSET", "ttl3", "f", "1")
			c.Do("COPY", "ttl3", "ttl2", "REPLACE")
			c.Do("HTTL", "ttl2", "FIELDS", "1", "f")
		})

		t.Run("different DB", func(t *testing.T) {
			c.Do("SELECT", "2")
			c.Do("SET", "fromme", "1")
			c.Do("COPY", "fromme", "replaceme", "DB", "3")
			c.Do("EXISTS", "replaceme") // your value is in another db
			c.Do("SELECT", "3")
			c.Do("EXISTS", "replaceme")
			c.Do("TYPE", "replaceme")
			c.Do("GET", "replaceme")
		})
		c.Do("SELECT", "0")

		t.Run("copy to self", func(t *testing.T) {
			// copy to self is never allowed
			c.Do("SET", "double", "1")
			c.Error("the same", "COPY", "double", "double")
			c.Error("the same", "COPY", "double", "double", "REPLACE")
			c.Do("COPY", "double", "double", "DB", "2") // different DB is fine
			c.Do("SELECT", "2")
			c.Do("TYPE", "double")

			c.Error("the same", "COPY", "noexisting", "noexisting") // "copy to self?" check comes before key check
		})
		c.Do("SELECT", "0")

		// deep copies?
		t.Run("hash", func(t *testing.T) {
			c.Do("HSET", "temp", "paris", "12")
			c.Do("HSET", "temp", "oslo", "-5")
			c.Do("COPY", "temp", "temp2")
			c.Do("TYPE", "temp2")
			c.Do("HGET", "temp2", "oslo")
			c.Do("HSET", "temp2", "oslo", "-7")
			c.Do("HGET", "temp", "oslo")
			c.Do("HGET", "temp2", "oslo")
		})

		t.Run("list set", func(t *testing.T) {
			c.Do("LPUSH", "list", "aap", "noot", "mies")
			c.Do("COPY", "list", "list2")
			c.Do("TYPE", "list2")
			c.Do("LSET", "list", "1", "vuur")
			c.Do("LRANGE", "list", "0", "-1")
			c.Do("LRANGE", "list2", "0", "-1")
		})

		t.Run("list", func(t *testing.T) {
			c.Do("LPUSH", "list", "aap", "noot", "mies")
			c.Do("COPY", "list", "list2")
			c.Do("TYPE", "list2")
			c.Do("LPUSH", "list", "vuur")
			c.Do("LRANGE", "list", "0", "-1")
			c.Do("LRANGE", "list2", "0", "-1")
		})

		t.Run("set", func(t *testing.T) {
			c.Do("SADD", "set", "aap", "noot", "mies")
			c.Do("COPY", "set", "set2")
			c.Do("TYPE", "set2")
			c.DoSorted("SMEMBERS", "set2")
			c.Do("SADD", "set", "vuur")
			c.DoSorted("SMEMBERS", "set")
			c.DoSorted("SMEMBERS", "set2")
		})

		t.Run("sorted set", func(t *testing.T) {
			c.Do("ZADD", "zset", "1", "aap", "2", "noot", "3", "mies")
			c.Do("COPY", "zset", "zset2")
			c.Do("TYPE", "zset2")
			c.Do("ZCARD", "zset")
			c.Do("ZCARD", "zset2")
			c.Do("ZADD", "zset", "4", "vuur")
			c.Do("ZCARD", "zset")
			c.Do("ZCARD", "zset2")
		})

		t.Run("stream", func(t *testing.T) {
			c.Do("XADD",
				"planets",
				"0-1",
				"name", "Mercury",
			)
			c.Do("COPY", "planets", "planets2")
			c.Do("XLEN", "planets2")
			c.Do("TYPE", "planets2")

			c.Do("XADD",
				"planets",
				"18446744073709551000-0",
				"name", "Earth",
			)
			c.Do("XLEN", "planets")
			c.Do("XLEN", "planets2")
		})

		t.Run("stream", func(t *testing.T) {
			c.Do("PFADD", "hlog", "42")
			c.DoApprox(2, "PFCOUNT", "hlog")
			c.Do("COPY", "hlog", "hlog2")
			// c.Do("TYPE", "hlog2") broken
			c.Do("PFADD", "hlog", "44")
			c.Do("PFCOUNT", "hlog")
			c.Do("PFCOUNT", "hlog2")
		})
	})
}

func TestClient(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		// Try to get the client name without setting it first
		c.Do("CLIENT", "GETNAME")

		c.Do("CLIENT", "SETNAME", "miniredis-tests")
		c.Do("CLIENT", "GETNAME")
		c.Do("CLIENT", "SETNAME", "miniredis-tests2")
		c.Do("CLIENT", "GETNAME")
		c.Do("CLIENT", "SETNAME", "")
		c.Do("CLIENT", "GETNAME")

		c.Error("wrong number", "CLIENT")
		c.Error("unknown subcommand", "CLIENT", "FOOBAR")
		c.Error("wrong number", "CLIENT", "GETNAME", "foo")
		c.Error("contain spaces", "CLIENT", "SETNAME", "miniredis tests")
		c.Error("contain spaces", "CLIENT", "SETNAME", "miniredis\ntests")
	})

	testRaw2(t, func(c1, c2 *client) {
		c1.Do("MULTI")
		c1.Do("CLIENT", "SETNAME", "conn-c1")
		c1.Do("CLIENT", "GETNAME")
		c2.Do("CLIENT", "GETNAME") // not set yet
		c1.Do("EXEC")
		c1.Do("CLIENT", "GETNAME")
		c2.Do("CLIENT", "GETNAME")
	})
}

func TestObject(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("OBJECT", "IDLETIME", "foo")

		c.Do("SET", "foo", "bar")
		c.Do("OBJECT", "IDLETIME", "foo")
		c.Do("GET", "foo")
		c.Do("OBJECT", "IDLETIME", "foo")

		c.Error("number", "OBJECT")
		c.Error("unknown subcommand 'foo'", "OBJECT", "foo")
		c.Error("object|idletime", "OBJECT", "IDLETIME")
		c.Error("wrong number", "OBJECT", "IDLETIME", "foo", "bar")

		c.Do("MULTI")
		c.Do("OBJECT", "IDLETIME", "foo")
		c.Error("object|idletime", "OBJECT", "IDLETIME", "bar", "baz")
		c.Error("object|idletime", "OBJECT", "IDLETIME")
		c.Error("Transaction discarded", "EXEC")
	})
}

func TestCopyStreamIsolation(t *testing.T) {
	skip(t)
	t.Run("entries", func(t *testing.T) {
		testRaw(t, func(c *client) {
			c.Do("XADD", "source", "1-0", "field", "one")
			c.Do("XADD", "source", "2-0", "field", "two")
			c.Do("XADD", "source", "3-0", "field", "three")
			c.Do("COPY", "source", "copy")
			c.Do("XDEL", "source", "1-0")
			c.Do("XRANGE", "copy", "-", "+")
			c.Do("XDEL", "copy", "2-0")
			c.Do("XRANGE", "source", "-", "+")
		})
	})
	t.Run("pending entries", func(t *testing.T) {
		testRaw(t, func(c *client) {
			c.Do("XGROUP", "CREATE", "source", "group", "0", "MKSTREAM")
			c.Do("XADD", "source", "1-0", "field", "one")
			c.Do("XREADGROUP", "GROUP", "group", "alice", "STREAMS", "source", ">")
			c.Do("COPY", "source", "copy")
			c.Do("XCLAIM", "copy", "group", "bob", "0", "1-0", "JUSTID")
			c.Do("XPENDING", "source", "group")
			c.Do("XACK", "copy", "group", "1-0")
			c.Do("XPENDING", "source", "group")
		})
	})
}

func TestExpireLTEqual(t *testing.T) {
	skip(t)
	now := time.Now()
	mini := miniredis.RunT(t)
	mini.SetTime(now)
	real, addr := Redis()
	t.Cleanup(real.Close)
	c := newClient(t, addr, mini)
	expiry := strconv.FormatInt(now.Add(time.Hour).UnixMilli(), 10)
	c.Do("SET", "key", "value")
	c.Do("PEXPIREAT", "key", expiry)
	c.Do("PEXPIREAT", "key", expiry, "LT")
	c.Do("PEXPIREAT", "key", expiry, "GT")
	c.Do("GET", "key")
	c.Do("PEXPIRETIME", "key")
}

func TestTTLRoundsMilliseconds(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("SET", "rounded", "value", "PX", "1800")
		c.Do("TTL", "rounded")
		c.Do("SET", "rounded", "value", "PX", "800")
		c.Do("TTL", "rounded")
	})
}

func TestSort(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("RPUSH", "l", "10", "9", "-1", "2.5")
		c.Do("SADD", "s", "3", "1", "2", "10")
		c.Do("ZADD", "z", "1", "30", "2", "20", "3", "10")
		c.Do("SORT", "l")
		c.Do("SORT", "l", "DESC")
		c.Do("SORT", "l", "DESC", "ASC")
		c.Do("SORT", "l", "ALPHA")
		c.Do("SORT", "l", "alpha", "desc")
		c.Do("SORT", "s")
		c.Do("SORT", "s", "ALPHA", "DESC")
		c.Do("SORT", "z")
		c.Do("SORT", "nosuch")

		c.Do("SORT", "l", "LIMIT", "1", "2")
		c.Do("SORT", "l", "LIMIT", "1", "2", "LIMIT", "0", "1")
		c.Do("SORT", "l", "LIMIT", "-5", "2")
		c.Do("SORT", "l", "LIMIT", "2", "-1")
		c.Do("SORT", "l", "LIMIT", "2", "-12")
		c.Do("SORT", "l", "LIMIT", "2", "100")
		c.Do("SORT", "l", "LIMIT", "2", "0")
		c.Do("SORT", "l", "LIMIT", "4", "1")
		c.Do("SORT", "l", "LIMIT", "9223372036854775807", "9223372036854775807")

		for i, f := range []string{"inf", "-INF", "Infinity", "1e3", "1e400", "-1e400", "1e-400", ".5", "5.", "-0", "+1", "+inf", ""} {
			key := "float" + strconv.Itoa(i)
			c.Do("RPUSH", key, "1", f, "-1")
			c.Do("SORT", key)
		}
		c.Do("RPUSH", "ties", "1.0", "1", "01")
		c.Do("SORT", "ties")
		c.Do("SORT", "ties", "DESC")
		for i, f := range []string{"nan", "1 ", " 1", "+-1", "0x10", "0x1p4", "1_0", "1e", "two"} {
			key := "notfloat" + strconv.Itoa(i)
			c.Do("RPUSH", key, "1", f)
			c.Error("converted into double", "SORT", key)
		}

		// failure cases
		c.Do("SET", "str", "value")
		c.Error("wrong number", "SORT")
		c.Error("wrong kind", "SORT", "str")
		c.Error("syntax error", "SORT", "str", "foo")
		c.Error("not an integer", "SORT", "str", "LIMIT", "1", "foo")
		c.Error("syntax error", "SORT", "l", "foo")
		c.Error("syntax error", "SORT", "l", "BY")
		c.Error("syntax error", "SORT", "l", "GET")
		c.Error("syntax error", "SORT", "l", "STORE")
		c.Error("syntax error", "SORT", "l", "LIMIT", "1")
		c.Error("not an integer", "SORT", "l", "LIMIT", "1", "foo")
		c.Error("not an integer", "SORT", "l", "LIMIT", "foo", "1")
		c.Error("not an integer", "SORT", "l", "LIMIT", "foo", "1", "foo")
	})

	t.Run("BY and GET", func(t *testing.T) {
		testRaw(t, func(c *client) {
			c.Do("RPUSH", "ids", "1", "2", "3")
			c.Do("MSET", "weight_1", "30", "weight_2", "10", "weight_3", "20", "name_1", "a", "name_3", "c", "obj_1->", "x")
			c.Do("HSET", "obj_1", "w", "3", "name", "one")
			c.Do("HSET", "obj_2", "w", "2", "name", "two")
			c.Do("HSET", "obj_3", "w", "1")
			c.Do("SORT", "ids", "BY", "weight_*")
			c.Do("SORT", "ids", "BY", "weight_*", "DESC")
			c.Do("SORT", "ids", "BY", "weight_*", "LIMIT", "1", "1")
			c.Do("SORT", "ids", "BY", "obj_*->w")
			c.Do("SORT", "ids", "BY", "nosuch_*", "DESC")
			c.Do("SORT", "ids", "BY", "name_*", "ALPHA")
			c.Do("SORT", "ids", "BY", "name_*", "ALPHA", "DESC")
			c.Error("converted into double", "SORT", "ids", "BY", "name_*")
			c.Do("SORT", "ids", "GET", "name_*")
			c.Do("SORT", "ids", "BY", "weight_*", "GET", "#", "GET", "obj_*->name")
			c.Do("SORT", "ids", "GET", "name_1", "GET", "obj_*", "GET", "name_*->w", "GET", "obj_*->")
		})
	})

	t.Run("nosort", func(t *testing.T) {
		testRaw(t, func(c *client) {
			c.Do("RPUSH", "l", "b", "c", "a")
			c.Do("SORT", "l", "BY", "nosort")
			c.Do("SORT", "l", "BY", "nosort", "DESC")
			c.Do("SORT", "l", "BY", "nosort", "LIMIT", "1", "5")
			c.Do("SORT", "l", "BY", "nosort", "LIMIT", "3", "5")
			c.Do("SORT", "l", "BY", "nosort", "DESC", "LIMIT", "0", "2")
			c.Do("ZADD", "z", "1", "z", "2", "y", "3", "x")
			c.Do("SORT", "z", "BY", "nosort")
			c.Do("SORT", "z", "BY", "nosort", "DESC")
			c.Do("SORT", "z", "BY", "nosort", "DESC", "LIMIT", "0", "2")
			c.Do("SADD", "s", "10", "9", "a")
			c.DoSorted("SORT", "s", "BY", "nosort")
			c.Do("SORT", "s", "BY", "nosort", "DESC", "STORE", "res")
			c.Do("LRANGE", "res", "0", "-1")
			c.Do("EVAL", `return redis.call("SORT", KEYS[1], "BY", "nosort", "DESC")`, "1", "s")
			c.Do("EVAL", `return redis.call("SORT", KEYS[1], "BY", "nosort")`, "1", "s")
		})
	})

	t.Run("STORE", func(t *testing.T) {
		testRaw(t, func(c *client) {
			c.Do("RPUSH", "l", "3", "1", "2")
			c.Do("MSET", "name_1", "a", "name_3", "c", "res", "old")
			c.Do("EXPIRE", "res", "100")
			c.Do("SORT", "l", "STORE", "res")
			c.Do("LRANGE", "res", "0", "-1")
			c.Do("TTL", "res")
			c.Do("SORT", "l", "GET", "#", "GET", "name_*", "STORE", "res")
			c.Do("LRANGE", "res", "0", "-1")
			c.Error("converted into double", "SORT", "res", "STORE", "res")
			c.Do("LLEN", "res")
			c.Do("SORT", "l", "LIMIT", "10", "1", "STORE", "res")
			c.Do("EXISTS", "res")
			c.Do("SORT", "l", "STORE", "l")
			c.Do("LRANGE", "l", "0", "-1")
		})
	})

	t.Run("SORT_RO", func(t *testing.T) {
		testRaw(t, func(c *client) {
			c.Do("RPUSH", "l", "3", "1", "2")
			c.Do("SORT_RO", "l", "DESC")
			c.Error("syntax error", "SORT_RO", "l", "STORE", "res")
			c.Error("wrong number", "SORT_RO")
			c.Do("EVAL_RO", `return redis.call("SORT_RO", KEYS[1])`, "1", "l")
		})
	})

	t.Run("tx", func(t *testing.T) {
		testRaw(t, func(c *client) {
			c.Do("RPUSH", "l", "3", "1", "2")
			c.Do("MULTI")
			c.Do("SORT", "l")
			c.Do("SORT", "l", "foo")
			c.Do("SORT", "l", "STORE", "res")
			c.Do("EXEC")
			c.Do("LRANGE", "res", "0", "-1")
		})
	})

	t.Run("RESP3", func(t *testing.T) {
		testRESP3(t, func(c *client) {
			c.Do("RPUSH", "l", "3", "1", "2")
			c.Do("SET", "name_1", "a")
			c.Do("SORT", "l", "GET", "name_*")
		})
	})
}

// Integers which Redis doesn't accept, although Go's strconv does.
func TestNonCanonicalInts(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("RPUSH", "l", "a", "b", "c")
		c.Do("SET", "s", "hello")
		c.Do("HSET", "h", "f", "1")
		c.Do("ZADD", "z", "1", "one", "2", "two")
		for _, n := range []string{"+1", "01", "-0", " 1", "1 ", "0x1", "1_0", ""} {
			c.Error("not an integer", "LTRIM", "l", "0", n)
			c.Error("not an integer", "LRANGE", "l", "0", n)
			c.Error("not an integer", "LINDEX", "l", n)
			c.Error("not an integer", "LSET", "l", n, "x")
			c.Error("not an integer", "LREM", "l", n, "a")
			c.Error("not an integer", "INCRBY", "counter", n)
			c.Error("not an integer", "DECRBY", "counter", n)
			c.Error("not an integer", "HINCRBY", "h", "f", n)
			c.Error("not an integer", "GETRANGE", "s", "0", n)
			c.Error("not an integer", "EXPIRE", "s", n)
			c.Error("not an integer", "ZRANGE", "z", "0", n)
			c.Error("not an integer", "ZRANGE", "z", "-inf", "+inf", "BYSCORE", "LIMIT", n, "1")
			c.Error("not an integer", "ZREMRANGEBYRANK", "z", "0", n)
			c.Error("not an integer", "ZUNION", n, "z")
			c.Error("not an integer", "ZRANDMEMBER", "z", n)
		}
		c.Do("LRANGE", "l", "0", "-1")
		c.Do("EXISTS", "counter")
		c.Do("HGET", "h", "f")
		c.Do("TTL", "s")
		c.Do("ZRANGE", "z", "0", "-1")

		c.Do("LRANGE", "l", "-9223372036854775808", "9223372036854775807")
		c.Error("not an integer", "LRANGE", "l", "0", "9223372036854775808")
	})
}
