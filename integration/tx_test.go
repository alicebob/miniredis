package main

import (
	"testing"
)

func TestTx(t *testing.T) {
	skip(t)
	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Do("SET", "AAP", "1")
		c.Do("GET", "AAP")
		c.Do("EXEC")
		c.Do("GET", "AAP")
	})

	// empty
	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Do("EXEC")
	})

	// err: Double MULTI
	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Error("nested", "MULTI")
	})

	// err: No MULTI
	testRaw(t, func(c *client) {
		c.Error("without MULTI", "EXEC")
	})

	// Errors in the MULTI sequence
	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Do("SET", "foo", "bar")
		c.Error("wrong number", "SET", "foo")
		c.Do("SET", "foo", "bar")
		c.Error("EXECABORT", "EXEC")
	})

	// Simple WATCH
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "bar")
		c.Do("WATCH", "foo")
		c.Do("MULTI")
		c.Do("GET", "foo")
		c.Do("EXEC")
	})

	// Simple UNWATCH
	testRaw(t, func(c *client) {
		c.Do("SET", "foo", "bar")
		c.Do("WATCH", "foo")
		c.Do("UNWATCH")
		c.Do("MULTI")
		c.Do("GET", "foo")
		c.Do("EXEC")
	})

	// UNWATCH in a MULTI. Yep. Weird.
	testRaw(t, func(c *client) {
		c.Do("WATCH", "foo")
		c.Do("MULTI")
		c.Do("UNWATCH") // Valid. Somehow.
		c.Do("EXEC")
	})

	// Test whether all these commands support transactions.
	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Do("GET", "str")
		c.Do("GETEX", "str")
		c.Do("SET", "str", "bar")
		c.Do("SETNX", "str", "bar")
		c.Do("GETSET", "str", "bar")
		c.Do("MGET", "str", "bar")
		c.Do("MSET", "str", "bar")
		c.Do("MSETNX", "str", "bar")
		c.Do("SETEX", "str", "12", "newv")
		c.Do("PSETEX", "str", "12", "newv")
		c.Do("STRLEN", "str")
		c.Do("APPEND", "str", "more")
		c.Do("GETRANGE", "str", "0", "2")
		c.Do("SETRANGE", "str", "0", "B")
		c.Do("EXEC")
		c.Do("GET", "str")
	})

	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Do("SET", "bits", "\xff\x00")
		c.Do("BITCOUNT", "bits")
		c.Do("BITOP", "OR", "bits", "bits", "nosuch")
		c.Do("BITPOS", "bits", "1")
		c.Do("GETBIT", "bits", "12")
		c.Do("SETBIT", "bits", "12", "1")
		c.Do("EXEC")
		c.Do("GET", "bits")
	})

	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Do("INCR", "number")
		c.Do("INCRBY", "number", "12")
		c.Do("INCRBYFLOAT", "number", "12.2")
		c.Do("DECR", "number")
		c.Do("GET", "number")
		c.Do("DECRBY", "number", "2")
		c.Do("GET", "number")
	})

	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Do("HSET", "hash", "foo", "bar")
		c.Do("HDEL", "hash", "foo")
		c.Do("HEXISTS", "hash", "foo")
		c.Do("HSET", "hash", "foo", "bar22")
		c.Do("HSETNX", "hash", "foo", "bar22")
		c.Do("HGET", "hash", "foo")
		c.Do("HMGET", "hash", "foo", "baz")
		c.Do("HLEN", "hash")
		c.Do("HGETALL", "hash")
		c.Do("HKEYS", "hash")
		c.Do("HVALS", "hash")
	})

	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Do("SET", "key", "foo")
		c.Do("TYPE", "key")
		c.Do("EXPIRE", "key", "12")
		c.Do("TTL", "key")
		c.Do("PEXPIRE", "key", "12")
		c.Do("PTTL", "key")
		c.Do("PERSIST", "key")
		c.Do("DEL", "key")
		c.Do("TYPE", "key")
		c.Do("EXEC")
	})

	// BITOP OPs are checked after the transaction.
	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Do("BITOP", "BROKEN", "str", "")
		c.Do("EXEC")
	})

	// fail on invalid command
	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Error("wrong number", "GET")
		c.Error("Transaction discarded", "EXEC")
	})

	// fail on unknown command
	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Error("unknown command", "NOSUCH")
		c.Do("SET", "str", "nosuch")
		c.Error("Transaction discarded", "EXEC")
		c.Do("GET", "str")
	})

	// failed EXEC cleaned up the tx
	testRaw(t, func(c *client) {
		c.Do("MULTI")
		c.Error("wrong number", "GET")
		c.Error("Transaction discarded", "EXEC")
		c.Do("MULTI")
	})

	testRaw2(t, func(c1, c2 *client) {
		c1.Do("WATCH", "foo")
		c1.Do("MULTI")
		c2.Do("SET", "foo", "12")
		c2.Error("without", "EXEC") // nil
		c1.Do("EXEC")               // 0-length
	})

	testRESP3(t, func(c *client) {
		c.Do("WATCH", "foo")
		c.Do("SET", "foo", "bar")
		c.Do("MULTI")
		c.Do("GET", "foo")
		c.Do("EXEC")
	})
}

func TestTxWatchModified(t *testing.T) {
	skip(t)
	hash := [][]string{{"HSET", "k", "a", "1", "b", "2"}}
	zset := [][]string{{"ZADD", "k", "1", "a", "2", "b", "3", "c"}}
	stream := [][]string{{"XADD", "k", "1-0", "f", "v"}, {"XADD", "k", "2-0", "f", "v"}}
	set := [][]string{{"SADD", "k", "a", "b", "c"}}
	list := [][]string{{"RPUSH", "k", "a", "b", "c"}}
	hll := [][]string{{"PFADD", "k", "a"}}
	geo := [][]string{{"GEOADD", "k", "13.361389", "38.115556", "a"}}
	for _, tc := range []struct {
		setup [][]string
		cmd   []string
	}{
		{hash, []string{"HDEL", "k", "a"}},
		{hash, []string{"HDEL", "k", "nosuch"}},
		{hash, []string{"HEXPIRE", "k", "100", "FIELDS", "1", "a"}},
		{hash, []string{"HEXPIRE", "k", "0", "FIELDS", "1", "a"}},
		// Both setting a deadline and deleting fields must invalidate WATCH.
		{hash, []string{"HEXPIREAT", "k", "4000000000", "FIELDS", "1", "a"}},
		{hash, []string{"HEXPIREAT", "k", "0", "FIELDS", "1", "a"}},
		{append(hash, []string{"HEXPIRE", "k", "100", "FIELDS", "1", "a"}), []string{"HPERSIST", "k", "FIELDS", "1", "a"}},
		{hash, []string{"HPERSIST", "k", "FIELDS", "1", "a"}},
		{zset, []string{"ZREM", "k", "a"}},
		{zset, []string{"ZREM", "k", "nosuch"}},
		{zset, []string{"ZPOPMIN", "k"}},
		{zset, []string{"ZPOPMAX", "k"}},
		{zset, []string{"ZREMRANGEBYSCORE", "k", "1", "1"}},
		{zset, []string{"ZREMRANGEBYRANK", "k", "0", "0"}},
		{[][]string{{"ZADD", "k", "0", "a", "0", "b"}}, []string{"ZREMRANGEBYLEX", "k", "[a", "[a"}},
		{[][]string{{"SET", "k", "v"}}, []string{"GETEX", "k", "EX", "100"}},
		{[][]string{{"SET", "k", "v", "EX", "100"}}, []string{"GETEX", "k", "PERSIST"}},
		{[][]string{{"SET", "k", "v"}}, []string{"GETEX", "k", "PERSIST"}},
		{stream, []string{"XTRIM", "k", "MAXLEN", "1"}},
		{stream, []string{"XTRIM", "k", "MINID", "2-0"}},
		{stream, []string{"XTRIM", "k", "MAXLEN", "10"}},
		{set, []string{"SADD", "k", "z"}},
		{set, []string{"SADD", "k", "a"}},
		{set, []string{"SREM", "k", "a"}},
		{set, []string{"SREM", "k", "nosuch"}},
		{list, []string{"LREM", "k", "0", "b"}},
		{list, []string{"LREM", "k", "0", "nosuch"}},
		{list, []string{"LREM", "k", "-1", "nosuch"}},
		{zset, []string{"ZADD", "k", "9", "a"}},
		{zset, []string{"ZADD", "k", "1", "a"}},
		{zset, []string{"ZINCRBY", "k", "1", "a"}},
		{zset, []string{"ZINCRBY", "k", "0", "a"}},
		{stream, []string{"XDEL", "k", "1-0"}},
		{stream, []string{"XDEL", "k", "99-0"}},
		{hll, []string{"PFADD", "k", "b"}},
		{hll, []string{"PFADD", "k", "a"}},
		{geo, []string{"GEOADD", "k", "15.087269", "37.502669", "b"}},
		{geo, []string{"GEOADD", "k", "13.361389", "38.115556", "a"}},
	} {
		testRaw2(t, func(c1, c2 *client) {
			for _, args := range tc.setup {
				c1.Do(args[0], args[1:]...)
			}
			c1.Do("WATCH", "k")
			c2.Do(tc.cmd[0], tc.cmd[1:]...)
			c1.Do("MULTI")
			c1.Do("PING")
			c1.Do("EXEC")
		})
	}
}
