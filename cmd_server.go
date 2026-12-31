// Commands from https://redis.io/commands#server

package miniredis

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/alicebob/miniredis/v2/server"
	"github.com/alicebob/miniredis/v2/size"
)

func commandsServer(m *Miniredis) {
	m.srv.Register("CONFIG", m.cmdConfig)
	m.srv.Register("COMMAND", m.cmdCommand)
	m.srv.Register("DBSIZE", m.cmdDbsize, server.ReadOnlyOption())
	m.srv.Register("FLUSHALL", m.cmdFlushall)
	m.srv.Register("FLUSHDB", m.cmdFlushdb)
	m.srv.Register("INFO", m.cmdInfo)
	m.srv.Register("TIME", m.cmdTime)
	m.srv.Register("MEMORY", m.cmdMemory)
}

// CONFIG supports only the notify-keyspace-events setting and expired events.
func (m *Miniredis) cmdConfig(c *server.Peer, cmd string, args []string) {
	if !m.isValidCMD(c, cmd, args, atLeast(1)) {
		return
	}
	if getCtx(c).nested {
		c.WriteError(msgNotFromScripts(getCtx(c).nestedSHA))
		return
	}
	subcmd := strings.ToLower(args[0])
	switch subcmd {
	case "get", "set":
		want := 2
		if subcmd == "set" {
			want = 3
		}
		if len(args) != want {
			setDirty(c)
			c.WriteError(errWrongNumber("config|" + subcmd))
			return
		}
	default:
		setDirty(c)
		c.WriteError(fmt.Sprintf("ERR unknown subcommand '%s'. Try CONFIG HELP.", args[0]))
		return
	}

	withTx(m, c, func(c *server.Peer, ctx *connCtx) {
		if subcmd == "get" {
			name := args[1]
			matches := strings.ToLower(name) == "notify-keyspace-events"
			if strings.ContainsAny(name, "[*?") {
				pat := patternRE(strings.ToLower(name))
				matches = pat != nil && pat.MatchString("notify-keyspace-events")
				// Patterns return the canonical name; exact queries echo their spelling.
				name = "notify-keyspace-events"
			}
			if !matches {
				c.WriteMapLen(0)
				return
			}
			c.WriteMapLen(1)
			c.WriteBulk(name)
			c.WriteBulk(m.notifyFlags)
			return
		}
		if strings.ToLower(args[1]) != "notify-keyspace-events" {
			c.WriteError("ERR Unsupported CONFIG parameter: " + args[1])
			return
		}
		if strings.Trim(args[2], "KEx") != "" {
			c.WriteError("ERR miniredis supports only K, E and x notify-keyspace-events flags")
			return
		}
		// Redis returns flags in canonical order, with duplicates removed.
		m.notifyFlags = ""
		for _, flag := range []string{"x", "K", "E"} {
			if strings.Contains(args[2], flag) {
				m.notifyFlags += flag
			}
		}
		c.WriteOK()
	})
}

// MEMORY
func (m *Miniredis) cmdMemory(c *server.Peer, cmd string, args []string) {
	if !m.isValidCMD(c, cmd, args, atLeast(1)) {
		return
	}

	withTx(m, c, func(c *server.Peer, ctx *connCtx) {
		db := m.db(ctx.selectedDB)

		cmd, args := strings.ToLower(args[0]), args[1:]
		switch cmd {
		case "usage":
			if len(args) < 1 {
				setDirty(c)
				c.WriteError(errWrongNumber("memory|usage"))
				return
			}
			if len(args) > 1 {
				setDirty(c)
				c.WriteError(msgSyntaxError)
				return
			}

			var (
				value interface{}
				ok    bool
			)
			switch db.keys[args[0]] {
			case keyTypeString:
				value, ok = db.stringKeys[args[0]]
			case keyTypeSet:
				value, ok = db.setKeys[args[0]]
			case keyTypeHash:
				value, ok = db.hashKeys[args[0]]
			case keyTypeList:
				value, ok = db.listKeys[args[0]]
			case keyTypeHll:
				value, ok = db.hllKeys[args[0]]
			case keyTypeSortedSet:
				value, ok = db.sortedsetKeys[args[0]]
			case keyTypeStream:
				value, ok = db.streamKeys[args[0]]
			}
			if !ok {
				c.WriteNull()
				return
			}
			c.WriteInt(size.Of(value))
		default:
			c.WriteError(fmt.Sprintf(msgMemorySubcommand, strings.ToUpper(cmd)))
		}
	})
}

// DBSIZE
func (m *Miniredis) cmdDbsize(c *server.Peer, cmd string, args []string) {
	if !m.isValidCMD(c, cmd, args, exactly(0)) {
		return
	}

	withTx(m, c, func(c *server.Peer, ctx *connCtx) {
		db := m.db(ctx.selectedDB)

		c.WriteInt(len(db.keys))
	})
}

// FLUSHALL
func (m *Miniredis) cmdFlushall(c *server.Peer, cmd string, args []string) {
	if len(args) > 0 {
		switch strings.ToLower(args[0]) {
		case "async", "sync":
			args = args[1:]
		}
	}
	if len(args) > 0 {
		setDirty(c)
		c.WriteError(msgSyntaxError)
		return
	}
	if !m.handleAuth(c) {
		return
	}
	if m.checkPubsub(c, cmd) {
		return
	}

	withTx(m, c, func(c *server.Peer, ctx *connCtx) {
		m.flushAll()
		c.WriteOK()
	})
}

// FLUSHDB
func (m *Miniredis) cmdFlushdb(c *server.Peer, cmd string, args []string) {
	if len(args) > 0 {
		switch strings.ToLower(args[0]) {
		case "async", "sync":
			args = args[1:]
		}
	}
	if len(args) > 0 {
		setDirty(c)
		c.WriteError(msgSyntaxError)
		return
	}
	if !m.handleAuth(c) {
		return
	}
	if m.checkPubsub(c, cmd) {
		return
	}

	withTx(m, c, func(c *server.Peer, ctx *connCtx) {
		m.db(ctx.selectedDB).flush()
		c.WriteOK()
	})
}

// TIME
func (m *Miniredis) cmdTime(c *server.Peer, cmd string, args []string) {
	if !m.isValidCMD(c, cmd, args, exactly(0)) {
		return
	}

	withTx(m, c, func(c *server.Peer, ctx *connCtx) {
		now := m.effectiveNow()
		nanos := now.UnixNano()
		seconds := nanos / 1_000_000_000
		microseconds := (nanos / 1_000) % 1_000_000

		c.WriteLen(2)
		c.WriteBulk(strconv.FormatInt(seconds, 10))
		c.WriteBulk(strconv.FormatInt(microseconds, 10))
	})
}
