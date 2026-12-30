package miniredis

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/alicebob/miniredis/v2/proto"
)

// Test CLUSTER *.
func TestCluster(t *testing.T) {
	s, c := runWithClient(t)

	t.Run("slots", func(t *testing.T) {
		port, err := strconv.Atoi(s.Port())
		ok(t, err)
		mustDo(t, c,
			"CLUSTER", "SLOTS",
			proto.Array(
				proto.Array(
					proto.Int(0),
					proto.Int(16383),
					proto.Array(
						proto.String(s.Host()),
						proto.Int(port),
						proto.String("09dbe9720cda62f7865eabc5fd8857c5d2678366"),
					),
				),
			),
		)
	})

	t.Run("nodes", func(t *testing.T) {
		mustDo(t, c,
			"CLUSTER", "NODES",
			proto.String(fmt.Sprintf("e7d1eecce10fd6bb5eb35b9f99a514335d9ba9ca %s:%s@%s myself,master - 0 0 1 connected 0-16383", s.Host(), s.Port(), s.Port())),
		)
	})

	t.Run("shards", func(t *testing.T) {
		mustDo(t, c,
			"CLUSTER", "SHARDS",
			proto.Array(
				proto.Array(
					proto.String("slots"), proto.Array(
						proto.Int(0),
						proto.Int(16383),
					),
					proto.String("nodes"), proto.Array(
						proto.Array(
							proto.String("id"),
							proto.String("13f84e686106847b76671957dd348fde540a77bb"),

							proto.String("ip"),
							proto.String(s.srv.Addr().IP.String()),

							proto.String("port"),
							proto.Int(s.srv.Addr().Port),

							proto.String("role"),
							proto.String("master"),

							proto.String("replication-offset"),
							proto.Int(0),

							proto.String("health"),
							proto.String("online"),
						),
					),
				),
			),
		)
	})

	t.Run("keyslot", func(t *testing.T) {
		for key, slot := range map[string]int{
			"foo":                  12182,
			"123456789":            12739,
			"{test_key}":           15118,
			"test_key":             15118,
			"{user1000}.followers": 3443,
			"{user1000}.following": 3443,
			"{}":                   15257, // empty hash tag: hash the whole key
			"{a}{b}":               15495, // first hash tag wins
			"":                     0,
		} {
			mustDo(t, c,
				"CLUSTER", "keyslot", key,
				proto.Int(slot),
			)
		}
		mustDo(t, c,
			"CLUSTER", "keyslot",
			proto.Error("ERR wrong number of arguments for 'cluster|keyslot' command"),
		)
		mustDo(t, c,
			"CLUSTER", "keyslot", "a", "b",
			proto.Error("ERR wrong number of arguments for 'cluster|keyslot' command"),
		)
	})
}
