package miniredis

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/proto"
)

func TestExpiredNotifications(t *testing.T) {
	for _, tc := range []struct {
		flags    string
		channels []string
		messages []string
	}{
		{"", nil, nil},
		{"K", nil, nil},
		{"E", nil, nil},
		{"x", nil, nil},
		{"Kx", []string{"__keyspace@2__:session"}, []string{"expired"}},
		{"Ex", []string{"__keyevent@2__:expired"}, []string{"session"}},
		{"KEx", []string{"__keyspace@2__:session", "__keyevent@2__:expired"}, []string{"expired", "session"}},
	} {
		t.Run(tc.flags, func(t *testing.T) {
			s, subscriber := runWithClient(t)
			c, err := proto.Dial(s.Addr())
			ok(t, err)
			defer c.Close()
			mustOK(t, c, "CONFIG", "SET", "notify-keyspace-events", tc.flags)
			mustDo(t, subscriber, "PSUBSCRIBE", "__key*__:*", proto.Array(proto.String("psubscribe"), proto.String("__key*__:*"), proto.Int(1)))
			// The subscriber stays in DB 0; notification DBs describe the key.
			mustOK(t, c, "SELECT", "2")
			mustOK(t, c, "SET", "session", "value", "PX", "1000")
			s.FastForward(999 * time.Millisecond)
			must1(t, c, "EXISTS", "session")
			s.FastForward(time.Millisecond)
			for i, channel := range tc.channels {
				mustRead(t, subscriber, proto.Strings("pmessage", "__key*__:*", channel, tc.messages[i]))
			}
			must0(t, c, "EXISTS", "session")
			s.FastForward(time.Second)
			// A marker proves disabled notifications and repeat expiration are silent.
			s.Publish("__keyspace@0__:marker", "done")
			mustRead(t, subscriber, proto.Strings("pmessage", "__key*__:*", "__keyspace@0__:marker", "done"))
		})
	}
}

func TestExpiredNotificationsClockTTL(t *testing.T) {
	s, c := runWithClient(t)
	mustOK(t, c, "CONFIG", "SET", "notify-keyspace-events", "Ex")
	mustDo(t, c, "SUBSCRIBE", "__keyevent@0__:expired", proto.Array(proto.String("subscribe"), proto.String("__keyevent@0__:expired"), proto.Int(1)))
	now := time.Unix(1700000000, 0)
	s.SetTime(now)
	s.ClockTTL(true)
	ok(t, s.Set("direct", "value"))
	s.SetTTL("direct", time.Second)
	s.SetTime(now.Add(time.Second))
	equals(t, false, s.Exists("direct"))
	mustRead(t, c, proto.Strings("message", "__keyevent@0__:expired", "direct"))
}

func TestExpiredNotificationsIgnoreDeletes(t *testing.T) {
	s, subscriber := runWithClient(t)
	c, err := proto.Dial(s.Addr())
	ok(t, err)
	defer c.Close()
	mustOK(t, c, "CONFIG", "SET", "notify-keyspace-events", "KEx")
	mustDo(t, subscriber, "PSUBSCRIBE", "__key*__:*", proto.Array(proto.String("psubscribe"), proto.String("__key*__:*"), proto.Int(1)))
	for _, command := range [][]string{
		{"EXPIRE", "key", "0"},
		{"PEXPIRE", "key", "-1"},
		{"EXPIREAT", "key", "1"},
		{"PEXPIREAT", "key", "1"},
		{"DEL", "key"},
	} {
		mustOK(t, c, "SET", "key", "value")
		must1(t, c, command...)
	}
	mustOK(t, c, "SET", "persistent", "value")
	mustOK(t, c, "SET", "overwritten", "value", "PX", "1")
	mustOK(t, c, "SET", "overwritten", "new")
	mustOK(t, c, "SET", "persisted", "value", "PX", "1")
	must1(t, c, "PERSIST", "persisted")
	must1(t, c, "HSET", "hash", "field", "value")
	mustDo(t, c, "HEXPIRE", "hash", "1", "FIELDS", "1", "field", proto.Array(proto.Int(1)))
	s.SetTTL("missing", time.Second)
	s.FastForward(time.Second)
	s.Publish("__keyspace@0__:marker", "done")
	mustRead(t, subscriber, proto.Strings("pmessage", "__key*__:*", "__keyspace@0__:marker", "done"))
}

func TestExpiredNotificationsLifecycle(t *testing.T) {
	s, c := runWithClient(t)
	mustOK(t, c, "CONFIG", "SET", "notify-keyspace-events", "Ex")
	ok(t, s.Set("direct", "value"))
	s.SetTTL("direct", time.Second)
	// Closing a server removes old subscribers but retains its configuration.
	s.Close()
	ok(t, s.Restart())
	c, err := proto.Dial(s.Addr())
	ok(t, err)
	defer c.Close()
	mustDo(t, c, "CONFIG", "GET", "notify-keyspace-events", proto.Strings("notify-keyspace-events", "xE"))
	mustDo(t, c, "SUBSCRIBE", "__keyevent@0__:expired", proto.Array(proto.String("subscribe"), proto.String("__keyevent@0__:expired"), proto.Int(1)))
	s.FastForward(time.Second)
	mustRead(t, c, proto.Strings("message", "__keyevent@0__:expired", "direct"))
	mustDo(t, c, "UNSUBSCRIBE", proto.Array(proto.String("unsubscribe"), proto.String("__keyevent@0__:expired"), proto.Int(0)))
	mustOK(t, c, "CONFIG", "SET", "notify-keyspace-events", "")
	mustDo(t, c, "SUBSCRIBE", "__keyevent@0__:expired", proto.Array(proto.String("subscribe"), proto.String("__keyevent@0__:expired"), proto.Int(1)))
	ok(t, s.Set("disabled", "value"))
	s.SetTTL("disabled", time.Second)
	s.FastForward(time.Second)
	s.Publish("__keyevent@0__:expired", "marker")
	mustRead(t, c, proto.Strings("message", "__keyevent@0__:expired", "marker"))
}

func TestNotifyKeyspaceConfig(t *testing.T) {
	_, c := runWithClient(t)
	mustDo(t, c, "CONFIG", "GET", "notify-keyspace-events", proto.Strings("notify-keyspace-events", ""))
	mustOK(t, c, "config", "set", "notify-keyspace-events", "xEEK")
	mustDo(t, c, "config", "get", "notify-keyspace-events", proto.Strings("notify-keyspace-events", "xKE"))
	mustContain(t, c, "CONFIG", "SET", "notify-keyspace-events", "A", "only K, E and x")
	mustDo(t, c, "CONFIG", "GET", "notify-keyspace-events", proto.Strings("notify-keyspace-events", "xKE"))
	mustOK(t, c, "CONFIG", "SET", "notify-keyspace-events", "")
	mustDo(t, c, "CONFIG", "GET", "notify-keyspace-events", proto.Strings("notify-keyspace-events", ""))
	mustContain(t, c, "CONFIG", "SET", "other-option", "value", "Unsupported CONFIG parameter")
	mustDo(t, c, "CONFIG", "GET", "other-option", proto.Array())
	mustContain(t, c, "CONFIG", "SET", "notify-keyspace-events", "wrong number")
	mustContain(t, c, "CONFIG", "GET", "wrong number")
	mustContain(t, c, "CONFIG", "RESETSTAT", "unknown subcommand")
}

func TestNotifyKeyspaceConfigPatterns(t *testing.T) {
	_, c := runWithClient(t)
	mustOK(t, c, "CONFIG", "SET", "NOTIFY-KEYSPACE-EVENTS", "KEx")
	for _, tc := range []struct {
		query string
		name  string
	}{
		{"notify-keyspace-events", "notify-keyspace-events"},
		{"NOTIFY-KEYSPACE-EVENTS", "NOTIFY-KEYSPACE-EVENTS"},
		{"NoTiFy-KeYsPaCe-EvEnTs", "NoTiFy-KeYsPaCe-EvEnTs"},
		{"notify-*", "notify-keyspace-events"},
		{"NoTiFy-*", "notify-keyspace-events"},
		{"[N]OTIFY-*", "notify-keyspace-events"},
		{"*", "notify-keyspace-events"},
		{"NoTiFy-missing*", ""},
		{`notify-\keyspace-events`, ""},
	} {
		t.Run(tc.query, func(t *testing.T) {
			want := proto.Array()
			if tc.name != "" {
				want = proto.Strings(tc.name, "xKE")
			}
			mustDo(t, c, "CONFIG", "GET", tc.query, want)
		})
	}
}
