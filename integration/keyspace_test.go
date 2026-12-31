package main

import (
	"testing"
	"time"
)

func TestExpiredNotifications(t *testing.T) {
	skip(t)
	for _, flags := range []string{"Kx", "Ex", "KEx"} {
		t.Run(flags, func(t *testing.T) {
			testRaw2(t, func(sub, c *client) {
				c.Do("CONFIG", "SET", "notify-keyspace-events", flags)
				c.Do("CONFIG", "GET", "notify-keyspace-events")
				c.Do("CONFIG", "GET", "notify-*")
				c.Do("CONFIG", "GET", "NOTIFY-KEYSPACE-EVENTS")
				c.Do("CONFIG", "GET", "NoTiFy-*")
				sub.Do("PSUBSCRIBE", "__key*__:*")
				c.Do("SELECT", "2")
				c.Do("SET", "session", "value", "PX", "1")
				time.Sleep(10 * time.Millisecond)
				// Accessing the key forces Redis to expire it if its background
				// expiration loop has not done so yet.
				if _, err := c.real.Do("GET", "session"); err != nil {
					t.Fatal(err)
				}
				c.miniredis.FastForward(time.Millisecond)
				sub.Receive()
				if flags == "KEx" {
					sub.Receive()
				}
				c.Do("EXISTS", "session")
				// Immediate expiration is a del event, not an expired event.
				c.Do("SET", "session", "value")
				c.Do("EXPIRE", "session", "0")
				c.Do("PUBLISH", "__keyspace@0__:marker", "done")
				sub.Receive()
			})
		})
	}
	t.Run("RESP3", func(t *testing.T) {
		testRESP3Pair(t, func(sub, c *client) {
			c.Do("CONFIG", "SET", "notify-keyspace-events", "Ex")
			c.Do("CONFIG", "GET", "notify-keyspace-events")
			c.Do("CONFIG", "GET", "NOTIFY-KEYSPACE-EVENTS")
			c.Do("CONFIG", "GET", "NoTiFy-KeYsPaCe-EvEnTs")
			c.Do("CONFIG", "GET", "NoTiFy-*")
			c.Do("CONFIG", "GET", "[N]OTIFY-*")
			c.Do("CONFIG", "GET", "NoTiFy-missing*")
			c.Do("CONFIG", "GET", `notify-\keyspace-events`)
			sub.Do("SUBSCRIBE", "__keyevent@0__:expired")
			c.Do("SET", "session", "value", "PX", "1")
			time.Sleep(10 * time.Millisecond)
			if _, err := c.real.Do("GET", "session"); err != nil {
				t.Fatal(err)
			}
			c.miniredis.FastForward(time.Millisecond)
			sub.Receive()
		})
	})
}
