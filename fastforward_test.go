package miniredis

import (
	"strconv"
	"testing"
	"time"
)

func TestFastForwardKeyAndFieldTTLs(t *testing.T) {
	m := NewMiniRedis()
	if err := m.Set("persistent", "value"); err != nil {
		t.Fatal(err)
	}
	// SetTTL also supports keys that have not been created yet. Their
	// relative TTL historically starts counting once the key exists.
	m.SetTTL("future", 20*time.Second)
	m.HSet("expired-key", "field", "value")
	m.SetTTL("expired-key", 5*time.Second)
	if !m.HExpire("expired-key", "field", 30*time.Second) {
		t.Fatal("could not expire field")
	}
	m.HSet("field-only", "last", "value")
	if !m.HExpire("field-only", "last", 10*time.Second) {
		t.Fatal("could not expire field")
	}
	m.HSet("mixed", "expiring", "value", "retained", "value")
	m.SetTTL("mixed", 60*time.Second)
	if !m.HExpire("mixed", "expiring", 5*time.Second) {
		t.Fatal("could not expire field")
	}

	m.FastForward(10 * time.Second)

	equals(t, true, m.Exists("persistent"))
	equals(t, false, m.Exists("future"))
	equals(t, 20*time.Second, m.TTL("future"))
	equals(t, false, m.Exists("expired-key"))
	equals(t, false, m.Exists("field-only"))
	equals(t, "", m.HGet("mixed", "expiring"))
	equals(t, "value", m.HGet("mixed", "retained"))
	equals(t, 50*time.Second, m.TTL("mixed"))
}

func BenchmarkFastForward(b *testing.B) {
	for _, workload := range []struct {
		name    string
		ttlKeys int
	}{
		{"sparse", 10},
		{"dense", 10000},
	} {
		b.Run(workload.name, func(b *testing.B) {
			m := NewMiniRedis()
			for i := 0; i < 10000; i++ {
				key := strconv.Itoa(i)
				if err := m.Set(key, "value"); err != nil {
					b.Fatal(err)
				}
				if i < workload.ttlKeys {
					m.SetTTL(key, time.Hour)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m.FastForward(time.Nanosecond)
			}
		})
	}
}
