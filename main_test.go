package main

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"
)

func TestReset(t *testing.T) {
	a := InterfaceSample{TimestampMono: 1, Counters: InterfaceCounters{RXBytes: 100}}
	b := InterfaceSample{TimestampMono: 2}
	if !calculateRates(&a, b).CounterReset {
		t.Fatal("reset missed")
	}
}
func TestZeroBaseline(t *testing.T) {
	e := newAnomalyEngine(defaultPolicy())
	v := e.classifyDeviation("eth0", InterfaceSample{}, "rx_bps", 1, BaselineSnapshot{Samples: 6}, "spike")
	if v == nil || v.Ratio != nil {
		t.Fatal(v)
	}
	if _, err := json.Marshal(v); err != nil {
		t.Fatal(err)
	}
}
func TestCooldown(t *testing.T) {
	e := newAnomalyEngine(defaultPolicy())
	s := InterfaceSample{}
	b := BaselineSnapshot{Samples: 6, Mean: 10}
	if e.classifyDeviation("eth0", s, "rx_bps", 30, b, "spike") == nil {
		t.Fatal("warning")
	}
	if e.classifyDeviation("eth0", s, "rx_bps", 60, b, "spike") == nil {
		t.Fatal("escalation")
	}
	e.detected = false
	if e.classifyDeviation("eth0", s, "rx_bps", 60, b, "spike") != nil || !e.detected {
		t.Fatal("cooldown")
	}
}
func TestHealth(t *testing.T) {
	c := defaultConfig()
	m := newMonitorState(c)
	a := &API{state: m, cfg: c}
	w := httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest("GET", "/health", nil))
	if w.Code != 503 {
		t.Fatal(w.Code)
	}
	v := monoNow()
	m.LastTickMono = &v
	w = httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest("GET", "/health", nil))
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
}
func TestClock(t *testing.T) {
	a := monoNow()
	time.Sleep(time.Millisecond)
	if monoNow() <= a {
		t.Fatal("clock")
	}
}
