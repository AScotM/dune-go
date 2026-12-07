package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	AppName    = "dune-go"
	AppVersion = "1.0.0"
)

type InterfaceCounters struct {
	RXBytes   uint64 `json:"rx_bytes"`
	TXBytes   uint64 `json:"tx_bytes"`
	RXPackets uint64 `json:"rx_packets"`
	TXPackets uint64 `json:"tx_packets"`
	RXErrs    uint64 `json:"rx_errs"`
	TXErrs    uint64 `json:"tx_errs"`
	RXDrop    uint64 `json:"rx_drop"`
	TXDrop    uint64 `json:"tx_drop"`
}

type InterfaceIdentity struct {
	Name      string   `json:"name"`
	Index     *int     `json:"ifindex,omitempty"`
	OperState string   `json:"operstate"`
	Carrier   *int     `json:"carrier,omitempty"`
	MTU       *int     `json:"mtu,omitempty"`
	Speed     *int     `json:"speed,omitempty"`
	Duplex    *string  `json:"duplex,omitempty"`
	MAC       *string  `json:"mac,omitempty"`
	IPv4      *string  `json:"ipv4,omitempty"`
	IPv6      []string `json:"ipv6"`
}

type InterfaceSample struct {
	TimestampWall float64           `json:"timestamp_wall"`
	TimestampMono float64           `json:"timestamp_mono"`
	Identity      InterfaceIdentity `json:"identity"`
	Counters      InterfaceCounters `json:"counters"`
}

type InterfaceRates struct {
	RXBps        float64 `json:"rx_bps"`
	TXBps        float64 `json:"tx_bps"`
	RXPps        float64 `json:"rx_pps"`
	TXPps        float64 `json:"tx_pps"`
	RXErrsPs     float64 `json:"rx_errs_ps"`
	TXErrsPs     float64 `json:"tx_errs_ps"`
	RXDropPs     float64 `json:"rx_drop_ps"`
	TXDropPs     float64 `json:"tx_drop_ps"`
	Elapsed      float64 `json:"elapsed"`
	CounterReset bool    `json:"counter_reset"`
}

type RollingStats struct {
	Count   int     `json:"count"`
	Mean    float64 `json:"mean"`
	M2      float64 `json:"-"`
	Minimum float64 `json:"minimum"`
	Maximum float64 `json:"maximum"`
}

func (r *RollingStats) Push(value float64) {
	if r.Count == 0 {
		r.Count = 1
		r.Mean = value
		r.M2 = 0
		r.Minimum = value
		r.Maximum = value
		return
	}
	r.Count++
	delta := value - r.Mean
	r.Mean += delta / float64(r.Count)
	delta2 := value - r.Mean
	r.M2 += delta * delta2
	if value < r.Minimum {
		r.Minimum = value
	}
	if value > r.Maximum {
		r.Maximum = value
	}
}

func (r RollingStats) Variance() float64 {
	if r.Count < 2 {
		return 0
	}
	return r.M2 / float64(r.Count-1)
}

func (r RollingStats) Stdev() float64 {
	return math.Sqrt(r.Variance())
}

type BaselineSnapshot struct {
	Samples int     `json:"samples"`
	Mean    float64 `json:"mean"`
	Stdev   float64 `json:"stdev"`
	Minimum float64 `json:"minimum"`
	Maximum float64 `json:"maximum"`
}

type InterfaceBaseline struct {
	RXBps    RollingStats `json:"rx_bps"`
	TXBps    RollingStats `json:"tx_bps"`
	RXPps    RollingStats `json:"rx_pps"`
	TXPps    RollingStats `json:"tx_pps"`
	RXErrsPs RollingStats `json:"rx_errs_ps"`
	TXErrsPs RollingStats `json:"tx_errs_ps"`
	RXDropPs RollingStats `json:"rx_drop_ps"`
	TXDropPs RollingStats `json:"tx_drop_ps"`
}

func (b *InterfaceBaseline) Push(r InterfaceRates) {
	b.RXBps.Push(r.RXBps)
	b.TXBps.Push(r.TXBps)
	b.RXPps.Push(r.RXPps)
	b.TXPps.Push(r.TXPps)
	b.RXErrsPs.Push(r.RXErrsPs)
	b.TXErrsPs.Push(r.TXErrsPs)
	b.RXDropPs.Push(r.RXDropPs)
	b.TXDropPs.Push(r.TXDropPs)
}

func baselineSnapshot(r RollingStats) BaselineSnapshot {
	return BaselineSnapshot{
		Samples: r.Count,
		Mean:    r.Mean,
		Stdev:   r.Stdev(),
		Minimum: r.Minimum,
		Maximum: r.Maximum,
	}
}

func (b InterfaceBaseline) Snapshots() map[string]BaselineSnapshot {
	return map[string]BaselineSnapshot{
		"rx_bps":     baselineSnapshot(b.RXBps),
		"tx_bps":     baselineSnapshot(b.TXBps),
		"rx_pps":     baselineSnapshot(b.RXPps),
		"tx_pps":     baselineSnapshot(b.TXPps),
		"rx_errs_ps": baselineSnapshot(b.RXErrsPs),
		"tx_errs_ps": baselineSnapshot(b.TXErrsPs),
		"rx_drop_ps": baselineSnapshot(b.RXDropPs),
		"tx_drop_ps": baselineSnapshot(b.TXDropPs),
	}
}

type AnomalyEvent struct {
	EventID      uint64   `json:"event_id"`
	TSWall       float64  `json:"ts_wall"`
	TSMono       float64  `json:"ts_mono"`
	Iface        string   `json:"iface"`
	Severity     string   `json:"severity"`
	Category     string   `json:"category"`
	Metric       string   `json:"metric"`
	Message      string   `json:"message"`
	Value        float64  `json:"value"`
	BaselineMean float64  `json:"baseline_mean"`
	BaselineStdv float64  `json:"baseline_stdev"`
	ZScore       float64  `json:"zscore"`
	Ratio        *float64 `json:"ratio"`
	Tags         []string `json:"tags"`
}

type InterfaceState struct {
	Latest          *InterfaceSample     `json:"latest,omitempty"`
	Previous        *InterfaceSample     `json:"previous,omitempty"`
	LatestRates     *InterfaceRates      `json:"rates,omitempty"`
	Baseline        InterfaceBaseline    `json:"baseline"`
	Events          []AnomalyEvent       `json:"events"`
	RecentRates     []map[string]float64 `json:"recent_rates"`
	LastStateChange *float64             `json:"last_state_change,omitempty"`
	FlapCount       int                  `json:"flap_count"`
	FlapTimes       []float64            `json:"-"`
	BaselineHistory []InterfaceRates     `json:"-"`
}

type ThresholdPolicy struct {
	MinBaselineSamples int     `json:"min_baseline_samples"`
	SpikeRatioWarn     float64 `json:"spike_ratio_warn"`
	SpikeRatioCrit     float64 `json:"spike_ratio_crit"`
	DropRatioWarn      float64 `json:"drop_ratio_warn"`
	DropRatioCrit      float64 `json:"drop_ratio_crit"`
	ZScoreWarn         float64 `json:"zscore_warn"`
	ZScoreCrit         float64 `json:"zscore_crit"`
	ErrorRateWarn      float64 `json:"error_rate_warn"`
	ErrorRateCrit      float64 `json:"error_rate_crit"`
	DropRateWarn       float64 `json:"drop_rate_warn"`
	DropRateCrit       float64 `json:"drop_rate_crit"`
	FlapWindowSeconds  float64 `json:"flap_window_seconds"`
	FlapWarnCount      int     `json:"flap_warn_count"`
	FlapCritCount      int     `json:"flap_crit_count"`
	CooldownSeconds    float64 `json:"cooldown_seconds"`
}

type MonitorConfig struct {
	Interval        float64         `json:"interval"`
	Include         []string        `json:"include"`
	ExcludeLoopback bool            `json:"exclude_loopback"`
	EventHistory    int             `json:"event_history"`
	RateHistory     int             `json:"rate_history"`
	BaselineWindow  int             `json:"baseline_window"`
	Policy          ThresholdPolicy `json:"policy"`
}

func defaultPolicy() ThresholdPolicy {
	return ThresholdPolicy{
		MinBaselineSamples: 6,
		SpikeRatioWarn:     2.5,
		SpikeRatioCrit:     5.0,
		DropRatioWarn:      0.20,
		DropRatioCrit:      0.05,
		ZScoreWarn:         2.5,
		ZScoreCrit:         4.0,
		ErrorRateWarn:      0.10,
		ErrorRateCrit:      1.00,
		DropRateWarn:       0.10,
		DropRateCrit:       1.00,
		FlapWindowSeconds:  30.0,
		FlapWarnCount:      2,
		FlapCritCount:      4,
		CooldownSeconds:    10.0,
	}
}

func defaultConfig() MonitorConfig {
	return MonitorConfig{
		Interval:        2.0,
		Include:         nil,
		ExcludeLoopback: false,
		EventHistory:    1024,
		RateHistory:     256,
		BaselineWindow:  256,
		Policy:          defaultPolicy(),
	}
}

func readText(path string) *string {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	s := strings.TrimSpace(string(data))
	return &s
}

func readInt(path string) *int {
	s := readText(path)
	if s == nil {
		return nil
	}
	v, err := strconv.Atoi(*s)
	if err != nil {
		return nil
	}
	return &v
}

type LinuxNetReader struct{}

func (r *LinuxNetReader) ListInterfaces() ([]string, error) {
	entries, err := os.ReadDir("/sys/class/net")
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	return names, nil
}

func (r *LinuxNetReader) ParseProcNetDev() (map[string]InterfaceCounters, error) {
	f, err := os.Open("/proc/net/dev")
	if err != nil {
		return nil, err
	}
	defer f.Close()

	result := make(map[string]InterfaceCounters)
	scanner := bufio.NewScanner(f)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		if lineNo <= 2 {
			continue
		}
		line := scanner.Text()
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		iface := strings.TrimSpace(parts[0])
		fields := strings.Fields(parts[1])
		if len(fields) < 16 {
			continue
		}
		valid := true
		parse := func(s string) uint64 {
			v, err := strconv.ParseUint(s, 10, 64)
			if err != nil {
				valid = false
			}
			return v
		}
		result[iface] = InterfaceCounters{
			RXBytes:   parse(fields[0]),
			RXPackets: parse(fields[1]),
			RXErrs:    parse(fields[2]),
			RXDrop:    parse(fields[3]),
			TXBytes:   parse(fields[8]),
			TXPackets: parse(fields[9]),
			TXErrs:    parse(fields[10]),
			TXDrop:    parse(fields[11]),
		}
		if !valid {
			delete(result, iface)
		}
	}
	return result, scanner.Err()
}

func (r *LinuxNetReader) GetIPv6Map() map[string][]string {
	result := map[string][]string{}
	f, err := os.Open("/proc/net/if_inet6")
	if err != nil {
		return result
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 6 {
			continue
		}
		raw, err := hex.DecodeString(fields[0])
		if err != nil || len(raw) != 16 {
			continue
		}
		ip := net.IP(raw)
		iface := fields[5]
		result[iface] = append(result[iface], ip.String())
	}
	return result
}

func (r *LinuxNetReader) GetIPv4(iface string) *string {
	netIf, err := net.InterfaceByName(iface)
	if err != nil {
		return nil
	}
	addrs, err := netIf.Addrs()
	if err != nil {
		return nil
	}
	for _, addr := range addrs {
		ip, _, err := net.ParseCIDR(addr.String())
		if err != nil {
			continue
		}
		if ip4 := ip.To4(); ip4 != nil {
			s := ip4.String()
			return &s
		}
	}
	return nil
}

func (r *LinuxNetReader) GetIdentity(iface string, ipv6Map map[string][]string) InterfaceIdentity {
	base := filepath.Join("/sys/class/net", iface)
	operState := "unknown"
	if s := readText(filepath.Join(base, "operstate")); s != nil {
		operState = *s
	}
	ipv6 := ipv6Map[iface]
	if ipv6 == nil {
		ipv6 = []string{}
	}
	return InterfaceIdentity{
		Name:      iface,
		Index:     readInt(filepath.Join(base, "ifindex")),
		OperState: operState,
		Carrier:   readInt(filepath.Join(base, "carrier")),
		MTU:       readInt(filepath.Join(base, "mtu")),
		Speed:     readInt(filepath.Join(base, "speed")),
		Duplex:    readText(filepath.Join(base, "duplex")),
		MAC:       readText(filepath.Join(base, "address")),
		IPv4:      r.GetIPv4(iface),
		IPv6:      ipv6,
	}
}

func wallNow() float64 {
	return float64(time.Now().UnixNano()) / 1e9
}

var monotonicOrigin = time.Now()

func monoNow() float64 { return time.Since(monotonicOrigin).Seconds() }

func (r *LinuxNetReader) Collect(selected []string) (map[string]InterfaceSample, error) {
	nowWall := wallNow()
	nowMono := monoNow()

	counters, err := r.ParseProcNetDev()
	if err != nil {
		return nil, err
	}

	ipv6Map := r.GetIPv6Map()

	var names []string
	if selected != nil {
		names = selected
	} else {
		names, err = r.ListInterfaces()
		if err != nil {
			return nil, err
		}
	}

	result := make(map[string]InterfaceSample, len(names))
	for _, iface := range names {
		counter, ok := counters[iface]
		if !ok {
			continue
		}
		result[iface] = InterfaceSample{
			TimestampWall: nowWall,
			TimestampMono: nowMono,
			Identity:      r.GetIdentity(iface, ipv6Map),
			Counters:      counter,
		}
	}
	return result, nil
}

func safeDelta(a, b uint64) uint64 {
	if b >= a {
		return b - a
	}
	return 0
}

func calculateRates(prev *InterfaceSample, curr InterfaceSample) InterfaceRates {
	if prev == nil {
		return InterfaceRates{}
	}
	elapsed := curr.TimestampMono - prev.TimestampMono
	if elapsed <= 0 {
		return InterfaceRates{}
	}
	a, b := prev.Counters, curr.Counters
	if a.RXBytes > b.RXBytes || a.TXBytes > b.TXBytes || a.RXPackets > b.RXPackets || a.TXPackets > b.TXPackets || a.RXErrs > b.RXErrs || a.TXErrs > b.TXErrs || a.RXDrop > b.RXDrop || a.TXDrop > b.TXDrop || (prev.Identity.Index != nil && curr.Identity.Index != nil && *prev.Identity.Index != *curr.Identity.Index) {
		return InterfaceRates{Elapsed: elapsed, CounterReset: true}
	}
	return InterfaceRates{
		RXBps:    float64(safeDelta(prev.Counters.RXBytes, curr.Counters.RXBytes)) / elapsed,
		TXBps:    float64(safeDelta(prev.Counters.TXBytes, curr.Counters.TXBytes)) / elapsed,
		RXPps:    float64(safeDelta(prev.Counters.RXPackets, curr.Counters.RXPackets)) / elapsed,
		TXPps:    float64(safeDelta(prev.Counters.TXPackets, curr.Counters.TXPackets)) / elapsed,
		RXErrsPs: float64(safeDelta(prev.Counters.RXErrs, curr.Counters.RXErrs)) / elapsed,
		TXErrsPs: float64(safeDelta(prev.Counters.TXErrs, curr.Counters.TXErrs)) / elapsed,
		RXDropPs: float64(safeDelta(prev.Counters.RXDrop, curr.Counters.RXDrop)) / elapsed,
		TXDropPs: float64(safeDelta(prev.Counters.TXDrop, curr.Counters.TXDrop)) / elapsed,
		Elapsed:  elapsed,
	}
}

type AnomalyEngine struct {
	policy         ThresholdPolicy
	eventID        uint64
	lastEventTimes map[string]float64
	lastSeverity   map[string]string
	detected       bool
}

func newAnomalyEngine(policy ThresholdPolicy) *AnomalyEngine {
	return &AnomalyEngine{
		policy:         policy,
		lastEventTimes: map[string]float64{},
		lastSeverity:   map[string]string{},
	}
}

func (e *AnomalyEngine) nextEventID() uint64 {
	return atomic.AddUint64(&e.eventID, 1)
}

func (e *AnomalyEngine) maybeEmit(
	iface, category, metric, severity, message string,
	tsWall, tsMono, value, mean, stdev, zscore, ratio float64,
	tags []string,
) *AnomalyEvent {
	e.detected = true
	key := iface + "|" + category + "|" + metric
	if last, ok := e.lastEventTimes[key]; ok {
		if tsMono-last < e.policy.CooldownSeconds && !(severity == "critical" && e.lastSeverity[key] != "critical") {
			return nil
		}
	}
	e.lastEventTimes[key] = tsMono
	e.lastSeverity[key] = severity
	var ratioPtr *float64
	if !math.IsInf(ratio, 0) && !math.IsNaN(ratio) {
		ratioPtr = &ratio
	}
	return &AnomalyEvent{
		EventID:      e.nextEventID(),
		TSWall:       tsWall,
		TSMono:       tsMono,
		Iface:        iface,
		Severity:     severity,
		Category:     category,
		Metric:       metric,
		Message:      message,
		Value:        value,
		BaselineMean: mean,
		BaselineStdv: stdev,
		ZScore:       zscore,
		Ratio:        ratioPtr,
		Tags:         append([]string(nil), tags...),
	}
}

func (e *AnomalyEngine) classifyDeviation(
	iface string,
	current InterfaceSample,
	metric string,
	value float64,
	baseline BaselineSnapshot,
	kind string,
) *AnomalyEvent {
	if baseline.Samples < e.policy.MinBaselineSamples {
		return nil
	}

	mean := baseline.Mean
	stdev := baseline.Stdev

	ratio := 1.0
	if mean > 0 {
		ratio = value / mean
	} else if value > 0 {
		ratio = math.Inf(1)
	}

	zscore := 0.0
	if stdev > 0 {
		zscore = (value - mean) / stdev
	}

	if kind == "spike" {
		if ratio >= e.policy.SpikeRatioCrit || zscore >= e.policy.ZScoreCrit {
			return e.maybeEmit(iface, "spike", metric, "critical", metric+" spike detected on "+iface, current.TimestampWall, current.TimestampMono, value, mean, stdev, zscore, ratio, []string{kind})
		}
		if ratio >= e.policy.SpikeRatioWarn || zscore >= e.policy.ZScoreWarn {
			return e.maybeEmit(iface, "spike", metric, "warning", metric+" elevated above baseline on "+iface, current.TimestampWall, current.TimestampMono, value, mean, stdev, zscore, ratio, []string{kind})
		}
	}

	if kind == "drop" {
		if mean <= 0 {
			return nil
		}
		if ratio <= e.policy.DropRatioCrit {
			return e.maybeEmit(iface, "drop", metric, "critical", metric+" dropped sharply on "+iface, current.TimestampWall, current.TimestampMono, value, mean, stdev, zscore, ratio, []string{kind})
		}
		if ratio <= e.policy.DropRatioWarn {
			return e.maybeEmit(iface, "drop", metric, "warning", metric+" below baseline on "+iface, current.TimestampWall, current.TimestampMono, value, mean, stdev, zscore, ratio, []string{kind})
		}
	}

	return nil
}

func (e *AnomalyEngine) classifyRateGuard(
	iface string,
	current InterfaceSample,
	category, metric string,
	value, warn, crit float64,
) *AnomalyEvent {
	if value >= crit {
		return e.maybeEmit(iface, category, metric, "critical", metric+" high on "+iface, current.TimestampWall, current.TimestampMono, value, 0, 0, 0, 0, []string{category})
	}
	if value >= warn {
		return e.maybeEmit(iface, category, metric, "warning", metric+" increased on "+iface, current.TimestampWall, current.TimestampMono, value, 0, 0, 0, 0, []string{category})
	}
	return nil
}

func (e *AnomalyEngine) classifyFlap(iface string, current InterfaceSample, flapCount int) *AnomalyEvent {
	if flapCount >= e.policy.FlapCritCount {
		return e.maybeEmit(iface, "flap", "operstate", "critical", "interface state flapping on "+iface, current.TimestampWall, current.TimestampMono, float64(flapCount), 0, 0, 0, 0, []string{"flap"})
	}
	if flapCount >= e.policy.FlapWarnCount {
		return e.maybeEmit(iface, "flap", "operstate", "warning", "interface state instability on "+iface, current.TimestampWall, current.TimestampMono, float64(flapCount), 0, 0, 0, 0, []string{"flap"})
	}
	return nil
}

func (e *AnomalyEngine) evaluate(iface string, current InterfaceSample, rates InterfaceRates, state *InterfaceState) []AnomalyEvent {
	e.detected = false
	var events []AnomalyEvent
	bs := state.Baseline.Snapshots()

	for _, metric := range []struct {
		Name  string
		Value float64
	}{
		{"rx_bps", rates.RXBps},
		{"tx_bps", rates.TXBps},
		{"rx_pps", rates.RXPps},
		{"tx_pps", rates.TXPps},
	} {
		if ev := e.classifyDeviation(iface, current, metric.Name, metric.Value, bs[metric.Name], "spike"); ev != nil {
			events = append(events, *ev)
		}
		if ev := e.classifyDeviation(iface, current, metric.Name, metric.Value, bs[metric.Name], "drop"); ev != nil {
			events = append(events, *ev)
		}
	}

	for _, item := range []struct {
		Metric   string
		Value    float64
		Warn     float64
		Crit     float64
		Category string
	}{
		{"rx_errs_ps", rates.RXErrsPs, e.policy.ErrorRateWarn, e.policy.ErrorRateCrit, "errors"},
		{"tx_errs_ps", rates.TXErrsPs, e.policy.ErrorRateWarn, e.policy.ErrorRateCrit, "errors"},
		{"rx_drop_ps", rates.RXDropPs, e.policy.DropRateWarn, e.policy.DropRateCrit, "drops"},
		{"tx_drop_ps", rates.TXDropPs, e.policy.DropRateWarn, e.policy.DropRateCrit, "drops"},
	} {
		if ev := e.classifyRateGuard(iface, current, item.Category, item.Metric, item.Value, item.Warn, item.Crit); ev != nil {
			events = append(events, *ev)
		}
	}

	if ev := e.classifyFlap(iface, current, state.FlapCount); ev != nil {
		events = append(events, *ev)
	}

	return events
}

type MonitorState struct {
	Config       MonitorConfig
	StartedWall  float64
	StartedMono  float64
	Reader       *LinuxNetReader
	Engine       *AnomalyEngine
	Interfaces   map[string]*InterfaceState
	GlobalEvents []AnomalyEvent
	TotalEvents  uint64
	Cycles       int64
	LastTickWall *float64
	LastTickMono *float64
	mu           sync.RWMutex
}

func newMonitorState(cfg MonitorConfig) *MonitorState {
	return &MonitorState{
		Config:       cfg,
		StartedWall:  wallNow(),
		StartedMono:  monoNow(),
		Reader:       &LinuxNetReader{},
		Engine:       newAnomalyEngine(cfg.Policy),
		Interfaces:   map[string]*InterfaceState{},
		GlobalEvents: make([]AnomalyEvent, 0, cfg.EventHistory),
	}
}

func (m *MonitorState) selectedInterfaces() ([]string, error) {
	names, err := m.Reader.ListInterfaces()
	if err != nil {
		return nil, err
	}

	if len(m.Config.Include) > 0 {
		allowed := map[string]struct{}{}
		for _, name := range m.Config.Include {
			allowed[name] = struct{}{}
		}
		filtered := make([]string, 0, len(names))
		for _, name := range names {
			if _, ok := allowed[name]; ok {
				filtered = append(filtered, name)
			}
		}
		names = filtered
	}

	if m.Config.ExcludeLoopback {
		filtered := make([]string, 0, len(names))
		for _, name := range names {
			if name != "lo" {
				filtered = append(filtered, name)
			}
		}
		names = filtered
	}

	return names, nil
}

func trimEvents(events []AnomalyEvent, max int) []AnomalyEvent {
	if len(events) <= max {
		return events
	}
	return append([]AnomalyEvent(nil), events[len(events)-max:]...)
}

func trimRates(rates []map[string]float64, max int) []map[string]float64 {
	if len(rates) <= max {
		return rates
	}
	out := make([]map[string]float64, max)
	copy(out, rates[len(rates)-max:])
	return out
}

func cloneSample(src *InterfaceSample) *InterfaceSample {
	if src == nil {
		return nil
	}
	cp := *src
	cp.Identity.IPv6 = append([]string(nil), src.Identity.IPv6...)
	return &cp
}

func cloneRates(src *InterfaceRates) *InterfaceRates {
	if src == nil {
		return nil
	}
	cp := *src
	return &cp
}

func (m *MonitorState) Update() error {
	selected, err := m.selectedInterfaces()
	if err != nil {
		return err
	}

	samples, err := m.Reader.Collect(selected)
	if err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	for iface, sample := range samples {
		state, ok := m.Interfaces[iface]
		if !ok {
			state = &InterfaceState{
				Events:      make([]AnomalyEvent, 0, m.Config.EventHistory),
				RecentRates: make([]map[string]float64, 0, m.Config.RateHistory),
			}
			m.Interfaces[iface] = state
		}

		prev := state.Latest
		if prev != nil {
			state.Previous = cloneSample(prev)
		} else {
			state.Previous = nil
		}

		sampleCopy := sample
		state.Latest = &sampleCopy

		rates := calculateRates(prev, sample)
		state.LatestRates = &rates

		cutoff := sample.TimestampMono - m.Config.Policy.FlapWindowSeconds
		for len(state.FlapTimes) > 0 && state.FlapTimes[0] < cutoff {
			state.FlapTimes = state.FlapTimes[1:]
		}
		if prev != nil && prev.Identity.OperState != sample.Identity.OperState {
			now := sample.TimestampMono
			state.FlapTimes = append(state.FlapTimes, now)
			state.LastStateChange = &now
		}
		state.FlapCount = len(state.FlapTimes)
		if rates.CounterReset {
			state.Baseline = InterfaceBaseline{}
			state.BaselineHistory = nil
			ev := m.Engine.maybeEmit(iface, "counter_reset", "counters", "warning", "counter discontinuity on "+iface, sample.TimestampWall, sample.TimestampMono, 0, 0, 0, 0, 1, nil)
			if ev != nil {
				state.Events = trimEvents(append(state.Events, *ev), m.Config.EventHistory)
				m.GlobalEvents = trimEvents(append(m.GlobalEvents, *ev), m.Config.EventHistory)
				m.TotalEvents++
			}
		}

		if rates.Elapsed > 0 && !rates.CounterReset {
			state.RecentRates = append(state.RecentRates, map[string]float64{
				"ts_wall":    sample.TimestampWall,
				"rx_bps":     rates.RXBps,
				"tx_bps":     rates.TXBps,
				"rx_pps":     rates.RXPps,
				"tx_pps":     rates.TXPps,
				"rx_errs_ps": rates.RXErrsPs,
				"tx_errs_ps": rates.TXErrsPs,
				"rx_drop_ps": rates.RXDropPs,
				"tx_drop_ps": rates.TXDropPs,
			})
			state.RecentRates = trimRates(state.RecentRates, m.Config.RateHistory)

			events := m.Engine.evaluate(iface, sample, rates, state)
			if len(events) > 0 {
				m.TotalEvents += uint64(len(events))
				state.Events = append(state.Events, events...)
				state.Events = trimEvents(state.Events, m.Config.EventHistory)
				m.GlobalEvents = append(m.GlobalEvents, events...)
				m.GlobalEvents = trimEvents(m.GlobalEvents, m.Config.EventHistory)
			}

			if !m.Engine.detected {
				state.BaselineHistory = append(state.BaselineHistory, rates)
				if len(state.BaselineHistory) > m.Config.BaselineWindow {
					state.BaselineHistory = state.BaselineHistory[1:]
					state.Baseline = InterfaceBaseline{}
					for _, v := range state.BaselineHistory {
						state.Baseline.Push(v)
					}
				} else {
					state.Baseline.Push(rates)
				}
			}
		}
	}

	for iface := range m.Interfaces {
		if _, ok := samples[iface]; !ok {
			delete(m.Interfaces, iface)
			for k := range m.Engine.lastEventTimes {
				if strings.HasPrefix(k, iface+"|") {
					delete(m.Engine.lastEventTimes, k)
					delete(m.Engine.lastSeverity, k)
				}
			}
		}
	}

	atomic.AddInt64(&m.Cycles, 1)
	w := wallNow()
	mo := monoNow()
	m.LastTickWall = &w
	m.LastTickMono = &mo

	return nil
}

type InterfaceSnapshot struct {
	Iface           string                      `json:"iface"`
	Latest          *InterfaceSample            `json:"latest,omitempty"`
	Previous        *InterfaceSample            `json:"previous,omitempty"`
	Rates           *InterfaceRates             `json:"rates,omitempty"`
	Baseline        map[string]BaselineSnapshot `json:"baseline"`
	Events          []AnomalyEvent              `json:"events"`
	RecentRates     []map[string]float64        `json:"recent_rates"`
	LastStateChange *float64                    `json:"last_state_change,omitempty"`
	FlapCount       int                         `json:"flap_count"`
}

func (m *MonitorState) interfaceSnapshot(iface string, s *InterfaceState) InterfaceSnapshot {
	events := append([]AnomalyEvent(nil), s.Events...)
	rates := make([]map[string]float64, len(s.RecentRates))
	for i, item := range s.RecentRates {
		cp := make(map[string]float64, len(item))
		for k, v := range item {
			cp[k] = v
		}
		rates[i] = cp
	}
	return InterfaceSnapshot{
		Iface:           iface,
		Latest:          cloneSample(s.Latest),
		Previous:        cloneSample(s.Previous),
		Rates:           cloneRates(s.LatestRates),
		Baseline:        s.Baseline.Snapshots(),
		Events:          events,
		RecentRates:     rates,
		LastStateChange: s.LastStateChange,
		FlapCount:       s.FlapCount,
	}
}

func (m *MonitorState) Snapshot() map[string]any {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.Interfaces))
	for iface := range m.Interfaces {
		names = append(names, iface)
	}
	sort.Strings(names)

	ifaces := make(map[string]InterfaceSnapshot, len(names))
	for _, iface := range names {
		ifaces[iface] = m.interfaceSnapshot(iface, m.Interfaces[iface])
	}

	return map[string]any{
		"app":            AppName,
		"version":        AppVersion,
		"started_wall":   m.StartedWall,
		"uptime":         monoNow() - m.StartedMono,
		"cycles":         atomic.LoadInt64(&m.Cycles),
		"interfaces":     ifaces,
		"events_total":   m.TotalEvents,
		"last_tick_wall": m.LastTickWall,
	}
}

func (m *MonitorState) InterfaceNames() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.Interfaces))
	for iface := range m.Interfaces {
		names = append(names, iface)
	}
	sort.Strings(names)
	return names
}

func (m *MonitorState) Interface(iface string) (*InterfaceSnapshot, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	s, ok := m.Interfaces[iface]
	if !ok {
		return nil, false
	}
	snap := m.interfaceSnapshot(iface, s)
	return &snap, true
}

func (m *MonitorState) Events(iface, severity string, limit int) []AnomalyEvent {
	m.mu.RLock()
	defer m.mu.RUnlock()

	filtered := make([]AnomalyEvent, 0, len(m.GlobalEvents))
	for _, ev := range m.GlobalEvents {
		if iface != "" && ev.Iface != iface {
			continue
		}
		if severity != "" && ev.Severity != severity {
			continue
		}
		filtered = append(filtered, ev)
	}

	if limit > 0 && len(filtered) > limit {
		filtered = filtered[len(filtered)-limit:]
	}

	return append([]AnomalyEvent(nil), filtered...)
}

type MonitorWorker struct {
	state  *MonitorState
	stopCh chan struct{}
	doneCh chan struct{}
}

func newMonitorWorker(state *MonitorState) *MonitorWorker {
	return &MonitorWorker{
		state:  state,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
}

func (w *MonitorWorker) Start() {
	go func() {
		defer close(w.doneCh)

		interval := time.Duration(w.state.Config.Interval * float64(time.Second))
		if interval <= 0 {
			interval = 2 * time.Second
		}

		_ = w.state.Update()

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-w.stopCh:
				return
			case <-ticker.C:
				if err := w.state.Update(); err != nil {
					log.Printf("monitor update failed: %v", err)
				}
			}
		}
	}()
}

func (w *MonitorWorker) Stop() {
	close(w.stopCh)
	<-w.doneCh
}

type API struct {
	state *MonitorState
	cfg   MonitorConfig
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		http.Error(w, `{"error":"encoding failed"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func firstNonEmpty(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func (api *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeJSON(w, 405, map[string]string{"error": "method not allowed"})
		return
	}
	switch {
	case r.URL.Path == "/":
		writeJSON(w, http.StatusOK, map[string]any{
			"app":     AppName,
			"version": AppVersion,
			"endpoints": []string{
				"/health",
				"/prometheus",
				"/v1/status",
				"/v1/interfaces",
				"/v1/interfaces/{iface}",
				"/v1/events",
				"/v1/config",
			},
		})
	case r.URL.Path == "/health":
		api.state.mu.RLock()
		last := api.state.LastTickMono
		healthy := last != nil && monoNow()-*last < math.Max(5, 3*api.cfg.Interval)
		api.state.mu.RUnlock()
		code := http.StatusOK
		status := "ok"
		if !healthy {
			code = http.StatusServiceUnavailable
			status = "stale"
		}
		writeJSON(w, code, map[string]any{"status": status, "time": wallNow()})
	case r.URL.Path == "/prometheus":
		api.state.mu.RLock()
		defer api.state.mu.RUnlock()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "dune_events_total %d\n", api.state.TotalEvents)
		for name, st := range api.state.Interfaces {
			if st.LatestRates != nil {
				fmt.Fprintf(w, "dune_rx_bytes_per_second{interface=%q} %g\ndune_tx_bytes_per_second{interface=%q} %g\n", name, st.LatestRates.RXBps, name, st.LatestRates.TXBps)
			}
		}
	case r.URL.Path == "/v1/status":
		writeJSON(w, http.StatusOK, api.state.Snapshot())
	case r.URL.Path == "/v1/interfaces":
		names := api.state.InterfaceNames()
		writeJSON(w, http.StatusOK, map[string]any{
			"interfaces": names,
			"count":      len(names),
		})
	case strings.HasPrefix(r.URL.Path, "/v1/interfaces/"):
		iface := strings.TrimPrefix(r.URL.Path, "/v1/interfaces/")
		data, ok := api.state.Interface(iface)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{
				"error": "interface not found",
				"iface": iface,
			})
			return
		}
		writeJSON(w, http.StatusOK, data)
	case r.URL.Path == "/v1/events":
		iface := firstNonEmpty(r.URL.Query()["iface"])
		severity := firstNonEmpty(r.URL.Query()["severity"])
		limit := 100
		if raw := firstNonEmpty(r.URL.Query()["limit"]); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > 5000 {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid limit"})
				return
			}
			limit = n
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"events": api.state.Events(iface, severity, limit),
		})
	case r.URL.Path == "/v1/config":
		writeJSON(w, http.StatusOK, api.cfg)
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{
			"error": "not found",
			"path":  r.URL.Path,
		})
	}
}

func humanBps(value float64) string {
	units := []string{"B/s", "KiB/s", "MiB/s", "GiB/s", "TiB/s"}
	idx := 0
	for value >= 1024 && idx < len(units)-1 {
		value /= 1024
		idx++
	}
	return fmt.Sprintf("%.2f %s", value, units[idx])
}

func humanPps(value float64) string {
	if value >= 1_000_000 {
		return fmt.Sprintf("%.2f Mpps", value/1_000_000)
	}
	if value >= 1_000 {
		return fmt.Sprintf("%.2f Kpps", value/1_000)
	}
	return fmt.Sprintf("%.2f pps", value)
}

type ConsoleRenderer struct{}

func terminalOutput() bool {
	st, err := os.Stdout.Stat()
	return err == nil && st.Mode()&os.ModeCharDevice != 0 && os.Getenv("TERM") != "dumb"
}
func paint(s, c string) string {
	if !terminalOutput() || os.Getenv("NO_COLOR") != "" {
		return s
	}
	return "\x1b[38;2;" + c + "m" + s + "\x1b[0m"
}
func clean(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 32 || (r >= 127 && r <= 159) {
			return -1
		}
		return r
	}, s)
}

func (ConsoleRenderer) Render(state *MonitorState) string {
	state.mu.RLock()
	defer state.mu.RUnlock()

	var b strings.Builder
	ts := time.Now().Format("2006-01-02 15:04:05")
	fmt.Fprintf(&b, "%s  %s  time=%s  cycles=%d\n", paint("D U N E / GO", "219;196;156"), AppVersion, ts, atomic.LoadInt64(&state.Cycles))
	fmt.Fprintf(&b, "%-12s %-12s %14s %14s %12s %12s %8s\n", "IFACE", "STATE", "RX", "TX", "RX PPS", "TX PPS", "EVENTS")
	b.WriteString(paint(strings.Repeat("-", 92), "120;135;155"))
	b.WriteByte('\n')

	names := make([]string, 0, len(state.Interfaces))
	for iface := range state.Interfaces {
		names = append(names, iface)
	}
	sort.Strings(names)

	for _, iface := range names {
		item := state.Interfaces[iface]
		if item.Latest == nil || item.LatestRates == nil {
			continue
		}
		fmt.Fprintf(&b, "%-12s %-12s %14s %14s %12s %12s %8d\n",
			clean(iface),
			clean(item.Latest.Identity.OperState),
			humanBps(item.LatestRates.RXBps),
			humanBps(item.LatestRates.TXBps),
			humanPps(item.LatestRates.RXPps),
			humanPps(item.LatestRates.TXPps),
			len(item.Events),
		)
	}

	recent := state.GlobalEvents
	if len(recent) > 10 {
		recent = recent[len(recent)-10:]
	}
	if len(recent) > 0 {
		b.WriteByte('\n')
		b.WriteString("recent anomalies:\n")
		for _, ev := range recent {
			tm := time.Unix(0, int64(ev.TSWall*1e9)).Format("15:04:05")
			fmt.Fprintf(&b, "%s %-8s %-12s %-12s %s value=%.4f ratio=%s z=%.3f\n",
				tm, strings.ToUpper(ev.Severity), clean(ev.Iface), clean(ev.Metric), clean(ev.Message), ev.Value, formatRatio(ev.Ratio), ev.ZScore)
		}
	}

	return b.String()
}

func formatRatio(v *float64) string {
	if v == nil {
		return "n/a"
	}
	return fmt.Sprintf("%.3f", *v)
}

func clearScreen() {
	if !terminalOutput() {
		return
	}
	fmt.Print("\033[2J\033[H")
}

func splitCSV(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, item := range parts {
		item = strings.TrimSpace(item)
		if item != "" {
			out = append(out, item)
		}
	}
	return out
}

func loadConfig(path string) (MonitorConfig, error) {
	cfg := defaultConfig()
	if path == "" {
		return cfg, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func mergeCLIConfig(base MonitorConfig, include string, excludeLoopback bool, interval float64, eventHistory, rateHistory int) MonitorConfig {
	cfg := base
	if interval > 0 {
		cfg.Interval = interval
	}
	if include != "" {
		cfg.Include = splitCSV(include)
	}
	if excludeLoopback {
		cfg.ExcludeLoopback = true
	}
	if eventHistory > 0 {
		cfg.EventHistory = eventHistory
	}
	if rateHistory > 0 {
		cfg.RateHistory = rateHistory
	}
	return cfg
}

func validateConfig(cfg MonitorConfig) error {
	if math.IsNaN(cfg.Interval) || math.IsInf(cfg.Interval, 0) || cfg.Interval < 0.05 || cfg.Interval > 3600 {
		return errors.New("interval must be > 0")
	}
	if cfg.EventHistory <= 0 || cfg.EventHistory > 10000 {
		return errors.New("event_history must be > 0")
	}
	if cfg.RateHistory <= 0 || cfg.RateHistory > 10000 || cfg.BaselineWindow < 6 || cfg.BaselineWindow > 10000 {
		return errors.New("rate_history must be > 0")
	}
	return nil
}

func runConsole(state *MonitorState, stop <-chan struct{}, interval time.Duration) {
	renderer := ConsoleRenderer{}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	clearScreen()
	fmt.Print(renderer.Render(state))

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			clearScreen()
			fmt.Print(renderer.Render(state))
		}
	}
}

func main() {
	host := flag.String("host", "127.0.0.1", "API bind host")
	port := flag.Int("port", 8080, "API bind port")
	interval := flag.Float64("interval", 2.0, "sampling interval")
	include := flag.String("include", "", "comma-separated interface allow-list")
	excludeLoopback := flag.Bool("exclude-loopback", false, "exclude lo")
	eventHistory := flag.Int("event-history", 1024, "event history")
	rateHistory := flag.Int("rate-history", 256, "rate history")
	configPath := flag.String("config", "", "JSON config file")
	quiet := flag.Bool("quiet", false, "disable console rendering")
	consoleInterval := flag.Float64("console-interval", 2.0, "console refresh interval")
	flag.Parse()

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("configuration error: %v", err)
	}
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "include":
			cfg.Include = splitCSV(*include)
		case "exclude-loopback":
			cfg.ExcludeLoopback = *excludeLoopback
		case "interval":
			cfg.Interval = *interval
		case "event-history":
			cfg.EventHistory = *eventHistory
		case "rate-history":
			cfg.RateHistory = *rateHistory
		}
	})
	if math.IsNaN(*consoleInterval) || math.IsInf(*consoleInterval, 0) || *consoleInterval < 0.05 || *consoleInterval > 3600 || *port < 1 || *port > 65535 {
		log.Fatal("invalid console interval or port")
	}

	if err := validateConfig(cfg); err != nil {
		log.Fatalf("configuration error: %v", err)
	}

	state := newMonitorState(cfg)
	worker := newMonitorWorker(state)
	worker.Start()

	api := &API{state: state, cfg: cfg}

	server := &http.Server{
		Addr:              net.JoinHostPort(*host, strconv.Itoa(*port)),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384,
		Handler: boundedAPI(api),
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("api listening on http://%s:%d", *host, *port)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	consoleStop := make(chan struct{})
	if !*quiet {
		go runConsole(state, consoleStop, time.Duration(*consoleInterval*float64(time.Second)))
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		log.Printf("received signal: %v", sig)
	case err := <-errCh:
		log.Printf("server error: %v", err)
	}

	close(consoleStop)
	worker.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = server.Shutdown(ctx)
}
func boundedAPI(next http.Handler) http.Handler {
	sem := make(chan struct{}, 32)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
			next.ServeHTTP(w, r)
		default:
			writeJSON(w, 503, map[string]string{"error": "busy"})
		}
	})
}
