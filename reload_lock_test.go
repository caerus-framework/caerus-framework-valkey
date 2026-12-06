package cf_valkey

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	cf "github.com/caerus-framework/caerus-framework"
	cf_configuration "github.com/caerus-framework/caerus-framework-configuration"
	cf_logs "github.com/caerus-framework/caerus-framework-logs"
	"github.com/valkey-io/valkey-go"
)

// These tests pin down the locking contract of client replacement: building a
// new client (dial + ping) is slow and must never run under the mutex that
// Client(), Health(), KeyPrefix() and Metrics() take. Each test makes the slow
// step slow on purpose with fakeValkey and then requires the readers to stay
// fast. Against an implementation that holds the mutex across the slow step the
// within() guard fails instead of the test hanging.
//
// A config change can reach OnConfigReload by two routes: the file watcher
// (asynchronous) or an explicit conf.Reload. Whichever loads the file first
// notifies the owner; the other sees an unchanged value and does nothing. So
// conf.Reload returning does not mean the client was swapped, and the tests wait
// for the swap itself (awaitNewClient / awaitPort) instead.

const (
	// readerBudget is how long a reader may take while a slow step is in flight.
	// It is far below the slow steps (seconds) and far above a mutex handoff.
	readerBudget = time.Second
	// slowStep is how long the fake server stalls when a test wants a slow ping.
	slowStep = 1500 * time.Millisecond
)

// within runs fn and fails the test if it does not finish inside d. The
// goroutine is left to finish on its own so a failure is reported, not a hang.
func within(t *testing.T, d time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not finish within %v: a reader is blocked behind a slow client step", what, d)
	}
}

type reloadHarness struct {
	v    *CFValkey
	conf *cf_configuration.Configuration
	path string
}

func writeValkeyConfig(t *testing.T, path string, port int) {
	t.Helper()
	body := fmt.Sprintf(`{"addresses":["localhost:%d"],"dial_timeout_sec":10}`, port)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
}

// newReloadHarness brings up a framework with a real configuration component
// and a valkey component bound to a file source that points at first.
func newReloadHarness(t *testing.T, first *fakeValkey, pingTimeout time.Duration) *reloadHarness {
	t.Helper()
	path := filepath.Join(t.TempDir(), "valkey.json")
	writeValkeyConfig(t, path, first.port())

	fw := cf.New()
	for _, c := range []cf.CaerusComponent{
		cf_logs.New(cf_logs.WithWriter(io.Discard)),
		cf_configuration.New(),
	} {
		if err := fw.AddComponent(c); err != nil {
			t.Fatalf("AddComponent: %v", err)
		}
	}
	v := New(WithConfigSource("valkey", path), WithPingTimeout(pingTimeout))
	if err := fw.AddComponent(v); err != nil {
		t.Fatalf("AddComponent: %v", err)
	}
	if err := fw.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = fw.Shutdown(ctx)
	})
	conf, ok := cf.Get[*cf_configuration.Configuration](fw)
	if !ok {
		t.Fatal("configuration component missing")
	}
	return &reloadHarness{v: v, conf: conf, path: path}
}

// pointAt rewrites the config file so the next reload targets srv, and nudges
// the configuration component in case the file watcher has not fired yet.
func (h *reloadHarness) pointAt(t *testing.T, srv *fakeValkey) {
	t.Helper()
	writeValkeyConfig(t, h.path, srv.port())
	go func() { _ = h.conf.Reload("valkey") }()
}

// awaitNewClient waits for Client() to return something other than old. The wait
// is guarded so an implementation that blocks Client() reports a failure.
func (h *reloadHarness) awaitNewClient(t *testing.T, old valkey.Client, d time.Duration) valkey.Client {
	t.Helper()
	got := make(chan valkey.Client, 1)
	go func() {
		for {
			if c := h.v.Client(); c != nil && c != old {
				got <- c
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	select {
	case c := <-got:
		return c
	case <-time.After(d):
		t.Fatalf("Client() did not switch to a new client within %v", d)
		return nil
	}
}

// awaitPort waits for the live client's configured address to be srv.
func (h *reloadHarness) awaitPort(t *testing.T, srv *fakeValkey, d time.Duration) {
	t.Helper()
	want := "localhost:" + strconv.Itoa(srv.port())
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		h.v.mu.RLock()
		addrs := h.v.opts.InitAddress
		h.v.mu.RUnlock()
		if len(addrs) == 1 && addrs[0] == want && h.v.Client() != nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("client did not switch to %s within %v", want, d)
}

func drain(ch chan struct{}) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

// readers exercises every method that takes the component mutex.
func readers(t *testing.T, v *CFValkey) {
	if v.Client() == nil {
		t.Errorf("Client() nil")
	}
	_ = v.KeyPrefix()
	if len(v.Metrics()) == 0 {
		t.Errorf("Metrics returned nothing")
	}
}

// A reload whose dial hangs must leave Client(), Health() and Metrics() on the
// previous, working client instead of queueing them behind the dial.
func TestReloadDoesNotBlockReadersWhileDialing(t *testing.T) {
	a := startFakeValkey(t, nil)
	hold := make(chan struct{})
	b := startFakeValkey(t, hold)
	h := newReloadHarness(t, a, 10*time.Second)
	before := h.v.Client()
	if before == nil {
		t.Fatal("Client() nil after Init")
	}

	h.pointAt(t, b)
	waitSignal(t, b.accepted, 5*time.Second, "the reload to start dialing the new server")

	within(t, readerBudget, "Client/Health/Metrics during a slow dial", func() {
		if got := h.v.Client(); got != before {
			t.Errorf("Client() changed before the new client was ready")
		}
		if err := h.v.Health(context.Background()); err != nil {
			t.Errorf("Health during reload = %v, want nil (previous client is healthy)", err)
		}
		readers(t, h.v)
	})

	close(hold)
	after := h.awaitNewClient(t, before, 10*time.Second)
	if after == before {
		t.Fatal("Client() did not change after the dial was released")
	}
	if err := h.v.Health(context.Background()); err != nil {
		t.Fatalf("Health after reload: %v", err)
	}
}

// A command that never completes on the old client must not hold up the swap or
// the readers: the new client is installed and serves immediately.
func TestReloadWithInFlightCommandOnOldClient(t *testing.T) {
	a := startFakeValkey(t, nil)
	b := startFakeValkey(t, nil)
	h := newReloadHarness(t, a, 10*time.Second)
	old := h.v.Client()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	inFlight := make(chan struct{})
	go func() {
		defer close(inFlight)
		_ = old.Do(ctx, old.B().Arbitrary("BLOCKME").Build())
	}()
	time.Sleep(100 * time.Millisecond) // let the command reach the server

	h.pointAt(t, b)
	fresh := h.awaitNewClient(t, old, 5*time.Second)
	if fresh == old {
		t.Fatal("Client() still returns the old client")
	}
	within(t, readerBudget, "Health/Metrics on the new client", func() {
		if err := h.v.Health(context.Background()); err != nil {
			t.Errorf("Health after reload: %v", err)
		}
		readers(t, h.v)
	})

	// Closing the old client must abort its in-flight command, not leak it.
	select {
	case <-inFlight:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight command on the replaced client was never released")
	}
}

// The degraded-mode reconnect loop ticks even while the server is healthy. Its
// liveness ping must not run under the mutex readers take.
func TestReconnectPingDoesNotBlockReaders(t *testing.T) {
	a := startFakeValkey(t, nil)
	h := newReloadHarness(t, a, 10*time.Second)

	drain(a.inPing)
	a.pingDelay.Store(int64(slowStep))
	done := make(chan bool, 1)
	go func() { done <- h.v.reconnectOnce() }()
	waitSignal(t, a.inPing, 5*time.Second, "the reconnect ping to reach the server")

	within(t, readerBudget, "Client/KeyPrefix/Metrics during a slow reconnect ping", func() {
		readers(t, h.v)
	})

	select {
	case ok := <-done:
		if !ok {
			t.Fatal("reconnectOnce = false, want true (server answered)")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("reconnectOnce did not finish")
	}
}

// When the server is unreachable, the reconnect loop builds a replacement client;
// that dial must not hold readers either.
func TestReconnectDialDoesNotBlockReaders(t *testing.T) {
	a := startFakeValkey(t, nil)
	hold := make(chan struct{})
	b := startFakeValkey(t, hold)
	h := newReloadHarness(t, a, 10*time.Second)

	// Aim the component's options at b, then take a away so the current
	// client's ping fails and reconnectOnce takes the rebuild path.
	h.v.mu.Lock()
	h.v.opts.InitAddress = []string{"localhost:" + strconv.Itoa(b.port())}
	h.v.mu.Unlock()
	a.close()

	done := make(chan bool, 1)
	go func() { done <- h.v.reconnectOnce() }()
	waitSignal(t, b.accepted, 5*time.Second, "reconnect to dial the replacement server")

	within(t, readerBudget, "Client/KeyPrefix/Metrics during a slow reconnect dial", func() {
		_ = h.v.Client()
		_ = h.v.KeyPrefix()
		_ = h.v.Metrics()
	})

	close(hold)
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("reconnectOnce = false, want true once the replacement answers")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("reconnectOnce did not finish")
	}
	if err := h.v.Health(context.Background()); err != nil {
		t.Fatalf("Health after reconnect: %v", err)
	}
}

// A reload that is still dialing when Shutdown runs must not install its client
// afterwards, and must close it instead of leaking connections.
func TestShutdownDuringReloadClosesNewClient(t *testing.T) {
	a := startFakeValkey(t, nil)
	hold := make(chan struct{})
	b := startFakeValkey(t, hold)
	h := newReloadHarness(t, a, 10*time.Second)

	h.pointAt(t, b)
	waitSignal(t, b.accepted, 5*time.Second, "the reload to start dialing")

	within(t, 5*time.Second, "Shutdown while a reload is dialing", func() {
		if err := h.v.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})

	close(hold)
	deadline := time.Now().Add(5 * time.Second)
	for b.open.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d connection(s) to the new server still open: the client built during Shutdown leaked", b.open.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if h.v.Client() != nil {
		t.Fatal("Client() non-nil: reload installed a client after Shutdown")
	}
}

// Readers hammer the component while the client is swapped back and forth. Run
// with -race: it fails on a data race or a deadlock between reload, reconnect,
// readers and Shutdown. Health is not asserted while swapping: a call that
// grabbed the client just before a swap may legitimately see it closed.
func TestConcurrentReadersDuringRepeatedReloads(t *testing.T) {
	a := startFakeValkey(t, nil)
	b := startFakeValkey(t, nil)
	h := newReloadHarness(t, a, 10*time.Second)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = h.v.Client()
				_ = h.v.KeyPrefix()
				_ = h.v.Metrics()
				_ = h.v.Health(context.Background())
			}
		}()
	}

	for _, srv := range []*fakeValkey{b, a, b, a, b, a} {
		h.pointAt(t, srv)
		h.awaitPort(t, srv, 10*time.Second)
	}
	// reconnectOnce shares the replacement path with reload.
	for range 3 {
		within(t, 10*time.Second, "reconnectOnce", func() { h.v.reconnectOnce() })
	}
	close(stop)
	wg.Wait()

	if err := h.v.Health(context.Background()); err != nil {
		t.Fatalf("Health after the reload storm: %v", err)
	}
}

// writeFlagConfig is writeValkeyConfig plus the settings a rejected reload must
// not leave behind: skip-verify and degraded mode.
func writeFlagConfig(t *testing.T, path string, port int) {
	t.Helper()
	body := fmt.Sprintf(`{"addresses":["localhost:%d"],"dial_timeout_sec":2,"tls_insecure_skip_verify":true,"degraded_mode":true,"health_when_degraded":"ready"}`, port)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
}

// closedPort returns a local port nothing listens on.
func closedPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func (h *reloadHarness) settings() (tlsInsecure, degraded bool, health string) {
	h.v.mu.RLock()
	defer h.v.mu.RUnlock()
	return h.v.tlsInsecure, h.v.degradedMode, h.v.healthWhenDegraded
}

func gauge(t *testing.T, v *CFValkey, name string) float64 {
	t.Helper()
	for _, m := range v.Metrics() {
		if m.Name == name {
			return m.Value
		}
	}
	t.Fatalf("metric %s missing", name)
	return 0
}

// A reload that cannot reach its server is rejected, and a rejected reload must
// change nothing. The old code applied tls_insecure_skip_verify, degraded_mode
// and health_when_degraded before dialing and never rolled them back, so the
// next reconnect would have been built from settings the operator never got.
func TestRejectedReloadLeavesSettingsUntouched(t *testing.T) {
	a := startFakeValkey(t, nil)
	h := newReloadHarness(t, a, 3*time.Second)
	before := h.v.Client()
	ins0, deg0, health0 := h.settings()
	if ins0 || deg0 {
		t.Fatalf("test needs skip-verify and degraded mode off at start, got %v %v", ins0, deg0)
	}

	writeFlagConfig(t, h.path, closedPort(t))
	if err := h.conf.Reload("valkey"); err != nil {
		t.Fatalf("conf.Reload: %v", err)
	}
	// Whether the watcher or Reload delivered the change, this call runs after
	// the new value is loaded and is serialized with any in-flight attempt.
	h.v.OnConfigReload("valkey", nil)

	if got := h.v.Client(); got != before {
		t.Fatal("rejected reload replaced the client")
	}
	ins, deg, health := h.settings()
	if ins != ins0 || deg != deg0 || health != health0 {
		t.Fatalf("rejected reload leaked settings: skip-verify %v->%v degraded %v->%v health %q->%q",
			ins0, ins, deg0, deg, health0, health)
	}
	if got := gauge(t, h.v, "valkey_tls_insecure_skip_verify"); got != 0 {
		t.Fatalf("skip-verify gauge = %v after a rejected reload, want 0", got)
	}
}

// The same settings are committed when the reload succeeds, together with the
// client that was built from them.
func TestAcceptedReloadCommitsSettings(t *testing.T) {
	a := startFakeValkey(t, nil)
	b := startFakeValkey(t, nil)
	h := newReloadHarness(t, a, 3*time.Second)
	before := h.v.Client()

	writeFlagConfig(t, h.path, b.port())
	go func() { _ = h.conf.Reload("valkey") }()
	h.awaitNewClient(t, before, 10*time.Second)

	ins, deg, health := h.settings()
	if !ins || !deg || health != "ready" {
		t.Fatalf("accepted reload did not commit settings: skip-verify %v degraded %v health %q", ins, deg, health)
	}
	if got := gauge(t, h.v, "valkey_tls_insecure_skip_verify"); got != 1 {
		t.Fatalf("skip-verify gauge = %v after an accepted reload, want 1", got)
	}
}
