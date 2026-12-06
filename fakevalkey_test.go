package cf_valkey

import (
	"bufio"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeValkey is a minimal RESP server for tests that need a real valkey-go
// client to connect, ping, and hold in-flight commands without a server. It
// answers HELLO with a RESP3 map, PING with PONG, and every other command with
// +OK, which is enough for valkey-go's connection handshake and for Ping.
//
// Knobs that make slow-server behaviour reproducible:
//
//   - holdStartup: when non-nil, a connection is accepted but nothing is read
//     or answered until the channel is closed (a dial whose handshake hangs).
//   - pingDelay: PING waits this long before it is answered (a ping that hangs).
//   - the command BLOCKME is never answered (an in-flight command).
type fakeValkey struct {
	ln          net.Listener
	holdStartup chan struct{}
	pingDelay   atomic.Int64 // nanoseconds
	accepted    chan struct{}
	inPing      chan struct{}
	open        atomic.Int32 // client connections currently open
	done        chan struct{}
	closeOnce   sync.Once

	mu    sync.Mutex
	conns []net.Conn
	wg    sync.WaitGroup
}

func startFakeValkey(t *testing.T, holdStartup chan struct{}) *fakeValkey {
	t.Helper()
	// "localhost" keeps a literal IP out of the source; only the port matters.
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	f := &fakeValkey{
		ln:          ln,
		holdStartup: holdStartup,
		accepted:    make(chan struct{}, 64),
		inPing:      make(chan struct{}, 64),
		done:        make(chan struct{}),
	}
	f.wg.Add(1)
	go f.acceptLoop()
	t.Cleanup(f.close)
	return f
}

func (f *fakeValkey) port() int { return f.ln.Addr().(*net.TCPAddr).Port }

func (f *fakeValkey) close() {
	f.closeOnce.Do(func() {
		close(f.done)
		_ = f.ln.Close()
		f.mu.Lock()
		for _, c := range f.conns {
			_ = c.Close()
		}
		f.mu.Unlock()
	})
	f.wg.Wait()
}

func (f *fakeValkey) acceptLoop() {
	defer f.wg.Done()
	for {
		c, err := f.ln.Accept()
		if err != nil {
			return
		}
		f.mu.Lock()
		f.conns = append(f.conns, c)
		f.mu.Unlock()
		select {
		case f.accepted <- struct{}{}:
		default:
		}
		f.wg.Add(1)
		f.open.Add(1)
		go func() {
			defer f.wg.Done()
			defer f.open.Add(-1)
			defer c.Close()
			f.serve(c)
		}()
	}
}

// readCommand parses one RESP array of bulk strings.
func readCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 || line[0] != '*' {
		return nil, io.ErrUnexpectedEOF
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for range n {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		if len(hdr) < 3 || hdr[0] != '$' {
			return nil, io.ErrUnexpectedEOF
		}
		size, err := strconv.Atoi(strings.TrimSpace(hdr[1:]))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:size]))
	}
	return args, nil
}

func (f *fakeValkey) serve(c net.Conn) {
	if f.holdStartup != nil {
		select {
		case <-f.holdStartup:
		case <-f.done:
			return
		}
	}
	r := bufio.NewReader(c)
	for {
		args, err := readCommand(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		var reply string
		switch strings.ToUpper(args[0]) {
		case "HELLO":
			reply = "%2\r\n$5\r\nproto\r\n:3\r\n$7\r\nversion\r\n$5\r\n7.2.0\r\n"
		case "PING":
			select {
			case f.inPing <- struct{}{}:
			default:
			}
			if d := time.Duration(f.pingDelay.Load()); d > 0 {
				select {
				case <-time.After(d):
				case <-f.done:
					return
				}
			}
			reply = "+PONG\r\n"
		case "BLOCKME":
			<-f.done
			return
		default:
			reply = "+OK\r\n"
		}
		if _, err := c.Write([]byte(reply)); err != nil {
			return
		}
	}
}

func waitSignal(t *testing.T, ch <-chan struct{}, d time.Duration, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(d):
		t.Fatalf("timed out after %v waiting for %s", d, what)
	}
}
