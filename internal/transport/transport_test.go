package transport

import (
	"errors"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type echoArgs struct {
	Text  string
	Items []string
}
type echoReply struct {
	Text  string
	Items []string
}

func echoMux() *Mux {
	m := NewMux()
	Register(m, "Echo.Say", func(a *echoArgs, r *echoReply) {
		r.Text = "echo:" + a.Text
		if len(a.Items) > 0 {
			a.Items[0] = "MUTATED-BY-SERVER" // must not leak back to the caller
		}
		r.Items = a.Items
	})
	return m
}

func TestMuxDispatchesTypedHandlers(t *testing.T) {
	m := echoMux()
	var c Client = &muxClient{m}
	var r echoReply
	if err := c.Call("Echo.Say", &echoArgs{Text: "hi"}, &r); err != nil || r.Text != "echo:hi" {
		t.Fatalf("got %+v, %v", r, err)
	}
	if err := c.Call("Nope", &echoArgs{}, &r); !errors.Is(err, ErrNoSuchMethod) {
		t.Fatalf("expected ErrNoSuchMethod, got %v", err)
	}
	if got := m.Methods(); len(got) != 1 || got[0] != "Echo.Say" {
		t.Fatalf("methods %v", got)
	}
}

type muxClient struct{ m *Mux }

func (c *muxClient) Call(method string, args, reply any) error {
	n := NewNetwork(1)
	n.AddServer("s", c.m)
	return n.Dial("", "s").Call(method, args, reply)
}

func TestMemnetDeliversAndIsolatesMemory(t *testing.T) {
	n := NewNetwork(1)
	n.AddServer("a", echoMux())
	items := []string{"original", "b"}
	var r echoReply
	if err := n.Dial("", "a").Call("Echo.Say", &echoArgs{Text: "x", Items: items}, &r); err != nil {
		t.Fatal(err)
	}
	if items[0] != "original" {
		t.Fatal("server mutated the caller's data: messages must be copied, not shared")
	}
	if r.Items[0] != "MUTATED-BY-SERVER" {
		t.Fatalf("reply not delivered: %+v", r)
	}
	if n.CallCount() != 1 {
		t.Fatalf("call count %d", n.CallCount())
	}
}

func TestMemnetDisconnectAndPartition(t *testing.T) {
	n := NewNetwork(1)
	for _, name := range []string{"a", "b", "c"} {
		n.AddServer(name, echoMux())
	}
	call := func(from, to string) error {
		var r echoReply
		return n.Dial(from, to).Call("Echo.Say", &echoArgs{Text: "x"}, &r)
	}
	if err := call("a", "b"); err != nil {
		t.Fatal(err)
	}

	n.Disconnect("b")
	if err := call("a", "b"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("call to a disconnected node: %v", err)
	}
	if err := call("b", "a"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("call from a disconnected node: %v", err)
	}
	if err := call("", "b"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("external call to a disconnected node: %v", err)
	}
	n.Connect("b")
	if err := call("a", "b"); err != nil {
		t.Fatalf("after reconnect: %v", err)
	}

	n.Partition([]string{"a"}, []string{"b", "c"})
	if err := call("a", "b"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("across partition: %v", err)
	}
	if err := call("c", "a"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("across partition (reverse): %v", err)
	}
	if err := call("b", "c"); err != nil {
		t.Fatalf("within a partition side: %v", err)
	}
	if err := call("", "a"); err != nil {
		t.Fatalf("external clients are not partitioned: %v", err)
	}
	n.Heal()
	if err := call("a", "b"); err != nil {
		t.Fatalf("after heal: %v", err)
	}

	n.RemoveServer("c")
	if err := call("a", "c"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("call to a removed server: %v", err)
	}
}

// A reply from a server that crashed while handling the request must not reach
// the caller, and neither must a reply from a previous incarnation.
func TestMemnetDropsRepliesFromCrashedServer(t *testing.T) {
	n := NewNetwork(1)
	started := make(chan struct{})
	release := make(chan struct{})
	m := NewMux()
	Register(m, "Slow.Do", func(a *echoArgs, r *echoReply) {
		close(started)
		<-release
		r.Text = "late"
	})
	n.AddServer("s", m)

	errCh := make(chan error, 1)
	go func() {
		var r echoReply
		errCh <- n.Dial("", "s").Call("Slow.Do", &echoArgs{}, &r)
	}()
	<-started
	n.RemoveServer("s")
	n.AddServer("s", echoMux()) // a new incarnation takes the name
	close(release)
	if err := <-errCh; !errors.Is(err, ErrUnreachable) {
		t.Fatalf("reply from a dead incarnation was delivered: %v", err)
	}
}

func TestMemnetUnreliableLosesSomeMessages(t *testing.T) {
	n := NewNetwork(7)
	n.AddServer("s", echoMux())
	n.SetReliable(false)
	var ok, lost int
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i := 0; i < 300; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var r echoReply
			err := n.Dial("", "s").Call("Echo.Say", &echoArgs{Text: "x"}, &r)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ok++
			} else {
				lost++
			}
		}()
	}
	wg.Wait()
	if ok == 0 || lost == 0 {
		t.Fatalf("an unreliable network should both deliver (%d) and lose (%d) messages", ok, lost)
	}
}

func TestHTTPRoundTripAndErrors(t *testing.T) {
	srv := httptest.NewServer(HTTPHandler(echoMux()))
	c := NewHTTPClient(srv.URL, time.Second)

	var r echoReply
	if err := c.Call("Echo.Say", &echoArgs{Text: "over-http"}, &r); err != nil || r.Text != "echo:over-http" {
		t.Fatalf("got %+v, %v", r, err)
	}
	if err := c.Call("No.Such", &echoArgs{}, &r); !errors.Is(err, ErrNoSuchMethod) {
		t.Fatalf("unknown method: %v", err)
	}

	srv.Close()
	if err := c.Call("Echo.Say", &echoArgs{}, &r); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("closed server: %v", err)
	}
}

func TestHTTPTimeout(t *testing.T) {
	m := NewMux()
	Register(m, "Slow.Do", func(a *echoArgs, r *echoReply) { time.Sleep(500 * time.Millisecond) })
	srv := httptest.NewServer(HTTPHandler(m))
	defer srv.Close()
	c := NewHTTPClient(srv.URL, 50*time.Millisecond)
	var r echoReply
	if err := c.Call("Slow.Do", &echoArgs{}, &r); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("expected a timeout reported as ErrUnreachable, got %v", err)
	}
}

func TestNormalizeAddrAndDialerCache(t *testing.T) {
	cases := map[string]string{
		"127.0.0.1:80":          "http://127.0.0.1:80",
		"http://host:1/":        "http://host:1",
		"https://secure.host:2": "https://secure.host:2",
	}
	for in, want := range cases {
		if got := NormalizeAddr(in); got != want {
			t.Errorf("NormalizeAddr(%q) = %q, want %q", in, got, want)
		}
	}
	d := HTTPDialer(time.Second)
	if d("a:1") != d("a:1") {
		t.Error("dialer should cache one client per address")
	}
	if d("a:1") == d("b:2") {
		t.Error("different addresses must get different clients")
	}
}
