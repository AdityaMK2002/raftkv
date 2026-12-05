package transport

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const maxBodyBytes = 256 << 20 // generous: snapshots travel in a single RPC

// RPCPath is the URL prefix under which RPC methods are served.
const RPCPath = "/rpc/"

// HTTPHandler exposes every method registered on mux as POST /rpc/{method}.
func HTTPHandler(mux *Mux) http.Handler {
	h := http.NewServeMux()
	h.HandleFunc("POST "+RPCPath+"{method}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		out, err := mux.Dispatch(r.PathValue("method"), body)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, ErrNoSuchMethod) {
				status = http.StatusNotFound
			}
			http.Error(w, err.Error(), status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
	})
	return h
}

// NormalizeAddr turns "host:port" into "http://host:port".
func NormalizeAddr(addr string) string {
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimRight(addr, "/")
	}
	return "http://" + strings.TrimRight(addr, "/")
}

// HTTPClient is a Client that speaks to a remote node over HTTP.
type HTTPClient struct {
	base string
	hc   *http.Client
}

var sharedTransport = &http.Transport{
	Proxy: nil,
	DialContext: (&net.Dialer{
		Timeout:   time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext,
	MaxIdleConns:        256,
	MaxIdleConnsPerHost: 32,
	IdleConnTimeout:     60 * time.Second,
}

// NewHTTPClient returns a Client for the node listening at addr. timeout
// bounds each individual call.
func NewHTTPClient(addr string, timeout time.Duration) *HTTPClient {
	return &HTTPClient{
		base: NormalizeAddr(addr),
		hc:   &http.Client{Transport: sharedTransport, Timeout: timeout},
	}
}

// Call implements Client.
func (c *HTTPClient) Call(method string, args, reply any) error {
	body, err := json.Marshal(args)
	if err != nil {
		return err
	}
	resp, err := c.hc.Post(c.base+RPCPath+method, "application/json", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusNotFound {
			return fmt.Errorf("%w: %s", ErrNoSuchMethod, strings.TrimSpace(string(data)))
		}
		return fmt.Errorf("transport: %s: %s", resp.Status, strings.TrimSpace(string(data)))
	}
	return json.Unmarshal(data, reply)
}

// HTTPDialer returns a Dialer that creates one cached HTTPClient per address.
func HTTPDialer(timeout time.Duration) Dialer {
	var mu sync.Mutex
	clients := make(map[string]Client)
	return func(addr string) Client {
		mu.Lock()
		defer mu.Unlock()
		c, ok := clients[addr]
		if !ok {
			c = NewHTTPClient(addr, timeout)
			clients[addr] = c
		}
		return c
	}
}
