package node_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/node"
	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/shardctrler"
	"github.com/your-username/raftkv/internal/shardkv"
	"github.com/your-username/raftkv/internal/transport"
)

// These are end-to-end tests: real HTTP listeners on localhost, real file
// storage in temporary directories, and the production wiring in node.Run.

func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	var lns []net.Listener
	var addrs []string
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns = append(lns, ln)
		addrs = append(addrs, ln.Addr().String())
	}
	for _, ln := range lns {
		ln.Close()
	}
	return addrs
}

type running struct {
	cancel context.CancelFunc
	done   chan struct{} // closed when Run has returned
	err    error         // Run's result; valid once done is closed
}

func (r *running) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	select {
	case <-r.done:
		if r.err != nil {
			t.Errorf("node exited with error: %v", r.err)
		}
	case <-time.After(10 * time.Second):
		t.Error("node did not shut down in time")
	}
}

func launch(t *testing.T, cfg node.Config) *running {
	t.Helper()
	cfg.Raft = raft.Config{ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{cancel: cancel, done: make(chan struct{})}
	go func() {
		r.err = node.Run(ctx, cfg)
		close(r.done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-r.done:
		case <-time.After(10 * time.Second):
		}
	})
	return r
}

func httpClients(addrs []string) []transport.Client {
	out := make([]transport.Client, len(addrs))
	for i, a := range addrs {
		out[i] = transport.NewHTTPClient(a, 10*time.Second)
	}
	return out
}

func status(t *testing.T, addr string) map[string]any {
	t.Helper()
	resp, err := http.Get("http://" + addr + "/v1/status")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return out
}

func raftRole(st map[string]any) (role string, commit float64) {
	r, _ := st["raft"].(map[string]any)
	role, _ = r["role"].(string)
	commit, _ = r["commit_index"].(float64)
	return
}

func waitForLeader(t *testing.T, addrs []string, skip map[int]bool) int {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for i, a := range addrs {
			if skip[i] {
				continue
			}
			if st := status(t, a); st != nil {
				if role, _ := raftRole(st); role == "leader" {
					return i
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no leader emerged")
	return -1
}

func TestKVClusterOverHTTP(t *testing.T) {
	addrs := freeAddrs(t, 3)
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	start := func(i int) *running {
		return launch(t, node.Config{Role: node.RoleKV, ID: i, Addr: addrs[i], Peers: addrs, DataDir: dirs[i], MaxRaftState: 4000})
	}
	began := time.Now()
	phase := func(name string) { t.Logf("[%5.1fs] %s", time.Since(began).Seconds(), name) }
	nodes := []*running{start(0), start(1), start(2)}
	waitForLeader(t, addrs, nil)
	phase("leader elected")

	ck := kv.NewClerk(httpClients(addrs))
	for i := 0; i < 40; i++ {
		if err := ck.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := ck.Append("k0", "+tail"); err != nil {
		t.Fatal(err)
	}
	phase("40 puts + append done")

	// REST API: writes sent to any node (even a follower) must work thanks to
	// redirects to the leader.
	hc := &http.Client{Timeout: 10 * time.Second}
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest(http.MethodPut, "http://"+addrs[i]+"/v1/keys/rest", strings.NewReader(fmt.Sprintf("via-%d", i)))
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("PUT via node %d: %s", i, resp.Status)
		}
	}
	resp, err := hc.Get("http://" + addrs[1] + "/v1/keys/rest")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "via-2" {
		t.Fatalf("GET: %s %q", resp.Status, body)
	}
	resp, _ = hc.Get("http://" + addrs[0] + "/v1/keys/does-not-exist")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing key: %s", resp.Status)
	}

	// Kill the leader: the cluster must elect a new one and keep serving.
	phase("REST checks done")
	leader := waitForLeader(t, addrs, nil)
	nodes[leader].stop(t)
	phase("leader stopped")
	waitForLeader(t, addrs, map[int]bool{leader: true})
	phase("new leader elected")
	if err := ck.Put("after-failover", "ok"); err != nil {
		t.Fatalf("write after leader failure: %v", err)
	}
	phase("write after failover done")

	// The old leader comes back from its own disk and catches up.
	nodes[leader] = start(leader)
	deadline := time.Now().Add(15 * time.Second)
	for {
		_, commit := raftRole(status(t, addrs[leader]))
		_, leaderCommit := raftRole(status(t, addrs[waitForLeader(t, addrs, nil)]))
		if commit > 0 && commit >= leaderCommit-1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node stuck at commit %v (leader %v)", commit, leaderCommit)
		}
		time.Sleep(50 * time.Millisecond)
	}

	phase("restarted node caught up")
	// Now stop everything and start it again from disk only.
	for _, n := range nodes {
		n.stop(t)
	}
	phase("all stopped")
	nodes = []*running{start(0), start(1), start(2)}
	waitForLeader(t, addrs, nil)
	phase("leader after full restart")
	ck2 := kv.NewClerk(httpClients(addrs))
	for i := 1; i < 40; i++ {
		got, err := ck2.Get(fmt.Sprintf("k%d", i))
		if err != nil || got != fmt.Sprintf("v%d", i) {
			t.Fatalf("after full restart k%d = %q (%v)", i, got, err)
		}
	}
	if got, _ := ck2.Get("k0"); got != "v0+tail" {
		t.Fatalf("k0 = %q", got)
	}
	if got, _ := ck2.Get("after-failover"); got != "ok" {
		t.Fatalf("after-failover = %q", got)
	}
}

func TestShardedClusterOverHTTP(t *testing.T) {
	all := freeAddrs(t, 9)
	ctrl, g100, g101 := all[0:3], all[3:6], all[6:9]
	for i := 0; i < 3; i++ {
		launch(t, node.Config{Role: node.RoleController, ID: i, Addr: ctrl[i], Peers: ctrl, DataDir: t.TempDir()})
	}
	for i := 0; i < 3; i++ {
		launch(t, node.Config{Role: node.RoleShard, GID: 100, ID: i, Addr: g100[i], Peers: g100, Controllers: ctrl, DataDir: t.TempDir()})
		launch(t, node.Config{Role: node.RoleShard, GID: 101, ID: i, Addr: g101[i], Peers: g101, Controllers: ctrl, DataDir: t.TempDir()})
	}

	ctl := shardctrler.NewClerk(httpClients(ctrl))
	ctl.Timeout = 20 * time.Second
	if err := ctl.Join(map[int][]string{100: g100}); err != nil {
		t.Fatal(err)
	}
	dial := transport.HTTPDialer(10 * time.Second)
	ck := shardkv.NewClerk(httpClients(ctrl), dial)
	ck.Timeout = 30 * time.Second

	want := map[string]string{}
	for i := 0; i < 50; i++ {
		k, v := fmt.Sprintf("user:%d", i), fmt.Sprintf("profile-%d", i)
		if err := ck.Put(k, v); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}

	// Add a second group: half the shards migrate over real HTTP.
	if err := ctl.Join(map[int][]string{101: g101}); err != nil {
		t.Fatal(err)
	}
	for k, v := range want {
		got, err := ck.Get(k)
		if err != nil || got != v {
			t.Fatalf("after join: %s = %q (%v), want %q", k, got, err, v)
		}
	}

	// Both groups must now hold data, and the controller's view must match.
	cfg, err := ctl.Query(-1)
	if err != nil || len(cfg.Groups) != 2 {
		t.Fatalf("config %+v, err %v", cfg, err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		ok := true
		for _, addrs := range [][]string{g100, g101} {
			leader := waitForLeaderShard(t, addrs)
			st := status(t, addrs[leader])
			if keys, _ := st["keys"].(float64); keys == 0 || st["config_num"].(float64) != float64(cfg.Num) {
				ok = false
			}
		}
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("groups never settled with data on both")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func waitForLeaderShard(t *testing.T, addrs []string) int {
	t.Helper()
	return waitForLeader(t, addrs, nil)
}

func TestConfigValidation(t *testing.T) {
	bad := []node.Config{
		{Role: node.RoleKV, ID: 3, Addr: "127.0.0.1:0", Peers: []string{"a", "b", "c"}},
		{Role: node.RoleKV, ID: 0, Peers: []string{"a"}},
		{Role: "mystery", ID: 0, Addr: "127.0.0.1:0", Peers: []string{"a"}},
		{Role: node.RoleShard, ID: 0, Addr: "127.0.0.1:0", Peers: []string{"a"}, GID: 0, Controllers: []string{"c"}},
		{Role: node.RoleShard, ID: 0, Addr: "127.0.0.1:0", Peers: []string{"a"}, GID: 5},
	}
	for i, cfg := range bad {
		if err := node.Run(context.Background(), cfg); err == nil {
			t.Errorf("case %d: expected a validation error", i)
		}
	}
}
