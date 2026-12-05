// Command raftkv-cli talks to a running raftkv cluster.
//
//	raftkv-cli kv     -servers a,b,c  put|get|append|delete ...
//	raftkv-cli status -servers a,b,c
//	raftkv-cli ctl    -servers a,b,c  join|leave|move|query ...
//	raftkv-cli skv    -ctrler  a,b,c  put|get|append|delete ...
//
// Server lists can also come from RAFTKV_SERVERS / RAFTKV_CTRLER.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/shardctrler"
	"github.com/your-username/raftkv/internal/shardkv"
	"github.com/your-username/raftkv/internal/transport"
)

const usage = `raftkv-cli: client for a raftkv cluster

Usage:
  raftkv-cli kv     [-servers a,b,c] [-timeout 10s] get <key>
  raftkv-cli kv     [-servers a,b,c] [-timeout 10s] put <key> <value>
  raftkv-cli kv     [-servers a,b,c] [-timeout 10s] append <key> <value>
  raftkv-cli kv     [-servers a,b,c] [-timeout 10s] delete <key>
  raftkv-cli status [-servers a,b,c]
  raftkv-cli ctl    [-servers a,b,c] join <gid>=<addr,addr,...> [<gid>=...]
  raftkv-cli ctl    [-servers a,b,c] leave <gid> [<gid>...]
  raftkv-cli ctl    [-servers a,b,c] move <shard> <gid>
  raftkv-cli ctl    [-servers a,b,c] query [<config-number>]
  raftkv-cli skv    [-ctrler a,b,c]  get|put|append|delete ...

-servers / -ctrler default to $RAFTKV_SERVERS / $RAFTKV_CTRLER.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "kv":
		err = runKV(os.Args[2:])
	case "status":
		err = runStatus(os.Args[2:])
	case "ctl":
		err = runCtl(os.Args[2:])
	case "skv":
		err = runShardKV(os.Args[2:])
	case "-h", "--help", "help":
		fmt.Print(usage)
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", os.Args[1], usage)
		os.Exit(2)
	}
	if err != nil {
		if errors.Is(err, kv.ErrKeyNotFound) {
			fmt.Fprintln(os.Stderr, "key not found")
			os.Exit(1)
		}
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func listFlag(fs *flag.FlagSet, name, env, help string) *string {
	return fs.String(name, os.Getenv(env), help)
}

func split(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// clients dials every address. The per-call HTTP timeout is generous: a server
// may hold a request for up to its commit timeout, and the clerk's own -timeout
// governs how long the CLI keeps retrying overall.
func clients(addrs []string) []transport.Client {
	out := make([]transport.Client, len(addrs))
	for i, a := range addrs {
		out[i] = transport.NewHTTPClient(a, 15*time.Second)
	}
	return out
}

func needArgs(args []string, n int, form string) error {
	if len(args) != n {
		return fmt.Errorf("usage: %s", form)
	}
	return nil
}

func runKV(argv []string) error {
	fs := flag.NewFlagSet("kv", flag.ExitOnError)
	servers := listFlag(fs, "servers", "RAFTKV_SERVERS", "comma-separated node addresses")
	timeout := fs.Duration("timeout", 10*time.Second, "give up after this long")
	_ = fs.Parse(argv)
	addrs := split(*servers)
	if len(addrs) == 0 {
		return errors.New("no servers: pass -servers or set RAFTKV_SERVERS")
	}
	if fs.NArg() == 0 {
		return errors.New("missing operation (get|put|append|delete)")
	}
	ck := kv.NewClerk(clients(addrs))
	ck.Timeout = *timeout
	op, args := fs.Arg(0), fs.Args()[1:]
	switch op {
	case "get":
		if err := needArgs(args, 1, "kv get <key>"); err != nil {
			return err
		}
		v, err := ck.Get(args[0])
		if err != nil {
			return err
		}
		fmt.Println(v)
	case "put":
		if err := needArgs(args, 2, "kv put <key> <value>"); err != nil {
			return err
		}
		return ck.Put(args[0], args[1])
	case "append":
		if err := needArgs(args, 2, "kv append <key> <value>"); err != nil {
			return err
		}
		return ck.Append(args[0], args[1])
	case "delete":
		if err := needArgs(args, 1, "kv delete <key>"); err != nil {
			return err
		}
		return ck.Delete(args[0])
	default:
		return fmt.Errorf("unknown kv operation %q", op)
	}
	return nil
}

func runShardKV(argv []string) error {
	fs := flag.NewFlagSet("skv", flag.ExitOnError)
	ctrl := listFlag(fs, "ctrler", "RAFTKV_CTRLER", "comma-separated shard controller addresses")
	timeout := fs.Duration("timeout", 15*time.Second, "give up after this long")
	_ = fs.Parse(argv)
	addrs := split(*ctrl)
	if len(addrs) == 0 {
		return errors.New("no controllers: pass -ctrler or set RAFTKV_CTRLER")
	}
	if fs.NArg() == 0 {
		return errors.New("missing operation (get|put|append|delete)")
	}
	ck := shardkv.NewClerk(clients(addrs), transport.HTTPDialer(15*time.Second))
	ck.Timeout = *timeout
	op, args := fs.Arg(0), fs.Args()[1:]
	switch op {
	case "get":
		if err := needArgs(args, 1, "skv get <key>"); err != nil {
			return err
		}
		v, err := ck.Get(args[0])
		if err != nil {
			return err
		}
		fmt.Println(v)
	case "put":
		if err := needArgs(args, 2, "skv put <key> <value>"); err != nil {
			return err
		}
		return ck.Put(args[0], args[1])
	case "append":
		if err := needArgs(args, 2, "skv append <key> <value>"); err != nil {
			return err
		}
		return ck.Append(args[0], args[1])
	case "delete":
		if err := needArgs(args, 1, "skv delete <key>"); err != nil {
			return err
		}
		return ck.Delete(args[0])
	default:
		return fmt.Errorf("unknown skv operation %q", op)
	}
	return nil
}

func runCtl(argv []string) error {
	fs := flag.NewFlagSet("ctl", flag.ExitOnError)
	servers := listFlag(fs, "servers", "RAFTKV_CTRLER", "comma-separated shard controller addresses")
	timeout := fs.Duration("timeout", 15*time.Second, "give up after this long")
	_ = fs.Parse(argv)
	addrs := split(*servers)
	if len(addrs) == 0 {
		return errors.New("no controllers: pass -servers or set RAFTKV_CTRLER")
	}
	if fs.NArg() == 0 {
		return errors.New("missing operation (join|leave|move|query)")
	}
	ck := shardctrler.NewClerk(clients(addrs))
	ck.Timeout = *timeout
	op, args := fs.Arg(0), fs.Args()[1:]
	switch op {
	case "join":
		if len(args) == 0 {
			return errors.New("usage: ctl join <gid>=<addr,addr,...> [<gid>=...]")
		}
		groups := make(map[int][]string)
		for _, a := range args {
			gidStr, list, ok := strings.Cut(a, "=")
			gid, err := strconv.Atoi(gidStr)
			if !ok || err != nil || gid <= 0 || len(split(list)) == 0 {
				return fmt.Errorf("bad group %q: want <gid>=<addr,addr,...> with gid > 0", a)
			}
			groups[gid] = split(list)
		}
		return ck.Join(groups)
	case "leave":
		var gids []int
		for _, a := range args {
			gid, err := strconv.Atoi(a)
			if err != nil {
				return fmt.Errorf("bad gid %q", a)
			}
			gids = append(gids, gid)
		}
		if len(gids) == 0 {
			return errors.New("usage: ctl leave <gid> [<gid>...]")
		}
		return ck.Leave(gids)
	case "move":
		if err := needArgs(args, 2, "ctl move <shard> <gid>"); err != nil {
			return err
		}
		shard, err1 := strconv.Atoi(args[0])
		gid, err2 := strconv.Atoi(args[1])
		if err1 != nil || err2 != nil {
			return errors.New("shard and gid must be integers")
		}
		return ck.Move(shard, gid)
	case "query":
		num := -1
		if len(args) > 0 {
			n, err := strconv.Atoi(args[0])
			if err != nil {
				return fmt.Errorf("bad config number %q", args[0])
			}
			num = n
		}
		cfg, err := ck.Query(num)
		if err != nil {
			return err
		}
		fmt.Printf("configuration %d\n", cfg.Num)
		for _, gid := range cfg.GIDs() {
			fmt.Printf("  group %-4d shards %v  servers %s\n", gid, cfg.ShardsOf(gid), strings.Join(cfg.Groups[gid], ","))
		}
		if len(cfg.Groups) == 0 {
			fmt.Println("  (no groups)")
		}
	default:
		return fmt.Errorf("unknown ctl operation %q", op)
	}
	return nil
}

func runStatus(argv []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	servers := listFlag(fs, "servers", "RAFTKV_SERVERS", "comma-separated node addresses")
	_ = fs.Parse(argv)
	addrs := split(*servers)
	if len(addrs) == 0 {
		return errors.New("no servers: pass -servers or set RAFTKV_SERVERS")
	}
	hc := &http.Client{Timeout: 3 * time.Second}
	fmt.Printf("%-22s %-10s %-6s %-8s %-8s %s\n", "NODE", "ROLE", "TERM", "COMMIT", "LEADER", "NOTES")
	for _, a := range addrs {
		resp, err := hc.Get(transport.NormalizeAddr(a) + "/v1/status")
		if err != nil {
			fmt.Printf("%-22s unreachable\n", a)
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var st struct {
			Raft struct {
				Role        string `json:"role"`
				Term        int    `json:"term"`
				CommitIndex int    `json:"commit_index"`
				LeaderID    int    `json:"leader_id"`
				SnapIndex   int    `json:"snapshot_index"`
			} `json:"raft"`
			GID       int `json:"gid"`
			ConfigNum int `json:"config_num"`
			Keys      int `json:"keys"`
		}
		if err := json.Unmarshal(body, &st); err != nil {
			fmt.Printf("%-22s bad response\n", a)
			continue
		}
		notes := fmt.Sprintf("snapshot@%d", st.Raft.SnapIndex)
		if st.GID != 0 {
			notes += fmt.Sprintf(" gid=%d config=%d keys=%d", st.GID, st.ConfigNum, st.Keys)
		}
		fmt.Printf("%-22s %-10s %-6d %-8d %-8d %s\n", a, st.Raft.Role, st.Raft.Term, st.Raft.CommitIndex, st.Raft.LeaderID, notes)
	}
	return nil
}
