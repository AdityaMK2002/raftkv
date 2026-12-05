package node

import (
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/transport"
)

const maxValueBytes = 8 << 20

// registerREST exposes the key-value store over plain HTTP, handy with curl:
//
//	PUT    /v1/keys/{key}   body = value   -> set
//	GET    /v1/keys/{key}                  -> value (404 if missing)
//	PATCH  /v1/keys/{key}   body = suffix  -> append
//	DELETE /v1/keys/{key}                  -> delete
//
// Requests sent to a follower are answered with a 307 redirect to the leader
// (which curl follows with -L). These endpoints carry no client session, so a
// request retried by the HTTP client after an ambiguous failure is not
// deduplicated; use the RPC clerk (raftkv-cli) when exactly-once appends matter.
func registerREST(mux *http.ServeMux, srv *kv.Server, peers []string) {
	handle := func(op kv.OpType, readBody bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			key := r.PathValue("key")
			args := &kv.CommandArgs{Op: op, Key: key}
			if readBody {
				body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueBytes))
				if err != nil {
					http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
					return
				}
				args.Value = string(body)
			}
			var reply kv.CommandReply
			srv.Command(args, &reply)
			switch reply.Err {
			case kv.OK:
				if op == kv.OpGet {
					w.Header().Set("Content-Type", "text/plain; charset=utf-8")
					_, _ = w.Write([]byte(reply.Value))
					return
				}
				w.WriteHeader(http.StatusNoContent)
			case kv.ErrNoKey:
				http.Error(w, "key not found", http.StatusNotFound)
			case kv.ErrWrongLeader:
				if h := reply.Leader; h >= 0 && h < len(peers) {
					target := transport.NormalizeAddr(peers[h]) + "/v1/keys/" + url.PathEscape(key)
					http.Redirect(w, r, target, http.StatusTemporaryRedirect)
					return
				}
				w.Header().Set("Retry-After", strconv.Itoa(1))
				http.Error(w, "no leader known; retry shortly", http.StatusServiceUnavailable)
			case kv.ErrTimeout:
				http.Error(w, "timed out waiting for the cluster to commit", http.StatusGatewayTimeout)
			default:
				http.Error(w, string(reply.Err), http.StatusBadRequest)
			}
		}
	}
	mux.HandleFunc("GET /v1/keys/{key}", handle(kv.OpGet, false))
	mux.HandleFunc("PUT /v1/keys/{key}", handle(kv.OpPut, true))
	mux.HandleFunc("PATCH /v1/keys/{key}", handle(kv.OpAppend, true))
	mux.HandleFunc("DELETE /v1/keys/{key}", handle(kv.OpDelete, false))
}
