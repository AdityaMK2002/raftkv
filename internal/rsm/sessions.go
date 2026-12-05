package rsm

// Session remembers the last request a client had applied and its result.
type Session struct {
	Seq    int64
	Result []byte
}

// Sessions deduplicates client requests so that retries are applied exactly
// once. Every client picks a random id and numbers its requests 1, 2, 3, ...
// with at most one request outstanding at a time. A request is a duplicate if
// its sequence number is not greater than the last one applied for that
// client; if it is the very last one, the cached result is replayed.
//
// Sessions must be updated only from StateMachine.Apply, so that every replica
// builds the same table, and must be included in snapshots. The zero value is
// ready to use and the type is safe to gob/JSON encode.
type Sessions struct {
	Table map[int64]Session
}

// Check reports whether (client, seq) was already applied. If so, result is
// the cached result when seq is the client's latest request, and nil for older
// ones (their caller has long since moved on).
func (s *Sessions) Check(client, seq int64) (result []byte, duplicate bool) {
	cur, ok := s.Table[client]
	if !ok || seq > cur.Seq {
		return nil, false
	}
	if seq == cur.Seq {
		return cur.Result, true
	}
	return nil, true
}

// Record stores the result of (client, seq).
func (s *Sessions) Record(client, seq int64, result []byte) {
	if s.Table == nil {
		s.Table = make(map[int64]Session)
	}
	s.Table[client] = Session{Seq: seq, Result: result}
}

// Len returns the number of tracked clients.
func (s *Sessions) Len() int { return len(s.Table) }

// Clone returns a deep copy.
func (s *Sessions) Clone() Sessions {
	out := Sessions{}
	if len(s.Table) > 0 {
		out.Table = make(map[int64]Session, len(s.Table))
		for k, v := range s.Table {
			out.Table[k] = Session{Seq: v.Seq, Result: append([]byte(nil), v.Result...)}
		}
	}
	return out
}
