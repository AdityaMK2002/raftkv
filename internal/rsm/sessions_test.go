package rsm

import "testing"

func TestSessionsCheckAndRecord(t *testing.T) {
	var s Sessions // the zero value must be usable
	if _, dup := s.Check(1, 1); dup {
		t.Fatal("nothing recorded yet")
	}
	s.Record(1, 1, []byte("r1"))
	if res, dup := s.Check(1, 1); !dup || string(res) != "r1" {
		t.Fatalf("latest request should replay its result, got %q dup=%v", res, dup)
	}
	if _, dup := s.Check(1, 2); dup {
		t.Fatal("a newer sequence number is not a duplicate")
	}
	s.Record(1, 2, []byte("r2"))
	if res, dup := s.Check(1, 1); !dup || res != nil {
		t.Fatalf("an older request is a duplicate with no result, got %q dup=%v", res, dup)
	}
	if res, dup := s.Check(1, 2); !dup || string(res) != "r2" {
		t.Fatalf("got %q dup=%v", res, dup)
	}
	if _, dup := s.Check(2, 1); dup {
		t.Fatal("sessions are per client")
	}
	if s.Len() != 1 {
		t.Fatalf("len %d", s.Len())
	}
}

func TestSessionsCloneIsDeep(t *testing.T) {
	var s Sessions
	s.Record(1, 1, []byte("abc"))
	c := s.Clone()
	s.Record(1, 2, []byte("new"))
	s.Table[1].Result[0] = 'X' // mutate the original's buffer in place
	if res, dup := c.Check(1, 1); !dup || string(res) != "abc" {
		t.Fatalf("clone was affected by changes to the original: %q", res)
	}
	var empty Sessions
	if cl := empty.Clone(); cl.Len() != 0 {
		t.Fatal("clone of empty should be empty")
	}
}
