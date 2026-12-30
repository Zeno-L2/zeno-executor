package supervisor

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// logRec returns a readable record for domain d and batch b whose hashes derive from tag.
func logRec(d uint32, b uint64, tag byte) SendRecord {
	return SendRecord{
		DomainID: d,
		Method:   definition.SettlementSubmitBatchMethodName,
		BatchID:  b,
		Height:   7,
		Hash:     types.Hash{tag},
		DataHash: types.Hash{tag, 0x01},
	}
}

// logRecLine returns r as the log writes it, one line without its newline.
func logRecLine(r SendRecord) string {
	s := fmt.Sprintf(`{"version":1,"domainId":%d,"method":%q,"batchId":%d,"accountHeight":%d,"hash":"%s","dataHash":"%s"`,
		r.DomainID, r.Method, r.BatchID, r.Height, r.Hash, r.DataHash)
	if r.Outcome != "" {
		s += fmt.Sprintf(`,"outcome":%q`, string(r.Outcome))
	}
	return s + "}"
}

// writtenLines returns rs as the log writes them: version 2, every
// line carrying its outbox id.
func writtenLines(rs ...SendRecord) string {
	var sb strings.Builder
	for _, r := range rs {
		line := logRecLine(r)
		line = strings.Replace(line, `"version":1`, `"version":2`, 1)
		line = strings.Replace(line, fmt.Sprintf(`"dataHash":"%s"`, r.DataHash), fmt.Sprintf(`"dataHash":"%s","outboxId":"%s"`, r.DataHash, r.OutboxID), 1)
		sb.WriteString(line + "\n")
	}
	return sb.String()
}

func logResolved(r SendRecord, o Outcome) SendRecord {
	r.Outcome = o
	return r
}

func logLines(rs ...SendRecord) string {
	var sb strings.Builder
	for _, r := range rs {
		sb.WriteString(logRecLine(r) + "\n")
	}
	return sb.String()
}

func writeLog(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func readLog(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func newLogPath(t *testing.T) string {
	return filepath.Join(t.TempDir(), "x.submissions.jsonl")
}

func mustOpenLog(t *testing.T, path string) *fileLog {
	t.Helper()
	l, err := openSendLog(path)
	if err != nil {
		t.Fatalf("openSendLog: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func TestSendLogRoundTrip(t *testing.T) {
	path := newLogPath(t)
	l := mustOpenLog(t, path)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v, want 0600", fi.Mode().Perm())
	}

	r := logRec(1, 3, 0xaa)
	if err := l.Sent(r); err != nil {
		t.Fatal(err)
	}
	if got, ok := l.Last(); !ok || got != r {
		t.Fatalf("Last = %+v, %v; want %+v", got, ok, r)
	}
	acc := logResolved(r, OutcomeAccepted)
	if err := l.Resolved(acc); err != nil {
		t.Fatal(err)
	}
	if got, _ := l.Last(); got != acc {
		t.Fatalf("Last = %+v, want %+v", got, acc)
	}

	want := fmt.Sprintf(`{"version":2,"domainId":1,"method":%q,"batchId":3,"accountHeight":7,"hash":"%s","dataHash":"%s","outboxId":"%s"}`, r.Method, r.Hash, r.DataHash, types.ZeroHash) + "\n" +
		fmt.Sprintf(`{"version":2,"domainId":1,"method":%q,"batchId":3,"accountHeight":7,"hash":"%s","dataHash":"%s","outboxId":"%s","outcome":"accepted"}`, r.Method, r.Hash, r.DataHash, types.ZeroHash) + "\n"
	if got := readLog(t, path); got != want {
		t.Fatalf("file = %q, want %q", got, want)
	}

	l.Close()
	l2 := mustOpenLog(t, path)
	if got, _ := l2.Last(); got != acc {
		t.Fatalf("reopened Last = %+v, want %+v", got, acc)
	}
	if l2.unreadable != nil {
		t.Fatalf("unreadable = %v, want nil", l2.unreadable)
	}
}

func TestSendLogReplay(t *testing.T) {
	a := logRec(1, 3, 0xaa)

	t.Run("sent only", func(t *testing.T) {
		path := newLogPath(t)
		l := mustOpenLog(t, path)
		if err := l.Sent(a); err != nil {
			t.Fatal(err)
		}
		l.Close()
		if got, ok := mustOpenLog(t, path).Last(); !ok || got != a {
			t.Fatalf("Last = %+v, %v; want %+v unresolved", got, ok, a)
		}
	})

	t.Run("abandoned", func(t *testing.T) {
		path := newLogPath(t)
		l := mustOpenLog(t, path)
		ab := logResolved(a, OutcomeAbandoned)
		if err := l.Sent(a); err != nil {
			t.Fatal(err)
		}
		if err := l.Resolved(ab); err != nil {
			t.Fatal(err)
		}
		l.Close()
		if got, _ := mustOpenLog(t, path).Last(); got != ab {
			t.Fatalf("Last = %+v, want %+v", got, ab)
		}
	})

	t.Run("an outcome with another hash is ignored", func(t *testing.T) {
		path := newLogPath(t)
		l := mustOpenLog(t, path)
		other := logResolved(logRec(1, 4, 0xbb), OutcomeAccepted)
		if err := l.Sent(a); err != nil {
			t.Fatal(err)
		}
		if err := l.Resolved(other); err != nil {
			t.Fatal(err)
		}
		l.Close()
		if got, _ := mustOpenLog(t, path).Last(); got != a {
			t.Fatalf("Last = %+v, want %+v unresolved", got, a)
		}
		if got, want := readLog(t, path), writtenLines(a, other); got != want {
			t.Fatalf("file = %q, want both lines %q", got, want)
		}
	})
}

func TestSendLogAccepted(t *testing.T) {
	d1b3, d1b4 := logRec(1, 3, 0x10), logRec(1, 4, 0x11)
	d2b0, d2b1 := logRec(2, 0, 0x20), logRec(2, 1, 0x21)
	acc := logResolved(d2b1, OutcomeAccepted)
	acc.Hash = types.Hash{0x99}
	cur := logLines(d1b3, logResolved(d1b3, OutcomeAccepted),
		d2b0, logResolved(d2b0, OutcomeRejected),
		d1b4, logResolved(d1b4, OutcomeAccepted),
		d2b1, acc)

	t.Run("latest per domain", func(t *testing.T) {
		path := newLogPath(t)
		writeLog(t, path, cur)
		if got, want := mustOpenLog(t, path).accepted, map[uint32]uint64{1: 4}; !reflect.DeepEqual(got, want) {
			t.Fatalf("accepted = %v, want %v", got, want)
		}
	})

	t.Run("the rotated file is replayed first", func(t *testing.T) {
		path := newLogPath(t)
		writeLog(t, path, cur)
		d2b7, d1b9 := logRec(2, 7, 0x30), logRec(1, 9, 0x31)
		writeLog(t, path+".1", logLines(d2b7, logResolved(d2b7, OutcomeAccepted), d1b9, logResolved(d1b9, OutcomeAccepted)))
		if got, want := mustOpenLog(t, path).accepted, map[uint32]uint64{1: 4, 2: 7}; !reflect.DeepEqual(got, want) {
			t.Fatalf("accepted = %v, want %v", got, want)
		}
	})

	t.Run("none", func(t *testing.T) {
		path := newLogPath(t)
		writeLog(t, path, logLines(d1b3, logResolved(d1b3, OutcomeRejected)))
		if got := mustOpenLog(t, path).accepted; len(got) != 0 {
			t.Fatalf("accepted = %v, want none", got)
		}
	})
}

func TestSendLogTornTail(t *testing.T) {
	first, second := logRec(1, 1, 0x01), logRec(1, 2, 0x02)
	head := logLines(first)
	nul := func(n int) string { return strings.Repeat("\x00", n) }
	secondLine := logRecLine(second)
	cases := map[string]string{
		"a prefix of a line":       `{"version":1,"domainId":1,"meth`,
		"a record with no newline": secondLine,
		"a tail of NUL bytes":      nul(40),
		"a line with a NUL start":  nul(20) + secondLine[20:] + "\n",
	}
	for name, tail := range cases {
		t.Run(name, func(t *testing.T) {
			out := captureLog(t)
			path := newLogPath(t)
			writeLog(t, path, head+tail)
			l := mustOpenLog(t, path)
			if got := readLog(t, path); got != head {
				t.Fatalf("file = %q, want only the first line", got)
			}
			if n := strings.Count(out.String(), "incomplete last line"); n != 1 {
				t.Fatalf("log has %d incomplete-line warnings, want 1: %q", n, out.String())
			}
			if got, _ := l.Last(); got != first {
				t.Fatalf("Last = %+v, want %+v", got, first)
			}
			if err := l.Sent(second); err != nil {
				t.Fatal(err)
			}
			l.Close()
			if got, _ := mustOpenLog(t, path).Last(); got != second {
				t.Fatalf("reopened Last = %+v, want %+v", got, second)
			}
		})
	}

	t.Run("only a torn line", func(t *testing.T) {
		path := newLogPath(t)
		writeLog(t, path, nul(30)+"\n")
		l := mustOpenLog(t, path)
		if l.size != 0 {
			t.Fatalf("size = %d, want 0", l.size)
		}
		if _, ok := l.Last(); ok {
			t.Fatal("Last is ok on an empty log")
		}
	})
}

// TestSendLogSyncsWhatItReads opens a log whose last line an earlier
// process may have written and not synced.
func TestSendLogSyncsWhatItReads(t *testing.T) {
	defer func(f func(*os.File) error) { syncFile = f }(syncFile)
	r := logRec(1, 1, 0x01)
	for name, content := range map[string]string{
		"complete lines": logLines(r),
		"a torn line":    logLines(r) + `{"version":1,"domainId":1,"meth`,
	} {
		t.Run(name, func(t *testing.T) {
			captureLog(t)
			path := newLogPath(t)
			writeLog(t, path, content)
			var synced []string
			syncFile = func(f *os.File) error {
				if fi, err := f.Stat(); err != nil || fi.IsDir() {
					return err
				}
				synced = append(synced, f.Name()+": "+readLog(t, path))
				return nil
			}
			l := mustOpenLog(t, path)
			defer l.Close()
			if want := []string{path + ": " + logLines(r)}; !slices.Equal(synced, want) {
				t.Fatalf("synced %q, want %q", synced, want)
			}
		})
	}

	t.Run("a failed sync", func(t *testing.T) {
		path := newLogPath(t)
		writeLog(t, path, logLines(r))
		syncFile = func(*os.File) error { return errors.New("no space left") }
		if _, err := openSendLog(path); err == nil || !strings.Contains(err.Error(), "no space left") {
			t.Fatalf("err = %v, want the failed sync", err)
		}
	})
}

func TestSendLogDamagedLine(t *testing.T) {
	r := logRec(1, 1, 0x01)
	good := logRecLine(r)
	bad := map[string]string{
		"not json":     "not json",
		"empty":        "",
		"two records":  good + good,
		"no version":   strings.Replace(good, `"version":1,`, "", 1),
		"version zero": strings.Replace(good, `"version":1`, `"version":0`, 1),
		"wrong type":   strings.Replace(good, `"domainId":1`, `"domainId":"x"`, 1),
		"zero hash":    strings.Replace(good, r.Hash.String(), types.ZeroHash.String(), 1),
		"a NUL byte":   strings.Replace(good, `"batchId":1`, "\x00\"batchId\":1", 1),
	}
	for name, line := range bad {
		t.Run(name, func(t *testing.T) {
			path := newLogPath(t)
			content := good + "\n" + line + "\n" + good + "\n"
			writeLog(t, path, content)
			_, err := openSendLog(path)
			if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "line 2") {
				t.Fatalf("err = %v, want one naming %s and line 2", err, path)
			}
			if got := readLog(t, path); got != content {
				t.Fatal("the file changed")
			}
		})
	}

	t.Run("a damaged last line with a newline is not torn", func(t *testing.T) {
		path := newLogPath(t)
		writeLog(t, path, good+"\n"+good+"\nnot json\n")
		if _, err := openSendLog(path); err == nil || !strings.Contains(err.Error(), "line 3") {
			t.Fatalf("err = %v, want line 3", err)
		}
	})

	t.Run("the rotated file", func(t *testing.T) {
		path := newLogPath(t)
		writeLog(t, path+".1", "not json\n")
		_, err := openSendLog(path)
		if err == nil || !strings.Contains(err.Error(), path+".1") || !strings.Contains(err.Error(), "line 1") {
			t.Fatalf("err = %v, want one naming %s.1 and line 1", err, path)
		}
		if strings.Contains(err.Error(), "forgets any send") {
			t.Fatalf("err = %v: the rotated file holds no pending send", err)
		}
		if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
			t.Fatalf("the current file exists after a failed open: %v", statErr)
		}
	})
}

func TestSendLogRotation(t *testing.T) {
	path := newLogPath(t)
	l := mustOpenLog(t, path)
	l.limit = 1
	writeLog(t, path+".1", "old\n")

	a, b := logRec(1, 1, 0x01), logRec(1, 2, 0x02)
	accA := logResolved(a, OutcomeAccepted)
	for _, err := range []error{l.Sent(a), l.Resolved(accA), l.Sent(b)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got, want := readLog(t, path+".1"), writtenLines(a, accA); got != want {
		t.Fatalf(".1 = %q, want %q", got, want)
	}
	if got, want := readLog(t, path), writtenLines(b); got != want {
		t.Fatalf("file = %q, want %q", got, want)
	}
	l.Close()

	l2 := mustOpenLog(t, path)
	if got, _ := l2.Last(); got != b {
		t.Fatalf("Last = %+v, want %+v unresolved", got, b)
	}
	l2.Close()

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	l3 := mustOpenLog(t, path)
	if got, _ := l3.Last(); got != accA {
		t.Fatalf("Last = %+v, want %+v", got, accA)
	}
	if fi, err := os.Stat(path); err != nil || fi.Size() != 0 || fi.Mode().Perm() != 0o600 {
		t.Fatalf("current file = %v, %v; want empty with mode 0600", fi, err)
	}
}

func TestSendLogFailureIsSticky(t *testing.T) {
	t.Run("write", func(t *testing.T) {
		path := newLogPath(t)
		l := mustOpenLog(t, path)
		c := logRec(1, 1, 0x03)
		if err := l.Sent(c); err != nil {
			t.Fatal(err)
		}
		before := readLog(t, path)
		l.f.Close()

		err := l.Sent(logRec(1, 2, 0x01))
		if err == nil || !strings.Contains(err.Error(), path) {
			t.Fatalf("Sent err = %v, want one naming %s", err, path)
		}
		if got, _ := l.Last(); got != c {
			t.Fatalf("Last = %+v after a failed Sent, want %+v", got, c)
		}

		f, ferr := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o600)
		if ferr != nil {
			t.Fatal(ferr)
		}
		defer f.Close()
		l.f = f
		if err2 := l.Sent(logRec(1, 3, 0x02)); err2 == nil || err2.Error() != err.Error() {
			t.Fatalf("later Sent err = %v, want %v", err2, err)
		}
		if got := readLog(t, path); got != before {
			t.Fatalf("file = %q, want unchanged %q", got, before)
		}

		acc := logResolved(c, OutcomeAccepted)
		if err3 := l.Resolved(acc); err3 == nil {
			t.Fatal("Resolved returned no error")
		}
		if got, _ := l.Last(); got != acc {
			t.Fatalf("Last = %+v, want the outcome recorded in memory: %+v", got, acc)
		}
		if got := readLog(t, path); got != before {
			t.Fatal("Resolved wrote after a failure")
		}
	})

	t.Run("rotation", func(t *testing.T) {
		path := newLogPath(t)
		l := mustOpenLog(t, path)
		a := logRec(1, 1, 0x01)
		if err := l.Sent(a); err != nil {
			t.Fatal(err)
		}
		if err := l.Resolved(logResolved(a, OutcomeAccepted)); err != nil {
			t.Fatal(err)
		}
		before := readLog(t, path)
		l.limit = 1
		if err := os.MkdirAll(path+".1", 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path+".1", "keep"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}

		err := l.Sent(logRec(1, 2, 0x02))
		if err == nil || !strings.Contains(err.Error(), "rotating") {
			t.Fatalf("Sent err = %v, want a rotation error", err)
		}
		if got := readLog(t, path); got != before {
			t.Fatal("the current file changed")
		}
		if err := l.Sent(logRec(1, 3, 0x03)); err == nil {
			t.Fatal("a later Sent succeeded")
		}
	})
}

func TestSendLogUnreadableRecords(t *testing.T) {
	prefix := logLines(logRec(1, 3, 0x01), logResolved(logRec(1, 3, 0x01), OutcomeAccepted))
	h := types.Hash{0x02}
	u := fmt.Sprintf(`{"version":3,"domainId":2,"batchId":3,"hash":"%s","extra":1}`, h)
	open := func(t *testing.T, tail string) (*fileLog, string) {
		t.Helper()
		path := newLogPath(t)
		writeLog(t, path, prefix+tail)
		return mustOpenLog(t, path), path
	}
	want1 := map[uint32]uint64{1: 3}
	env := SendRecord{DomainID: 2, BatchID: 3, Hash: h}

	t.Run("another version", func(t *testing.T) {
		l, path := open(t, u+"\n")
		if got, _ := l.Last(); got != env {
			t.Fatalf("Last = %+v, want %+v", got, env)
		}
		for _, s := range []string{path, "line 3", "log-format version 3 is not 1 or 2"} {
			if l.unreadable == nil || !strings.Contains(l.unreadable.Error(), s) {
				t.Fatalf("unreadable = %v, want %q", l.unreadable, s)
			}
		}
		if !reflect.DeepEqual(l.accepted, want1) {
			t.Fatalf("accepted = %v, want %v", l.accepted, want1)
		}
	})

	good := logRec(2, 3, 0x02)
	base := logRecLine(good)
	fields := []struct{ name, from, to, why string }{
		{"method", `"method":` + fmt.Sprintf("%q", good.Method), `"method":"Other"`, "method"},
		{"height", `"accountHeight":7`, `"accountHeight":0`, "account height 0"},
		{"data hash", `,"dataHash":"` + good.DataHash.String() + `"`, "", "no data hash"},
		{"bad type", `"accountHeight":7`, `"accountHeight":"x"`, "accountHeight"},
	}
	for _, f := range fields {
		t.Run(f.name, func(t *testing.T) {
			line := strings.Replace(base, f.from, f.to, 1)
			if line == base {
				t.Fatal("the test line was not changed")
			}
			l, _ := open(t, line+"\n")
			if got, _ := l.Last(); got != env {
				t.Fatalf("Last = %+v, want %+v", got, env)
			}
			if l.unreadable == nil || !strings.Contains(l.unreadable.Error(), f.why) {
				t.Fatalf("unreadable = %v, want %q", l.unreadable, f.why)
			}
		})
	}

	t.Run("an unreadable send then its unreadable outcome", func(t *testing.T) {
		l, _ := open(t, u+"\n"+strings.Replace(u, "}", `,"outcome":"accepted"}`, 1)+"\n")
		if got, _ := l.Last(); got.Outcome != OutcomeAccepted || l.unreadable != nil {
			t.Fatalf("Last = %+v, unreadable = %v; want accepted and nil", got, l.unreadable)
		}
		if !reflect.DeepEqual(l.accepted, want1) {
			t.Fatalf("accepted = %v, want %v", l.accepted, want1)
		}
	})

	t.Run("an unreadable outcome line does not seed", func(t *testing.T) {
		acc := strings.Replace(logRecLine(logResolved(good, OutcomeAccepted)), `"method":`+fmt.Sprintf("%q", good.Method), `"method":"Other"`, 1)
		l, _ := open(t, base+"\n"+acc+"\n")
		if got, _ := l.Last(); got.Outcome != OutcomeAccepted || l.unreadable != nil {
			t.Fatalf("Last = %+v, unreadable = %v; want accepted and nil", got, l.unreadable)
		}
		if !reflect.DeepEqual(l.accepted, want1) {
			t.Fatalf("accepted = %v, want %v", l.accepted, want1)
		}
	})

	t.Run("a later readable send clears the reason", func(t *testing.T) {
		later := logRec(2, 4, 0x05)
		l, _ := open(t, u+"\n"+logRecLine(later)+"\n")
		if got, _ := l.Last(); got != later || l.unreadable != nil {
			t.Fatalf("Last = %+v, unreadable = %v; want %+v and nil", got, l.unreadable, later)
		}
	})

	t.Run("unknown fields are ignored", func(t *testing.T) {
		l, _ := open(t, strings.Replace(base, "}", `,"commitment":"00ff"}`, 1)+"\n")
		if got, _ := l.Last(); got != good || l.unreadable != nil {
			t.Fatalf("Last = %+v, unreadable = %v; want %+v and nil", got, l.unreadable, good)
		}
	})

	t.Run("the abandoned line resolves an unreadable send", func(t *testing.T) {
		l, path := open(t, u+"\n")
		ab := SendRecord{DomainID: 2, BatchID: 3, Hash: h, Outcome: OutcomeAbandoned}
		if err := l.Resolved(ab); err != nil {
			t.Fatal(err)
		}
		l.Close()
		l2 := mustOpenLog(t, path)
		if got, _ := l2.Last(); got.Outcome != OutcomeAbandoned || l2.unreadable != nil {
			t.Fatalf("Last = %+v, unreadable = %v; want abandoned and nil", got, l2.unreadable)
		}
	})
}

func TestSendLogRotationBoundary(t *testing.T) {
	a, b, c := logRec(1, 1, 0x01), logRec(1, 2, 0x02), logRec(1, 3, 0x03)

	t.Run("a log exactly at the limit rotates", func(t *testing.T) {
		path := newLogPath(t)
		l := mustOpenLog(t, path)
		if err := l.Sent(a); err != nil {
			t.Fatal(err)
		}
		l.limit = l.size
		if err := l.Sent(b); err != nil {
			t.Fatal(err)
		}
		if got, want := readLog(t, path+".1"), writtenLines(a); got != want {
			t.Fatalf(".1 = %q, want %q", got, want)
		}
	})

	t.Run("a log below the limit does not rotate", func(t *testing.T) {
		path := newLogPath(t)
		l := mustOpenLog(t, path)
		if err := l.Sent(a); err != nil {
			t.Fatal(err)
		}
		l.limit = l.size + 1
		if err := l.Sent(b); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(path + ".1"); !os.IsNotExist(err) {
			t.Fatalf("rotated below the limit: %v", err)
		}
	})

	t.Run("the new file has mode 0600 and counts only its own bytes", func(t *testing.T) {
		path := newLogPath(t)
		l := mustOpenLog(t, path)
		if err := l.Sent(a); err != nil {
			t.Fatal(err)
		}
		l.limit = l.size
		if err := l.Sent(b); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Stat(path)
		if err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("rotated file = %v, %v; want mode 0600", fi, err)
		}
		// a has no outcome, so the rotation copies it ahead of b.
		if want := int64(len(writtenLines(a, b))); l.size != want || fi.Size() != want {
			t.Fatalf("size = %d, file size = %d, want %d", l.size, fi.Size(), want)
		}
		// b's line is as long as a's, so a size that kept the old bytes would rotate again.
		l.limit = l.size + 1
		if err := l.Sent(c); err != nil {
			t.Fatal(err)
		}
		if got, want := readLog(t, path+".1"), writtenLines(a); got != want {
			t.Fatalf(".1 = %q, want %q", got, want)
		}
	})

	t.Run("a reopened log counts the bytes already in the file", func(t *testing.T) {
		path := newLogPath(t)
		writeLog(t, path, logLines(a))
		l := mustOpenLog(t, path)
		l.limit = 1
		if err := l.Sent(b); err != nil {
			t.Fatal(err)
		}
		if got, want := readLog(t, path+".1"), logLines(a); got != want {
			t.Fatalf(".1 = %q, want %q", got, want)
		}
		if got, want := readLog(t, path), writtenLines(a, b); got != want {
			t.Fatalf("file = %q, want %q", got, want)
		}
	})

	t.Run("a rotation failure stays after its cause is gone", func(t *testing.T) {
		path := newLogPath(t)
		l := mustOpenLog(t, path)
		if err := l.Sent(a); err != nil {
			t.Fatal(err)
		}
		l.limit = 1
		if err := os.MkdirAll(filepath.Join(path+".1", "keep"), 0o700); err != nil {
			t.Fatal(err)
		}
		first := l.Sent(b)
		if first == nil {
			t.Fatal("Sent succeeded with a directory at .1")
		}
		if err := os.RemoveAll(path + ".1"); err != nil {
			t.Fatal(err)
		}
		if err := l.Sent(c); err == nil || err.Error() != first.Error() {
			t.Fatalf("Sent err = %v, want the first error %v", err, first)
		}
		if got, want := readLog(t, path), writtenLines(a); got != want {
			t.Fatalf("file = %q, want only a", got)
		}
	})
}

func TestSendLogRotatedFileTail(t *testing.T) {
	a := logRec(1, 1, 0x01)
	acc := logResolved(a, OutcomeAccepted)
	path := newLogPath(t)
	writeLog(t, path+".1", logLines(a, acc)+`{"version":1,"domainId":1,"meth`)
	l := mustOpenLog(t, path)
	if want := map[uint32]uint64{1: 1}; !reflect.DeepEqual(l.accepted, want) {
		t.Fatalf("accepted = %v, want %v", l.accepted, want)
	}
}

// A directory that cannot be read cannot be fsynced, so these tests cover the directory sync
// failure paths. They need a user that the mode bits bind.
func TestSendLogDirectorySyncFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the mode bits do not bind root")
	}
	a, b := logRec(1, 1, 0x01), logRec(1, 2, 0x02)

	t.Run("open", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Chmod(dir, 0o300); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(dir, 0o700) })
		path := filepath.Join(dir, "x.submissions.jsonl")
		if _, err := openSendLog(path); err == nil || !strings.Contains(err.Error(), path) {
			t.Fatalf("openSendLog err = %v, want one naming %s", err, path)
		}
	})

	t.Run("rotation", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "x.submissions.jsonl")
		l := mustOpenLog(t, path)
		if err := l.Sent(a); err != nil {
			t.Fatal(err)
		}
		l.limit = 1
		if err := os.Chmod(dir, 0o300); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(dir, 0o700) })
		err := l.Sent(b)
		if err == nil || !strings.Contains(err.Error(), "rotating") {
			t.Fatalf("Sent err = %v, want a rotation error", err)
		}
		if err2 := l.Sent(logRec(1, 3, 0x03)); err2 == nil || err2.Error() != err.Error() {
			t.Fatalf("later Sent err = %v, want %v", err2, err)
		}
		if last, _ := l.Last(); last != a {
			t.Fatalf("Last = %+v, want %+v", last, a)
		}
	})
}

func TestSendLogVersion2Records(t *testing.T) {
	submit := logRec(1, 3, 0x01)
	relay := SendRecord{
		DomainID: 1, Method: definition.SettlementRelayMessageMethodName, BatchID: 9,
		Height: 7, Hash: types.Hash{0x02}, DataHash: types.Hash{0x02, 0x01}, OutboxID: types.Hash{0x0d},
	}
	release := SendRecord{
		DomainID: 1, Method: definition.SettlementReleaseWithdrawalsMethodName,
		Height: 7, Hash: types.Hash{0x03}, DataHash: types.Hash{0x03, 0x01},
	}

	t.Run("round trip", func(t *testing.T) {
		path := newLogPath(t)
		l := mustOpenLog(t, path)
		for _, r := range []SendRecord{submit, relay, release} {
			if err := l.Sent(r); err != nil {
				t.Fatal(err)
			}
			if err := l.Resolved(logResolved(r, OutcomeAccepted)); err != nil {
				t.Fatal(err)
			}
		}
		l.Close()
		lines := strings.Split(strings.TrimSuffix(readLog(t, path), "\n"), "\n")
		if len(lines) != 6 {
			t.Fatalf("%d lines, want 6", len(lines))
		}
		for i, r := range []SendRecord{submit, relay, release} {
			for k, want := range []SendRecord{r, logResolved(r, OutcomeAccepted)} {
				got, why, err := decodeSendRecord([]byte(lines[2*i+k]))
				if err != nil || why != nil || got != want {
					t.Fatalf("line %d decoded to %+v, %v, %v; want %+v", 2*i+k+1, got, why, err, want)
				}
			}
		}
		if got, _ := mustOpenLog(t, path).Last(); got != logResolved(release, OutcomeAccepted) {
			t.Fatalf("Last = %+v, want the accepted release", got)
		}
	})

	unreadable := func(t *testing.T, line, why string) {
		t.Helper()
		got, gotWhy, err := decodeSendRecord([]byte(line))
		if err != nil || gotWhy == nil || !strings.Contains(gotWhy.Error(), why) {
			t.Fatalf("decode = %+v, %v, %v; want unreadable with %q", got, gotWhy, err, why)
		}
	}

	t.Run("a version 1 line with method RelayMessage is unreadable", func(t *testing.T) {
		unreadable(t, logRecLine(relay), "not readable in log-format version 1")
	})

	t.Run("a relay line with no outbox id is unreadable", func(t *testing.T) {
		noID := relay
		noID.OutboxID = types.ZeroHash
		unreadable(t, strings.TrimSuffix(writtenLines(noID), "\n"), "no outbox id")
	})

	t.Run("another method is unreadable", func(t *testing.T) {
		line := strings.Replace(strings.TrimSuffix(writtenLines(submit), "\n"), `"method":"SubmitBatch"`, `"method":"Other"`, 1)
		unreadable(t, line, `method "Other" is not readable in log-format version 2`)
	})

	t.Run("an accepted relay does not seed the batch mark", func(t *testing.T) {
		path := newLogPath(t)
		writeLog(t, path, logLines(submit, logResolved(submit, OutcomeAccepted))+writtenLines(relay, logResolved(relay, OutcomeAccepted)))
		l := mustOpenLog(t, path)
		if want := map[uint32]uint64{1: 3}; !reflect.DeepEqual(l.accepted, want) {
			t.Fatalf("accepted = %v, want %v", l.accepted, want)
		}
	})
}

func TestSendLogLanes(t *testing.T) {
	batchA := logRec(1, 1, 0x01)
	relayB := SendRecord{
		DomainID: 1, Method: definition.SettlementRelayMessageMethodName, BatchID: 1, Height: 8,
		Hash: types.Hash{0x02}, DataHash: types.Hash{0x02, 0x01}, OutboxID: types.Hash{0x0d},
	}
	batchC := logRec(1, 2, 0x03)
	sent := func(t *testing.T, l *fileLog, rs ...SendRecord) {
		t.Helper()
		for _, r := range rs {
			if err := l.Sent(r); err != nil {
				t.Fatal(err)
			}
		}
	}
	resolved := func(t *testing.T, l *fileLog, r SendRecord, o Outcome) {
		t.Helper()
		if err := l.Resolved(logResolved(r, o)); err != nil {
			t.Fatal(err)
		}
	}
	reopen := func(t *testing.T, l *fileLog) *fileLog {
		t.Helper()
		l.Close()
		return mustOpenLog(t, l.path)
	}

	t.Run("each lane keeps its own unresolved record", func(t *testing.T) {
		l := mustOpenLog(t, newLogPath(t))
		sent(t, l, batchA, relayB)
		resolved(t, l, batchA, OutcomeAccepted)
		sent(t, l, batchC)
		for _, lg := range []*fileLog{l, reopen(t, l)} {
			if got, want := lg.Unresolved(), []SendRecord{batchC, relayB}; !reflect.DeepEqual(got, want) {
				t.Fatalf("Unresolved = %+v, want %+v", got, want)
			}
			if got, _ := lg.Last(); got != batchC {
				t.Fatalf("Last = %+v, want %+v", got, batchC)
			}
		}
		if got := reopen(t, l).accepted; !reflect.DeepEqual(got, map[uint32]uint64{1: batchA.BatchID}) {
			t.Fatalf("accepted = %v, want batch %d of domain 1", got, batchA.BatchID)
		}
	})

	t.Run("a resolved relay leaves no unresolved record", func(t *testing.T) {
		l := mustOpenLog(t, newLogPath(t))
		sent(t, l, relayB)
		resolved(t, l, relayB, OutcomeReceived)
		if got := reopen(t, l).Unresolved(); len(got) != 0 {
			t.Fatalf("Unresolved = %+v, want none", got)
		}
	})

	t.Run("an unreadable batch line stays unreadable beside a readable relay line", func(t *testing.T) {
		h := types.Hash{0x02}
		u := fmt.Sprintf(`{"version":3,"domainId":2,"batchId":3,"hash":"%s","extra":1}`, h)
		path := newLogPath(t)
		writeLog(t, path, u+"\n"+writtenLines(relayB))
		l := mustOpenLog(t, path)
		if l.unreadable == nil {
			t.Fatal("unreadable is nil, want the batch line's reason")
		}
		env := SendRecord{DomainID: 2, BatchID: 3, Hash: h}
		if got, want := l.Unresolved(), []SendRecord{env, relayB}; !reflect.DeepEqual(got, want) {
			t.Fatalf("Unresolved = %+v, want %+v", got, want)
		}
	})

	t.Run("a rotation copies each lane's unresolved record", func(t *testing.T) {
		l := mustOpenLog(t, newLogPath(t))
		l.limit = 1
		batchA2 := logRec(1, 3, 0x04)
		sent(t, l, relayB)
		sent(t, l, batchA)
		resolved(t, l, batchA, OutcomeAccepted)
		sent(t, l, batchA2)
		resolved(t, l, batchA2, OutcomeAccepted)
		if got, want := reopen(t, l).Unresolved(), []SendRecord{relayB}; !reflect.DeepEqual(got, want) {
			t.Fatalf("Unresolved = %+v, want %+v", got, want)
		}
	})

	t.Run("a rotation with both lanes unresolved keeps both records", func(t *testing.T) {
		l := mustOpenLog(t, newLogPath(t))
		l.limit = 1
		sent(t, l, relayB)
		sent(t, l, batchA)
		for _, lg := range []*fileLog{l, reopen(t, l)} {
			if got, want := lg.Unresolved(), []SendRecord{batchA, relayB}; !reflect.DeepEqual(got, want) {
				t.Fatalf("Unresolved = %+v, want %+v", got, want)
			}
		}
		l = mustOpenLog(t, l.path)
		l.limit = 1
		replaced := batchA
		replaced.Hash = types.Hash{0x44}
		sent(t, l, replaced)
		replaced.Hash = types.Hash{0x45}
		sent(t, l, replaced)
		if got, want := reopen(t, l).Unresolved(), []SendRecord{replaced, relayB}; !reflect.DeepEqual(got, want) {
			t.Fatalf("Unresolved = %+v, want %+v", got, want)
		}
	})
}

func TestSendLogRotationKeepsSignedData(t *testing.T) {
	path := newLogPath(t)
	l := mustOpenLog(t, path)
	l.limit = 1

	r := logRec(1, 3, 0xaa)
	r.DataHex = "0102ff"
	r.PreviousHex = types.Hash{0x06}.String()
	relay := func(tag byte) SendRecord {
		return SendRecord{
			DomainID: 1, Method: definition.SettlementRelayMessageMethodName, BatchID: 1, Height: 8,
			Hash: types.Hash{tag}, DataHash: types.Hash{tag, 0x01}, OutboxID: types.Hash{0x0d},
		}
	}
	x, y := relay(0xbb), relay(0xcc)
	x.DataHex = "03aa"
	x.PreviousHex = types.Hash{0x07}.String()

	// The second rotation drops the first file's lines, so the current
	// file holds r and x only as the copies the rotation wrote.
	for _, rec := range []SendRecord{r, x, y} {
		if err := l.Sent(rec); err != nil {
			t.Fatal(err)
		}
	}
	lines := strings.Split(strings.TrimSuffix(readLog(t, path), "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("current file has %d lines, want 3: %q", len(lines), lines)
	}
	for i, want := range []SendRecord{r, x, y} {
		got, unreadable, err := decodeSendRecord([]byte(lines[i]))
		if unreadable != nil || err != nil || got != want {
			t.Fatalf("line %d = %+v (unreadable %v, err %v), want %+v", i, got, unreadable, err, want)
		}
	}

	l.Close()
	if got, want := mustOpenLog(t, path).Unresolved(), []SendRecord{r, y}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Unresolved after reopen = %+v, want %+v", got, want)
	}
}

func TestSendLogKeepsTheSignedData(t *testing.T) {
	path := newLogPath(t)
	l := mustOpenLog(t, path)
	r := logRec(1, 3, 0xaa)
	r.DataHex = "0102ff"
	r.PreviousHex = types.Hash{0x06}.String()
	if err := l.Sent(r); err != nil {
		t.Fatal(err)
	}
	l.f.Close()

	got := mustOpenLog(t, path).Unresolved()
	if len(got) != 1 || got[0] != r {
		t.Fatalf("Unresolved after reopen = %+v, want %+v", got, r)
	}
}

func TestSendLogReadsRegularFilesOnly(t *testing.T) {
	for _, suffix := range []string{"", ".1"} {
		t.Run("log"+suffix, func(t *testing.T) {
			t.Run("symlink", func(t *testing.T) {
				path := newLogPath(t)
				elsewhere := filepath.Join(t.TempDir(), "elsewhere")
				writeLog(t, elsewhere, logLines(logRec(1, 1, 0x01)))
				if err := os.Symlink(elsewhere, path+suffix); err != nil {
					t.Fatal(err)
				}
				if _, err := openSendLog(path); err == nil || !strings.Contains(err.Error(), "submission log") {
					t.Fatalf("openSendLog through a symlink = %v, want a submission log error", err)
				}
			})
			t.Run("fifo", func(t *testing.T) {
				path := newLogPath(t)
				if err := syscall.Mkfifo(path+suffix, 0o600); err != nil {
					t.Skipf("no FIFO: %v", err)
				}
				errc := make(chan error, 1)
				go func() {
					l, err := openSendLog(path)
					if l != nil {
						l.Close()
					}
					errc <- err
				}()
				select {
				case err := <-errc:
					if err == nil || !strings.Contains(err.Error(), "not a regular file") {
						t.Fatalf("openSendLog = %v, want not a regular file", err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("openSendLog did not return within 10s")
				}
			})
			t.Run("size", func(t *testing.T) {
				path := newLogPath(t)
				sparse(t, path+suffix, maxSendLogFileSize+1)
				_, err := openSendLog(path)
				if !errors.Is(err, recovery.ErrTooLarge) || !strings.Contains(err.Error(), "above the") {
					t.Fatalf("openSendLog of a file one byte over the cap = %v, want ErrTooLarge from the size check", err)
				}
			})
		})
	}
	t.Run("rotated log of exactly 32 MiB", func(t *testing.T) {
		path := newLogPath(t)
		sparse(t, path+".1", 32<<20)
		l := mustOpenLog(t, path)
		if _, ok := l.Last(); ok {
			t.Fatal("a log holding no line replayed a record")
		}
	})
}

// sparse creates the file at path with size bytes of zeros.
func sparse(t *testing.T, path string, size int64) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
}
