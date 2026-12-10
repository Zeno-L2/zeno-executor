package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Zeno-L2/zeno-executor/plugins/wasm"
)

// validModule is a module exporting memory and run, a function of type
// (i32,i32)->i64 returning 0, with one memory page.
var validModule = []byte{
	0x00, 'a', 's', 'm', 0x01, 0x00, 0x00, 0x00,
	// type: (i32,i32)->i64
	0x01, 0x07, 0x01, 0x60, 0x02, 0x7F, 0x7F, 0x01, 0x7E,
	// function: one function of type 0
	0x03, 0x02, 0x01, 0x00,
	// memory: min 1 page
	0x05, 0x03, 0x01, 0x00, 0x01,
	// export: memory, run
	0x07, 0x10, 0x02, 0x06, 'm', 'e', 'm', 'o', 'r', 'y', 0x02, 0x00, 0x03, 'r', 'u', 'n', 0x00, 0x00,
	// code: no locals, i64.const 0, end
	0x0A, 0x06, 0x01, 0x04, 0x00, 0x42, 0x00, 0x0B,
}

func exec(t *testing.T, stdin string, args ...string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(args, strings.NewReader(stdin), &out, &errb)
	return code, out.String(), errb.String()
}

func writeModule(t *testing.T, b []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "m.wasm")
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestVersion(t *testing.T) {
	code, out, _ := exec(t, "", "version")
	if code != 0 || !strings.Contains(out, `"version":"devel"`) {
		t.Fatalf("version: %d %s", code, out)
	}
	mod, err := os.ReadFile("../../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	var want string
	for _, line := range strings.Split(string(mod), "\n") {
		if rest, ok := strings.CutPrefix(line, "\tgithub.com/zenon-network/go-zenon "); ok {
			want = rest
		}
	}
	if want == "" || !strings.Contains(out, `"goZenon":"`+want+`"`) {
		t.Fatalf("version: want goZenon %q in %s", want, out)
	}
}

func TestValidate(t *testing.T) {
	code, out, _ := exec(t, "", "validate", "--metadata", "immutable", writeModule(t, validModule))
	if code != 0 {
		t.Fatalf("validate: %d %s", code, out)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(out), &m); err != nil {
		t.Fatal(err)
	}
	if m["ok"] != true || m["initialPages"] != float64(1) || m["metadata"] == nil || m["metadataHash"] == nil {
		t.Fatalf("validate result = %s", out)
	}

	code, out, _ = exec(t, "", "validate", writeModule(t, validModule))
	if code != 0 || strings.Contains(out, `"metadata"`) {
		t.Fatalf("validate without metadata: %d %s", code, out)
	}

	custom := append(append([]byte{}, validModule...), 0x00, 0x02, 0x01, 'x')
	code, out, _ = exec(t, "", "validate", writeModule(t, custom))
	if code != 1 || !strings.Contains(out, `"kind":"custom_section"`) {
		t.Fatalf("custom section: %d %s", code, out)
	}
}

func TestValidateBoundedRead(t *testing.T) {
	code, out, _ := exec(t, "", "validate", writeModule(t, make([]byte, wasm.MaxCodeSize+1)))
	if code != 1 || !strings.Contains(out, `"kind":"module_too_large"`) {
		t.Fatalf("oversized file: %d %s", code, out)
	}
	code, out, errs := exec(t, "", "validate", t.TempDir())
	if code != 2 || out != "" || !strings.Contains(errs, "usage:") {
		t.Fatalf("directory: %d %q %q", code, out, errs)
	}
}

func TestValidateReadStopsAtLimit(t *testing.T) {
	size := wasm.MaxCodeSize + 4096
	_, out, _ := exec(t, "", "validate", writeModule(t, make([]byte, size)))
	want := fmt.Sprintf("%d bytes exceeds", wasm.MaxCodeSize+1)
	if !strings.Contains(out, want) {
		t.Fatalf("oversized file: %s, want it to report %q", out, want)
	}
}

func TestValidateRefusesDevice(t *testing.T) {
	if _, err := os.Stat("/dev/zero"); err != nil {
		t.Skip("no /dev/zero")
	}
	code, out, errs := exec(t, "", "validate", "/dev/zero")
	if code != 2 || out != "" || !strings.Contains(errs, "not a regular file") {
		t.Fatalf("/dev/zero: %d %q %q", code, out, errs)
	}
}

func TestValidateRefusesFIFO(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	if err := syscall.Mkfifo(p, 0o600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	done := make(chan struct{})
	var code int
	var errs string
	go func() {
		code, _, errs = exec(t, "", "validate", p)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("validate blocked on a FIFO")
	}
	if code != 2 || !strings.Contains(errs, "not a regular file") {
		t.Fatalf("fifo: %d %q", code, errs)
	}
}

func TestUsageErrors(t *testing.T) {
	good := writeModule(t, validModule)
	zero := "owner:" + strings.Repeat("0", 40)
	cases := map[string][]string{
		"NoArgs":           {},
		"UnknownCommand":   {"bogus"},
		"MissingPath":      {"validate", filepath.Join(t.TempDir(), "absent.wasm")},
		"NoPositional":     {"validate"},
		"BadMetadata":      {"validate", "--metadata", "bogus", good},
		"ZeroOwner":        {"validate", "--metadata", zero, good},
		"UnknownFlag":      {"run", "--nope"},
		"EmptyNetwork":     {"run", "--network", ""},
		"NonLoopbackServe": {"serve", "--listen", "0.0.0.0:8547"},
		"BadOrigin":        {"serve", "--allow-origin", "ftp://x"},
		"VersionExtra":     {"version", "extra"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			code, out, errs := exec(t, "", args...)
			if code != 2 || out != "" || !strings.Contains(errs, "usage:") {
				t.Fatalf("code %d, stdout %q, stderr %q", code, out, errs)
			}
		})
	}
}

func TestHelp(t *testing.T) {
	code, out, errs := exec(t, "", "run", "-h")
	if code != 0 || out != "" || !strings.Contains(errs, "usage:") {
		t.Fatalf("help: %d %q %q", code, out, errs)
	}
}

func TestRunLines(t *testing.T) {
	in := "nonsense\n" + `{"op":"getStorage","contractId":"` + strings.Repeat("07", 32) + `","localKey":"6b"}` + "\n"
	code, out, _ := exec(t, in, "run")
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if code != 0 || len(lines) != 2 {
		t.Fatalf("run: %d %q", code, out)
	}
	if !strings.Contains(lines[0], `"bad_command"`) || lines[1] != `{"ok":true,"value":null}` {
		t.Fatalf("run lines = %q", lines)
	}
}

func TestRunLineTooLong(t *testing.T) {
	code, out, _ := exec(t, strings.Repeat("a", 4<<20+10)+"\n", "run")
	if code != 1 || !strings.Contains(out, `"line exceeds 4 MiB"`) {
		t.Fatalf("long line: %d %q", code, out[:min(len(out), 200)])
	}
}

func TestServePrintsAPerSessionToken(t *testing.T) {
	cancels := make(chan context.CancelFunc, 1)
	orig := notifyContext
	notifyContext = func(parent context.Context, sig ...os.Signal) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(parent)
		cancels <- cancel
		return ctx, cancel
	}
	t.Cleanup(func() { notifyContext = orig })

	tokenRe := regexp.MustCompile(`^[0-9a-f]{64}$`)
	var tokens []string
	for i := 0; i < 2; i++ {
		pr, pw := io.Pipe()
		var stderr bytes.Buffer
		exit := make(chan int, 1)
		go func() {
			code := run([]string{"serve", "--listen", "127.0.0.1:0"}, strings.NewReader(""), pw, &stderr)
			pw.Close()
			exit <- code
		}()
		line, err := bufio.NewReader(pr).ReadString('\n')
		if err != nil {
			t.Fatalf("read the start-up line: %v (exit %d, stderr %q)", err, <-exit, stderr.String())
		}
		var info map[string]string
		if err := json.Unmarshal([]byte(line), &info); err != nil {
			t.Fatalf("start-up line %q: %v", line, err)
		}
		token := info["token"]
		if !tokenRe.MatchString(token) {
			t.Fatalf("token = %q, want 64 hex digits", token)
		}
		tokens = append(tokens, token)

		client := http.Client{Timeout: 10 * time.Second}
		url := "http://" + info["listen"] + "/v1/version"
		resp, err := client.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 401 {
			t.Fatalf("GET without a token = %d, want 401", resp.StatusCode)
		}
		req, _ := http.NewRequest("GET", url, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err = client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("GET with the token = %d, want 200", resp.StatusCode)
		}

		(<-cancels)()
		select {
		case code := <-exit:
			if code != 0 {
				t.Fatalf("serve exit = %d, want 0 (stderr %q)", code, stderr.String())
			}
		case <-time.After(10 * time.Second):
			t.Fatal("serve did not stop within 10s")
		}
	}
	if tokens[0] == tokens[1] {
		t.Fatalf("two runs printed the same token %s", tokens[0])
	}
}
