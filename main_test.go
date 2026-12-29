package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/iotest"
	"time"
)

func TestParseArgs(t *testing.T) {
	tests := []struct {
		args   []string
		count  int64
		period time.Duration
		burst  int64
	}{
		{[]string{"30"}, 30, time.Minute, 30},
		{[]string{"5/s"}, 5, time.Second, 5},
		{[]string{"100/10m"}, 100, 10 * time.Minute, 100},
		{[]string{"100", "--per", "10s"}, 100, 10 * time.Second, 100},
		{[]string{"--per=s", "20"}, 20, time.Second, 20},
		{[]string{"30", "--burst", "5"}, 30, time.Minute, 5},
		{[]string{"-burst=100", "30"}, 30, time.Minute, 100},
		{[]string{"30", "--no-summary", "--keep-last"}, 30, time.Minute, 30},
		{[]string{"--delay", "10/s"}, 10, time.Second, 1},
		{[]string{"5/s", "--sample", "10", "--keep-last"}, 5, time.Second, 5},
		{[]string{"--delay", "10/s", "--burst", "4", "--buffer", "0"}, 10, time.Second, 4},
		{[]string{"--", "5/s"}, 5, time.Second, 5},
		{[]string{"--burst", "1", "--", "2"}, 2, time.Minute, 1},
		{[]string{"--per", "10s", "--", "100"}, 100, 10 * time.Second, 100},
	}
	for _, tt := range tests {
		cfg, err := parseArgs(tt.args)
		if err != nil {
			t.Errorf("parseArgs(%q): %v", tt.args, err)
			continue
		}
		if cfg.count != tt.count || cfg.period != tt.period || cfg.burst != tt.burst {
			t.Errorf("parseArgs(%q) = count %d, period %v, burst %d; want %d, %v, %d",
				tt.args, cfg.count, cfg.period, cfg.burst, tt.count, tt.period, tt.burst)
		}
	}
}

func TestParseArgsErrors(t *testing.T) {
	tests := []struct {
		args []string
		want string
	}{
		{nil, "missing RATE"},
		{[]string{"30", "40"}, `unexpected argument "40"`},
		{[]string{"5/s", "--per", "10s"}, "--per conflicts"},
		{[]string{"5", "--per", "soon"}, "--per: invalid period"},
		{[]string{"30", "--burst", "0"}, "--burst must be at least 1"},
		{[]string{"30", "--burst", "lots"}, "invalid value"},
		{[]string{"--frobnicate", "30"}, "flag provided but not defined"},
		{[]string{"2000000000/s"}, `rate "2000000000/s" is too fast`},
		{[]string{"2", "--per", "1ns"}, `rate "2/1ns" is too fast`},
		{[]string{"2/1ns"}, `rate "2/1ns" is too fast`},
		{[]string{"30", "--buffer", "50"}, "--buffer only applies with --delay"},
		{[]string{"30", "--delay", "--buffer", "-1"}, "--buffer must be 0 or more"},
		{[]string{"30", "--delay", "--keep-last"}, "--keep-last can't be used with --delay"},
		{[]string{"30", "--sample", "1"}, "--sample must be at least 2"},
		{[]string{"30", "--sample", "0"}, "--sample must be at least 2"},
		{[]string{"30", "--delay", "--sample", "4"}, "--sample can't be used with --delay"},
		{[]string{"-5"}, "count must be a positive integer"},
		{[]string{"-5/s"}, "count must be a positive integer"},
		{[]string{"30", "-5"}, `unexpected argument "-5"`},
		{[]string{"--burst", "-3", "10"}, "--burst must be at least 1"},
		{[]string{"--delay", "-5"}, "count must be a positive integer"},
		{[]string{"--keep-last", "-5/s"}, "count must be a positive integer"},
		{[]string{"--summary=stdout", "-2"}, "count must be a positive integer"},
		{[]string{"--no-summary", "-1/m"}, "count must be a positive integer"},
		{[]string{"--sample", "3", "-9"}, "count must be a positive integer"},
		{[]string{"30", "--delay", "-5"}, `unexpected argument "-5"`},
		{[]string{"-keep-last", "-3/s"}, "count must be a positive integer"},
		{[]string{"--", "2", "--burst", "1"}, `unexpected argument "--burst"`},
		{[]string{"2", "--", "--no-summary"}, `unexpected argument "--no-summary"`},
		{[]string{"--", "--help"}, "count must be a positive integer"},
		{[]string{"--burst", "1", "--", "2", "--no-summary"}, `unexpected argument "--no-summary"`},
	}
	for _, tt := range tests {
		_, err := parseArgs(tt.args)
		if err == nil {
			t.Errorf("parseArgs(%q): expected an error", tt.args)
			continue
		}
		if !strings.Contains(err.Error(), tt.want) {
			t.Errorf("parseArgs(%q) error %q, want it to mention %q", tt.args, err, tt.want)
		}
	}
}

func TestParseArgsHelpAndVersion(t *testing.T) {
	if _, err := parseArgs([]string{"--help"}); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("--help: got %v, want flag.ErrHelp", err)
	}
	cfg, err := parseArgs([]string{"--version"})
	if err != nil || !cfg.showVersion {
		t.Errorf("--version: got %+v, %v", cfg, err)
	}
	// A negative token after --version is a rate, not an unknown flag,
	// and version still wins.
	cfg, err = parseArgs([]string{"--version", "-5"})
	if err != nil || !cfg.showVersion {
		t.Errorf("--version -5: got %+v, %v", cfg, err)
	}
}

// runThrottle runs the command end to end on the given input.
func runThrottle(t *testing.T, stdin io.Reader, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = run(args, stdin, &out, &errOut, nil)
	return out.String(), errOut.String(), code
}

func numbered(n int) string {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, "%d\n", i)
	}
	return b.String()
}

var totalRE = regexp.MustCompile(`^\[throttle\] total: dropped (\S+) of (\S+) lines over \S+\n$`)

func TestEndToEnd(t *testing.T) {
	out, errOut, code := runThrottle(t, strings.NewReader(numbered(10)), "3")
	if code != 0 {
		t.Fatalf("exit %d, stderr %q", code, errOut)
	}
	if out != "1\n2\n3\n" {
		t.Errorf("stdout %q", out)
	}
	m := totalRE.FindStringSubmatch(errOut)
	if m == nil || m[1] != "7" || m[2] != "10" {
		t.Errorf("stderr %q, want a total of 7 of 10 dropped", errOut)
	}
}

func TestEndToEndKeepLastWithInlineSummary(t *testing.T) {
	out, errOut, code := runThrottle(t, strings.NewReader(numbered(10)), "--keep-last", "3/m", "--summary", "stdout")
	if code != 0 || errOut != "" {
		t.Fatalf("exit %d, stderr %q", code, errOut)
	}
	body, summary, _ := strings.Cut(out, "[throttle]")
	if body != "1\n2\n3\n10\n" {
		t.Errorf("stdout lines %q", body)
	}
	if m := totalRE.FindStringSubmatch("[throttle]" + summary); m == nil || m[1] != "6" {
		t.Errorf("summary %q, want 6 of 10 dropped", summary)
	}
}

func TestEndToEndUnderRateIsSilent(t *testing.T) {
	in := numbered(5)
	out, errOut, code := runThrottle(t, strings.NewReader(in), "100/s")
	if code != 0 || out != in || errOut != "" {
		t.Errorf("exit %d, stdout %q, stderr %q", code, out, errOut)
	}
}

func TestEndToEndUnterminatedLastLine(t *testing.T) {
	tests := []struct {
		in   string
		args []string
		want string
	}{
		{"a\nb\nc", []string{"5"}, "a\nb\nc\n"},
		{"only", []string{"5"}, "only\n"},
		{"a\nb\nc", []string{"1", "--keep-last", "--no-summary"}, "a\nc\n"},
		{"a\nb", []string{"--delay", "1000/s"}, "a\nb\n"},
		{"a\nb\nc\nd", []string{"2", "--keep-last", "--summary", "stdout"}, "a\nb\nd\n[throttle] total: dropped 1 of 4 lines over "},
	}
	for _, tt := range tests {
		out, errOut, code := runThrottle(t, strings.NewReader(tt.in), tt.args...)
		if code != 0 || !strings.HasPrefix(out, tt.want) {
			t.Errorf("%q with %q: exit %d, stdout %q, stderr %q; want stdout %q",
				tt.in, tt.args, code, out, errOut, tt.want)
		}
	}
}

func TestEndToEndLongLines(t *testing.T) {
	// Well past bufio.Scanner's 64K default token limit.
	long1 := strings.Repeat("a", 200_000)
	long2 := strings.Repeat("b", 1<<20)
	in := long1 + "\n" + long2 + "\nshort\n"
	out, errOut, code := runThrottle(t, strings.NewReader(in), "2", "--no-summary")
	if code != 0 || errOut != "" {
		t.Fatalf("exit %d, stderr %q", code, errOut)
	}
	if out != long1+"\n"+long2+"\n" {
		t.Errorf("long lines not passed intact (got %d bytes)", len(out))
	}
}

func TestEndToEndSample(t *testing.T) {
	out, errOut, code := runThrottle(t, strings.NewReader(numbered(100)), "10", "--sample", "10")
	if code != 0 {
		t.Fatalf("exit %d, stderr %q", code, errOut)
	}
	// 1-10 fit the burst; of the 90 lines over the rate, every 10th passes.
	want := numbered(10) + "20\n30\n40\n50\n60\n70\n80\n90\n100\n"
	if out != want {
		t.Errorf("stdout %q, want %q", out, want)
	}
	if m := totalRE.FindStringSubmatch(errOut); m == nil || m[1] != "81" {
		t.Errorf("stderr %q, want 81 dropped", errOut)
	}
}

func TestEndToEndDelay(t *testing.T) {
	in := numbered(5)
	start := time.Now()
	out, errOut, code := runThrottle(t, strings.NewReader(in), "--delay", "200/s")
	elapsed := time.Since(start)
	if code != 0 || out != in || errOut != "" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errOut)
	}
	// Five lines paced 5ms apart can't all be out in under 20ms.
	if elapsed < 20*time.Millisecond {
		t.Errorf("finished in %v; lines were not paced", elapsed)
	}
}

// interruptingReader returns its data on the first Read. On the next one,
// by which time every line of the data has been handed to the main loop,
// it sends sig and then blocks until the test ends, like a terminal that
// someone pressed Ctrl-C in.
type interruptingReader struct {
	data string
	sig  os.Signal
	stop chan os.Signal
	done chan struct{}
	read bool
}

func newInterruptingReader(t *testing.T, data string, sig os.Signal) *interruptingReader {
	r := &interruptingReader{data: data, sig: sig, stop: make(chan os.Signal, 1), done: make(chan struct{})}
	t.Cleanup(func() { close(r.done) })
	return r
}

func (r *interruptingReader) Read(p []byte) (int, error) {
	if !r.read {
		r.read = true
		return copy(p, r.data), nil
	}
	r.stop <- r.sig
	<-r.done
	return 0, io.EOF
}

func TestInterruptPrintsTotal(t *testing.T) {
	r := newInterruptingReader(t, numbered(10), syscall.SIGINT)
	var out, errOut bytes.Buffer
	code := run([]string{"3"}, r, &out, &errOut, r.stop)
	if code != 130 {
		t.Errorf("exit %d, want 130", code)
	}
	if out.String() != "1\n2\n3\n" {
		t.Errorf("stdout %q", out.String())
	}
	if m := totalRE.FindStringSubmatch(errOut.String()); m == nil || m[1] != "7" || m[2] != "10" {
		t.Errorf("stderr %q, want 7 of 10 dropped", errOut.String())
	}
}

// blockWriter blocks in its first Write until unblock is closed.
type blockWriter struct {
	buf     bytes.Buffer
	mu      sync.Mutex
	entered chan struct{}
	unblock chan struct{}
	once    sync.Once
}

func (w *blockWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	<-w.unblock
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

// chunkReader returns data on the first Read, then blocks until done.
type chunkReader struct {
	data []byte
	done chan struct{}
	read bool
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if !r.read {
		r.read = true
		return copy(p, r.data), nil
	}
	<-r.done
	return 0, io.EOF
}

func TestInterruptDeliversLinesAlreadyRead(t *testing.T) {
	const n = 2000
	var b strings.Builder
	for range n {
		b.WriteString("x\n")
	}
	r := &chunkReader{data: []byte(b.String()), done: make(chan struct{})}
	t.Cleanup(func() { close(r.done) })
	out := &blockWriter{entered: make(chan struct{}), unblock: make(chan struct{})}
	stop := make(chan os.Signal, 1)
	done := make(chan int, 1)
	go func() {
		done <- run([]string{"1000000/s", "--no-summary"}, r, out, io.Discard, stop)
	}()
	select {
	case <-out.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("never started writing")
	}
	stop <- syscall.SIGINT
	close(out.unblock)
	select {
	case code := <-done:
		if code != 130 {
			t.Fatalf("exit %d, want 130", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out delivering lines already read")
	}
	out.mu.Lock()
	got := out.buf.String()
	out.mu.Unlock()
	if got != strings.Repeat("x\n", n) {
		t.Fatalf("got %d lines, want %d", strings.Count(got, "\n"), n)
	}
}

// blockingReader blocks in Read until done is closed. entered is closed
// once that Read has begun.
type blockingReader struct {
	done    chan struct{}
	entered chan struct{}
	once    sync.Once
}

func (r *blockingReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.entered) })
	<-r.done
	return 0, io.EOF
}

// readyBuf is a Writer tests can read while run is still using it.
type readyBuf struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	ready chan struct{}
	once  sync.Once
	want  string
}

func newReadyBuf(want string) *readyBuf {
	return &readyBuf{ready: make(chan struct{}), want: want}
}

func (w *readyBuf) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.buf.Write(p)
	if strings.Contains(w.buf.String(), w.want) {
		w.once.Do(func() { close(w.ready) })
	}
	return n, err
}

func (w *readyBuf) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// TestInterruptEmitsPartialLineAlreadyRead checks that a line split across
// reads is not dropped when the process is signaled while the rest of the
// line is still outstanding. "wor" has already been read; only the newline
// is missing.
func TestInterruptEmitsPartialLineAlreadyRead(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close(); w.Close() })
	if _, err := w.Write([]byte("hello\nwor")); err != nil {
		t.Fatal(err)
	}
	out := newReadyBuf("hello\n")
	var errOut bytes.Buffer
	stop := make(chan os.Signal, 1)
	done := make(chan int, 1)
	go func() {
		done <- run([]string{"1000/s", "--no-summary"}, r, out, &errOut, stop)
	}()
	select {
	case <-out.ready:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the complete line")
	}
	stop <- syscall.SIGINT
	select {
	case code := <-done:
		if code != 130 {
			t.Fatalf("exit %d, want 130; stderr %q", code, errOut.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("interrupt with a partial line already read hung")
	}
	if got := out.String(); got != "hello\nwor\n" {
		t.Fatalf("stdout %q, want the partial line written with a newline", got)
	}
}

// TestInterruptOnInheritedPipeEmitsPartialLine is the real CLI path: stdin is
// an inherited pipe, which does not support read deadlines. A partial line
// already read still has to be written on SIGINT.
func TestInterruptOnInheritedPipeEmitsPartialLine(t *testing.T) {
	cmd := exec.Command(os.Args[0], "1000/s", "--no-summary")
	cmd.Env = append(os.Environ(), "THROTTLE_TEST_RUN_MAIN=1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stdin.Close()
		if cmd.Process != nil {
			cmd.Process.Kill()
		}
	})
	if _, err := stdin.Write([]byte("hello\nwor")); err != nil {
		t.Fatal(err)
	}
	type readResult struct {
		b   []byte
		err error
	}
	first := make(chan readResult, 1)
	go func() {
		buf := make([]byte, 64)
		n, err := stdout.Read(buf)
		first <- readResult{append([]byte(nil), buf[:n]...), err}
	}()
	var gotFirst []byte
	select {
	case res := <-first:
		if res.err != nil {
			t.Fatalf("reading first line: %v", res.err)
		}
		gotFirst = res.b
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the complete line")
	}
	if string(gotFirst) != "hello\n" {
		t.Fatalf("first stdout %q, want hello", gotFirst)
	}
	if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	restCh := make(chan readResult, 1)
	go func() {
		rest, err := io.ReadAll(stdout)
		restCh <- readResult{rest, err}
	}()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var rest []byte
	select {
	case res := <-restCh:
		if res.err != nil {
			t.Fatalf("reading after interrupt: %v; stderr %q", res.err, errOut.String())
		}
		rest = res.b
	case <-time.After(2 * time.Second):
		t.Fatal("interrupt on an inherited stdin pipe hung")
	}
	select {
	case err := <-done:
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 130 {
			t.Fatalf("exit %v, want 130; stderr %q", err, errOut.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for exit after interrupt")
	}
	if got := string(gotFirst) + string(rest); got != "hello\nwor\n" {
		t.Fatalf("stdout %q, want the partial line written with a newline", got)
	}
}

// TestInterruptCountsDroppedPartialLine checks that a partial line which
// does not pass the rate still shows up in the total, instead of vanishing.
func TestInterruptCountsDroppedPartialLine(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close(); w.Close() })
	if _, err := w.Write([]byte("a\nwor")); err != nil {
		t.Fatal(err)
	}
	out := newReadyBuf("a\n")
	var errOut bytes.Buffer
	stop := make(chan os.Signal, 1)
	done := make(chan int, 1)
	go func() {
		done <- run([]string{"1"}, r, out, &errOut, stop)
	}()
	select {
	case <-out.ready:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the first line")
	}
	stop <- syscall.SIGINT
	select {
	case code := <-done:
		if code != 130 {
			t.Fatalf("exit %d, want 130", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("interrupt hung")
	}
	if got := out.String(); got != "a\n" {
		t.Fatalf("stdout %q, want only the line that passed", got)
	}
	if m := totalRE.FindStringSubmatch(errOut.String()); m == nil || m[1] != "1" || m[2] != "2" {
		t.Fatalf("stderr %q, want 1 of 2 dropped", errOut.String())
	}
}

// TestInterruptDelayDiscardsPartialLine checks that a partial line already
// read in --delay mode is not written on interrupt. It is still queued, so
// it is discarded with the queue and counted as dropped.
func TestInterruptDelayDiscardsPartialLine(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close(); w.Close() })
	if _, err := w.Write([]byte("a\nwor")); err != nil {
		t.Fatal(err)
	}
	out := newReadyBuf("a\n")
	var errOut bytes.Buffer
	stop := make(chan os.Signal, 1)
	done := make(chan int, 1)
	go func() {
		done <- run([]string{"--delay", "1/h"}, r, out, &errOut, stop)
	}()
	select {
	case <-out.ready:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the first line")
	}
	stop <- syscall.SIGINT
	select {
	case code := <-done:
		if code != 130 {
			t.Fatalf("exit %d, want 130; stderr %q", code, errOut.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("interrupt hung")
	}
	if got := out.String(); got != "a\n" {
		t.Fatalf("stdout %q, want the queued partial line discarded", got)
	}
	if m := totalRE.FindStringSubmatch(errOut.String()); m == nil || m[1] != "1" || m[2] != "2" {
		t.Fatalf("stderr %q, want 1 of 2 dropped", errOut.String())
	}
}

type blockingThenData struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	data    []byte
}

func (r *blockingThenData) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.entered) })
	<-r.release
	return copy(p, r.data), nil
}

func TestStopReaderKeepsBytesFromInFlightRead(t *testing.T) {
	src := &lineSource{flushReq: make(chan struct{}), state: make(chan struct{})}
	r := &blockingThenData{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		data:    []byte("ld\n"),
	}
	sr := &stopReader{r: r, src: src}
	buf := make([]byte, 8)
	type result struct {
		n   int
		err error
		s   string
	}
	got := make(chan result, 1)
	go func() {
		n, err := sr.Read(buf)
		got <- result{n, err, string(buf[:n])}
	}()
	select {
	case <-r.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("Read did not start")
	}
	close(src.flushReq)
	close(r.release)
	select {
	case res := <-got:
		if res.n != 3 || res.s != "ld\n" || !errors.Is(res.err, errStopped) {
			t.Fatalf("Read = %d %q %v, want 3 %q errStopped", res.n, res.s, res.err, "ld\n")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Read did not return")
	}
}

func TestInterruptWhileWaitingForInput(t *testing.T) {
	r := &blockingReader{done: make(chan struct{}), entered: make(chan struct{})}
	t.Cleanup(func() { close(r.done) })
	stop := make(chan os.Signal, 1)
	done := make(chan int, 1)
	go func() {
		done <- run([]string{"10"}, r, io.Discard, io.Discard, stop)
	}()
	select {
	case <-r.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("never blocked on input")
	}
	stop <- syscall.SIGINT
	select {
	case code := <-done:
		if code != 130 {
			t.Fatalf("exit %d, want 130", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("interrupt while waiting for input hung")
	}
}

func TestTerminateDiscardsQueuedLines(t *testing.T) {
	r := newInterruptingReader(t, numbered(4), syscall.SIGTERM)
	var out, errOut bytes.Buffer
	code := run([]string{"--delay", "1/h"}, r, &out, &errOut, r.stop)
	if code != 143 {
		t.Errorf("exit %d, want 143", code)
	}
	if out.String() != "1\n" {
		t.Errorf("stdout %q", out.String())
	}
	if m := totalRE.FindStringSubmatch(errOut.String()); m == nil || m[1] != "3" || m[2] != "4" {
		t.Errorf("stderr %q, want 3 of 4 dropped", errOut.String())
	}
}

// TestMain lets the test binary stand in for throttle itself, so that a
// test can run it as a process and send it real signals.
func TestMain(m *testing.M) {
	if os.Getenv("THROTTLE_TEST_RUN_MAIN") == "1" {
		main()
	}
	os.Exit(m.Run())
}

func TestClosedStdoutExitsOnSIGPIPE(t *testing.T) {
	cmd := exec.Command(os.Args[0], "100000/s")
	cmd.Env = append(os.Environ(), "THROTTLE_TEST_RUN_MAIN=1")
	cmd.Stdin = strings.NewReader(numbered(100_000))
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	stdout, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout = w
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	w.Close()
	t.Cleanup(func() {
		stdout.Close()
		if cmd.Process != nil {
			cmd.Process.Kill()
		}
	})
	stdout.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 64)
	if _, err := stdout.Read(buf); err != nil {
		t.Fatal(err)
	}
	if err := stdout.Close(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			t.Fatalf("exit %v, want SIGPIPE; stderr %q", err, errOut.String())
		}
		ws, ok := ee.Sys().(syscall.WaitStatus)
		if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGPIPE {
			t.Fatalf("status %v, want SIGPIPE; stderr %q", ee.Sys(), errOut.String())
		}
		if errOut.Len() != 0 {
			t.Fatalf("stderr %q, want a quiet exit", errOut.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SIGPIPE")
	}
}

func TestSecondSignalKillsWhileOutputBlocked(t *testing.T) {
	cmd := exec.Command(os.Args[0], "1000000/s")
	cmd.Env = append(os.Environ(), "THROTTLE_TEST_RUN_MAIN=1")
	cmd.Stdin = strings.NewReader(numbered(100_000))
	// Never read, so the pipe fills up and throttle blocks writing to it.
	if _, err := cmd.StdoutPipe(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	time.Sleep(200 * time.Millisecond)
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	cmd.Process.Signal(syscall.SIGTERM) // it may be gone already

	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		cmd.Process.Kill()
		t.Fatal("still running after two signals while its output was blocked")
	}
}

func TestEndToEndReadError(t *testing.T) {
	_, errOut, code := runThrottle(t, iotest.ErrReader(errors.New("boom")), "3")
	if code != 1 || errOut != "throttle: boom\n" {
		t.Errorf("exit %d, stderr %q", code, errOut)
	}
}

func TestEndToEndWriteError(t *testing.T) {
	var errOut bytes.Buffer
	code := run([]string{"10"}, strings.NewReader("a\nb\n"), errWriter{errors.New("disk full")}, &errOut, nil)
	if code != 1 || !strings.Contains(errOut.String(), "disk full") {
		t.Fatalf("exit %d, stderr %q", code, errOut.String())
	}
}

func TestSummaryWriteErrorExitsOne(t *testing.T) {
	var out bytes.Buffer
	// The line that passes is written; the total on stderr cannot be.
	code := run([]string{"1"}, strings.NewReader("a\nb\n"), &out, errWriter{errors.New("closed")}, nil)
	if code != 1 || out.String() != "a\n" {
		t.Fatalf("exit %d, stdout %q; want 1 and the line that passed", code, out.String())
	}
}

func TestRunUsage(t *testing.T) {
	out, _, code := runThrottle(t, strings.NewReader(""), "-h")
	if code != 0 || !strings.Contains(out, "Usage: throttle") {
		t.Errorf("-h: exit %d, stdout %q", code, out)
	}
	out, _, code = runThrottle(t, strings.NewReader(""), "--version")
	if code != 0 || out != "throttle "+version+"\n" {
		t.Errorf("--version: exit %d, stdout %q", code, out)
	}
	_, errOut, code := runThrottle(t, strings.NewReader(""), "--summary", "syslog", "5")
	if code != 2 || !strings.Contains(errOut, "--summary must be stderr or stdout") ||
		!strings.Contains(errOut, "throttle --help") {
		t.Errorf("bad flag: exit %d, stderr %q", code, errOut)
	}
}
