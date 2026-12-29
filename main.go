// Command throttle limits a stream of lines to a fixed rate.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const version = "0.6.1"

const usage = `Usage: throttle [flags] RATE

Copy lines from stdin to stdout, letting at most RATE through and dropping
the rest (or, with --delay, holding them back). At the end of each period in
which lines were dropped, a summary is written to stderr, and a final total
is written when input ends or throttle is interrupted.

RATE is COUNT or COUNT/PERIOD:
  30          30 lines per minute
  5/s         5 lines per second
  100/10m     100 lines every 10 minutes

Flags:
  --per PERIOD    period for a bare COUNT (default 1m)
  --burst N       lines that may pass at once after a quiet spell
                  (default COUNT, or 1 with --delay)
  --summary DEST  where summaries go: stderr or stdout (default stderr)
  --no-summary    don't report dropped lines
  --keep-last     at the end of each period, emit the newest line if it
                  was dropped
  --sample K      when over the rate, let every Kth line through instead
                  of dropping it
  --delay         don't drop: queue lines and release them evenly at RATE
  --buffer N      with --delay, the most lines to queue; when it is full
                  the oldest queued line is dropped (default 10000, 0 = no
                  limit)
  -h, --help      show this help
  --version       print the version and exit

Flags may appear before or after RATE. "--" ends flag parsing.

Examples:
  tail -f app.log | throttle 30
  journalctl -f | throttle 5/s --keep-last
  ./load-test | throttle 100/s --sample 50
  ./noisy-job 2>&1 | throttle 100 --per 10s --burst 20
  throttle --delay 50/s --buffer 0 < events.jsonl | ./slow-consumer

Exit status is 0 at end of input, 1 on a read or write error, 2 on bad
usage, and 128+N when stopped by signal N (130 for Ctrl-C).
`

const defaultBuffer = 10000

type summaryMode int

const (
	summaryStderr summaryMode = iota
	summaryStdout
	summaryOff
)

// config is the parsed command line.
type config struct {
	count    int64
	period   time.Duration
	burst    int64
	summary  summaryMode
	keepLast bool
	sample   int64
	delay    bool
	buffer   int

	showVersion bool
}

func main() {
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	stop := make(chan os.Signal, 1)
	go func() {
		sig := <-sigs
		// Only the first signal is handled. Finishing up can hang on a
		// reader that has stopped reading, and run can't take a signal
		// while it is blocked writing, so a second one kills us outright.
		signal.Reset(os.Interrupt, syscall.SIGTERM)
		stop <- sig
	}()
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr, stop))
}

// run is the whole command. A signal on stop ends it early, after the
// final summary, with the exit status of a process killed by that signal.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer, stop <-chan os.Signal) int {
	cfg, err := parseArgs(args)
	switch {
	case errors.Is(err, flag.ErrHelp):
		fmt.Fprint(stdout, usage)
		return 0
	case err != nil:
		fmt.Fprintf(stderr, "throttle: %v\nTry 'throttle --help' for more information.\n", err)
		return 2
	case cfg.showVersion:
		fmt.Fprintf(stdout, "throttle %s\n", version)
		return 0
	}

	t := newThrottler(cfg, realClock{}, stdout, stderr)
	sig, err := pump(t, stdin, stop)
	if ferr := t.Finish(); err == nil {
		err = ferr
	}
	if err != nil {
		fmt.Fprintf(stderr, "throttle: %v\n", err)
		return 1
	}
	if sig != nil {
		return signalStatus(sig)
	}
	return 0
}

// looksLikeNegative reports whether s is a token such as "-5" or "-5/s".
// The flag package would treat it as a flag name.
func looksLikeNegative(s string) bool {
	return len(s) > 1 && s[0] == '-' && s[1] >= '0' && s[1] <= '9'
}

// flagTakesValue reports whether arg is a flag that consumes the next
// argument as its value. Bool flags and flags written as --name=value do
// not. Unknown flags do not either; Parse reports those itself.
func flagTakesValue(fs *flag.FlagSet, arg string) bool {
	name := arg
	switch {
	case strings.HasPrefix(name, "--"):
		name = name[2:]
	case strings.HasPrefix(name, "-"):
		name = name[1:]
	default:
		return false
	}
	if name == "" || strings.Contains(name, "=") {
		return false
	}
	f := fs.Lookup(name)
	if f == nil {
		return false
	}
	bf, ok := f.Value.(interface{ IsBoolFlag() bool })
	return !ok || !bf.IsBoolFlag()
}

// signalStatus is the shell's exit status for a process ended by sig.
func signalStatus(sig os.Signal) int {
	if s, ok := sig.(syscall.Signal); ok {
		return 128 + int(s)
	}
	return 1
}

// parseArgs parses the command line. Flags may appear before or after RATE.
func parseArgs(args []string) (config, error) {
	var (
		cfg       config
		per       string
		burst     int64
		summary   string
		noSummary bool
	)
	fs := flag.NewFlagSet("throttle", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&per, "per", "", "")
	fs.Int64Var(&burst, "burst", 0, "")
	fs.StringVar(&summary, "summary", "stderr", "")
	fs.BoolVar(&noSummary, "no-summary", false, "")
	fs.BoolVar(&cfg.keepLast, "keep-last", false, "")
	fs.Int64Var(&cfg.sample, "sample", 0, "")
	fs.BoolVar(&cfg.delay, "delay", false, "")
	fs.IntVar(&cfg.buffer, "buffer", defaultBuffer, "")
	fs.BoolVar(&cfg.showVersion, "version", false, "")

	// The flag package stops at the first non-flag argument, so peel off
	// positionals one at a time and keep parsing what follows them.
	// A negative number is a rate, not a flag: -5 would otherwise be
	// reported as an unknown flag instead of an invalid rate. That is
	// also true of one that follows flags, unless it is the value of the
	// flag before it (--burst -3 is a burst, --delay -5 is a rate).
	// "--" ends flag parsing: every token after it is positional, even
	// when the rate itself comes after the "--".
	var positional []string
	for {
		if len(args) > 0 && looksLikeNegative(args[0]) {
			positional = append(positional, args[0])
			args = args[1:]
			continue
		}
		end := len(args)
		dash := -1
		needValue := false
		for i, a := range args {
			if needValue {
				needValue = false
				continue
			}
			if a == "--" {
				dash = i
				end = i
				break
			}
			if looksLikeNegative(a) {
				end = i
				break
			}
			needValue = flagTakesValue(fs, a)
		}
		if err := fs.Parse(args[:end]); err != nil {
			return cfg, err
		}
		if dash >= 0 {
			positional = append(positional, fs.Args()...)
			positional = append(positional, args[dash+1:]...)
			break
		}
		rest := append(append([]string{}, fs.Args()...), args[end:]...)
		if len(rest) == 0 {
			break
		}
		positional = append(positional, rest[0])
		args = rest[1:]
	}
	if cfg.showVersion {
		return cfg, nil
	}
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })

	switch len(positional) {
	case 0:
		return cfg, errors.New("missing RATE")
	case 1:
	default:
		return cfg, fmt.Errorf("unexpected argument %q", positional[1])
	}
	count, period, err := parseRate(positional[0])
	if err != nil {
		return cfg, err
	}
	if set["per"] {
		if period != 0 {
			return cfg, fmt.Errorf("--per conflicts with the period in %q", positional[0])
		}
		if period, err = parsePeriod(per); err != nil {
			return cfg, fmt.Errorf("--per: %v", err)
		}
	}
	if period == 0 {
		period = time.Minute
	}
	if period/time.Duration(count) == 0 {
		// A bare count gets its period from --per, so quote the rate the
		// check actually rejected, not just the count.
		rate := positional[0]
		if !strings.Contains(rate, "/") {
			rate = fmt.Sprintf("%s/%s", rate, formatDuration(period))
		}
		return cfg, fmt.Errorf("rate %q is too fast", rate)
	}
	cfg.count, cfg.period = count, period

	cfg.burst = count
	if cfg.delay {
		cfg.burst = 1 // pace evenly unless asked otherwise
	}
	if set["burst"] {
		if burst < 1 {
			return cfg, errors.New("--burst must be at least 1")
		}
		cfg.burst = burst
	}

	switch summary {
	case "stderr":
		cfg.summary = summaryStderr
	case "stdout":
		cfg.summary = summaryStdout
	default:
		return cfg, fmt.Errorf("--summary must be stderr or stdout, not %q", summary)
	}
	if noSummary {
		cfg.summary = summaryOff
	}

	if set["sample"] && cfg.sample < 2 {
		return cfg, errors.New("--sample must be at least 2")
	}
	if cfg.delay {
		if cfg.keepLast {
			return cfg, errors.New("--keep-last can't be used with --delay")
		}
		if cfg.sample > 0 {
			return cfg, errors.New("--sample can't be used with --delay")
		}
		if cfg.buffer < 0 {
			return cfg, errors.New("--buffer must be 0 or more")
		}
	} else if set["buffer"] {
		return cfg, errors.New("--buffer only applies with --delay")
	}
	return cfg, nil
}
