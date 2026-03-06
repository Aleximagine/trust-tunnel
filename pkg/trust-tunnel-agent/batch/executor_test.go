package batch

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"
)

// pipeBasedTest creates a test with proper concurrent I/O simulation.
// The simulation goroutine reads commands from stdin and sends corresponding outputs.
func pipeBasedTest(t *testing.T, spec *BatchSpec, outputs []cmdOutput) *BatchResult {
	t.Helper()

	nonce := "testnonce1234abcd"

	stdinPR, stdinPW := io.Pipe()
	stdoutCh := make(chan io.Reader, 64)
	stderrCh := make(chan io.Reader, 64)

	e := &BatchExecutor{
		stdin:        stdinPW,
		stdoutReader: bufio.NewReaderSize(&channelReader{ch: stdoutCh}, 4096),
		stderrReader: bufio.NewReaderSize(&channelReader{ch: stderrCh}, 4096),
		nonce:        nonce,
	}

	// Goroutine to simulate bash: read commands from stdin, send outputs.
	go func() {
		defer close(stdoutCh)
		defer close(stderrCh)

		scanner := bufio.NewScanner(stdinPR)
		cmdIdx := 0

		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}
			// Skip marker lines (they start with __tt_rc_)
			if strings.HasPrefix(line, "__tt_rc_") {
				if cmdIdx < len(outputs) {
					out := outputs[cmdIdx]

					// Send stdout content
					if out.stdout != "" {
						stdoutCh <- strings.NewReader(out.stdout + "\n")
					}
					// Send stdout marker with exit code
					stdoutMarker := fmt.Sprintf("__TT_STDOUT_DONE_%s_%d__\n", nonce, out.exitCode)
					stdoutCh <- strings.NewReader(stdoutMarker)

					// Send stderr content
					if out.stderr != "" {
						stderrCh <- strings.NewReader(out.stderr + "\n")
					}
					// Send stderr marker
					stderrMarker := fmt.Sprintf("__TT_STDERR_DONE_%s__\n", nonce)
					stderrCh <- strings.NewReader(stderrMarker)

					cmdIdx++
				}
				continue
			}
			// Command line - just consume it
		}
	}()

	result := e.Execute(spec)
	stdinPR.Close()

	return result
}

type cmdOutput struct {
	stdout   string
	stderr   string
	exitCode int
}

func TestExecuteBasicBatch(t *testing.T) {
	spec := &BatchSpec{
		Commands:    []string{"echo hello", "echo world", "echo done"},
		StopOnError: true,
	}
	outputs := []cmdOutput{
		{stdout: "hello", exitCode: 0},
		{stdout: "world", exitCode: 0},
		{stdout: "done", exitCode: 0},
	}

	result := pipeBasedTest(t, spec, outputs)

	if !result.Success {
		t.Fatalf("expected success, got error: %s", result.Error)
	}
	if len(result.Results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(result.Results))
	}
	for i, r := range result.Results {
		if r.ExitCode != 0 {
			t.Errorf("result[%d] exit code = %d, want 0", i, r.ExitCode)
		}
		if r.Skipped {
			t.Errorf("result[%d] should not be skipped", i)
		}
	}
	if result.Results[0].Stdout != "hello" {
		t.Errorf("result[0].Stdout = %q, want %q", result.Results[0].Stdout, "hello")
	}
	if result.Results[1].Stdout != "world" {
		t.Errorf("result[1].Stdout = %q, want %q", result.Results[1].Stdout, "world")
	}
	if result.Results[2].Stdout != "done" {
		t.Errorf("result[2].Stdout = %q, want %q", result.Results[2].Stdout, "done")
	}
}

func TestStopOnError(t *testing.T) {
	spec := &BatchSpec{
		Commands:    []string{"echo before", "false", "echo after"},
		StopOnError: true,
	}
	outputs := []cmdOutput{
		{stdout: "before", exitCode: 0},
		{stdout: "", exitCode: 1},
	}

	result := pipeBasedTest(t, spec, outputs)

	if result.Success {
		t.Fatal("expected failure")
	}
	if len(result.Results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(result.Results))
	}
	if result.Results[0].ExitCode != 0 {
		t.Errorf("result[0] exit code = %d, want 0", result.Results[0].ExitCode)
	}
	if result.Results[1].ExitCode != 1 {
		t.Errorf("result[1] exit code = %d, want 1", result.Results[1].ExitCode)
	}
	if !result.Results[2].Skipped {
		t.Error("result[2] should be skipped")
	}
}

func TestStopOnErrorFalse(t *testing.T) {
	spec := &BatchSpec{
		Commands:    []string{"echo before", "false", "echo after"},
		StopOnError: false,
	}
	outputs := []cmdOutput{
		{stdout: "before", exitCode: 0},
		{stdout: "", exitCode: 1},
		{stdout: "after", exitCode: 0},
	}

	result := pipeBasedTest(t, spec, outputs)

	if result.Success {
		t.Fatal("expected failure (one command failed)")
	}
	if len(result.Results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(result.Results))
	}
	if result.Results[2].Skipped {
		t.Error("result[2] should NOT be skipped when stop_on_error=false")
	}
	if result.Results[2].Stdout != "after" {
		t.Errorf("result[2].Stdout = %q, want %q", result.Results[2].Stdout, "after")
	}
}

func TestEmptyBatch(t *testing.T) {
	stdinPR, stdinPW := io.Pipe()
	stdoutCh := make(chan io.Reader, 1)
	stderrCh := make(chan io.Reader, 1)

	e := &BatchExecutor{
		stdin:        stdinPW,
		stdoutReader: bufio.NewReaderSize(&channelReader{ch: stdoutCh}, 4096),
		stderrReader: bufio.NewReaderSize(&channelReader{ch: stderrCh}, 4096),
		nonce:        "emptynonce123456",
	}

	result := e.Execute(&BatchSpec{Commands: []string{}})
	stdinPR.Close()

	if !result.Success {
		t.Fatal("expected success for empty batch")
	}
	if len(result.Results) != 0 {
		t.Fatalf("expected 0 results, got %d", len(result.Results))
	}
}

func TestStderrCapture(t *testing.T) {
	spec := &BatchSpec{
		Commands:    []string{"echo ok", "echo err >&2", "echo done"},
		StopOnError: false,
	}
	outputs := []cmdOutput{
		{stdout: "ok", exitCode: 0},
		{stderr: "err", exitCode: 0},
		{stdout: "done", exitCode: 0},
	}

	result := pipeBasedTest(t, spec, outputs)

	if !result.Success {
		t.Fatalf("expected success, got error: %s", result.Error)
	}
	if result.Results[1].Stderr != "err" {
		t.Errorf("result[1].Stderr = %q, want %q", result.Results[1].Stderr, "err")
	}
}

func TestBashDies(t *testing.T) {
	stdinPR, stdinPW := io.Pipe()
	stdoutCh := make(chan io.Reader, 64)
	stderrCh := make(chan io.Reader, 64)

	e := &BatchExecutor{
		stdin:        stdinPW,
		stdoutReader: bufio.NewReaderSize(&channelReader{ch: stdoutCh}, 4096),
		stderrReader: bufio.NewReaderSize(&channelReader{ch: stderrCh}, 4096),
		nonce:        "deadnonce1234567",
	}

	// Close channels and pipe reader to simulate bash dying.
	// The pipe reader must be closed so that stdin.Write returns an error.
	close(stdoutCh)
	close(stderrCh)
	stdinPR.Close()

	spec := &BatchSpec{
		Commands:    []string{"echo test"},
		StopOnError: true,
	}

	result := e.Execute(spec)

	if result.Success {
		t.Fatal("expected failure when bash dies")
	}
	if result.Error == "" {
		t.Error("expected error message")
	}
}

func TestMultilineOutput(t *testing.T) {
	spec := &BatchSpec{
		Commands:    []string{"ls -la"},
		StopOnError: true,
	}
	multiline := "total 8\ndrwxr-xr-x 2 root root 4096 Jan  1 00:00 .\ndrwxr-xr-x 3 root root 4096 Jan  1 00:00 .."
	outputs := []cmdOutput{
		{stdout: multiline, exitCode: 0},
	}

	result := pipeBasedTest(t, spec, outputs)

	if !result.Success {
		t.Fatalf("expected success, got error: %s", result.Error)
	}
	if !strings.Contains(result.Results[0].Stdout, "total 8") {
		t.Errorf("stdout should contain 'total 8', got %q", result.Results[0].Stdout)
	}
}

func TestReadUntilMarker(t *testing.T) {
	nonce := "markertest123456"

	tests := []struct {
		name       string
		input      string
		wantOutput string
		wantCode   int
		wantErr    bool
	}{
		{
			name:       "simple output",
			input:      "hello\n__TT_STDOUT_DONE_markertest123456_0__\n",
			wantOutput: "hello",
			wantCode:   0,
		},
		{
			name:       "empty output",
			input:      "__TT_STDOUT_DONE_markertest123456_0__\n",
			wantOutput: "",
			wantCode:   0,
		},
		{
			name:       "nonzero exit code",
			input:      "error output\n__TT_STDOUT_DONE_markertest123456_127__\n",
			wantOutput: "error output",
			wantCode:   127,
		},
		{
			name:    "unexpected EOF",
			input:   "no marker here\n",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ch := make(chan io.Reader, 1)
			ch <- bytes.NewReader([]byte(tt.input))
			close(ch)

			e := &BatchExecutor{
				stdoutReader: bufio.NewReaderSize(&channelReader{ch: ch}, 4096),
				nonce:        nonce,
			}

			output, code, err := e.readStdoutUntilMarker()
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if output != tt.wantOutput {
				t.Errorf("output = %q, want %q", output, tt.wantOutput)
			}
			if code != tt.wantCode {
				t.Errorf("exit code = %d, want %d", code, tt.wantCode)
			}
		})
	}
}

func TestTimeout(t *testing.T) {
	stdinPR, stdinPW := io.Pipe()
	stdoutCh := make(chan io.Reader, 64)
	stderrCh := make(chan io.Reader, 64)

	e := &BatchExecutor{
		stdin:        stdinPW,
		stdoutReader: bufio.NewReaderSize(&channelReader{ch: stdoutCh}, 4096),
		stderrReader: bufio.NewReaderSize(&channelReader{ch: stderrCh}, 4096),
		nonce:        "timeoutnonce1234",
	}

	// Simulate bash that never responds - just consume stdin.
	go func() {
		buf := make([]byte, 4096)
		for {
			_, err := stdinPR.Read(buf)
			if err != nil {
				return
			}
		}
	}()

	spec := &BatchSpec{
		Commands:    []string{"sleep 999"},
		StopOnError: true,
		TimeoutSecs: 1, // 1 second timeout
	}

	start := time.Now()
	result := e.Execute(spec)
	elapsed := time.Since(start)

	stdinPW.Close()
	stdinPR.Close()

	if result.Success {
		t.Fatal("expected failure on timeout")
	}
	if !strings.Contains(result.Error, "timeout") {
		t.Errorf("error should mention timeout, got: %s", result.Error)
	}
	if elapsed > 5*time.Second {
		t.Errorf("should have timed out quickly, took %v", elapsed)
	}
}

func TestTimeoutBetweenCommands(t *testing.T) {
	nonce := "timeoutnonce2345"

	stdinPR, stdinPW := io.Pipe()
	stdoutCh := make(chan io.Reader, 64)
	stderrCh := make(chan io.Reader, 64)

	e := &BatchExecutor{
		stdin:        stdinPW,
		stdoutReader: bufio.NewReaderSize(&channelReader{ch: stdoutCh}, 4096),
		stderrReader: bufio.NewReaderSize(&channelReader{ch: stderrCh}, 4096),
		nonce:        nonce,
	}

	// Simulate bash: respond to first command, then let timeout expire before second.
	go func() {
		defer close(stdoutCh)
		defer close(stderrCh)

		scanner := bufio.NewScanner(stdinPR)
		cmdIdx := 0
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}
			if strings.HasPrefix(line, "__tt_rc_") {
				if cmdIdx == 0 {
					stdoutCh <- strings.NewReader("first\n")
					stdoutCh <- strings.NewReader(fmt.Sprintf("__TT_STDOUT_DONE_%s_0__\n", nonce))
					stderrCh <- strings.NewReader(fmt.Sprintf("__TT_STDERR_DONE_%s__\n", nonce))
					cmdIdx++
					// Sleep to let timeout expire before second command
					time.Sleep(2 * time.Second)
				}
				continue
			}
		}
	}()

	spec := &BatchSpec{
		Commands:    []string{"echo first", "echo second", "echo third"},
		StopOnError: true,
		TimeoutSecs: 1,
	}

	result := e.Execute(spec)
	stdinPR.Close()

	if result.Success {
		t.Fatal("expected failure on timeout")
	}
	if len(result.Results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(result.Results))
	}
	// First command should succeed
	if result.Results[0].ExitCode != 0 {
		t.Errorf("result[0] exit code = %d, want 0", result.Results[0].ExitCode)
	}
	// Second command timed out during execution → ExitCode -1
	if result.Results[1].ExitCode != -1 {
		t.Errorf("result[1] exit code = %d, want -1 (timeout during execution)", result.Results[1].ExitCode)
	}
	// Third command should be skipped
	if !result.Results[2].Skipped {
		t.Error("result[2] should be skipped after timeout")
	}
}
