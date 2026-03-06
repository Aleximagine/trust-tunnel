package batch

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

const (
	maxOutputSize      = 10 * 1024 * 1024 // 10MB per command output
	defaultTimeoutSecs = 300              // 5 minutes
)

// channelReader adapts a channel of io.Reader chunks into a single io.Reader.
// It supports context cancellation for timeout control.
type channelReader struct {
	ch      <-chan io.Reader
	current io.Reader
}

func (cr *channelReader) Read(p []byte) (int, error) {
	for {
		if cr.current != nil {
			n, err := cr.current.Read(p)
			if n > 0 {
				return n, nil
			}
			if err != io.EOF {
				return 0, err
			}
			cr.current = nil
		}

		r, ok := <-cr.ch
		if !ok {
			return 0, io.EOF
		}
		cr.current = r
	}
}

// BatchExecutor executes commands sequentially in a persistent bash session.
type BatchExecutor struct {
	stdin        io.WriteCloser
	stdoutReader *bufio.Reader
	stderrReader *bufio.Reader
	nonce        string
}

// NewBatchExecutor creates a new BatchExecutor.
// stdin is the write end to the bash process.
// stdoutCh and stderrCh deliver output chunks from the bash process.
func NewBatchExecutor(stdin io.WriteCloser, stdoutCh <-chan io.Reader, stderrCh <-chan io.Reader) (*BatchExecutor, error) {
	nonce, err := generateNonce()
	if err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}

	return &BatchExecutor{
		stdin:        stdin,
		stdoutReader: bufio.NewReaderSize(&channelReader{ch: stdoutCh}, 4096),
		stderrReader: bufio.NewReaderSize(&channelReader{ch: stderrCh}, 4096),
		nonce:        nonce,
	}, nil
}

func generateNonce() (string, error) {
	b := make([]byte, 16)
	_, err := rand.Read(b)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// Execute runs all commands in the batch spec and returns the results.
func (e *BatchExecutor) Execute(spec *BatchSpec) *BatchResult {
	if len(spec.Commands) == 0 {
		return &BatchResult{Results: []CommandResult{}, Success: true}
	}

	timeoutSecs := defaultTimeoutSecs
	if spec.TimeoutSecs > 0 {
		timeoutSecs = spec.TimeoutSecs
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeoutSecs)*time.Second)
	defer cancel()

	results := make([]CommandResult, 0, len(spec.Commands))
	allSuccess := true

	for i, cmd := range spec.Commands {
		// Check timeout before executing next command.
		if ctx.Err() != nil {
			for j := i; j < len(spec.Commands); j++ {
				results = append(results, CommandResult{
					Index:   j,
					Command: spec.Commands[j],
					Skipped: true,
				})
			}
			return &BatchResult{
				Results: results,
				Success: false,
				Error:   fmt.Sprintf("batch timeout after %d seconds", timeoutSecs),
			}
		}

		result, err := e.executeOne(ctx, i, cmd)
		if err != nil {
			// Fatal error (bash died, pipe broken, timeout during command, etc.)
			results = append(results, CommandResult{
				Index:    i,
				Command:  cmd,
				ExitCode: -1,
			})
			// Mark remaining as skipped
			for j := i + 1; j < len(spec.Commands); j++ {
				results = append(results, CommandResult{
					Index:   j,
					Command: spec.Commands[j],
					Skipped: true,
				})
			}
			errMsg := fmt.Sprintf("command %d execution error: %v", i, err)
			if ctx.Err() != nil {
				errMsg = fmt.Sprintf("batch timeout after %d seconds (during command %d)", timeoutSecs, i)
			}
			return &BatchResult{
				Results: results,
				Success: false,
				Error:   errMsg,
			}
		}

		results = append(results, *result)

		if result.ExitCode != 0 {
			allSuccess = false
			if spec.StopOnError {
				// Mark remaining as skipped
				for j := i + 1; j < len(spec.Commands); j++ {
					results = append(results, CommandResult{
						Index:   j,
						Command: spec.Commands[j],
						Skipped: true,
					})
				}
				return &BatchResult{Results: results, Success: false}
			}
		}
	}

	return &BatchResult{Results: results, Success: allSuccess}
}

// executeOne injects a single command and reads its stdout, stderr, and exit code.
func (e *BatchExecutor) executeOne(ctx context.Context, index int, cmd string) (*CommandResult, error) {
	// Build the injection script:
	// <command>
	// __tt_rc_<nonce>=$?; echo "__TT_STDOUT_DONE_<nonce>_${__tt_rc_<nonce>}__"; echo "__TT_STDERR_DONE_<nonce>__" >&2
	script := fmt.Sprintf("%s\n__tt_rc_%s=$?; echo \"__TT_STDOUT_DONE_%s_${__tt_rc_%s}__\"; echo \"__TT_STDERR_DONE_%s__\" >&2\n",
		cmd, e.nonce, e.nonce, e.nonce, e.nonce)

	_, err := e.stdin.Write([]byte(script))
	if err != nil {
		return nil, fmt.Errorf("write to stdin: %w", err)
	}

	// Read stdout and stderr concurrently
	type stdoutRes struct {
		content  string
		exitCode int
		err      error
	}
	type stderrRes struct {
		content string
		err     error
	}

	stdoutCh := make(chan stdoutRes, 1)
	stderrCh := make(chan stderrRes, 1)

	go func() {
		content, exitCode, err := e.readStdoutUntilMarker()
		stdoutCh <- stdoutRes{content, exitCode, err}
	}()
	go func() {
		content, err := e.readStderrUntilMarker()
		stderrCh <- stderrRes{content, err}
	}()

	// Wait for both readers or context cancellation.
	var sr stdoutRes
	var er stderrRes
	var gotStdout, gotStderr bool

	for !gotStdout || !gotStderr {
		select {
		case sr = <-stdoutCh:
			gotStdout = true
		case er = <-stderrCh:
			gotStderr = true
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if sr.err != nil {
		return nil, fmt.Errorf("read stdout: %w", sr.err)
	}
	if er.err != nil {
		return nil, fmt.Errorf("read stderr: %w", er.err)
	}

	return &CommandResult{
		Index:    index,
		Command:  cmd,
		Stdout:   sr.content,
		Stderr:   er.content,
		ExitCode: sr.exitCode,
	}, nil
}

// readStdoutUntilMarker reads from stdout until the stdout done marker is found.
// Returns the accumulated output (without marker), exit code, and any error.
func (e *BatchExecutor) readStdoutUntilMarker() (string, int, error) {
	markerPrefix := fmt.Sprintf("__TT_STDOUT_DONE_%s_", e.nonce)
	var buf bytes.Buffer

	for {
		line, err := e.stdoutReader.ReadString('\n')
		if len(line) > 0 {
			if idx := strings.Index(line, markerPrefix); idx >= 0 {
				// Content before the marker belongs to stdout
				buf.WriteString(line[:idx])

				// Parse exit code: __TT_STDOUT_DONE_<nonce>_<exitcode>__
				markerPart := line[idx+len(markerPrefix):]
				endIdx := strings.Index(markerPart, "__")
				if endIdx < 0 {
					return buf.String(), -1, fmt.Errorf("malformed stdout marker")
				}
				exitCode, parseErr := strconv.Atoi(markerPart[:endIdx])
				if parseErr != nil {
					return buf.String(), -1, fmt.Errorf("parse exit code: %w", parseErr)
				}

				// Trim trailing newline from accumulated output
				output := strings.TrimSuffix(buf.String(), "\n")
				return output, exitCode, nil
			}

			buf.WriteString(line)
			if buf.Len() > maxOutputSize {
				return "", -1, fmt.Errorf("stdout output exceeds %d bytes limit", maxOutputSize)
			}
		}

		if err != nil {
			return buf.String(), -1, fmt.Errorf("unexpected EOF reading stdout: %w", err)
		}
	}
}

// readStderrUntilMarker reads from stderr until the stderr done marker is found.
// Returns the accumulated error output (without marker) and any error.
func (e *BatchExecutor) readStderrUntilMarker() (string, error) {
	marker := fmt.Sprintf("__TT_STDERR_DONE_%s__", e.nonce)
	var buf bytes.Buffer

	for {
		line, err := e.stderrReader.ReadString('\n')
		if len(line) > 0 {
			if idx := strings.Index(line, marker); idx >= 0 {
				buf.WriteString(line[:idx])
				output := strings.TrimSuffix(buf.String(), "\n")
				return output, nil
			}

			buf.WriteString(line)
			if buf.Len() > maxOutputSize {
				return "", fmt.Errorf("stderr output exceeds %d bytes limit", maxOutputSize)
			}
		}

		if err != nil {
			return buf.String(), fmt.Errorf("unexpected EOF reading stderr: %w", err)
		}
	}
}
