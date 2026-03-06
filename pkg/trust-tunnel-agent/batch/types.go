package batch

// BatchSpec defines the input specification for a batch command execution.
type BatchSpec struct {
	Commands    []string `json:"commands"`
	StopOnError bool     `json:"stop_on_error"`
	TimeoutSecs int      `json:"timeout_secs,omitempty"`
}

// CommandResult holds the result of a single command execution.
type CommandResult struct {
	Index    int    `json:"index"`
	Command  string `json:"command"`
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
	ExitCode int    `json:"exit_code"`
	Skipped  bool   `json:"skipped,omitempty"`
}

// BatchResult holds the results of an entire batch execution.
type BatchResult struct {
	Results []CommandResult `json:"results"`
	Success bool            `json:"success"`
	Error   string          `json:"error,omitempty"`
}
