/*
Copyright 2026 Taizeng Wu.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package hub

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	defaultMaxRetries       = 8
	defaultRetryBaseDelay   = 2 * time.Second
	maxRetryDelay           = 30 * time.Second
	maxStalledResumeRetries = 3
	maxFullRestartRetries   = 2
)

var (
	errRedirectDowngrade = errors.New("refusing redirect downgrade")
	errTruncated         = errors.New("truncated download")
	errCorrupt           = errors.New("corrupt download")
)

type fetchDisposition int

const (
	dispositionFail fetchDisposition = iota
	dispositionResume
	dispositionRestart
)

type attemptResult struct {
	size          int64
	disp          fetchDisposition
	retryAfter    time.Duration
	bodyAttempted bool
	fullRestart   bool
}

type retryCounters struct {
	stalledResumes        int
	fullRestarts          int
	consecutiveNoProgress int
	highWaterOffset       int64
}

type responseWriteMode struct {
	flags       int
	startOffset int64
	remaining   int64
	skipCopy    bool
	fullRestart bool
}

type fetchState struct {
	accountedBytes      int64
	initialResumed      int64
	totalTransferred    int64
	hadAttemptWithBytes bool
}

func (s *fetchState) syncOffset(prog *progressTracker, startOffset int64) {
	if delta := startOffset - s.accountedBytes; delta != 0 {
		prog.AddDone(delta)
		s.accountedBytes = startOffset
	}
	if startOffset == 0 {
		s.initialResumed = 0
	} else if s.initialResumed == 0 && !s.hadAttemptWithBytes {
		s.initialResumed = startOffset
	}
}

func (s *fetchState) recordAttemptBytes(n int64) {
	s.accountedBytes += n
	s.totalTransferred += n
	if n > 0 {
		s.hadAttemptWithBytes = true
	}
}

func (s *fetchState) resetPart(prog *progressTracker, part string) {
	_ = os.Remove(part)
	if s.accountedBytes != 0 {
		prog.AddDone(-s.accountedBytes)
		s.accountedBytes = 0
	}
	s.initialResumed = 0
	s.hadAttemptWithBytes = false
}

func runWithRetry(
	ctx context.Context,
	f File,
	dst string,
	maxAttempts int,
	retryBase time.Duration,
	prog *progressTracker,
	attemptFn func(ctx context.Context, part string, prevOffset int64, state *fetchState) (attemptResult, error),
) (int64, error) {
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxRetries
	}
	fileStart := time.Now()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return 0, err
	}
	part := dst + ".part"
	state := &fetchState{}
	counters := &retryCounters{}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		prevOffset, err := inspectPartOffset(part, f.Size)
		if err != nil {
			return 0, err
		}
		if attempt == 1 && prevOffset > 0 {
			counters.highWaterOffset = prevOffset
		}

		res, err := attemptFn(ctx, part, prevOffset, state)
		if err == nil {
			prog.FileCompleted(f.Path, res.size, state.initialResumed, state.totalTransferred, time.Since(fileStart))
			return res.size, nil
		}
		lastErr = err
		if res.disp == dispositionFail || ctx.Err() != nil {
			return 0, err
		}

		handleAttemptFailure(res, part, f.Size, prevOffset, state, prog, counters)
		if attempt == maxAttempts {
			break
		}

		delay := retryBackoff(max(counters.consecutiveNoProgress, 1), retryBase)
		if res.retryAfter > delay {
			delay = min(res.retryAfter, maxRetryDelay)
		}
		resumedOffset, _ := inspectPartOffset(part, f.Size)
		prog.FileRetrying(f.Path, attempt, maxAttempts, delay, resumedOffset, err)
		if err := sleepWithContext(ctx, delay); err != nil {
			return 0, err
		}
	}
	return 0, lastErr
}

func handleAttemptFailure(
	res attemptResult,
	part string,
	expectedSize, prevOffset int64,
	state *fetchState,
	prog *progressTracker,
	counters *retryCounters,
) {
	if res.disp == dispositionRestart {
		state.resetPart(prog, part)
		counters.stalledResumes = 0
		counters.fullRestarts = 0
		counters.highWaterOffset = 0
		counters.consecutiveNoProgress++
		return
	}

	newOffset, _ := inspectPartOffset(part, expectedSize)
	if res.fullRestart {
		// Server responded with 200 OK (without matching Content-Range) to a Range
		// request and truncated .part without completing the file. Do not let
		// newOffset > prevOffset reset stall tracking and cause Range ping-pong.
		counters.consecutiveNoProgress++
		counters.fullRestarts++
		if counters.fullRestarts >= maxFullRestartRetries || newOffset <= counters.highWaterOffset {
			state.resetPart(prog, part)
			counters.stalledResumes = 0
			counters.fullRestarts = 0
			counters.highWaterOffset = 0
		}
		return
	}

	if newOffset > prevOffset && newOffset > counters.highWaterOffset {
		counters.highWaterOffset = newOffset
		counters.stalledResumes = 0
		counters.fullRestarts = 0
		counters.consecutiveNoProgress = 0
		return
	}

	counters.consecutiveNoProgress++
	if res.bodyAttempted && newOffset > 0 {
		counters.stalledResumes++
		if counters.stalledResumes >= maxStalledResumeRetries {
			state.resetPart(prog, part)
			counters.stalledResumes = 0
			counters.fullRestarts = 0
			counters.highWaterOffset = 0
		}
	}
}

func resolveResponseWriteMode(resp *http.Response, rawURL string, offset, expectedSize int64) (responseWriteMode, attemptResult, error) {
	baseFlags := os.O_CREATE | os.O_WRONLY
	switch resp.StatusCode {
	case http.StatusPartialContent:
		return resolvePartialContentMode(resp, baseFlags, offset, expectedSize)
	case http.StatusOK:
		return resolveOKMode(resp, baseFlags, offset, expectedSize)
	case http.StatusRequestedRangeNotSatisfiable:
		return responseWriteMode{
			startOffset: offset,
			skipCopy:    true,
		}, attemptResult{}, nil
	default:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		err := fmt.Errorf("GET %s returned %d", rawURL, resp.StatusCode)
		if trimmed := strings.TrimSpace(string(msg)); trimmed != "" {
			err = fmt.Errorf("GET %s returned %d: %s", rawURL, resp.StatusCode, trimmed)
		}
		if isRetryableHTTPStatus(resp.StatusCode) {
			return responseWriteMode{}, attemptResult{
				disp:       dispositionResume,
				retryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
			}, err
		}
		return responseWriteMode{}, attemptResult{disp: dispositionFail}, err
	}
}

func resolvePartialContentMode(resp *http.Response, baseFlags int, offset, expectedSize int64) (responseWriteMode, attemptResult, error) {
	if offset == 0 {
		return responseWriteMode{
			flags:       baseFlags | os.O_TRUNC,
			startOffset: 0,
			remaining:   expectedSize,
		}, attemptResult{}, nil
	}
	if cr := strings.TrimSpace(resp.Header.Get("Content-Range")); cr != "" {
		start, _, total, hasTotal, ok := parseContentRange(cr)
		if !ok || start != offset || (hasTotal && expectedSize > 0 && total != expectedSize) {
			return responseWriteMode{}, attemptResult{disp: dispositionRestart, bodyAttempted: true},
				fmt.Errorf("%w: unexpected Content-Range %q on HTTP 206 for offset %d", errCorrupt, cr, offset)
		}
	}
	remaining := expectedSize
	if expectedSize > 0 {
		remaining = expectedSize - offset
	}
	return responseWriteMode{
		flags:       baseFlags | os.O_APPEND,
		startOffset: offset,
		remaining:   remaining,
	}, attemptResult{}, nil
}

func resolveOKMode(resp *http.Response, baseFlags int, offset, expectedSize int64) (responseWriteMode, attemptResult, error) {
	if cr := strings.TrimSpace(resp.Header.Get("Content-Range")); cr != "" {
		start, _, total, hasTotal, ok := parseContentRange(cr)
		if !ok || start != offset || (hasTotal && expectedSize > 0 && total != expectedSize) {
			return responseWriteMode{}, attemptResult{disp: dispositionRestart, bodyAttempted: true},
				fmt.Errorf("%w: unexpected Content-Range %q on HTTP 200 for offset %d", errCorrupt, cr, offset)
		}
		if offset > 0 {
			// Some hubs (e.g. ModelScope non-LFS /repo) return a partial byte slice
			// with HTTP 200 + Content-Range instead of HTTP 206; append cleanly.
			remaining := expectedSize
			if expectedSize > 0 {
				remaining = expectedSize - offset
			}
			return responseWriteMode{
				flags:       baseFlags | os.O_APPEND,
				startOffset: offset,
				remaining:   remaining,
			}, attemptResult{}, nil
		}
	}
	return responseWriteMode{
		flags:       baseFlags | os.O_TRUNC,
		startOffset: 0,
		remaining:   expectedSize,
		fullRestart: offset > 0,
	}, attemptResult{}, nil
}

// parseContentRange parses an HTTP Content-Range header of the form
// "bytes <start>-<end>/<total>" or "bytes <start>-<end>/*".
func parseContentRange(raw string) (start, end, total int64, hasTotal, ok bool) {
	raw = strings.TrimSpace(raw)
	const unit = "bytes "
	if len(raw) < len(unit) || !strings.EqualFold(raw[:len(unit)], unit) {
		return 0, 0, 0, false, false
	}
	spec := strings.TrimSpace(raw[len(unit):])
	rangePart, totalPart, found := strings.Cut(spec, "/")
	if !found {
		return 0, 0, 0, false, false
	}
	startStr, endStr, found := strings.Cut(strings.TrimSpace(rangePart), "-")
	if !found {
		return 0, 0, 0, false, false
	}
	var err error
	start, err = strconv.ParseInt(strings.TrimSpace(startStr), 10, 64)
	if err != nil || start < 0 {
		return 0, 0, 0, false, false
	}
	end, err = strconv.ParseInt(strings.TrimSpace(endStr), 10, 64)
	if err != nil || end < start {
		return 0, 0, 0, false, false
	}
	totalPart = strings.TrimSpace(totalPart)
	if totalPart == "*" {
		return start, end, 0, false, true
	}
	total, err = strconv.ParseInt(totalPart, 10, 64)
	if err != nil || total <= end {
		return 0, 0, 0, false, false
	}
	return start, end, total, true, true
}

func inspectPartOffset(part string, expectedSize int64) (int64, error) {
	st, err := os.Lstat(part)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return 0, fmt.Errorf("refusing symlink partial file %s", part)
	}
	offset := st.Size()
	if expectedSize > 0 && offset > expectedSize {
		_ = os.Remove(part)
		return 0, nil
	}
	return offset, nil
}

func retryBackoff(attempt int, base time.Duration) time.Duration {
	if base <= 0 {
		base = defaultRetryBaseDelay
	}
	d := base
	for i := 1; i < attempt; i++ {
		if d >= maxRetryDelay/2 {
			return maxRetryDelay
		}
		d *= 2
	}
	return min(d, maxRetryDelay)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func parseRetryAfter(h string) time.Duration {
	h = strings.TrimSpace(h)
	if h == "" {
		return 0
	}
	if secs, err := strconv.Atoi(h); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(h); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

func isRetryableHTTPStatus(code int) bool {
	return code == http.StatusRequestTimeout ||
		code == http.StatusTooManyRequests ||
		(code >= 500 && code <= 599)
}

func isLocalFSError(err error) bool {
	return errors.Is(err, syscall.ENOSPC) ||
		errors.Is(err, syscall.EROFS) ||
		errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.EPERM)
}
