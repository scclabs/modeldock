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
	stalledResumes := 0
	consecutiveNoProgress := 0

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		prevOffset, err := inspectPartOffset(part, f.Size)
		if err != nil {
			return 0, err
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

		handleAttemptFailure(res, part, f.Size, prevOffset, state, prog, &stalledResumes, &consecutiveNoProgress)
		if attempt == maxAttempts {
			break
		}

		delay := retryBackoff(max(consecutiveNoProgress, 1), retryBase)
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
	stalledResumes, consecutiveNoProgress *int,
) {
	if res.disp == dispositionRestart {
		state.resetPart(prog, part)
		*stalledResumes = 0
		*consecutiveNoProgress++
		return
	}
	newOffset, _ := inspectPartOffset(part, expectedSize)
	if newOffset > prevOffset {
		*stalledResumes = 0
		*consecutiveNoProgress = 0
		return
	}
	*consecutiveNoProgress++
	if res.bodyAttempted && newOffset > 0 {
		*stalledResumes++
		if *stalledResumes >= maxStalledResumeRetries {
			state.resetPart(prog, part)
			*stalledResumes = 0
		}
	}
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
