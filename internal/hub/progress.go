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
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

const defaultProgressInterval = 15 * time.Second

type progressTracker struct {
	w          io.Writer
	interval   time.Duration
	itemLabel  string
	totalItems int
	totalBytes int64
	startTime  time.Time

	doneBytes        atomic.Int64
	transferredBytes atomic.Int64
	completedItems   atomic.Int64

	mu       sync.Mutex
	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
}

func newProgressTracker(w io.Writer, interval time.Duration, itemLabel string, totalItems int, totalBytes int64) *progressTracker {
	if w == nil {
		return nil
	}
	if interval <= 0 {
		interval = defaultProgressInterval
	}
	if itemLabel == "" {
		itemLabel = "files"
	}
	return &progressTracker{
		w:          w,
		interval:   interval,
		itemLabel:  itemLabel,
		totalItems: totalItems,
		totalBytes: totalBytes,
		startTime:  time.Now(),
	}
}

func (p *progressTracker) Start(source, revision string, concurrency int) {
	if p == nil {
		return
	}
	target := source
	if revision != "" {
		target = source + "@" + revision
	}
	if p.totalBytes > 0 {
		p.logf("downloading %s: %d %s, %s (concurrency=%d)",
			target, p.totalItems, p.itemLabel, formatBytes(p.totalBytes), concurrency)
		return
	}
	p.logf("downloading %s: %d %s (concurrency=%d)",
		target, p.totalItems, p.itemLabel, concurrency)
}

func (p *progressTracker) StartTicker(ctx context.Context) {
	if p == nil {
		return
	}
	p.stopCh = make(chan struct{})
	p.doneCh = make(chan struct{})

	go func() {
		defer close(p.doneCh)
		ticker := time.NewTicker(p.interval)
		defer ticker.Stop()

		lastTransferred := p.transferredBytes.Load()
		lastTick := p.startTime
		for {
			select {
			case <-p.stopCh:
				return
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				curTransferred := p.transferredBytes.Load()
				dt := now.Sub(lastTick).Seconds()
				delta := curTransferred - lastTransferred
				var rate float64
				if dt > 0 && delta > 0 {
					rate = float64(delta) / dt
				}
				lastTransferred = curTransferred
				lastTick = now
				p.logProgress(rate)
			}
		}
	}()
}

func (p *progressTracker) Stop() {
	if p == nil || p.stopCh == nil {
		return
	}
	p.stopOnce.Do(func() {
		close(p.stopCh)
		<-p.doneCh
	})
}

func (p *progressTracker) logProgress(rateBytesPerSec float64) {
	done := max(p.doneBytes.Load(), 0)
	completed := p.completedItems.Load()
	if p.totalBytes > 0 {
		pct := min(float64(done)*100/float64(p.totalBytes), 100.0)
		p.logf("progress: %s/%s (%.1f%%), %d/%d %s done, %s",
			formatBytes(done), formatBytes(p.totalBytes), pct,
			completed, p.totalItems, p.itemLabel, formatRate(rateBytesPerSec))
		return
	}
	p.logf("progress: %s downloaded, %d/%d %s done, %s",
		formatBytes(done), completed, p.totalItems, p.itemLabel, formatRate(rateBytesPerSec))
}

func (p *progressTracker) AddDone(delta int64) {
	if p == nil || delta == 0 {
		return
	}
	p.doneBytes.Add(delta)
}

func (p *progressTracker) FileRetrying(name string, attempt, maxAttempts int, delay time.Duration, resumed int64, err error) {
	if p == nil {
		return
	}
	if resumed > 0 {
		p.logf("retrying %s (attempt %d/%d, retry_in=%s, resumed=%s, err=%v)",
			name, attempt, maxAttempts, delay.Round(time.Millisecond), formatBytes(resumed), err)
		return
	}
	p.logf("retrying %s (attempt %d/%d, retry_in=%s, err=%v)",
		name, attempt, maxAttempts, delay.Round(time.Millisecond), err)
}

func (p *progressTracker) addTransferred(n int64) {
	if p == nil || n <= 0 {
		return
	}
	p.doneBytes.Add(n)
	p.transferredBytes.Add(n)
}

func (p *progressTracker) wrapReader(r io.Reader, fileBytes *int64) io.Reader {
	if p == nil {
		return r
	}
	return &countingReader{r: r, tracker: p, fileBytes: fileBytes}
}

func (p *progressTracker) FileSkipped(name string, size int64) {
	if p == nil {
		return
	}
	if size > 0 {
		p.doneBytes.Add(size)
	}
	doneCount := p.completedItems.Add(1)
	p.logf("skipped [%d/%d] %s (%s)", doneCount, p.totalItems, name, formatBytes(size))
}

func (p *progressTracker) FileCompleted(name string, totalSize, resumed, transferred int64, dur time.Duration) {
	if p == nil {
		return
	}
	doneCount := p.completedItems.Add(1)
	switch {
	case resumed > 0 && dur >= 100*time.Millisecond && transferred > 0:
		rate := float64(transferred) / dur.Seconds()
		p.logf("completed [%d/%d] %s (%s, resumed %s, %s in %s)",
			doneCount, p.totalItems, name, formatBytes(totalSize), formatBytes(resumed),
			formatRate(rate), dur.Round(100*time.Millisecond))
	case resumed > 0:
		p.logf("completed [%d/%d] %s (%s, resumed %s)",
			doneCount, p.totalItems, name, formatBytes(totalSize), formatBytes(resumed))
	case dur >= 100*time.Millisecond && transferred > 0:
		rate := float64(transferred) / dur.Seconds()
		p.logf("completed [%d/%d] %s (%s in %s, %s)",
			doneCount, p.totalItems, name, formatBytes(totalSize),
			dur.Round(100*time.Millisecond), formatRate(rate))
	default:
		p.logf("completed [%d/%d] %s (%s)",
			doneCount, p.totalItems, name, formatBytes(totalSize))
	}
}

func (p *progressTracker) logf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	ts := time.Now().UTC().Format(time.RFC3339)
	p.mu.Lock()
	defer p.mu.Unlock()
	_, _ = fmt.Fprintf(p.w, "%s %s\n", ts, msg)
}

type countingReader struct {
	r         io.Reader
	tracker   *progressTracker
	fileBytes *int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		if c.fileBytes != nil {
			*c.fileBytes += int64(n)
		}
		c.tracker.addTransferred(int64(n))
	}
	return n, err
}

func sumFileSizes(files []File) int64 {
	var total int64
	for _, f := range files {
		if f.Size > 0 {
			total += f.Size
		}
	}
	return total
}

func sumLayerSizes(layers []ociLayer) int64 {
	var total int64
	for _, l := range layers {
		if l.Size > 0 {
			total += l.Size
		}
	}
	return total
}

func formatBytes(b int64) string {
	if b < 0 {
		b = 0
	}
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%dB", b)
	}
	units := []string{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
	v := float64(b) / unit
	i := 0
	for v >= unit && i < len(units)-1 {
		v /= unit
		i++
	}
	return fmt.Sprintf("%.1f%s", v, units[i])
}

func formatRate(bytesPerSec float64) string {
	if bytesPerSec <= 0 {
		return "0B/s"
	}
	return formatBytes(int64(bytesPerSec)) + "/s"
}
