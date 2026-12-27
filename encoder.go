//
// obs-teleport. OBS Studio plugin.
// Copyright (C) 2021-2026 Florian Zwoch <fzwoch@gmail.com>
//
// This file is part of obs-teleport.
//
// obs-teleport is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 2 of the License, or
// (at your option) any later version.
//
// obs-teleport is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with obs-teleport. If not, see <http://www.gnu.org/licenses/>.
//

package main

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMaxPendingEncodeFrames = 16
	defaultMaxPendingEncodeBytes  = 64 * 1024 * 1024
	defaultHeadEncodeTimeout      = 250 * time.Millisecond
)

type encodeJob struct {
	pkt             *Packet
	encoded         *sendPacket
	state           packetState
	gen             uint64
	enqueuedAt      time.Time
	encodeStartedAt time.Time
	rawBytes        int64
}

type encoderConfig struct {
	Workers           int
	MaxPendingFrames  int
	MaxPendingBytes   int64
	HeadEncodeTimeout time.Duration
	LogInterval       time.Duration
}

func defaultEncoderConfig() encoderConfig {
	workers := runtime.GOMAXPROCS(0)
	if workers < 2 {
		workers = 2
	}
	if workers > 4 {
		workers = 4
	}
	return encoderConfig{
		Workers:           workers,
		MaxPendingFrames:  defaultMaxPendingEncodeFrames,
		MaxPendingBytes:   defaultMaxPendingEncodeBytes,
		HeadEncodeTimeout: defaultHeadEncodeTimeout,
		LogInterval:       defaultLogInterval,
	}
}

type encoderStats struct {
	Submitted      uint64
	Encoded        uint64
	Emitted        uint64
	Dropped        uint64
	EncodeErrors   uint64
	PeakQueueDepth int
	PeakQueueBytes int64
	PeakInFlight   int
	QueueDepth     int
	InFlight       int
	TotalEncodeNs  int64
	MaxEncodeNs    int64
}

type frameEncoder interface {
	Encode(p *Packet, outPool *Pool) (*sendPacket, error)
	Close()
}

type encodePipeline struct {
	cfg        encoderConfig
	inPool     *Pool
	outPool    *Pool
	newEncoder func() frameEncoder
	emitFn     func(*sendPacket)
	logFn      func(level int, msg string)
	nowFn      func() time.Time

	mu            sync.Mutex
	cond          *sync.Cond
	wg            sync.WaitGroup
	started       bool
	closed        bool
	gen           uint64
	queue         []*encodeJob
	queuedBytes   int64
	inFlight      int
	lastWarnTime  time.Time
	warnDrops     uint64
	warnPeakDepth int
	warnPeakBytes int64
	lastErrTime   time.Time
	supErrs       uint64

	wakeMu    sync.Mutex
	wakeTimer *time.Timer

	stats                encoderStats
	encodedBytes         atomic.Uint64
	intervalMaxEncodeNs  atomic.Int64
	intervalMaxJpegBytes atomic.Int64
}

func newEncodePipeline(cfg encoderConfig, inPool, outPool *Pool, newEncoder func() frameEncoder, emitFn func(*sendPacket), logFn func(int, string)) *encodePipeline {
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	if cfg.MaxPendingFrames < 2 {
		cfg.MaxPendingFrames = 2
	}
	if cfg.HeadEncodeTimeout <= 0 {
		cfg.HeadEncodeTimeout = defaultHeadEncodeTimeout
	}
	if cfg.LogInterval <= 0 {
		cfg.LogInterval = defaultLogInterval
	}
	ep := &encodePipeline{
		cfg:        cfg,
		inPool:     inPool,
		outPool:    outPool,
		newEncoder: newEncoder,
		emitFn:     emitFn,
		logFn:      logFn,
		nowFn:      time.Now,
		queue:      make([]*encodeJob, 0, cfg.MaxPendingFrames),
	}
	ep.cond = sync.NewCond(&ep.mu)
	return ep
}

func (ep *encodePipeline) Start() {
	ep.mu.Lock()
	if ep.started || ep.closed {
		ep.mu.Unlock()
		return
	}
	ep.started = true
	workers := ep.cfg.Workers
	ep.mu.Unlock()

	ep.wg.Add(workers + 1)
	for i := 0; i < workers; i++ {
		go ep.workerLoop()
	}
	go ep.emitLoop()
}

func (ep *encodePipeline) Reset() {
	ep.mu.Lock()
	ep.gen++
	toRelease := ep.clearLocked()
	ep.cond.Broadcast()
	ep.mu.Unlock()

	ep.releaseJobs(toRelease)
}

func (ep *encodePipeline) Stop() {
	ep.mu.Lock()
	if ep.closed {
		ep.mu.Unlock()
		return
	}
	ep.closed = true
	ep.gen++
	toRelease := ep.clearLocked()
	ep.cond.Broadcast()
	ep.mu.Unlock()

	ep.stopWakeTimer()
	ep.releaseJobs(toRelease)
	ep.wg.Wait()
}

func (ep *encodePipeline) Enqueue(p *Packet) bool {
	if !p.hasFrame() {
		if p != nil {
			p.releaseBuffers(ep.inPool)
		}
		return false
	}

	rawBytes := p.frameBytes()
	now := ep.nowFn()
	job := &encodeJob{
		pkt:        p,
		state:      stateQueued,
		enqueuedAt: now,
		rawBytes:   rawBytes,
	}

	var toRelease []*encodeJob
	var warnMsg string

	ep.mu.Lock()
	if ep.closed {
		ep.mu.Unlock()
		p.releaseBuffers(ep.inPool)
		return false
	}

	job.gen = ep.gen
	ep.queue = append(ep.queue, job)
	ep.queuedBytes += job.rawBytes
	ep.stats.Submitted++

	// Drop oldest queued (not yet encoding) frames first so workers always compress fresh video.
	for len(ep.queue) > ep.cfg.MaxPendingFrames ||
		(len(ep.queue) > 2 && ep.cfg.MaxPendingBytes > 0 && ep.queuedBytes > ep.cfg.MaxPendingBytes) {
		idx := ep.findEvictLocked()
		if idx < 0 {
			break
		}
		dropped := ep.removeAtLocked(idx)
		ep.stats.Dropped++
		ep.warnDrops++
		if dropped.state == stateDecoding {
			dropped.state = stateDropped
		} else {
			toRelease = append(toRelease, dropped)
		}
	}

	if len(ep.queue) > ep.stats.PeakQueueDepth {
		ep.stats.PeakQueueDepth = len(ep.queue)
	}
	if ep.queuedBytes > ep.stats.PeakQueueBytes {
		ep.stats.PeakQueueBytes = ep.queuedBytes
	}

	if ep.warnDrops > 0 {
		if len(ep.queue) > ep.warnPeakDepth {
			ep.warnPeakDepth = len(ep.queue)
		}
		if ep.queuedBytes > ep.warnPeakBytes {
			ep.warnPeakBytes = ep.queuedBytes
		}
	}

	if ep.warnDrops >= 2 && (ep.lastWarnTime.IsZero() || now.Sub(ep.lastWarnTime) >= ep.cfg.LogInterval) {
		ep.lastWarnTime = now
		warnMsg = fmt.Sprintf(
			"encoder queue overloaded: depth=%d peak_depth=%d bytes=%d peak_bytes=%d dropped=%d",
			len(ep.queue), ep.warnPeakDepth, ep.queuedBytes, ep.warnPeakBytes, ep.warnDrops,
		)
		ep.warnDrops = 0
		ep.warnPeakDepth = 0
		ep.warnPeakBytes = 0
	}

	ep.cond.Broadcast()
	ep.mu.Unlock()

	ep.releaseJobs(toRelease)
	if warnMsg != "" && ep.logFn != nil {
		ep.logFn(logLevelWarning, warnMsg)
	}
	return true
}

func (ep *encodePipeline) Stats() encoderStats {
	ep.mu.Lock()
	defer ep.mu.Unlock()
	s := ep.stats
	s.QueueDepth = len(ep.queue)
	s.InFlight = ep.inFlight
	return s
}

func (ep *encodePipeline) takeDiagInterval() (maxEncodeNs int64, maxJpegBytes int64, encodedBytes uint64) {
	return ep.intervalMaxEncodeNs.Swap(0), ep.intervalMaxJpegBytes.Swap(0), ep.encodedBytes.Load()
}

func (ep *encodePipeline) findEvictLocked() int {
	// Priority 1: oldest queued (not yet encoding) frame — avoids wasted JPEG CPU.
	for i, j := range ep.queue {
		if j.state == stateQueued {
			return i
		}
	}
	// Priority 2: oldest in-flight decoding frame if a newer encoded frame is already
	// waiting behind it, so fresh compressed frames are not discarded for a slow head.
	hasReady := false
	for _, j := range ep.queue {
		if j.state == stateReady {
			hasReady = true
			break
		}
	}
	if hasReady {
		for i, j := range ep.queue {
			if j.state == stateDecoding {
				return i
			}
		}
	}
	// Priority 3: oldest ready frame.
	for i, j := range ep.queue {
		if j.state == stateReady {
			return i
		}
	}
	// Priority 4: any remaining decoding frame.
	for i, j := range ep.queue {
		if j.state == stateDecoding {
			return i
		}
	}
	return -1
}

func (ep *encodePipeline) removeAtLocked(idx int) *encodeJob {
	j := ep.queue[idx]
	ep.queuedBytes -= j.rawBytes
	last := len(ep.queue) - 1
	copy(ep.queue[idx:], ep.queue[idx+1:])
	ep.queue[last] = nil
	ep.queue = ep.queue[:last]
	return j
}

func (ep *encodePipeline) clearLocked() []*encodeJob {
	var toRelease []*encodeJob
	for i, j := range ep.queue {
		if j.state == stateDecoding {
			j.state = stateDropped
		} else {
			toRelease = append(toRelease, j)
		}
		ep.queue[i] = nil
	}
	ep.queue = ep.queue[:0]
	ep.queuedBytes = 0
	return toRelease
}

func (ep *encodePipeline) releaseJobs(jobs []*encodeJob) {
	for _, j := range jobs {
		if j.pkt != nil {
			j.pkt.releaseBuffers(ep.inPool)
			j.pkt = nil
		}
		if j.encoded != nil {
			j.encoded.release()
			j.encoded = nil
		}
	}
}

func (ep *encodePipeline) wakeAfter(d time.Duration) {
	if d <= 0 {
		d = time.Millisecond
	}
	ep.wakeMu.Lock()
	defer ep.wakeMu.Unlock()
	if ep.wakeTimer == nil {
		ep.wakeTimer = time.AfterFunc(d, func() {
			ep.cond.Broadcast()
		})
		return
	}
	ep.wakeTimer.Stop()
	ep.wakeTimer.Reset(d)
}

func (ep *encodePipeline) stopWakeTimer() {
	ep.wakeMu.Lock()
	defer ep.wakeMu.Unlock()
	if ep.wakeTimer != nil {
		ep.wakeTimer.Stop()
	}
}

func (ep *encodePipeline) workerLoop() {
	defer ep.wg.Done()

	var enc frameEncoder
	if ep.newEncoder != nil {
		enc = ep.newEncoder()
		defer enc.Close()
	}

	for {
		ep.mu.Lock()
		var job *encodeJob
		for !ep.closed {
			for _, j := range ep.queue {
				if j.state == stateQueued {
					job = j
					break
				}
			}
			if job != nil {
				break
			}
			ep.cond.Wait()
		}
		if ep.closed {
			ep.mu.Unlock()
			return
		}

		job.state = stateDecoding
		job.encodeStartedAt = ep.nowFn()
		gen := job.gen
		ep.inFlight++
		if ep.inFlight > ep.stats.PeakInFlight {
			ep.stats.PeakInFlight = ep.inFlight
		}
		ep.mu.Unlock()

		start := ep.nowFn()
		var encoded *sendPacket
		var err error
		if enc != nil {
			encoded, err = enc.Encode(job.pkt, ep.outPool)
		}
		elapsed := ep.nowFn().Sub(start)

		// Release raw input frame buffer immediately after compression finishes.
		job.pkt.releaseBuffers(ep.inPool)

		var errLog string
		ep.mu.Lock()
		ep.inFlight--
		if ep.closed || gen != ep.gen || job.state == stateDropped {
			ep.mu.Unlock()
			if encoded != nil {
				encoded.release()
			}
			continue
		}

		if err != nil {
			ep.stats.EncodeErrors++
			for i, qj := range ep.queue {
				if qj == job {
					ep.removeAtLocked(i)
					break
				}
			}
			now := ep.nowFn()
			if ep.lastErrTime.IsZero() || now.Sub(ep.lastErrTime) >= ep.cfg.LogInterval {
				sup := ep.supErrs
				ep.supErrs = 0
				ep.lastErrTime = now
				if sup > 0 {
					errLog = fmt.Sprintf("jpeg encode failed: %s (suppressed %d similar errors)", err.Error(), sup)
				} else {
					errLog = "jpeg encode failed: " + err.Error()
				}
			} else {
				ep.supErrs++
			}
			ep.cond.Broadcast()
			ep.mu.Unlock()
			if encoded != nil {
				encoded.release()
			}
			if errLog != "" && ep.logFn != nil {
				ep.logFn(logLevelError, errLog)
			}
			continue
		}

		// Replace raw byte accounting with actual compressed packet size.
		ep.queuedBytes -= job.rawBytes
		if encoded != nil {
			n := int64(len(encoded.data))
			job.rawBytes = n
			ep.encodedBytes.Add(uint64(n))
			atomicStoreMaxInt64(&ep.intervalMaxJpegBytes, n)
		} else {
			job.rawBytes = 0
		}
		ep.queuedBytes += job.rawBytes
		job.encoded = encoded
		job.state = stateReady
		ep.stats.Encoded++
		if elapsed > 0 {
			ns := elapsed.Nanoseconds()
			ep.stats.TotalEncodeNs += ns
			if ns > ep.stats.MaxEncodeNs {
				ep.stats.MaxEncodeNs = ns
			}
			atomicStoreMaxInt64(&ep.intervalMaxEncodeNs, ns)
		}
		ep.cond.Broadcast()
		ep.mu.Unlock()
	}
}

func (ep *encodePipeline) emitLoop() {
	defer ep.wg.Done()

	for {
		var pkt *sendPacket
		var toRelease []*encodeJob

		ep.mu.Lock()
		for !ep.closed {
			if len(ep.queue) == 0 {
				ep.cond.Wait()
				continue
			}

			head := ep.queue[0]
			if head.state != stateReady {
				hasReadyBehind := false
				for _, qj := range ep.queue[1:] {
					if qj.state == stateReady {
						hasReadyBehind = true
						break
					}
				}
				if !hasReadyBehind {
					ep.cond.Wait()
					continue
				}
				refTime := head.enqueuedAt
				if head.state == stateDecoding && !head.encodeStartedAt.IsZero() {
					refTime = head.encodeStartedAt
				}
				waitElapsed := ep.nowFn().Sub(refTime)
				if waitElapsed >= ep.cfg.HeadEncodeTimeout {
					dropped := ep.removeAtLocked(0)
					ep.stats.Dropped++
					if dropped.state == stateDecoding {
						dropped.state = stateDropped
					} else {
						toRelease = append(toRelease, dropped)
					}
					continue
				}
				ep.wakeAfter(ep.cfg.HeadEncodeTimeout - waitElapsed)
				ep.cond.Wait()
				continue
			}

			job := ep.removeAtLocked(0)
			pkt = job.encoded
			job.encoded = nil
			ep.stats.Emitted++
			break
		}

		if ep.closed {
			ep.mu.Unlock()
			ep.releaseJobs(toRelease)
			return
		}
		ep.mu.Unlock()

		ep.releaseJobs(toRelease)
		if pkt != nil {
			if ep.emitFn != nil {
				ep.emitFn(pkt)
			} else {
				pkt.release()
			}
		}
	}
}
