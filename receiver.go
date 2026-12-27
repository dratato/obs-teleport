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
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type packetState uint8

const (
	stateQueued packetState = iota
	stateDecoding
	stateReady
	stateDropped
)

const (
	logLevelError   = 100
	logLevelWarning = 200
	logLevelInfo    = 300

	defaultMaxVideoPackets        = 32
	defaultMaxAudioPackets        = 64
	defaultMaxQueueBytes          = 128 * 1024 * 1024
	defaultMaxQueueDuration       = 500 * time.Millisecond
	defaultTargetRecoveryDur      = 150 * time.Millisecond
	defaultAVSyncWait             = 250 * time.Millisecond
	defaultHeadDecodeTimeout      = 250 * time.Millisecond
	defaultMaxTimestampJump       = 2 * time.Second
	defaultTimestampResetCooldown = 2 * time.Second
	defaultForwardEpochMargin     = 500 * time.Millisecond
	defaultMaxPacketSize          = 64 * 1024 * 1024
	defaultMaxPoolBufferSize      = 32 * 1024 * 1024
	defaultLogInterval            = 2 * time.Second
	minQueueKeepPackets           = 2
)

type receiverConfig struct {
	Workers                int
	MaxVideoPackets        int
	MaxAudioPackets        int
	MaxQueueBytes          int64
	MaxQueueDuration       time.Duration
	TargetRecoveryDur      time.Duration
	AVSyncWait             time.Duration
	HeadDecodeTimeout      time.Duration
	MaxTimestampJump       time.Duration
	TimestampResetCooldown time.Duration
	LogInterval            time.Duration
}

func defaultReceiverConfig() receiverConfig {
	workers := runtime.GOMAXPROCS(0)
	if workers < 2 {
		workers = 2
	}
	if workers > 4 {
		workers = 4
	}
	return receiverConfig{
		Workers:                workers,
		MaxVideoPackets:        defaultMaxVideoPackets,
		MaxAudioPackets:        defaultMaxAudioPackets,
		MaxQueueBytes:          defaultMaxQueueBytes,
		MaxQueueDuration:       defaultMaxQueueDuration,
		TargetRecoveryDur:      defaultTargetRecoveryDur,
		AVSyncWait:             defaultAVSyncWait,
		HeadDecodeTimeout:      defaultHeadDecodeTimeout,
		MaxTimestampJump:       defaultMaxTimestampJump,
		TimestampResetCooldown: defaultTimestampResetCooldown,
		LogInterval:            defaultLogInterval,
	}
}

type receiverStats struct {
	ReceivedVideo   uint64
	DecodedVideo    uint64
	DeliveredVideo  uint64
	ReceivedAudio   uint64
	DeliveredAudio  uint64
	DroppedVideo    uint64
	DroppedAudio    uint64
	DecodeErrors    uint64
	QueueRecoveries uint64
	Reconnects      uint64
	TimestampResets uint64
	PeakQueueDepth  int
	PeakQueueBytes  int64
	PeakQueueSpan   time.Duration
	PeakInFlight    int
	QueueDepth      int
	QueueBytes      int64
	QueueSpan       time.Duration
	InFlight        int
	TotalDecodeNs   int64
	MaxDecodeNs     int64
	LastVideoRelTS  uint64
	LastAudioRelTS  uint64
	HasVideoRelTS   bool
	HasAudioRelTS   bool
}

type receiverDecoder interface {
	Decode(p *Packet, pool *Pool) (int64, error)
	Close()
}

type receiver struct {
	cfg        receiverConfig
	pool       *Pool
	newDecoder func() receiverDecoder
	deliverFn  func(p *Packet)
	resetFn    func()
	logFn      func(level int, msg string)
	nowFn      func() time.Time

	mu              sync.Mutex
	cond            *sync.Cond
	wg              sync.WaitGroup
	started         bool
	closed          bool
	gen             uint64
	resetPending    bool
	delivering      bool
	queue           []*Packet
	videoCount      int
	audioCount      int
	queuedBytes     int64
	inFlight        int
	isStart         bool
	isAudioAndVideo bool
	offset          uint64
	lastDeliveredTS uint64
	hasDelivered    bool
	lastVideoRelTS  uint64
	lastAudioRelTS  uint64
	hasVideoRelTS   bool
	hasAudioRelTS   bool

	overloadActive       bool
	overloadStart        time.Time
	overloadPeakSpan     time.Duration
	overloadPeakBytes    int64
	overloadPeakDepth    int
	overloadDropsVideo   uint64
	overloadDropsAudio   uint64
	lastWarnTime         time.Time
	lastRecoveryLogTime  time.Time
	suppressedRecoveries uint64
	aggRecDuration       time.Duration
	aggRecPeakSpan       time.Duration
	aggRecPeakBytes      int64
	aggRecPeakDepth      int
	aggRecDropsVideo     uint64
	aggRecDropsAudio     uint64
	lastTSResetTime      time.Time
	suppressedTSResets   uint64
	epochFloorTS         uint64
	hasEpochFloor        bool
	lastDecodeErrTime    time.Time
	suppressedDecErrs    uint64

	wakeMu    sync.Mutex
	wakeTimer *time.Timer

	stats               receiverStats
	intervalMaxDecodeNs atomic.Int64
}

func newReceiver(cfg receiverConfig, pool *Pool, newDecoder func() receiverDecoder, deliverFn func(*Packet), resetFn func(), logFn func(int, string)) *receiver {
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	if cfg.MaxVideoPackets < minQueueKeepPackets {
		cfg.MaxVideoPackets = minQueueKeepPackets
	}
	if cfg.MaxAudioPackets < minQueueKeepPackets {
		cfg.MaxAudioPackets = minQueueKeepPackets
	}
	if cfg.MaxQueueDuration <= 0 {
		cfg.MaxQueueDuration = defaultMaxQueueDuration
	}
	if cfg.TargetRecoveryDur <= 0 || cfg.TargetRecoveryDur > cfg.MaxQueueDuration {
		cfg.TargetRecoveryDur = cfg.MaxQueueDuration / 2
	}
	if cfg.AVSyncWait <= 0 {
		cfg.AVSyncWait = defaultAVSyncWait
	}
	if cfg.HeadDecodeTimeout <= 0 {
		cfg.HeadDecodeTimeout = defaultHeadDecodeTimeout
	}
	if cfg.MaxTimestampJump <= 0 {
		cfg.MaxTimestampJump = defaultMaxTimestampJump
	}
	if cfg.TimestampResetCooldown <= 0 {
		cfg.TimestampResetCooldown = defaultTimestampResetCooldown
	}
	if cfg.LogInterval <= 0 {
		cfg.LogInterval = defaultLogInterval
	}

	r := &receiver{
		cfg:        cfg,
		pool:       pool,
		newDecoder: newDecoder,
		deliverFn:  deliverFn,
		resetFn:    resetFn,
		logFn:      logFn,
		nowFn:      time.Now,
		queue:      make([]*Packet, 0, cfg.MaxVideoPackets+cfg.MaxAudioPackets),
		isStart:    true,
	}
	r.cond = sync.NewCond(&r.mu)
	return r
}

func (r *receiver) Start() {
	r.mu.Lock()
	if r.started || r.closed {
		r.mu.Unlock()
		return
	}
	r.started = true
	workers := r.cfg.Workers
	r.mu.Unlock()

	r.wg.Add(workers + 1)
	for i := 0; i < workers; i++ {
		go r.workerLoop()
	}
	go r.deliveryLoop()
}

func (r *receiver) Stop() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	r.gen++
	r.resetPending = false
	toRelease := r.clearQueueLocked()
	r.cond.Broadcast()
	r.mu.Unlock()

	r.stopWakeTimer()
	releasePacketSlice(toRelease, r.pool)

	r.wg.Wait()
}

func (r *receiver) Reset(audioAndVideo bool, countReconnect bool) {
	now := r.nowFn()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.gen++
	toRelease := r.clearQueueLocked()
	r.isStart = true
	r.isAudioAndVideo = audioAndVideo
	r.offset = 0
	r.lastDeliveredTS = 0
	r.hasDelivered = false
	r.clearRelTSLocked()
	r.hasEpochFloor = false
	r.epochFloorTS = 0
	r.lastTSResetTime = time.Time{}
	r.resetPending = true
	if countReconnect {
		r.stats.Reconnects++
	}
	r.finishOverloadLocked(now, "reconnect")
	r.cond.Broadcast()

	// Wait for any in-flight delivery callback from the previous generation
	// to finish so no packet from the old connection is delivered after Reset returns.
	for r.delivering && !r.closed {
		r.cond.Wait()
	}
	r.mu.Unlock()

	releasePacketSlice(toRelease, r.pool)
}

func (r *receiver) Enqueue(p *Packet) {
	if p == nil {
		return
	}

	now := r.nowFn()
	p.enqueuedAt = now
	p.decodeStartedAt = time.Time{}
	p.decodedBytes = 0
	p.compressedBytes = int64(len(p.Buffer))
	if p.IsAudio {
		p.state = stateReady
	} else {
		p.state = stateQueued
	}

	var toRelease []*Packet
	var logMsg string
	var logLevel int

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		p.releaseBuffers(r.pool)
		return
	}

	p.gen = r.gen
	if p.IsAudio {
		r.stats.ReceivedAudio++
	} else {
		r.stats.ReceivedVideo++
	}

	// Expire stale-packet floor after cooldown so a genuine future sender restart to 0 still resets cleanly.
	if r.hasEpochFloor && !r.lastTSResetTime.IsZero() && now.Sub(r.lastTSResetTime) >= r.cfg.TimestampResetCooldown {
		r.hasEpochFloor = false
		r.epochFloorTS = 0
	}

	// Drop delayed pre-jump packets during cooldown to avoid reset storms after a sender stall.
	if r.hasEpochFloor && p.Header.Timestamp < r.epochFloorTS {
		r.recordDropLocked(p, now)
		r.mu.Unlock()
		p.releaseBuffers(r.pool)
		return
	}

	// Detect large sender timestamp jumps (e.g. sender restart or stall recovery without TCP close).
	if r.hasDelivered && r.isTimestampJumpLocked(p.Header.Timestamp) {
		isForward := p.Header.Timestamp > r.lastDeliveredTS
		toRelease = r.clearQueueLocked()
		r.isStart = true
		r.offset = 0
		r.hasDelivered = false
		r.clearRelTSLocked()
		if isForward {
			margin := uint64(defaultForwardEpochMargin)
			if p.Header.Timestamp > margin {
				r.epochFloorTS = p.Header.Timestamp - margin
			} else {
				r.epochFloorTS = 0
			}
			r.hasEpochFloor = true
		} else {
			r.hasEpochFloor = false
			r.epochFloorTS = 0
		}
		r.lastDeliveredTS = 0
		r.resetPending = true
		r.stats.TimestampResets++
		if r.lastTSResetTime.IsZero() || now.Sub(r.lastTSResetTime) >= r.cfg.LogInterval {
			suppressed := r.suppressedTSResets
			r.suppressedTSResets = 0
			logLevel = logLevelInfo
			if suppressed > 0 {
				logMsg = fmt.Sprintf("timestamp discontinuity detected, resetting stream alignment (suppressed %d similar resets)", suppressed)
			} else {
				logMsg = "timestamp discontinuity detected, resetting stream alignment"
			}
		} else {
			r.suppressedTSResets++
		}
		r.lastTSResetTime = now
	} else if r.hasDelivered && p.Header.Timestamp < r.offset {
		// Drop stale packet predating the current timeline offset to avoid uint64 underflow.
		r.recordDropLocked(p, now)
		r.mu.Unlock()
		p.releaseBuffers(r.pool)
		return
	}

	r.insertSortedLocked(p)

	extra, warnMsg := r.enforceBoundsLocked(now)
	if len(extra) > 0 {
		toRelease = append(toRelease, extra...)
	}
	if warnMsg != "" {
		logLevel = logLevelWarning
		logMsg = warnMsg
	}

	r.updatePeakStatsLocked()
	r.cond.Broadcast()
	r.mu.Unlock()

	releasePacketSlice(toRelease, r.pool)
	if logMsg != "" && r.logFn != nil {
		r.logFn(logLevel, logMsg)
	}
}

func (r *receiver) Stats() receiverStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.stats
	s.QueueDepth = len(r.queue)
	s.QueueBytes = r.queuedBytes
	s.QueueSpan = r.mediaSpanLocked()
	s.InFlight = r.inFlight
	s.LastVideoRelTS = r.lastVideoRelTS
	s.LastAudioRelTS = r.lastAudioRelTS
	s.HasVideoRelTS = r.hasVideoRelTS
	s.HasAudioRelTS = r.hasAudioRelTS
	return s
}

func (r *receiver) clearRelTSLocked() {
	r.lastVideoRelTS = 0
	r.lastAudioRelTS = 0
	r.hasVideoRelTS = false
	r.hasAudioRelTS = false
}

func (r *receiver) takeIntervalMaxDecodeNs() int64 {
	return r.intervalMaxDecodeNs.Swap(0)
}

func (r *receiver) wakeAfter(d time.Duration) {
	if d <= 0 {
		d = time.Millisecond
	}
	r.wakeMu.Lock()
	defer r.wakeMu.Unlock()
	if r.wakeTimer == nil {
		r.wakeTimer = time.AfterFunc(d, func() {
			r.cond.Broadcast()
		})
		return
	}
	if !r.wakeTimer.Stop() {
		// Timer already fired or is firing; Reset is still safe on Go 1.23+.
	}
	r.wakeTimer.Reset(d)
}

func (r *receiver) stopWakeTimer() {
	r.wakeMu.Lock()
	defer r.wakeMu.Unlock()
	if r.wakeTimer != nil {
		r.wakeTimer.Stop()
	}
}

func (r *receiver) isTimestampJumpLocked(ts uint64) bool {
	jumpLimit := uint64(r.cfg.MaxTimestampJump)
	if ts < r.lastDeliveredTS {
		return r.lastDeliveredTS-ts > jumpLimit
	}
	return ts-r.lastDeliveredTS > jumpLimit
}

func (r *receiver) insertSortedLocked(p *Packet) {
	n := len(r.queue)
	if n == 0 || p.Header.Timestamp >= r.queue[n-1].Header.Timestamp {
		r.queue = append(r.queue, p)
	} else {
		idx := sort.Search(n, func(i int) bool {
			return r.queue[i].Header.Timestamp > p.Header.Timestamp
		})
		r.queue = append(r.queue, nil)
		copy(r.queue[idx+1:], r.queue[idx:])
		r.queue[idx] = p
	}
	if p.IsAudio {
		r.audioCount++
	} else {
		r.videoCount++
	}
	r.queuedBytes += p.compressedBytes + p.decodedBytes
}

func (r *receiver) removeAtLocked(idx int) *Packet {
	p := r.queue[idx]
	if p.IsAudio {
		r.audioCount--
	} else {
		r.videoCount--
	}
	r.queuedBytes -= p.compressedBytes + p.decodedBytes

	last := len(r.queue) - 1
	copy(r.queue[idx:], r.queue[idx+1:])
	r.queue[last] = nil
	r.queue = r.queue[:last]

	maxExpected := r.cfg.MaxVideoPackets + r.cfg.MaxAudioPackets
	if len(r.queue) == 0 && cap(r.queue) > maxExpected {
		r.queue = make([]*Packet, 0, maxExpected)
	}
	return p
}

func (r *receiver) clearQueueLocked() []*Packet {
	var toRelease []*Packet
	for i, p := range r.queue {
		if p.state == stateDecoding {
			// Worker still owns p's buffers; mark dropped so worker frees them upon completion.
			p.state = stateDropped
		} else {
			toRelease = append(toRelease, p)
		}
		r.queue[i] = nil
	}
	maxExpected := r.cfg.MaxVideoPackets + r.cfg.MaxAudioPackets
	if cap(r.queue) > maxExpected {
		r.queue = make([]*Packet, 0, maxExpected)
	} else {
		r.queue = r.queue[:0]
	}
	r.videoCount = 0
	r.audioCount = 0
	r.queuedBytes = 0
	return toRelease
}

func (r *receiver) mediaSpanLocked() time.Duration {
	if len(r.queue) < 2 {
		return 0
	}
	first := r.queue[0].Header.Timestamp
	last := r.queue[len(r.queue)-1].Header.Timestamp
	if last <= first {
		return 0
	}
	diff := last - first
	const maxDur = uint64(1<<63 - 1)
	if diff > maxDur {
		return time.Duration(maxDur)
	}
	return time.Duration(diff)
}

func (r *receiver) isOverBudgetLocked(now time.Time) bool {
	if r.videoCount > r.cfg.MaxVideoPackets {
		return true
	}
	if r.audioCount > r.cfg.MaxAudioPackets {
		return true
	}
	if len(r.queue) > minQueueKeepPackets {
		if r.cfg.MaxQueueBytes > 0 && r.queuedBytes > r.cfg.MaxQueueBytes {
			return true
		}
		if r.mediaSpanLocked() > r.cfg.MaxQueueDuration {
			return true
		}
		if now.Sub(r.queue[0].enqueuedAt) > r.cfg.MaxQueueDuration {
			return true
		}
	}
	return false
}

func (r *receiver) shouldForceDrainLocked() bool {
	if r.videoCount >= r.cfg.MaxVideoPackets || r.audioCount >= r.cfg.MaxAudioPackets {
		return true
	}
	if r.cfg.MaxQueueBytes > 0 && r.queuedBytes >= r.cfg.MaxQueueBytes {
		return true
	}
	return r.mediaSpanLocked() >= r.cfg.MaxQueueDuration
}

func (r *receiver) findEvictCandidateLocked() int {
	// Priority 1: oldest queued (not yet decoding) video packet — avoids wasted decode work.
	for i, p := range r.queue {
		if !p.IsAudio && p.state == stateQueued {
			return i
		}
	}
	// Priority 2: oldest ready video packet — frees large decoded frame buffers.
	for i, p := range r.queue {
		if !p.IsAudio && p.state == stateReady {
			return i
		}
	}
	// Priority 3: oldest in-flight decoding video packet — prevents head-of-line stalling.
	for i, p := range r.queue {
		if !p.IsAudio && p.state == stateDecoding {
			return i
		}
	}
	// Priority 4: oldest audio packet if audio alone overflows the queue.
	for i, p := range r.queue {
		if p.IsAudio {
			return i
		}
	}
	return -1
}

func (r *receiver) enforceBoundsLocked(now time.Time) ([]*Packet, string) {
	if !r.isOverBudgetLocked(now) {
		return nil, ""
	}

	var toRelease []*Packet
	span := r.mediaSpanLocked()
	if !r.overloadActive {
		r.overloadActive = true
		r.overloadStart = now
		r.overloadPeakSpan = span
		r.overloadPeakBytes = r.queuedBytes
		r.overloadPeakDepth = len(r.queue)
		r.overloadDropsVideo = 0
		r.overloadDropsAudio = 0
	} else {
		if span > r.overloadPeakSpan {
			r.overloadPeakSpan = span
		}
		if r.queuedBytes > r.overloadPeakBytes {
			r.overloadPeakBytes = r.queuedBytes
		}
		if len(r.queue) > r.overloadPeakDepth {
			r.overloadPeakDepth = len(r.queue)
		}
	}

	for r.isOverBudgetLocked(now) {
		idx := r.findEvictCandidateLocked()
		if idx < 0 {
			break
		}
		p := r.removeAtLocked(idx)
		r.recordDropLocked(p, now)
		if p.state == stateDecoding {
			p.state = stateDropped
		} else {
			toRelease = append(toRelease, p)
		}
	}

	// If media span triggered overload, trim stale video further toward target recovery
	// duration so playback snaps back toward live rather than sitting at the cap.
	for len(r.queue) > minQueueKeepPackets && r.mediaSpanLocked() > r.cfg.TargetRecoveryDur && r.videoCount > 1 {
		idx := -1
		for i, p := range r.queue {
			if !p.IsAudio && p.state == stateQueued {
				idx = i
				break
			}
		}
		if idx < 0 {
			break
		}
		p := r.removeAtLocked(idx)
		r.recordDropLocked(p, now)
		toRelease = append(toRelease, p)
	}

	var warnMsg string
	isTinyGap := len(r.queue) <= minQueueKeepPackets && r.queuedBytes < 1024*1024
	if !isTinyGap && (r.lastWarnTime.IsZero() || now.Sub(r.lastWarnTime) >= r.cfg.LogInterval) {
		r.lastWarnTime = now
		warnMsg = fmt.Sprintf(
			"receiver queue overloaded: span=%s depth=%d bytes=%d dropped_video=%d dropped_audio=%d",
			r.mediaSpanLocked(), len(r.queue), r.queuedBytes, r.overloadDropsVideo, r.overloadDropsAudio,
		)
	}

	return toRelease, warnMsg
}

func (r *receiver) recordDropLocked(p *Packet, now time.Time) {
	if p.IsAudio {
		r.stats.DroppedAudio++
		if r.overloadActive {
			r.overloadDropsAudio++
		}
	} else {
		r.stats.DroppedVideo++
		if r.overloadActive {
			r.overloadDropsVideo++
		}
	}
	if !r.overloadActive {
		r.overloadActive = true
		r.overloadStart = now
		r.overloadPeakSpan = r.mediaSpanLocked()
		r.overloadPeakBytes = r.queuedBytes
		r.overloadPeakDepth = len(r.queue)
	}
}

func (r *receiver) finishOverloadLocked(now time.Time, reason string) string {
	if !r.overloadActive {
		return ""
	}
	r.stats.QueueRecoveries++
	dur := now.Sub(r.overloadStart)
	if dur < 0 {
		dur = 0
	}
	r.suppressedRecoveries++
	r.aggRecDuration += dur
	if r.overloadPeakSpan > r.aggRecPeakSpan {
		r.aggRecPeakSpan = r.overloadPeakSpan
	}
	if r.overloadPeakDepth > r.aggRecPeakDepth {
		r.aggRecPeakDepth = r.overloadPeakDepth
	}
	if r.overloadPeakBytes > r.aggRecPeakBytes {
		r.aggRecPeakBytes = r.overloadPeakBytes
	}
	r.aggRecDropsVideo += r.overloadDropsVideo
	r.aggRecDropsAudio += r.overloadDropsAudio

	r.overloadActive = false
	r.overloadPeakSpan = 0
	r.overloadPeakBytes = 0
	r.overloadPeakDepth = 0
	r.overloadDropsVideo = 0
	r.overloadDropsAudio = 0

	if reason != "reconnect" && !r.lastRecoveryLogTime.IsZero() && now.Sub(r.lastRecoveryLogTime) < r.cfg.LogInterval {
		return ""
	}

	r.lastRecoveryLogTime = now
	count := r.suppressedRecoveries
	aggDur := r.aggRecDuration.Truncate(time.Millisecond)
	peakSpan := r.aggRecPeakSpan
	peakDepth := r.aggRecPeakDepth
	peakBytes := r.aggRecPeakBytes
	dropsVideo := r.aggRecDropsVideo
	dropsAudio := r.aggRecDropsAudio

	r.suppressedRecoveries = 0
	r.aggRecDuration = 0
	r.aggRecPeakSpan = 0
	r.aggRecPeakBytes = 0
	r.aggRecPeakDepth = 0
	r.aggRecDropsVideo = 0
	r.aggRecDropsAudio = 0

	if count > 1 {
		return fmt.Sprintf(
			"receiver queue recovered (%s): recoveries=%d duration=%s peak_span=%s peak_depth=%d peak_bytes=%d dropped_video=%d dropped_audio=%d",
			reason, count, aggDur, peakSpan, peakDepth, peakBytes, dropsVideo, dropsAudio,
		)
	}
	return fmt.Sprintf(
		"receiver queue recovered (%s): duration=%s peak_span=%s peak_depth=%d peak_bytes=%d dropped_video=%d dropped_audio=%d",
		reason, aggDur, peakSpan, peakDepth, peakBytes, dropsVideo, dropsAudio,
	)
}

func (r *receiver) updatePeakStatsLocked() {
	if len(r.queue) > r.stats.PeakQueueDepth {
		r.stats.PeakQueueDepth = len(r.queue)
	}
	if r.queuedBytes > r.stats.PeakQueueBytes {
		r.stats.PeakQueueBytes = r.queuedBytes
	}
	if span := r.mediaSpanLocked(); span > r.stats.PeakQueueSpan {
		r.stats.PeakQueueSpan = span
	}
	if r.inFlight > r.stats.PeakInFlight {
		r.stats.PeakInFlight = r.inFlight
	}
}

func (r *receiver) pickNextDecodeLocked() *Packet {
	for _, p := range r.queue {
		if !p.IsAudio && p.state == stateQueued {
			return p
		}
	}
	return nil
}

func (r *receiver) workerLoop() {
	defer r.wg.Done()

	var dec receiverDecoder
	if r.newDecoder != nil {
		dec = r.newDecoder()
		defer dec.Close()
	}

	for {
		r.mu.Lock()
		var p *Packet
		for !r.closed {
			p = r.pickNextDecodeLocked()
			if p != nil {
				break
			}
			r.cond.Wait()
		}
		if r.closed {
			r.mu.Unlock()
			return
		}

		p.state = stateDecoding
		p.decodeStartedAt = r.nowFn()
		gen := p.gen
		r.inFlight++
		if r.inFlight > r.stats.PeakInFlight {
			r.stats.PeakInFlight = r.inFlight
		}
		r.mu.Unlock()

		start := r.nowFn()
		var decodedBytes int64
		var err error
		if dec != nil {
			decodedBytes, err = dec.Decode(p, r.pool)
		}
		elapsed := r.nowFn().Sub(start)

		var toRelease []*Packet
		var errLog string

		r.mu.Lock()
		r.inFlight--
		if r.closed || gen != r.gen || p.state == stateDropped {
			r.mu.Unlock()
			p.releaseBuffers(r.pool)
			continue
		}

		if err != nil {
			r.stats.DecodeErrors++
			for i, qp := range r.queue {
				if qp == p {
					r.removeAtLocked(i)
					break
				}
			}
			now := r.nowFn()
			if r.lastDecodeErrTime.IsZero() || now.Sub(r.lastDecodeErrTime) >= r.cfg.LogInterval {
				suppressed := r.suppressedDecErrs
				r.suppressedDecErrs = 0
				r.lastDecodeErrTime = now
				if suppressed > 0 {
					errLog = fmt.Sprintf("jpeg corrupt, discarding.. %s (suppressed %d similar errors)", err.Error(), suppressed)
				} else {
					errLog = "jpeg corrupt, discarding.. " + err.Error()
				}
			} else {
				r.suppressedDecErrs++
			}
			r.cond.Broadcast()
			r.mu.Unlock()

			p.releaseBuffers(r.pool)
			if errLog != "" && r.logFn != nil {
				r.logFn(logLevelError, errLog)
			}
			continue
		}

		// Release compressed JPEG bytes immediately once decoded.
		r.queuedBytes -= p.compressedBytes
		p.compressedBytes = 0
		p.releaseReadBuffer()
		p.decodedBytes = decodedBytes
		r.queuedBytes += p.decodedBytes
		p.state = stateReady
		r.stats.DecodedVideo++
		if elapsed > 0 {
			ns := elapsed.Nanoseconds()
			r.stats.TotalDecodeNs += ns
			if ns > r.stats.MaxDecodeNs {
				r.stats.MaxDecodeNs = ns
			}
			atomicStoreMaxInt64(&r.intervalMaxDecodeNs, ns)
		}

		var warnMsg string
		toRelease, warnMsg = r.enforceBoundsLocked(r.nowFn())
		r.updatePeakStatsLocked()
		r.cond.Broadcast()
		r.mu.Unlock()

		releasePacketSlice(toRelease, r.pool)
		if warnMsg != "" && r.logFn != nil {
			r.logFn(logLevelWarning, warnMsg)
		}
	}
}

func (r *receiver) deliveryLoop() {
	defer r.wg.Done()

	for {
		var (
			p        *Packet
			doReset  bool
			logLevel int
			logMsg   string
			release  []*Packet
		)

		r.mu.Lock()
		for !r.closed {
			if r.resetPending {
				r.resetPending = false
				r.delivering = true
				doReset = true
				break
			}

			if len(r.queue) == 0 {
				r.cond.Wait()
				continue
			}

			now := r.nowFn()
			head := r.queue[0]

			if head.state != stateReady {
				hasReadyBehind := false
				for _, qp := range r.queue[1:] {
					if qp.state == stateReady {
						hasReadyBehind = true
						break
					}
				}
				if !hasReadyBehind {
					r.cond.Wait()
					continue
				}

				refTime := head.enqueuedAt
				if head.state == stateDecoding && !head.decodeStartedAt.IsZero() {
					refTime = head.decodeStartedAt
				}
				waitElapsed := now.Sub(refTime)
				if waitElapsed >= r.cfg.HeadDecodeTimeout {
					evicted := r.removeAtLocked(0)
					r.recordDropLocked(evicted, now)
					if evicted.state == stateDecoding {
						evicted.state = stateDropped
					} else {
						release = append(release, evicted)
					}
					continue
				}
				r.wakeAfter(r.cfg.HeadDecodeTimeout - waitElapsed)
				r.cond.Wait()
				continue
			}

			// Head is ready for delivery.
			hasOther := false
			if head.IsAudio {
				hasOther = r.videoCount > 0
			} else {
				hasOther = r.audioCount > 0
			}

			if r.isAudioAndVideo && !hasOther {
				waitElapsed := now.Sub(head.enqueuedAt)
				if waitElapsed < r.cfg.AVSyncWait && !r.shouldForceDrainLocked() {
					r.wakeAfter(r.cfg.AVSyncWait - waitElapsed)
					r.cond.Wait()
					continue
				}
			}

			if r.isStart {
				if r.isAudioAndVideo && hasOther {
					lastAudio := r.queue[len(r.queue)-1].IsAudio
					for i := len(r.queue) - 1; i >= 0; i-- {
						if r.queue[i].IsAudio != lastAudio {
							for j := 0; j < i; j++ {
								dropped := r.removeAtLocked(0)
								if dropped.state == stateDecoding {
									dropped.state = stateDropped
								} else {
									release = append(release, dropped)
								}
							}
							break
						}
					}
					r.isStart = false
					r.offset = r.queue[0].Header.Timestamp
					r.lastDeliveredTS = r.queue[0].Header.Timestamp
					r.hasDelivered = true
					continue
				}
				r.isStart = false
				r.offset = head.Header.Timestamp
				r.lastDeliveredTS = head.Header.Timestamp
				r.hasDelivered = true
			}

			if head.Header.Timestamp < r.offset {
				if r.offset-head.Header.Timestamp > uint64(r.cfg.MaxTimestampJump) {
					r.offset = head.Header.Timestamp
					r.lastDeliveredTS = head.Header.Timestamp
					r.clearRelTSLocked()
					r.resetPending = true
					r.stats.TimestampResets++
					continue
				}
				dropped := r.removeAtLocked(0)
				r.recordDropLocked(dropped, now)
				release = append(release, dropped)
				continue
			}

			p = r.removeAtLocked(0)
			p.relTimestamp = p.Header.Timestamp - r.offset
			r.lastDeliveredTS = p.Header.Timestamp
			r.hasDelivered = true
			if p.IsAudio {
				r.stats.DeliveredAudio++
				r.lastAudioRelTS = p.relTimestamp
				r.hasAudioRelTS = true
			} else {
				r.stats.DeliveredVideo++
				r.lastVideoRelTS = p.relTimestamp
				r.hasVideoRelTS = true
			}
			if r.overloadActive && !r.isOverBudgetLocked(now) && r.mediaSpanLocked() <= r.cfg.TargetRecoveryDur {
				logMsg = r.finishOverloadLocked(now, "normal")
				logLevel = logLevelInfo
			}
			r.delivering = true
			break
		}

		if r.closed {
			r.mu.Unlock()
			releasePacketSlice(release, r.pool)
			return
		}
		r.mu.Unlock()

		releasePacketSlice(release, r.pool)
		if logMsg != "" && r.logFn != nil {
			r.logFn(logLevel, logMsg)
		}

		if doReset {
			if r.resetFn != nil {
				r.resetFn()
			}
			r.mu.Lock()
			r.delivering = false
			r.cond.Broadcast()
			r.mu.Unlock()
			continue
		}

		if p != nil {
			if r.deliverFn != nil {
				r.deliverFn(p)
			}
			p.releaseBuffers(r.pool)
			r.mu.Lock()
			r.delivering = false
			r.cond.Broadcast()
			r.mu.Unlock()
		}
	}
}

func releasePacketSlice(packets []*Packet, pool *Pool) {
	for _, p := range packets {
		p.releaseBuffers(pool)
	}
}
