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
	"bytes"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type fakeDecoder struct {
	fn func(p *Packet, pool *Pool) (int64, error)
}

func (d *fakeDecoder) Decode(p *Packet, pool *Pool) (int64, error) {
	if d.fn != nil {
		return d.fn(p, pool)
	}
	b := pool.Get().(*bytes.Buffer)
	size := p.Quality
	if size <= 0 {
		size = 64
	}
	b.Grow(size)
	buf := b.Bytes()[:size]
	p.ImageBuffer = b
	p.Image = &image.RGBA{
		Rect:   image.Rect(0, 0, 1, 1),
		Stride: size,
		Pix:    buf,
	}
	return int64(size), nil
}

func (d *fakeDecoder) Close() {}

func makeVideoPacket(ts uint64, compressedBytes int, decodedBytes int) *Packet {
	return &Packet{
		Header: Header{
			Type:      [4]byte{'J', 'P', 'E', 'G'},
			Timestamp: ts,
			Size:      int32(compressedBytes),
		},
		Buffer:  make([]byte, compressedBytes),
		IsAudio: false,
		Quality: decodedBytes, // overloaded only for fakeDecoder target decoded size
	}
}

func makeAudioPacket(ts uint64, bytesLen int) *Packet {
	return &Packet{
		Header: Header{
			Type:      [4]byte{'W', 'A', 'V', 'E'},
			Timestamp: ts,
			Size:      int32(bytesLen),
		},
		WaveHeader: WaveHeader{
			SampleRate: 48000,
			Speakers:   2,
			Frames:     1024,
		},
		Buffer:  make([]byte, bytesLen),
		IsAudio: true,
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", msg)
}

func TestReceiverNormalAVStreams(t *testing.T) {
	cases := []struct {
		name     string
		fps      int
		frames   int
		compSize int
		decSize  int
	}{
		{"720p30", 30, 30, 1024, 4096},
		{"1080p30", 30, 30, 2048, 8192},
		{"1080p60", 60, 60, 2048, 8192},
		{"4k60", 60, 30, 4096, 16384},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu        sync.Mutex
				delivered []uint64
				lastTS    uint64
				firstDone bool
			)
			pool := NewBoundedPool(10, defaultMaxPoolBufferSize)
			rx := newReceiver(
				defaultReceiverConfig(),
				pool,
				func() receiverDecoder { return &fakeDecoder{} },
				func(p *Packet) {
					mu.Lock()
					if firstDone && p.relTimestamp < lastTS {
						t.Errorf("non-monotonic timestamp: got %d < prev %d", p.relTimestamp, lastTS)
					}
					lastTS = p.relTimestamp
					firstDone = true
					delivered = append(delivered, p.relTimestamp)
					mu.Unlock()
				},
				func() {},
				nil,
			)
			rx.Reset(true, true)
			rx.Start()
			defer rx.Stop()

			frameInterval := uint64(time.Second / time.Duration(tc.fps))
			audioInterval := uint64(1024 * time.Second / 48000)
			var nextAudio uint64

			for i := 0; i < tc.frames; i++ {
				ts := uint64(i) * frameInterval
				rx.Enqueue(makeVideoPacket(ts, tc.compSize, tc.decSize))
				for nextAudio <= ts {
					rx.Enqueue(makeAudioPacket(nextAudio, 256))
					nextAudio += audioInterval
				}
				// Pace slightly so we don't inject a 1-second instantaneous burst into a 500ms queue.
				time.Sleep(time.Millisecond)
			}
			// Send trailing opposite packet so final frame drains immediately under AV sync.
			rx.Enqueue(makeAudioPacket(nextAudio+audioInterval, 256))

			waitForCondition(t, 2*time.Second, func() bool {
				s := rx.Stats()
				return s.DeliveredVideo >= uint64(tc.frames-2) && s.DeliveredAudio > 0
			}, "all frames delivered")

			s := rx.Stats()
			if s.DroppedVideo != 0 || s.DroppedAudio != 0 {
				t.Fatalf("unexpected drops in normal stream: video=%d audio=%d", s.DroppedVideo, s.DroppedAudio)
			}
			if s.PeakInFlight > defaultReceiverConfig().Workers {
				t.Fatalf("in-flight exceeded worker cap: %d > %d", s.PeakInFlight, defaultReceiverConfig().Workers)
			}
		})
	}
}

func TestReceiverMissingAudioBoundedVirtualTime(t *testing.T) {
	durations := []time.Duration{
		500 * time.Millisecond,
		5 * time.Second,
		30 * time.Second,
		120 * time.Second,
	}

	for _, outage := range durations {
		t.Run(outage.String(), func(t *testing.T) {
			clock := newFakeClock()
			cfg := defaultReceiverConfig()
			cfg.Workers = 2
			cfg.MaxVideoPackets = 16
			cfg.MaxAudioPackets = 32
			cfg.MaxQueueBytes = 1024 * 1024
			cfg.MaxQueueDuration = 500 * time.Millisecond
			cfg.TargetRecoveryDur = 150 * time.Millisecond
			cfg.AVSyncWait = 250 * time.Millisecond

			pool := NewBoundedPool(10, defaultMaxPoolBufferSize)
			var deliveredVideo atomic.Uint64
			var deliveredAudio atomic.Uint64

			rx := newReceiver(
				cfg,
				pool,
				func() receiverDecoder { return &fakeDecoder{} },
				func(p *Packet) {
					if p.IsAudio {
						deliveredAudio.Add(1)
					} else {
						deliveredVideo.Add(1)
					}
				},
				func() {},
				nil,
			)
			rx.nowFn = clock.Now
			rx.Reset(true, true)
			rx.Start()
			defer rx.Stop()

			frameInterval := time.Second / 60
			totalFrames := int(outage / frameInterval)
			// Feed initial video+audio pair to align start, then drop audio completely.
			rx.Enqueue(makeAudioPacket(0, 256))
			for i := 0; i < totalFrames; i++ {
				ts := uint64(time.Duration(i) * frameInterval)
				rx.Enqueue(makeVideoPacket(ts, 1024, 4096))
				clock.Advance(frameInterval)
				if i%10 == 0 {
					rx.mu.Lock()
					rx.cond.Broadcast()
					rx.mu.Unlock()
					runtime.Gosched()
				}
			}
			// Resume audio at current media time.
			resumeTS := uint64(time.Duration(totalFrames) * frameInterval)
			rx.Enqueue(makeAudioPacket(resumeTS, 256))
			rx.Enqueue(makeVideoPacket(resumeTS+uint64(frameInterval), 1024, 4096))

			waitForCondition(t, 2*time.Second, func() bool {
				return rx.Stats().QueueDepth <= 2
			}, "queue drained after audio resume")

			s := rx.Stats()
			if s.PeakQueueDepth > cfg.MaxVideoPackets+cfg.MaxAudioPackets {
				t.Fatalf("queue depth exceeded bound: peak=%d", s.PeakQueueDepth)
			}
			if s.PeakQueueBytes > cfg.MaxQueueBytes+16384 {
				t.Fatalf("queue bytes exceeded bound: peak=%d limit=%d", s.PeakQueueBytes, cfg.MaxQueueBytes)
			}
			if deliveredVideo.Load() == 0 {
				t.Fatalf("expected video to keep delivering during missing audio")
			}
		})
	}
}

func TestReceiverMissingVideoDoesNotBufferAudioUnboundedly(t *testing.T) {
	clock := newFakeClock()
	cfg := defaultReceiverConfig()
	cfg.Workers = 2
	cfg.MaxAudioPackets = 32
	cfg.MaxQueueDuration = 500 * time.Millisecond
	cfg.AVSyncWait = 250 * time.Millisecond

	pool := NewBoundedPool(10, defaultMaxPoolBufferSize)
	var deliveredAudio atomic.Uint64

	rx := newReceiver(
		cfg,
		pool,
		func() receiverDecoder { return &fakeDecoder{} },
		func(p *Packet) {
			if p.IsAudio {
				deliveredAudio.Add(1)
			}
		},
		func() {},
		nil,
	)
	rx.nowFn = clock.Now
	rx.Reset(true, true)
	rx.Start()
	defer rx.Stop()

	audioInterval := 1024 * time.Second / 48000
	// Simulate 30 seconds of audio with zero video.
	for i := 0; i < 1400; i++ {
		rx.Enqueue(makeAudioPacket(uint64(time.Duration(i)*audioInterval), 256))
		clock.Advance(audioInterval)
		if i%5 == 0 {
			rx.mu.Lock()
			rx.cond.Broadcast()
			rx.mu.Unlock()
			runtime.Gosched()
		}
	}

	waitForCondition(t, 2*time.Second, func() bool {
		return deliveredAudio.Load() > 0 && rx.Stats().QueueDepth <= cfg.MaxAudioPackets
	}, "audio delivered without unbounded buffering")

	s := rx.Stats()
	if s.PeakQueueDepth > cfg.MaxAudioPackets+2 {
		t.Fatalf("audio queue exceeded cap: peak=%d cap=%d", s.PeakQueueDepth, cfg.MaxAudioPackets)
	}
}

func TestReceiverSlowDecodeCapsConcurrencyAndDropsStale(t *testing.T) {
	cfg := defaultReceiverConfig()
	cfg.Workers = 2
	cfg.MaxVideoPackets = 8
	cfg.MaxQueueDuration = 200 * time.Millisecond
	cfg.TargetRecoveryDur = 80 * time.Millisecond
	cfg.HeadDecodeTimeout = 120 * time.Millisecond

	var activeDecodes atomic.Int32
	var maxActive atomic.Int32
	pool := NewBoundedPool(10, defaultMaxPoolBufferSize)

	rx := newReceiver(
		cfg,
		pool,
		func() receiverDecoder {
			return &fakeDecoder{
				fn: func(p *Packet, pool *Pool) (int64, error) {
					cur := activeDecodes.Add(1)
					for {
						prev := maxActive.Load()
						if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
							break
						}
					}
					time.Sleep(15 * time.Millisecond)
					activeDecodes.Add(-1)
					return (&fakeDecoder{}).Decode(p, pool)
				},
			}
		},
		func(p *Packet) {},
		func() {},
		nil,
	)
	rx.Reset(false, true)
	rx.Start()
	defer rx.Stop()

	frameInterval := uint64(time.Second / 60)
	for i := 0; i < 60; i++ {
		rx.Enqueue(makeVideoPacket(uint64(i)*frameInterval, 1024, 4096))
	}

	waitForCondition(t, 2*time.Second, func() bool {
		return rx.Stats().QueueDepth == 0 && rx.Stats().InFlight == 0
	}, "queue drained")

	s := rx.Stats()
	if maxActive.Load() > int32(cfg.Workers) {
		t.Fatalf("concurrent decodes exceeded worker cap: %d > %d", maxActive.Load(), cfg.Workers)
	}
	if s.DroppedVideo == 0 {
		t.Fatalf("expected stale video frames to be dropped under sustained overload")
	}
	if s.PeakQueueDepth > cfg.MaxVideoPackets+1 {
		t.Fatalf("queue depth exceeded cap: peak=%d cap=%d", s.PeakQueueDepth, cfg.MaxVideoPackets)
	}
}

func TestReceiverHungFirstFrameDoesNotBlockNewer(t *testing.T) {
	cfg := defaultReceiverConfig()
	cfg.Workers = 2
	cfg.HeadDecodeTimeout = 60 * time.Millisecond
	cfg.MaxQueueDuration = 500 * time.Millisecond

	releaseFirst := make(chan struct{})
	var firstStarted atomic.Bool
	var deliveredTS []uint64
	var mu sync.Mutex
	pool := NewBoundedPool(10, defaultMaxPoolBufferSize)

	rx := newReceiver(
		cfg,
		pool,
		func() receiverDecoder {
			return &fakeDecoder{
				fn: func(p *Packet, pool *Pool) (int64, error) {
					if p.Header.Timestamp == 0 && firstStarted.CompareAndSwap(false, true) {
						<-releaseFirst
					}
					return (&fakeDecoder{}).Decode(p, pool)
				},
			}
		},
		func(p *Packet) {
			mu.Lock()
			deliveredTS = append(deliveredTS, p.Header.Timestamp)
			mu.Unlock()
		},
		func() {},
		nil,
	)
	rx.Reset(false, true)
	rx.Start()
	defer func() {
		close(releaseFirst)
		rx.Stop()
	}()

	frameInterval := uint64(16 * time.Millisecond)
	for i := 0; i < 6; i++ {
		rx.Enqueue(makeVideoPacket(uint64(i)*frameInterval, 1024, 2048))
	}

	waitForCondition(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(deliveredTS) >= 4
	}, "newer frames delivered past hung first frame")

	mu.Lock()
	for _, ts := range deliveredTS {
		if ts == 0 {
			mu.Unlock()
			t.Fatalf("hung first frame should have been evicted, not delivered")
		}
	}
	mu.Unlock()
}

func TestReceiverDecodeErrorRecoversAndRateLimitsLogs(t *testing.T) {
	cfg := defaultReceiverConfig()
	cfg.Workers = 2
	cfg.LogInterval = time.Second

	var mu sync.Mutex
	var logs []string
	var delivered atomic.Uint64
	pool := NewBoundedPool(10, defaultMaxPoolBufferSize)

	rx := newReceiver(
		cfg,
		pool,
		func() receiverDecoder {
			return &fakeDecoder{
				fn: func(p *Packet, pool *Pool) (int64, error) {
					if (p.Header.Timestamp/uint64(time.Millisecond))%2 == 0 {
						return 0, errors.New("bad jpeg")
					}
					return (&fakeDecoder{}).Decode(p, pool)
				},
			}
		},
		func(p *Packet) { delivered.Add(1) },
		func() {},
		func(level int, msg string) {
			mu.Lock()
			logs = append(logs, fmt.Sprintf("%d:%s", level, msg))
			mu.Unlock()
		},
	)
	rx.Reset(false, true)
	rx.Start()
	defer rx.Stop()

	for i := 0; i < 20; i++ {
		rx.Enqueue(makeVideoPacket(uint64(i)*uint64(time.Millisecond), 512, 1024))
	}

	waitForCondition(t, 2*time.Second, func() bool {
		s := rx.Stats()
		return s.DecodeErrors == 10 && delivered.Load() == 10
	}, "corrupt frames discarded and valid frames delivered")

	mu.Lock()
	logCount := len(logs)
	mu.Unlock()
	if logCount > 2 {
		t.Fatalf("expected rate-limited decode error logs, got %d", logCount)
	}
}

func TestReceiverReconnect100CyclesAndOldSessionIsolation(t *testing.T) {
	pool := NewBoundedPool(10, defaultMaxPoolBufferSize)
	gate := make(chan struct{})
	var oldInDecode atomic.Bool
	var mu sync.Mutex
	var delivered []uint64
	var resetCalls atomic.Uint64

	rx := newReceiver(
		defaultReceiverConfig(),
		pool,
		func() receiverDecoder {
			return &fakeDecoder{
				fn: func(p *Packet, pool *Pool) (int64, error) {
					if p.Header.Timestamp == 999999 {
						oldInDecode.Store(true)
						<-gate
					}
					return (&fakeDecoder{}).Decode(p, pool)
				},
			}
		},
		func(p *Packet) {
			mu.Lock()
			delivered = append(delivered, p.Header.Timestamp)
			mu.Unlock()
		},
		func() { resetCalls.Add(1) },
		nil,
	)
	rx.Start()
	defer rx.Stop()

	// Start a slow frame in session 1, then Reset to session 2 before it finishes.
	rx.Reset(false, true)
	rx.Enqueue(makeVideoPacket(999999, 1024, 2048))
	waitForCondition(t, time.Second, func() bool { return oldInDecode.Load() }, "old frame entered decode")

	rx.Reset(false, true)
	close(gate)
	rx.Enqueue(makeVideoPacket(12345, 1024, 2048))

	waitForCondition(t, time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(delivered) >= 1
	}, "new session frame delivered")

	mu.Lock()
	for _, ts := range delivered {
		if ts == 999999 {
			mu.Unlock()
			t.Fatalf("stale frame from old session leaked into new session")
		}
	}
	mu.Unlock()

	// 100 rapid reconnect cycles.
	for i := 0; i < 100; i++ {
		rx.Reset(i%2 == 0, true)
		rx.Enqueue(makeVideoPacket(uint64(i)*1000, 256, 512))
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return rx.Stats().Reconnects == 102 && resetCalls.Load() >= 1
	}, "100 reconnect cycles completed")
}

func TestReceiverTimestampDiscontinuityAndUnderflow(t *testing.T) {
	cfg := defaultReceiverConfig()
	cfg.MaxTimestampJump = 2 * time.Second
	pool := NewBoundedPool(10, defaultMaxPoolBufferSize)

	var mu sync.Mutex
	var rels []uint64
	var resets atomic.Uint64

	rx := newReceiver(
		cfg,
		pool,
		func() receiverDecoder { return &fakeDecoder{} },
		func(p *Packet) {
			mu.Lock()
			rels = append(rels, p.relTimestamp)
			mu.Unlock()
		},
		func() { resets.Add(1) },
		nil,
	)
	rx.Reset(false, true)
	rx.Start()
	defer rx.Stop()

	base := uint64(10 * time.Second)
	rx.Enqueue(makeVideoPacket(base, 512, 1024))
	rx.Enqueue(makeVideoPacket(base+uint64(16*time.Millisecond), 512, 1024))
	waitForCondition(t, time.Second, func() bool {
		return rx.Stats().DeliveredVideo == 2
	}, "initial frames delivered")

	// Late packet before offset (should be dropped, never underflow to MaxUint64).
	rx.Enqueue(makeVideoPacket(base-uint64(500*time.Millisecond), 512, 1024))
	// Sudden sender restart (timestamp jumps backward > 2s).
	rx.Enqueue(makeVideoPacket(uint64(100*time.Millisecond), 512, 1024))

	waitForCondition(t, time.Second, func() bool {
		return rx.Stats().DeliveredVideo == 3 && rx.Stats().TimestampResets >= 1
	}, "timestamp reset handled")

	mu.Lock()
	defer mu.Unlock()
	for _, r := range rels {
		if r > uint64(time.Minute) {
			t.Fatalf("detected uint64 timestamp underflow/wrap: %d", r)
		}
	}
}

func TestReceiverMultipleConcurrentSourcesAndByteBudget(t *testing.T) {
	const numSources = 4
	var wg sync.WaitGroup
	wg.Add(numSources)

	for s := 0; s < numSources; s++ {
		go func(id int) {
			defer wg.Done()
			cfg := defaultReceiverConfig()
			cfg.Workers = 2
			cfg.MaxQueueBytes = 4 * 1024 * 1024 // 4 MiB tight budget
			pool := NewBoundedPool(10, 2*1024*1024)
			rx := newReceiver(
				cfg,
				pool,
				func() receiverDecoder { return &fakeDecoder{} },
				func(p *Packet) {},
				func() {},
				nil,
			)
			rx.Reset(true, true)
			rx.Start()
			defer rx.Stop()

			for i := 0; i < 40; i++ {
				ts := uint64(i) * uint64(16*time.Millisecond)
				rx.Enqueue(makeVideoPacket(ts, 128*1024, 512*1024))
				rx.Enqueue(makeAudioPacket(ts, 4096))
			}
			waitForCondition(t, 2*time.Second, func() bool {
				st := rx.Stats()
				return st.QueueDepth == 0 && st.InFlight == 0
			}, fmt.Sprintf("source %d drained", id))
		}(s)
	}
	wg.Wait()
}

func TestBoundedPoolDropsOversizedBuffers(t *testing.T) {
	p := NewBoundedPool(4, 1024)
	big := bytes.NewBuffer(make([]byte, 0, 4096))
	p.Put(big)
	got := p.Get().(*bytes.Buffer)
	if got.Cap() > 1024 {
		t.Fatalf("expected oversized buffer to be rejected by bounded pool, got cap=%d", got.Cap())
	}
	small := bytes.NewBuffer(make([]byte, 0, 512))
	p.Put(small)
	got2 := p.Get().(*bytes.Buffer)
	if got2 != small {
		t.Fatalf("expected small buffer to be reused from pool")
	}
}

func TestTJDecoderValidCorruptAndOddDimensions(t *testing.T) {
	pool := NewBoundedPool(4, defaultMaxPoolBufferSize)
	dec := newTJDecoder()
	defer dec.Close()

	// Empty buffer must error cleanly without panic.
	if _, err := dec.Decode(&Packet{}, pool); err == nil {
		t.Fatalf("expected error for empty buffer")
	}

	// Corrupt JPEG must error cleanly without panic and recover for next valid frame.
	corrupt := &Packet{Buffer: []byte{0xFF, 0xD8, 0x00, 0x01, 0x02, 0xFF, 0xD9}}
	if _, err := dec.Decode(corrupt, pool); err == nil {
		t.Fatalf("expected error for corrupt jpeg")
	}
	if corrupt.Image != nil || corrupt.ImageBuffer != nil {
		t.Fatalf("expected no leaked image/buffer on corrupt decode")
	}

	// Valid even and odd dimension YCbCr JPEGs must decode cleanly on the reused handle.
	for _, dims := range [][2]int{{128, 72}, {127, 71}, {320, 180}} {
		img := image.NewYCbCr(image.Rect(0, 0, dims[0], dims[1]), image.YCbCrSubsampleRatio420)
		for i := range img.Y {
			img.Y[i] = uint8(i % 256)
		}
		var buf bytes.Buffer
		if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 85}); err != nil {
			t.Fatalf("encode %dx%d: %v", dims[0], dims[1], err)
		}
		p := &Packet{Buffer: buf.Bytes()}
		decodedBytes, err := dec.Decode(p, pool)
		if err != nil {
			t.Fatalf("decode %dx%d failed: %v", dims[0], dims[1], err)
		}
		if p.Image == nil || p.ImageBuffer == nil || decodedBytes <= 0 {
			t.Fatalf("decode %dx%d returned incomplete packet state", dims[0], dims[1])
		}
		if p.Image.Bounds().Dx() != dims[0] || p.Image.Bounds().Dy() != dims[1] {
			t.Fatalf("decoded bounds mismatch: got %v want %dx%d", p.Image.Bounds(), dims[0], dims[1])
		}
		p.releaseBuffers(pool)
	}
}

func TestReceiverLongRunNoResourceGrowth(t *testing.T) {
	cfg := defaultReceiverConfig()
	cfg.Workers = 4
	cfg.MaxQueueBytes = 32 * 1024 * 1024
	pool := NewBoundedPool(10, defaultMaxPoolBufferSize)
	var delivered atomic.Uint64
	rx := newReceiver(
		cfg,
		pool,
		func() receiverDecoder { return &fakeDecoder{} },
		func(p *Packet) { delivered.Add(1) },
		func() {},
		nil,
	)
	rx.Reset(true, true)
	rx.Start()
	defer rx.Stop()

	baseGoroutines := runtime.NumGoroutine()
	const total = 2000
	frameInterval := uint64(time.Second / 60)
	for i := 0; i < total; i++ {
		ts := uint64(i) * frameInterval
		rx.Enqueue(makeVideoPacket(ts, 4096, 65536))
		if i%2 == 0 {
			rx.Enqueue(makeAudioPacket(ts, 1024))
		}
		if i%32 == 0 {
			runtime.Gosched()
		}
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return rx.Stats().QueueDepth == 0 && rx.Stats().InFlight == 0
	}, "long run drained")

	endGoroutines := runtime.NumGoroutine()
	if endGoroutines > baseGoroutines+2 {
		t.Fatalf("goroutine leak detected: base=%d end=%d", baseGoroutines, endGoroutines)
	}
	if rx.Stats().QueueBytes != 0 {
		t.Fatalf("expected 0 queued bytes after drain, got %d", rx.Stats().QueueBytes)
	}
}

func TestReceiverForwardJumpDropsDelayedStalePackets(t *testing.T) {
	clock := newFakeClock()
	cfg := defaultReceiverConfig()
	cfg.MaxTimestampJump = 2 * time.Second
	cfg.TimestampResetCooldown = 2 * time.Second
	cfg.LogInterval = 2 * time.Second
	pool := NewBoundedPool(10, defaultMaxPoolBufferSize)

	var mu sync.Mutex
	var deliveredTS []uint64
	rx := newReceiver(
		cfg,
		pool,
		func() receiverDecoder { return &fakeDecoder{} },
		func(p *Packet) {
			mu.Lock()
			deliveredTS = append(deliveredTS, p.Header.Timestamp)
			mu.Unlock()
		},
		func() {},
		nil,
	)
	rx.nowFn = clock.Now
	rx.Reset(false, true)
	rx.Start()
	defer rx.Stop()

	base := uint64(10 * time.Second)
	rx.Enqueue(makeVideoPacket(base, 512, 1024))
	rx.Enqueue(makeVideoPacket(base+uint64(16*time.Millisecond), 512, 1024))
	waitForCondition(t, time.Second, func() bool {
		return rx.Stats().DeliveredVideo == 2
	}, "initial frames delivered")

	// Forward jump (+3s) followed immediately by delayed stale packets from before the stall.
	jumpTS := base + uint64(3*time.Second)
	rx.Enqueue(makeVideoPacket(jumpTS, 512, 1024))
	for i := 0; i < 5; i++ {
		rx.Enqueue(makeAudioPacket(base+uint64(time.Duration(i+2)*20*time.Millisecond), 256))
	}
	rx.Enqueue(makeVideoPacket(jumpTS+uint64(16*time.Millisecond), 512, 1024))

	waitForCondition(t, time.Second, func() bool {
		return rx.Stats().DeliveredVideo == 4
	}, "post-jump frames delivered")

	if resets := rx.Stats().TimestampResets; resets != 1 {
		t.Fatalf("expected exactly 1 timestamp reset during stall recovery, got %d", resets)
	}
	if rx.Stats().DroppedAudio != 5 {
		t.Fatalf("expected 5 stale pre-jump audio packets dropped, got %d", rx.Stats().DroppedAudio)
	}

	// After cooldown expires, a genuine backward sender restart must still reset cleanly.
	clock.Advance(3 * time.Second)
	rx.Enqueue(makeVideoPacket(uint64(100*time.Millisecond), 512, 1024))
	waitForCondition(t, time.Second, func() bool {
		return rx.Stats().DeliveredVideo == 5 && rx.Stats().TimestampResets == 2
	}, "backward restart after cooldown")
}

func TestReceiverRecoveryLogsRateLimited(t *testing.T) {
	clock := newFakeClock()
	cfg := defaultReceiverConfig()
	cfg.LogInterval = 2 * time.Second
	pool := NewBoundedPool(10, defaultMaxPoolBufferSize)

	var mu sync.Mutex
	var recoveryLogs []string
	rx := newReceiver(
		cfg,
		pool,
		func() receiverDecoder { return &fakeDecoder{} },
		func(p *Packet) {},
		func() {},
		func(level int, msg string) {
			if level == logLevelInfo {
				mu.Lock()
				recoveryLogs = append(recoveryLogs, msg)
				mu.Unlock()
			}
		},
	)
	rx.nowFn = clock.Now
	rx.Reset(false, true)
	rx.Start()
	defer rx.Stop()

	for cycle := 0; cycle < 5; cycle++ {
		rx.mu.Lock()
		rx.overloadActive = true
		rx.overloadStart = clock.Now()
		rx.overloadPeakSpan = 600 * time.Millisecond
		rx.overloadPeakDepth = 20
		rx.overloadPeakBytes = 1024
		rx.overloadDropsVideo = 2
		msg := rx.finishOverloadLocked(clock.Now().Add(50*time.Millisecond), "normal")
		rx.mu.Unlock()
		if msg != "" {
			mu.Lock()
			recoveryLogs = append(recoveryLogs, msg)
			mu.Unlock()
		}
		clock.Advance(100 * time.Millisecond)
	}

	if rx.Stats().QueueRecoveries != 5 {
		t.Fatalf("expected 5 recoveries counted, got %d", rx.Stats().QueueRecoveries)
	}
	mu.Lock()
	count := len(recoveryLogs)
	mu.Unlock()
	if count != 1 {
		t.Fatalf("expected 1 rate-limited recovery log in 500ms window, got %d", count)
	}
}

func TestReceiverTinyGapSkipsOverloadWarning(t *testing.T) {
	clock := newFakeClock()
	cfg := defaultReceiverConfig()
	cfg.MaxQueueDuration = 500 * time.Millisecond
	pool := NewBoundedPool(4, defaultMaxPoolBufferSize)

	var mu sync.Mutex
	var warns []string
	rx := newReceiver(
		cfg, pool,
		func() receiverDecoder { return &fakeDecoder{} },
		func(p *Packet) {},
		func() {},
		func(level int, msg string) {
			if level == logLevelWarning {
				mu.Lock()
				warns = append(warns, msg)
				mu.Unlock()
			}
		},
	)
	rx.nowFn = clock.Now
	rx.mu.Lock()
	rx.queue = []*Packet{
		makeVideoPacket(0, 1024, 1024),
		makeAudioPacket(uint64(10*time.Millisecond), 8192),
		makeAudioPacket(uint64(960*time.Millisecond), 8192),
	}
	rx.videoCount = 1
	rx.audioCount = 2
	rx.queuedBytes = 1024 + 16384
	for _, p := range rx.queue {
		p.enqueuedAt = clock.Now()
	}
	// Eviction drops the 1 video frame leaving 2 tiny audio packets -> must suppress overloaded warning.
	_, msg := rx.enforceBoundsLocked(clock.Now())
	rx.mu.Unlock()
	if msg != "" {
		t.Fatalf("expected no overload warning for 2-packet tiny gap, got: %s", msg)
	}
	mu.Lock()
	if len(warns) != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 warnings, got %d", len(warns))
	}
	mu.Unlock()
}

func TestReadBufferPoolReturnsOnDecodeAndDrop(t *testing.T) {
	pool := NewBoundedPool(8, defaultMaxPoolBufferSize)
	readPool := NewBoundedPool(8, defaultMaxReadBufCap)
	cfg := defaultReceiverConfig()
	cfg.MaxVideoPackets = 2
	cfg.MaxAudioPackets = 4

	var delivered atomic.Int32
	rx := newReceiver(
		cfg, pool,
		func() receiverDecoder { return &fakeDecoder{} },
		func(p *Packet) { delivered.Add(1) },
		func() {},
		nil,
	)
	rx.Reset(false, true)
	rx.Start()
	defer rx.Stop()

	makePooledVideo := func(ts uint64) *Packet {
		rb := readPool.Get().(*bytes.Buffer)
		rb.Reset()
		rb.Grow(1024)
		p := &Packet{
			Header:     Header{Type: [4]byte{'J', 'P', 'E', 'G'}, Timestamp: ts, Size: 1024},
			Buffer:     rb.Bytes()[:1024],
			readBuffer: rb,
			readPool:   readPool,
		}
		return p
	}
	makePooledAudio := func(ts uint64) *Packet {
		rb := readPool.Get().(*bytes.Buffer)
		rb.Reset()
		rb.Grow(256)
		p := &Packet{
			Header:     Header{Type: [4]byte{'W', 'A', 'V', 'E'}, Timestamp: ts, Size: 256},
			IsAudio:    true,
			Buffer:     rb.Bytes()[:256],
			readBuffer: rb,
			readPool:   readPool,
		}
		return p
	}

	// Pre-seed 1 buffer so we confirm the pool reuses and retains returned buffers.
	for i := 0; i < 6; i++ {
		rx.Enqueue(makePooledVideo(uint64(time.Duration(i+1) * 16 * time.Millisecond)))
		rx.Enqueue(makePooledAudio(uint64(time.Duration(i+1) * 16 * time.Millisecond)))
	}
	waitForCondition(t, 2*time.Second, func() bool {
		st := rx.Stats()
		return st.QueueDepth == 0 && st.InFlight == 0
	}, "pooled read buffers drained")

	if len(readPool.c) == 0 {
		t.Fatalf("expected returned buffers in readPool, got 0")
	}
	if delivered.Load() == 0 {
		t.Fatalf("expected delivered packets > 0")
	}
}

func TestReceiverResetsAVRelTSOnDiscontinuity(t *testing.T) {
	clock := newFakeClock()
	pool := NewBoundedPool(8, defaultMaxPoolBufferSize)
	rx := newReceiver(
		defaultReceiverConfig(), pool,
		func() receiverDecoder { return &fakeDecoder{} },
		func(p *Packet) {},
		func() {},
		nil,
	)
	rx.nowFn = clock.Now
	rx.Reset(true, true)
	rx.Start()
	defer rx.Stop()

	base := uint64(60 * time.Second)
	rx.Enqueue(makeVideoPacket(base, 512, 1024))
	rx.Enqueue(makeAudioPacket(base+uint64(10*time.Millisecond), 256))
	rx.Enqueue(makeVideoPacket(base+uint64(16*time.Millisecond), 512, 1024))
	rx.Enqueue(makeAudioPacket(base+uint64(30*time.Millisecond), 256))
	waitForCondition(t, time.Second, func() bool {
		return rx.Stats().DecodedVideo == 2
	}, "initial video frames decoded before advancing clock")
	clock.Advance(300 * time.Millisecond)
	rx.mu.Lock()
	rx.cond.Broadcast()
	rx.mu.Unlock()
	waitForCondition(t, time.Second, func() bool {
		st := rx.Stats()
		return st.HasVideoRelTS && st.HasAudioRelTS
	}, "initial A/V relative timestamps recorded")

	// Discontinuity jump (+10s) followed by only video must clear stale audio epoch timestamp.
	prevDelivered := rx.Stats().DeliveredVideo
	rx.Enqueue(makeVideoPacket(base+uint64(10*time.Second), 512, 1024))
	rx.Enqueue(makeVideoPacket(base+uint64(10*time.Second+16*time.Millisecond), 512, 1024))
	waitForCondition(t, time.Second, func() bool {
		return rx.Stats().DecodedVideo >= 3
	}, "post-jump video decoded before advancing clock")
	// Advance past AVSyncWait so video-only post-jump frame delivers without waiting for audio.
	clock.Advance(300 * time.Millisecond)
	rx.mu.Lock()
	rx.cond.Broadcast()
	rx.mu.Unlock()
	waitForCondition(t, time.Second, func() bool {
		st := rx.Stats()
		return st.TimestampResets == 1 && st.DeliveredVideo > prevDelivered
	}, "post-jump video delivered")

	st := rx.Stats()
	if !st.HasVideoRelTS || st.HasAudioRelTS {
		t.Fatalf("expected HasVideoRelTS=true, HasAudioRelTS=false after reset, got video=%v audio=%v", st.HasVideoRelTS, st.HasAudioRelTS)
	}
}
