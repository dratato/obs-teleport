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
	"encoding/binary"
	"image"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeFrameEncoder struct {
	fn func(p *Packet, outPool *Pool) (*sendPacket, error)
}

func (f *fakeFrameEncoder) Encode(p *Packet, outPool *Pool) (*sendPacket, error) {
	if f.fn != nil {
		return f.fn(p, outPool)
	}
	b := outPool.Get().(*bytes.Buffer)
	b.Grow(64)
	buf := b.Bytes()[:64]
	binary.LittleEndian.PutUint64(buf[0:8], p.Header.Timestamp)
	return newPooledSendPacket(b, 64, false, outPool), nil
}

func (f *fakeFrameEncoder) Close() {}

func makeRawPacket(ts uint64, rawCap int) *Packet {
	b := bytes.NewBuffer(make([]byte, 0, rawCap))
	return &Packet{
		Header:      Header{Timestamp: ts},
		ImageBuffer: b,
		Quality:     85,
		Image:       &image.RGBA{Rect: image.Rect(0, 0, 2, 2), Stride: 8, Pix: make([]byte, 16)},
	}
}

func TestTJEncoderRoundTripAndWireCompat(t *testing.T) {
	inPool := NewBoundedPool(4, defaultMaxPoolBufferSize)
	outPool := NewBoundedPool(4, defaultMaxSendBufCap)
	enc := newTJEncoder()
	defer enc.Close()
	dec := newTJDecoder()
	defer dec.Close()

	for _, ratio := range []image.YCbCrSubsampleRatio{
		image.YCbCrSubsampleRatio420,
		image.YCbCrSubsampleRatio422,
		image.YCbCrSubsampleRatio444,
	} {
		w, h := 128, 72
		img := image.NewYCbCr(image.Rect(0, 0, w, h), ratio)
		for i := range img.Y {
			img.Y[i] = uint8(i % 256)
		}
		// Ensure Y/Cb/Cr share one contiguous backing buffer just like ToImage.
		raw := make([]byte, len(img.Y)+len(img.Cb)+len(img.Cr))
		copy(raw, img.Y)
		yLen, cbLen := len(img.Y), len(img.Cb)
		img.Y = raw[:yLen]
		img.Cb = raw[yLen : yLen+cbLen]
		img.Cr = raw[yLen+cbLen:]

		p := &Packet{
			Header: Header{Timestamp: 123456789},
			ImageHeader: ImageHeader{
				ColorMatrix:   [16]float32{1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1},
				ColorRangeMin: [3]float32{0.06, 0.06, 0.06},
				ColorRangeMax: [3]float32{0.92, 0.96, 0.96},
			},
			Quality: 85,
			Image:   img,
		}

		pkt, err := enc.Encode(p, outPool)
		if err != nil {
			t.Fatalf("encode ratio=%v failed: %v", ratio, err)
		}

		// Compare wire header byte-for-byte with reference binary.Write.
		var refHdr bytes.Buffer
		_ = binary.Write(&refHdr, binary.LittleEndian, &p.Header)
		_ = binary.Write(&refHdr, binary.LittleEndian, &p.ImageHeader)
		if !bytes.Equal(pkt.data[:jpegWireHeaderBytes], refHdr.Bytes()) {
			pkt.release()
			t.Fatalf("wire header mismatch for ratio=%v", ratio)
		}

		// Decode payload with real tjDecoder.
		rxPkt := &Packet{Buffer: append([]byte(nil), pkt.data[jpegWireHeaderBytes:]...)}
		pkt.release()
		decodedBytes, err := dec.Decode(rxPkt, inPool)
		if err != nil {
			t.Fatalf("decode ratio=%v failed: %v", ratio, err)
		}
		if decodedBytes <= 0 || rxPkt.Image.Bounds().Dx() != w || rxPkt.Image.Bounds().Dy() != h {
			t.Fatalf("decoded bounds mismatch for ratio=%v: %v", ratio, rxPkt.Image.Bounds())
		}
		rxPkt.releaseBuffers(inPool)
	}
}

func TestEncodePipelineCapsConcurrencyAndDropsStale(t *testing.T) {
	cfg := defaultEncoderConfig()
	cfg.Workers = 2
	cfg.MaxPendingFrames = 4
	cfg.MaxPendingBytes = 1024 * 1024
	inPool := NewBoundedPool(8, 1024*1024)
	outPool := NewBoundedPool(8, 1024*1024)

	var active atomic.Int32
	var peak atomic.Int32
	var emitted atomic.Uint64

	ep := newEncodePipeline(
		cfg, inPool, outPool,
		func() frameEncoder {
			return &fakeFrameEncoder{
				fn: func(p *Packet, outPool *Pool) (*sendPacket, error) {
					cur := active.Add(1)
					for {
						prev := peak.Load()
						if cur <= prev || peak.CompareAndSwap(prev, cur) {
							break
						}
					}
					time.Sleep(15 * time.Millisecond)
					active.Add(-1)
					return (&fakeFrameEncoder{}).Encode(p, outPool)
				},
			}
		},
		func(pkt *sendPacket) {
			emitted.Add(1)
			pkt.release()
		},
		nil,
	)
	ep.Start()
	defer ep.Stop()

	for i := 0; i < 30; i++ {
		ep.Enqueue(makeRawPacket(uint64(i), 64*1024))
	}

	waitForCondition(t, 2*time.Second, func() bool {
		st := ep.Stats()
		return st.QueueDepth == 0 && st.InFlight == 0
	}, "encode queue drained")

	st := ep.Stats()
	if peak.Load() > int32(cfg.Workers) {
		t.Fatalf("encode concurrency exceeded worker cap: %d > %d", peak.Load(), cfg.Workers)
	}
	if st.Dropped == 0 {
		t.Fatalf("expected stale unencoded frames to be dropped under overload")
	}
	if emitted.Load() == 0 {
		t.Fatalf("expected fresh frames to be emitted")
	}
}

func TestEncodePipelineHungHeadEviction(t *testing.T) {
	cfg := defaultEncoderConfig()
	cfg.Workers = 2
	cfg.HeadEncodeTimeout = 60 * time.Millisecond
	inPool := NewBoundedPool(8, 1024*1024)
	outPool := NewBoundedPool(8, 1024*1024)

	releaseFirst := make(chan struct{})
	var firstStarted atomic.Bool
	var mu sync.Mutex
	var emittedTS []uint64

	ep := newEncodePipeline(
		cfg, inPool, outPool,
		func() frameEncoder {
			return &fakeFrameEncoder{
				fn: func(p *Packet, outPool *Pool) (*sendPacket, error) {
					if p.Header.Timestamp == 0 && firstStarted.CompareAndSwap(false, true) {
						<-releaseFirst
					}
					return (&fakeFrameEncoder{}).Encode(p, outPool)
				},
			}
		},
		func(pkt *sendPacket) {
			ts := binary.LittleEndian.Uint64(pkt.data[0:8])
			mu.Lock()
			emittedTS = append(emittedTS, ts)
			mu.Unlock()
			pkt.release()
		},
		nil,
	)
	ep.Start()
	defer func() {
		close(releaseFirst)
		ep.Stop()
	}()

	for i := 0; i < 5; i++ {
		ep.Enqueue(makeRawPacket(uint64(i), 1024))
	}

	waitForCondition(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(emittedTS) >= 4
	}, "newer encoded frames emitted past hung head")

	mu.Lock()
	for _, ts := range emittedTS {
		if ts == 0 {
			mu.Unlock()
			t.Fatalf("hung frame 0 should have been evicted")
		}
	}
	mu.Unlock()
}

func TestSenderBoundedVideoPriorityPreservesAudio(t *testing.T) {
	s := &Sender{
		cfg: senderConfig{
			MaxVideoPackets: 4,
			MaxAudioPackets: 32,
			MaxBytes:        1024 * 1024,
			WriteTimeout:    500 * time.Millisecond,
			LogInterval:     time.Second,
		},
		logFn: func(int, string) {},
	}

	// Unread net.Pipe blocks the client write goroutine after the first packet.
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	s.SenderAdd(serverConn)

	// Push 20 video frames + 12 audio frames while the peer is stalled.
	for i := 0; i < 20; i++ {
		s.SenderSendPacket(newOwnedSendPacket(make([]byte, 1024), false))
	}
	for i := 0; i < 12; i++ {
		s.SenderSendPacket(newOwnedSendPacket(make([]byte, 256), true))
	}

	st := s.SenderStats()
	if st.DroppedVideo == 0 {
		t.Fatalf("expected old video frames to be dropped for stalled client")
	}
	if st.DroppedAudio != 0 {
		t.Fatalf("expected audio packets to be preserved during video overload, dropped=%d", st.DroppedAudio)
	}
	if st.PeakQueueDepth > 4+12+1 {
		t.Fatalf("send queue exceeded bound: peak=%d", st.PeakQueueDepth)
	}

	// Ensure write deadline tears down the hung client cleanly.
	waitForCondition(t, 2*time.Second, func() bool {
		return s.SenderGetNumConns() == 0
	}, "hung client disconnected by write deadline")

	s.SenderClose()
}

func TestSenderMultiClientZeroCopyRefCount(t *testing.T) {
	pool := NewBoundedPool(4, 1024*1024)
	s := &Sender{
		cfg: senderConfig{
			MaxVideoPackets: 64,
			MaxAudioPackets: 64,
			MaxBytes:        1024 * 1024,
			WriteTimeout:    time.Second,
			LogInterval:     time.Second,
		},
		logFn: func(int, string) {},
	}

	var readers sync.WaitGroup
	const numClients = 3
	for i := 0; i < numClients; i++ {
		srv, cli := net.Pipe()
		s.SenderAdd(srv)
		readers.Add(1)
		go func(c net.Conn) {
			defer readers.Done()
			defer c.Close()
			_, _ = io.Copy(io.Discard, c)
		}(cli)
	}

	baseGoroutines := runtime.NumGoroutine()
	for i := 0; i < 40; i++ {
		b := pool.Get().(*bytes.Buffer)
		b.Grow(128)
		pkt := newPooledSendPacket(b, 128, false, pool)
		s.SenderSendPacket(pkt)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return s.SenderStats().SentVideo == uint64(40*numClients)
	}, "all clients received all shared packets")

	s.SenderClose()
	readers.Wait()
	if g := runtime.NumGoroutine(); g > baseGoroutines+2 {
		t.Fatalf("goroutine leak after SenderClose: base=%d now=%d", baseGoroutines, g)
	}
}

func TestToImageNV12WithStrideAndRoundTrip(t *testing.T) {
	w, h := 128, 72
	cw, ch := w/2, h/2
	inPool := NewBoundedPool(4, defaultMaxPoolBufferSize)
	outPool := NewBoundedPool(4, defaultMaxSendBufCap)
	enc := newTJEncoder()
	defer enc.Close()
	dec := newTJDecoder()
	defer dec.Close()

	for _, pad := range []int{0, 64} {
		yStride := w + pad
		uvStride := w + pad
		yPlane := make([]byte, yStride*h)
		uvPlane := make([]byte, uvStride*ch)
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				yPlane[y*yStride+x] = uint8((x + y*3) % 256)
			}
		}
		for y := 0; y < ch; y++ {
			for x := 0; x < cw; x++ {
				uvPlane[y*uvStride+2*x+0] = uint8((x*2 + y) % 256)
				uvPlane[y*uvStride+2*x+1] = uint8((255 - x - y*2) & 0xFF)
			}
		}

		p := &Packet{
			Header:      Header{Timestamp: 42},
			ImageBuffer: inPool.Get().(*bytes.Buffer),
			Quality:     85,
		}
		p.ToImageNV12(w, h, yPlane, yStride, uvPlane, uvStride)
		img, ok := p.Image.(*image.YCbCr)
		if !ok || img == nil {
			t.Fatalf("pad=%d: expected non-nil YCbCr image", pad)
		}
		if img.Y[w-1] != yPlane[w-1] || img.Y[(h-1)*w+(w-1)] != yPlane[(h-1)*yStride+(w-1)] {
			t.Fatalf("pad=%d: Y plane mismatch", pad)
		}
		if img.Cb[0] != uvPlane[0] || img.Cr[0] != uvPlane[1] {
			t.Fatalf("pad=%d: UV origin mismatch", pad)
		}
		lastC := (ch-1)*cw + (cw - 1)
		lastSrc := (ch-1)*uvStride + 2*(cw-1)
		if img.Cb[lastC] != uvPlane[lastSrc] || img.Cr[lastC] != uvPlane[lastSrc+1] {
			t.Fatalf("pad=%d: UV tail mismatch", pad)
		}

		pkt, err := enc.Encode(p, outPool)
		p.releaseBuffers(inPool)
		if err != nil {
			t.Fatalf("pad=%d: encode failed: %v", pad, err)
		}
		rxPkt := &Packet{Buffer: append([]byte(nil), pkt.data[jpegWireHeaderBytes:]...)}
		pkt.release()
		if _, err := dec.Decode(rxPkt, inPool); err != nil {
			t.Fatalf("pad=%d: decode failed: %v", pad, err)
		}
		if rxPkt.Image.Bounds().Dx() != w || rxPkt.Image.Bounds().Dy() != h {
			t.Fatalf("pad=%d: decoded bounds mismatch: %v", pad, rxPkt.Image.Bounds())
		}
		rxPkt.releaseBuffers(inPool)
	}
}

func TestEncodePipelineEvictsStalledDecodingBeforeReady(t *testing.T) {
	ep := newEncodePipeline(defaultEncoderConfig(), nil, nil, nil, nil, nil)
	ep.queue = []*encodeJob{
		{state: stateDecoding, pkt: &Packet{Header: Header{Timestamp: 1}}},
		{state: stateReady, pkt: &Packet{Header: Header{Timestamp: 2}}},
		{state: stateReady, pkt: &Packet{Header: Header{Timestamp: 3}}},
	}
	idx := ep.findEvictLocked()
	if idx != 0 {
		t.Fatalf("expected stalled stateDecoding head (0) evicted before fresh stateReady frames, got idx=%d", idx)
	}
}

func TestEncodePipelineSuppressesSingleMicroDropWarning(t *testing.T) {
	cfg := defaultEncoderConfig()
	cfg.Workers = 1
	cfg.MaxPendingFrames = 2
	cfg.LogInterval = 2 * time.Second
	inPool := NewBoundedPool(4, 1024*1024)
	outPool := NewBoundedPool(4, 1024*1024)

	gate := make(chan struct{})
	var mu sync.Mutex
	var warns []string
	ep := newEncodePipeline(
		cfg, inPool, outPool,
		func() frameEncoder {
			return &fakeFrameEncoder{
				fn: func(p *Packet, outPool *Pool) (*sendPacket, error) {
					<-gate
					return (&fakeFrameEncoder{}).Encode(p, outPool)
				},
			}
		},
		func(pkt *sendPacket) { pkt.release() },
		func(level int, msg string) {
			if level == logLevelWarning {
				mu.Lock()
				warns = append(warns, msg)
				mu.Unlock()
			}
		},
	)
	ep.Start()
	defer func() {
		close(gate)
		ep.Stop()
	}()

	// 3 frames with MaxPendingFrames=2 -> exactly 1 drop (suppressed from warning log).
	for i := 0; i < 3; i++ {
		ep.Enqueue(makeRawPacket(uint64(i), 1024))
	}
	if ep.Stats().Dropped != 1 {
		t.Fatalf("expected 1 dropped frame, got %d", ep.Stats().Dropped)
	}
	mu.Lock()
	w1 := len(warns)
	mu.Unlock()
	if w1 != 0 {
		t.Fatalf("expected single micro-drop to stay quiet, got %d warnings", w1)
	}

	// 1 more drop -> warnDrops reaches 2 -> emits 1 warning.
	ep.Enqueue(makeRawPacket(3, 1024))
	mu.Lock()
	w2 := len(warns)
	mu.Unlock()
	if w2 != 1 {
		t.Fatalf("expected warning once drops reached 2, got %d warnings", w2)
	}
}

func TestSenderAudioBufferSurvivesShortStall(t *testing.T) {
	s := &Sender{
		cfg:   defaultSenderConfig(),
		logFn: func(int, string) {},
	}
	srv, cli := net.Pipe()
	defer cli.Close()
	s.SenderAdd(srv)
	defer s.SenderClose()

	// 220 audio packets (~4.7s @ 48kHz/1024) must survive without dropping audio.
	for i := 0; i < 220; i++ {
		s.SenderSendPacket(newOwnedSendPacket(make([]byte, 8192), true))
	}
	st := s.SenderStats()
	if st.DroppedAudio != 0 {
		t.Fatalf("expected 0 audio drops for 220 packets under defaultMaxSendAudioPackets=%d, got %d", defaultMaxSendAudioPackets, st.DroppedAudio)
	}
}

func TestTJEncoderUsesCompactOutPool(t *testing.T) {
	w, h := 1920, 1080
	inPool := NewBoundedPool(2, defaultMaxPoolBufferSize)
	outPool := NewBoundedPool(4, defaultMaxSendBufCap)
	enc := newTJEncoder()
	defer enc.Close()
	dec := newTJDecoder()
	defer dec.Close()

	ySize := w * h
	cSize := (w / 2) * (h / 2)
	raw := make([]byte, ySize+2*cSize)
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			raw[y*w+x] = uint8((x + y) % 256)
		}
	}
	p := &Packet{
		Header:  Header{Timestamp: 99},
		Quality: 75,
		Image: &image.YCbCr{
			Rect:           image.Rect(0, 0, w, h),
			YStride:        w,
			CStride:        w / 2,
			Y:              raw[:ySize],
			Cb:             raw[ySize : ySize+cSize],
			Cr:             raw[ySize+cSize:],
			SubsampleRatio: image.YCbCrSubsampleRatio420,
		},
	}

	pkt, err := enc.Encode(p, outPool)
	if err != nil {
		t.Fatalf("encode 1080p failed: %v", err)
	}
	bufCap := pkt.buf.Cap()
	if bufCap >= 1*1024*1024 {
		pkt.release()
		t.Fatalf("outPool buffer cap too large: got %d bytes (expected compact < 1 MiB, not tj3JPEGBufSize ~6 MiB)", bufCap)
	}
	rxPkt := &Packet{Buffer: append([]byte(nil), pkt.data[jpegWireHeaderBytes:]...)}
	pkt.release()
	if _, err := dec.Decode(rxPkt, inPool); err != nil {
		t.Fatalf("decode 1080p failed: %v", err)
	}
	if rxPkt.Image.Bounds().Dx() != w || rxPkt.Image.Bounds().Dy() != h {
		rxPkt.releaseBuffers(inPool)
		t.Fatalf("decoded bounds mismatch: %v", rxPkt.Image.Bounds())
	}
	rxPkt.releaseBuffers(inPool)
}

func TestSenderOverloadWarningTracksPeakAfterDrain(t *testing.T) {
	cfg := senderConfig{
		MaxVideoPackets: 2,
		MaxAudioPackets: 4,
		MaxBytes:        1024 * 1024,
		WriteTimeout:    time.Second,
		LogInterval:     50 * time.Millisecond,
	}
	srv, cli := net.Pipe()
	defer cli.Close()
	defer srv.Close()

	var mu sync.Mutex
	var warns []string
	cl := newSenderClient(srv, cfg, func(level int, msg string) {
		if level == logLevelWarning {
			mu.Lock()
			warns = append(warns, msg)
			mu.Unlock()
		}
	})
	defer cl.close()

	// Fill with 3 video packets -> drops 1 (depth=2, bytes=2048) -> immediate first warning.
	for i := 0; i < 3; i++ {
		cl.enqueue(newOwnedSendPacket(make([]byte, 1024), false))
	}
	// Trigger another drop inside LogInterval (suppressed until interval elapses).
	cl.enqueue(newOwnedSendPacket(make([]byte, 1024), false))
	// Drain completely back to empty.
	for i := 0; i < 2; i++ {
		if p := cl.next(); p != nil {
			p.release()
		}
	}
	time.Sleep(70 * time.Millisecond)
	// Enqueue one normal packet after drain (depth=1, bytes=512).
	cl.enqueue(newOwnedSendPacket(make([]byte, 512), false))

	mu.Lock()
	defer mu.Unlock()
	if len(warns) != 2 {
		t.Fatalf("expected 2 warnings, got %d: %v", len(warns), warns)
	}
	if !bytes.Contains([]byte(warns[0]), []byte("depth=2 peak_depth=2 bytes=2048 peak_bytes=2048 dropped_video=1 dropped_audio=0")) {
		t.Fatalf("unexpected warn[0]: %q", warns[0])
	}
	if !bytes.Contains([]byte(warns[1]), []byte("depth=1 peak_depth=2 bytes=512 peak_bytes=2048 dropped_video=1 dropped_audio=0")) {
		t.Fatalf("unexpected warn[1]: %q", warns[1])
	}
}

func TestStageNV12DeferredWorkerRoundTrip(t *testing.T) {
	inPool := NewBoundedPool(4, defaultMaxPoolBufferSize)
	outPool := NewBoundedPool(4, defaultMaxSendBufCap)
	dec := newTJDecoder()
	defer dec.Close()

	absDiff := func(a, b uint8) int {
		if a > b {
			return int(a - b)
		}
		return int(b - a)
	}

	cases := []struct {
		w, h, pad int
	}{
		{128, 72, 0},
		{128, 72, 64},
		{127, 71, 32},
	}

	for _, tc := range cases {
		w, h, pad := tc.w, tc.h, tc.pad
		cw, ch := (w+1)/2, (h+1)/2
		uvRow := cw * 2
		yStride := w + pad
		uvStride := uvRow + pad
		yPlane := make([]byte, yStride*h)
		uvPlane := make([]byte, uvStride*ch)
		// Smooth gradient keeps lossy JPEG error small while exposing swapped U/V or stride bugs.
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				yPlane[y*yStride+x] = uint8(32 + (x*160)/w)
			}
		}
		for y := 0; y < ch; y++ {
			for x := 0; x < cw; x++ {
				uvPlane[y*uvStride+2*x+0] = uint8(40 + (x*160)/cw)
				uvPlane[y*uvStride+2*x+1] = uint8(210 - (y*150)/ch)
			}
		}

		// Oversized backing buffer confirms frameBytes reports logical len, not Cap().
		rawBuf := bytes.NewBuffer(make([]byte, 0, 4*1024*1024))
		p := &Packet{
			Header:      Header{Timestamp: 777},
			ImageBuffer: rawBuf,
			Quality:     95,
		}
		p.StageNV12(w, h, yPlane, yStride, uvPlane, uvStride)
		if p.Image != nil {
			t.Fatalf("%dx%d pad=%d: expected deferred p.Image == nil", w, h, pad)
		}
		if !p.hasFrame() {
			t.Fatalf("%dx%d pad=%d: expected staged NV12 packet to report hasFrame()==true", w, h, pad)
		}
		pw, ph := cw*2, ch*2
		wantBytes := int64(pw*ph + uvRow*ch)
		if got := p.frameBytes(); got != wantBytes {
			t.Fatalf("%dx%d pad=%d: frameBytes=%d, want %d (must not use cap=%d)", w, h, pad, got, wantBytes, rawBuf.Cap())
		}

		var gotPkt *sendPacket
		done := make(chan struct{})
		errCh := make(chan string, 1)
		cfg := defaultEncoderConfig()
		cfg.Workers = 2
		ep := newEncodePipeline(
			cfg, inPool, outPool,
			func() frameEncoder { return newTJEncoder() },
			func(pkt *sendPacket) {
				gotPkt = pkt
				close(done)
			},
			func(level int, msg string) {
				if level == logLevelError {
					select {
					case errCh <- msg:
					default:
					}
				}
			},
		)
		ep.Start()
		if !ep.Enqueue(p) {
			ep.Stop()
			t.Fatalf("%dx%d pad=%d: Enqueue returned false", w, h, pad)
		}
		select {
		case <-done:
		case msg := <-errCh:
			ep.Stop()
			t.Fatalf("%dx%d pad=%d: encode error: %s", w, h, pad, msg)
		case <-time.After(2 * time.Second):
			ep.Stop()
			t.Fatalf("%dx%d pad=%d: timed out waiting for encoded packet", w, h, pad)
		}
		ep.Stop()

		if ep.Stats().PeakQueueBytes != wantBytes {
			gotPkt.release()
			t.Fatalf("%dx%d pad=%d: PeakQueueBytes=%d, want %d", w, h, pad, ep.Stats().PeakQueueBytes, wantBytes)
		}

		rxPkt := &Packet{Buffer: append([]byte(nil), gotPkt.data[jpegWireHeaderBytes:]...)}
		gotPkt.release()
		if _, err := dec.Decode(rxPkt, inPool); err != nil {
			t.Fatalf("%dx%d pad=%d: decode failed: %v", w, h, pad, err)
		}
		img, ok := rxPkt.Image.(*image.YCbCr)
		if !ok || img.Rect.Dx() != w || img.Rect.Dy() != h {
			rxPkt.releaseBuffers(inPool)
			t.Fatalf("%dx%d pad=%d: decoded image mismatch: %T %v", w, h, pad, rxPkt.Image, rxPkt.Image.Bounds())
		}
		// Spot-check interior Y, Cb, Cr to verify UV planes were not swapped or shifted.
		sy, sx := h/2, w/2
		scy, scx := ch/2, cw/2
		if d := absDiff(img.Y[sy*img.YStride+sx], yPlane[sy*yStride+sx]); d > 10 {
			t.Fatalf("%dx%d pad=%d: Y mismatch at center: got=%d want=%d", w, h, pad, img.Y[sy*img.YStride+sx], yPlane[sy*yStride+sx])
		}
		if d := absDiff(img.Cb[scy*img.CStride+scx], uvPlane[scy*uvStride+2*scx]); d > 10 {
			t.Fatalf("%dx%d pad=%d: Cb mismatch at center: got=%d want=%d", w, h, pad, img.Cb[scy*img.CStride+scx], uvPlane[scy*uvStride+2*scx])
		}
		if d := absDiff(img.Cr[scy*img.CStride+scx], uvPlane[scy*uvStride+2*scx+1]); d > 10 {
			t.Fatalf("%dx%d pad=%d: Cr mismatch at center: got=%d want=%d", w, h, pad, img.Cr[scy*img.CStride+scx], uvPlane[scy*uvStride+2*scx+1])
		}
		rxPkt.releaseBuffers(inPool)
	}

	// Invalid parameters must leave packet empty.
	bad := &Packet{ImageBuffer: bytes.NewBuffer(make([]byte, 0, 1024))}
	bad.StageNV12(16, 16, make([]byte, 10), 16, make([]byte, 128), 16)
	if bad.hasFrame() {
		t.Fatalf("expected invalid StageNV12 call to leave hasFrame()==false")
	}
}

func TestEncodePipelineRawBytesUsesLenNotCap(t *testing.T) {
	cfg := defaultEncoderConfig()
	cfg.Workers = 1
	inPool := NewBoundedPool(4, 16*1024*1024)
	outPool := NewBoundedPool(4, 1024*1024)

	gate := make(chan struct{})
	ep := newEncodePipeline(
		cfg, inPool, outPool,
		func() frameEncoder {
			return &fakeFrameEncoder{
				fn: func(p *Packet, outPool *Pool) (*sendPacket, error) {
					<-gate
					return (&fakeFrameEncoder{}).Encode(p, outPool)
				},
			}
		},
		func(pkt *sendPacket) { pkt.release() },
		nil,
	)
	ep.Start()
	defer func() {
		close(gate)
		ep.Stop()
	}()

	// 8 MiB buffer cap, 16-byte RGBA payload.
	ep.Enqueue(makeRawPacket(1, 8*1024*1024))
	st := ep.Stats()
	if st.PeakQueueBytes != 16 {
		t.Fatalf("expected PeakQueueBytes=16 (actual frame len), got %d", st.PeakQueueBytes)
	}
}

func TestEncodePipelineOverloadWarningTracksPeakAfterDrain(t *testing.T) {
	cfg := defaultEncoderConfig()
	cfg.Workers = 1
	cfg.MaxPendingFrames = 2
	cfg.LogInterval = 2 * time.Second
	inPool := NewBoundedPool(8, 1024*1024)
	outPool := NewBoundedPool(8, 1024*1024)

	var clkMu sync.Mutex
	now := time.Unix(1000, 0)
	started := make(chan struct{}, 1)
	var block atomic.Bool
	block.Store(true)
	gate := make(chan struct{})

	var warnMu sync.Mutex
	var warns []string
	ep := newEncodePipeline(
		cfg, inPool, outPool,
		func() frameEncoder {
			return &fakeFrameEncoder{
				fn: func(p *Packet, outPool *Pool) (*sendPacket, error) {
					select {
					case started <- struct{}{}:
					default:
					}
					if block.Load() {
						<-gate
					}
					return (&fakeFrameEncoder{}).Encode(p, outPool)
				},
			}
		},
		func(pkt *sendPacket) { pkt.release() },
		func(level int, msg string) {
			if level == logLevelWarning {
				warnMu.Lock()
				warns = append(warns, msg)
				warnMu.Unlock()
			}
		},
	)
	ep.nowFn = func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}
	ep.Start()
	defer ep.Stop()

	// Frame 0 occupies the single worker.
	ep.Enqueue(makeRawPacket(0, 64*1024))
	<-started
	// Fill queue (depth=2) and trigger 2 drops -> immediate first warning.
	ep.Enqueue(makeRawPacket(1, 64*1024))
	ep.Enqueue(makeRawPacket(2, 64*1024))
	ep.Enqueue(makeRawPacket(3, 64*1024))

	// Trigger 2 more drops inside the same LogInterval (suppressed until interval elapses).
	ep.Enqueue(makeRawPacket(4, 64*1024))
	ep.Enqueue(makeRawPacket(5, 64*1024))

	// Drain completely back to depth=0.
	block.Store(false)
	close(gate)
	waitForCondition(t, 2*time.Second, func() bool {
		st := ep.Stats()
		return st.QueueDepth == 0 && st.InFlight == 0
	}, "encoder drained before delayed warning")

	// Advance clock past LogInterval and enqueue one normal frame (depth=1, bytes=16).
	clkMu.Lock()
	now = now.Add(3 * time.Second)
	clkMu.Unlock()
	ep.Enqueue(makeRawPacket(6, 64*1024))

	warnMu.Lock()
	defer warnMu.Unlock()
	if len(warns) != 2 {
		t.Fatalf("expected 2 warnings, got %d: %v", len(warns), warns)
	}
	want1 := "encoder queue overloaded: depth=2 peak_depth=2 bytes=32 peak_bytes=32 dropped=2"
	if warns[0] != want1 {
		t.Fatalf("warning[0]=%q, want %q", warns[0], want1)
	}
	want2 := "encoder queue overloaded: depth=1 peak_depth=2 bytes=16 peak_bytes=32 dropped=2"
	if warns[1] != want2 {
		t.Fatalf("warning[1]=%q, want %q", warns[1], want2)
	}
}

func TestSenderFlushesPendingDropsOnClose(t *testing.T) {
	srv, cli := net.Pipe()
	defer cli.Close()

	var warnMu sync.Mutex
	var warns []string
	cl := newSenderClient(srv, senderConfig{
		MaxVideoPackets: 2,
		MaxAudioPackets: 8,
		MaxBytes:        1024 * 1024,
		WriteTimeout:    time.Second,
		LogInterval:     time.Hour,
	}, func(level int, msg string) {
		if level == logLevelWarning {
			warnMu.Lock()
			warns = append(warns, msg)
			warnMu.Unlock()
		}
	})

	// Fill queue (2) and trigger 1st drop -> immediate initial warning.
	// Trigger 2 more drops within LogInterval -> suppressed until close().
	for i := 0; i < 5; i++ {
		pkt := newOwnedSendPacket(make([]byte, 100), false)
		cl.enqueue(pkt)
		pkt.release()
	}

	warnMu.Lock()
	if len(warns) != 1 {
		warnMu.Unlock()
		t.Fatalf("expected 1 initial warning before close, got %d: %v", len(warns), warns)
	}
	warnMu.Unlock()

	cl.close()
	cl.close() // repeated close must not emit a duplicate summary

	warnMu.Lock()
	defer warnMu.Unlock()
	if len(warns) != 2 {
		t.Fatalf("expected 2 warnings (initial + close flush), got %d: %v", len(warns), warns)
	}
	wantClose := "send queue overloaded [" + cl.addr + "]: depth=2 peak_depth=2 bytes=200 peak_bytes=200 dropped_video=2 dropped_audio=0 (close)"
	if warns[1] != wantClose {
		t.Fatalf("close warning=%q, want %q", warns[1], wantClose)
	}
}
