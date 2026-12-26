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
