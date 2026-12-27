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

//
// #include <obs-module.h>
//
import "C"
import (
	"bytes"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMaxSendVideoPackets = 16
	defaultMaxSendAudioPackets = 240
	defaultMaxSendBytes        = 16 * 1024 * 1024
	defaultMaxSendBufCap       = 1 * 1024 * 1024
	defaultWriteTimeout        = 2 * time.Second
	defaultSenderLogInterval   = 2 * time.Second
)

type senderConfig struct {
	MaxVideoPackets int
	MaxAudioPackets int
	MaxBytes        int64
	WriteTimeout    time.Duration
	LogInterval     time.Duration
}

func defaultSenderConfig() senderConfig {
	return senderConfig{
		MaxVideoPackets: defaultMaxSendVideoPackets,
		MaxAudioPackets: defaultMaxSendAudioPackets,
		MaxBytes:        defaultMaxSendBytes,
		WriteTimeout:    defaultWriteTimeout,
		LogInterval:     defaultSenderLogInterval,
	}
}

type senderStats struct {
	SentVideo      uint64
	SentAudio      uint64
	SentVideoBytes uint64
	SentAudioBytes uint64
	DroppedVideo   uint64
	DroppedAudio   uint64
	WriteErrors    uint64
	PeakQueueDepth int
	PeakQueueBytes int64
	ActiveClients  int
}

// sendPacket carries serialized wire bytes with optional pooled buffer ownership.
// Reference counting allows zero-copy fan-out across multiple connected clients.
type sendPacket struct {
	data    []byte
	buf     *bytes.Buffer
	pool    *Pool
	isAudio bool
	refs    atomic.Int32
}

func newPooledSendPacket(buf *bytes.Buffer, length int, isAudio bool, pool *Pool) *sendPacket {
	p := &sendPacket{
		data:    buf.Bytes()[:length],
		buf:     buf,
		pool:    pool,
		isAudio: isAudio,
	}
	p.refs.Store(1)
	return p
}

func newOwnedSendPacket(data []byte, isAudio bool) *sendPacket {
	p := &sendPacket{
		data:    data,
		isAudio: isAudio,
	}
	p.refs.Store(1)
	return p
}

func (p *sendPacket) retain() {
	if p == nil {
		return
	}
	p.refs.Add(1)
}

func (p *sendPacket) release() {
	if p == nil {
		return
	}
	if p.refs.Add(-1) == 0 {
		if p.buf != nil && p.pool != nil {
			p.pool.Put(p.buf)
		}
		p.buf = nil
		p.data = nil
		p.pool = nil
	}
}

type senderClient struct {
	conn          net.Conn
	addr          string
	cfg           senderConfig
	logFn         func(level int, msg string)
	mu            sync.Mutex
	cond          *sync.Cond
	closed        bool
	queue         []*sendPacket
	videoCount    int
	audioCount    int
	queuedBytes   int64
	lastWarnTime  time.Time
	warnDropVid   uint64
	warnDropAud   uint64
	warnPeakDepth int
	warnPeakBytes int64

	sentVideo      atomic.Uint64
	sentAudio      atomic.Uint64
	sentVideoBytes atomic.Uint64
	sentAudioBytes atomic.Uint64
	droppedVideo   atomic.Uint64
	droppedAudio   atomic.Uint64
	writeErrors    atomic.Uint64
	peakQueueDepth atomic.Int64
	peakQueueBytes atomic.Int64
}

func newSenderClient(c net.Conn, cfg senderConfig, logFn func(int, string)) *senderClient {
	if cfg.MaxVideoPackets < 1 {
		cfg.MaxVideoPackets = defaultMaxSendVideoPackets
	}
	if cfg.MaxAudioPackets < 1 {
		cfg.MaxAudioPackets = defaultMaxSendAudioPackets
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = defaultMaxSendBytes
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = defaultWriteTimeout
	}
	if cfg.LogInterval <= 0 {
		cfg.LogInterval = defaultSenderLogInterval
	}
	cl := &senderClient{
		conn:  c,
		addr:  c.RemoteAddr().String(),
		cfg:   cfg,
		logFn: logFn,
		queue: make([]*sendPacket, 0, cfg.MaxVideoPackets+cfg.MaxAudioPackets),
	}
	cl.cond = sync.NewCond(&cl.mu)
	return cl
}

func (cl *senderClient) removeAtLocked(idx int) *sendPacket {
	p := cl.queue[idx]
	if p.isAudio {
		cl.audioCount--
	} else {
		cl.videoCount--
	}
	cl.queuedBytes -= int64(len(p.data))
	last := len(cl.queue) - 1
	copy(cl.queue[idx:], cl.queue[idx+1:])
	cl.queue[last] = nil
	cl.queue = cl.queue[:last]
	return p
}

func (cl *senderClient) enqueue(p *sendPacket) {
	if p == nil {
		return
	}
	now := time.Now()
	var toRelease []*sendPacket
	var warnMsg string

	cl.mu.Lock()
	if cl.closed {
		cl.mu.Unlock()
		return
	}

	p.retain()
	cl.queue = append(cl.queue, p)
	if p.isAudio {
		cl.audioCount++
	} else {
		cl.videoCount++
	}
	cl.queuedBytes += int64(len(p.data))

	// Prioritize audio: drop oldest queued video frames first when over budget.
	for cl.videoCount > cl.cfg.MaxVideoPackets ||
		cl.audioCount > cl.cfg.MaxAudioPackets ||
		(len(cl.queue) > 2 && cl.queuedBytes > cl.cfg.MaxBytes) {

		idx := -1
		if cl.videoCount > 0 && (cl.videoCount > cl.cfg.MaxVideoPackets || cl.queuedBytes > cl.cfg.MaxBytes) {
			for i, qp := range cl.queue {
				if !qp.isAudio {
					idx = i
					break
				}
			}
		}
		if idx < 0 && cl.audioCount > cl.cfg.MaxAudioPackets {
			for i, qp := range cl.queue {
				if qp.isAudio {
					idx = i
					break
				}
			}
		}
		if idx < 0 {
			break
		}
		dropped := cl.removeAtLocked(idx)
		if dropped.isAudio {
			cl.droppedAudio.Add(1)
			cl.warnDropAud++
		} else {
			cl.droppedVideo.Add(1)
			cl.warnDropVid++
		}
		toRelease = append(toRelease, dropped)
	}

	if d := int64(len(cl.queue)); d > cl.peakQueueDepth.Load() {
		cl.peakQueueDepth.Store(d)
	}
	if cl.queuedBytes > cl.peakQueueBytes.Load() {
		cl.peakQueueBytes.Store(cl.queuedBytes)
	}

	if cl.warnDropVid > 0 || cl.warnDropAud > 0 {
		if len(cl.queue) > cl.warnPeakDepth {
			cl.warnPeakDepth = len(cl.queue)
		}
		if cl.queuedBytes > cl.warnPeakBytes {
			cl.warnPeakBytes = cl.queuedBytes
		}
	}

	if (cl.warnDropVid > 0 || cl.warnDropAud > 0) &&
		(cl.lastWarnTime.IsZero() || now.Sub(cl.lastWarnTime) >= cl.cfg.LogInterval) {
		cl.lastWarnTime = now
		warnMsg = fmt.Sprintf(
			"send queue overloaded [%s]: depth=%d peak_depth=%d bytes=%d peak_bytes=%d dropped_video=%d dropped_audio=%d",
			cl.addr, len(cl.queue), cl.warnPeakDepth, cl.queuedBytes, cl.warnPeakBytes, cl.warnDropVid, cl.warnDropAud,
		)
		cl.warnDropVid = 0
		cl.warnDropAud = 0
		cl.warnPeakDepth = 0
		cl.warnPeakBytes = 0
	}

	cl.cond.Signal()
	cl.mu.Unlock()

	for _, dp := range toRelease {
		dp.release()
	}
	if warnMsg != "" && cl.logFn != nil {
		cl.logFn(logLevelWarning, warnMsg)
	}
}

func (cl *senderClient) next() *sendPacket {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	for !cl.closed && len(cl.queue) == 0 {
		cl.cond.Wait()
	}
	if cl.closed {
		return nil
	}
	return cl.removeAtLocked(0)
}

func (cl *senderClient) close() {
	var warnMsg string

	cl.mu.Lock()
	if cl.closed {
		cl.mu.Unlock()
		return
	}
	cl.closed = true
	if cl.warnDropVid > 0 || cl.warnDropAud > 0 {
		warnMsg = fmt.Sprintf(
			"send queue overloaded [%s]: depth=%d peak_depth=%d bytes=%d peak_bytes=%d dropped_video=%d dropped_audio=%d (close)",
			cl.addr, len(cl.queue), cl.warnPeakDepth, cl.queuedBytes, cl.warnPeakBytes, cl.warnDropVid, cl.warnDropAud,
		)
		cl.warnDropVid = 0
		cl.warnDropAud = 0
		cl.warnPeakDepth = 0
		cl.warnPeakBytes = 0
	}
	toRelease := make([]*sendPacket, len(cl.queue))
	copy(toRelease, cl.queue)
	for i := range cl.queue {
		cl.queue[i] = nil
	}
	cl.queue = cl.queue[:0]
	cl.videoCount = 0
	cl.audioCount = 0
	cl.queuedBytes = 0
	cl.cond.Broadcast()
	cl.mu.Unlock()

	_ = cl.conn.Close()
	for _, dp := range toRelease {
		dp.release()
	}
	if warnMsg != "" && cl.logFn != nil {
		cl.logFn(logLevelWarning, warnMsg)
	}
}

type Sender struct {
	sync.Mutex
	sync.WaitGroup
	cfg   senderConfig
	logFn func(level int, msg string)
	conns map[net.Conn]*senderClient
	stats senderStats
}

func (s *Sender) ensureConfig() senderConfig {
	if s.cfg.MaxVideoPackets == 0 && s.cfg.MaxAudioPackets == 0 && s.cfg.MaxBytes == 0 {
		return defaultSenderConfig()
	}
	return s.cfg
}

func (s *Sender) emitLog(level int, msg string) {
	if s.logFn != nil {
		s.logFn(level, msg)
		return
	}
	blog(C.int(level), msg)
}

func (s *Sender) SenderAdd(c net.Conn) {
	s.Lock()
	defer s.Unlock()

	cfg := s.ensureConfig()
	logFn := s.emitLog
	logFn(logLevelInfo, "connect: "+c.RemoteAddr().String())

	if s.conns == nil {
		s.conns = make(map[net.Conn]*senderClient)
	}

	cl := newSenderClient(c, cfg, logFn)
	s.conns[c] = cl

	s.Add(1)
	go func() {
		defer s.Done()
		defer cl.close()

		for {
			pkt := cl.next()
			if pkt == nil {
				break
			}
			_ = c.SetWriteDeadline(time.Now().Add(cfg.WriteTimeout))
			pktLen := uint64(len(pkt.data))
			_, err := c.Write(pkt.data)
			isAudio := pkt.isAudio
			pkt.release()
			if err != nil {
				cl.writeErrors.Add(1)
				logFn(logLevelInfo, "disconnect: "+cl.addr)

				s.Lock()
				if _, ok := s.conns[c]; ok {
					s.foldClientStatsLocked(cl)
					delete(s.conns, c)
				}
				s.Unlock()
				break
			}
			if isAudio {
				cl.sentAudio.Add(1)
				cl.sentAudioBytes.Add(pktLen)
			} else {
				cl.sentVideo.Add(1)
				cl.sentVideoBytes.Add(pktLen)
			}
		}
	}()
}

func (s *Sender) foldClientStatsLocked(cl *senderClient) {
	s.stats.SentVideo += cl.sentVideo.Load()
	s.stats.SentAudio += cl.sentAudio.Load()
	s.stats.SentVideoBytes += cl.sentVideoBytes.Load()
	s.stats.SentAudioBytes += cl.sentAudioBytes.Load()
	s.stats.DroppedVideo += cl.droppedVideo.Load()
	s.stats.DroppedAudio += cl.droppedAudio.Load()
	s.stats.WriteErrors += cl.writeErrors.Load()
	if d := int(cl.peakQueueDepth.Load()); d > s.stats.PeakQueueDepth {
		s.stats.PeakQueueDepth = d
	}
	if b := cl.peakQueueBytes.Load(); b > s.stats.PeakQueueBytes {
		s.stats.PeakQueueBytes = b
	}
}

func (s *Sender) SenderGetNumConns() int {
	s.Lock()
	defer s.Unlock()

	return len(s.conns)
}

func (s *Sender) SenderSendPacket(pkt *sendPacket) {
	if pkt == nil {
		return
	}
	defer pkt.release()

	s.Lock()
	clients := make([]*senderClient, 0, len(s.conns))
	for _, cl := range s.conns {
		clients = append(clients, cl)
	}
	s.Unlock()

	for _, cl := range clients {
		cl.enqueue(pkt)
	}
}

func (s *Sender) SenderSend(b []byte) {
	s.SenderSendPacket(newOwnedSendPacket(b, false))
}

func (s *Sender) SenderStats() senderStats {
	s.Lock()
	defer s.Unlock()
	out := s.stats
	out.ActiveClients = len(s.conns)
	for _, cl := range s.conns {
		out.SentVideo += cl.sentVideo.Load()
		out.SentAudio += cl.sentAudio.Load()
		out.SentVideoBytes += cl.sentVideoBytes.Load()
		out.SentAudioBytes += cl.sentAudioBytes.Load()
		out.DroppedVideo += cl.droppedVideo.Load()
		out.DroppedAudio += cl.droppedAudio.Load()
		out.WriteErrors += cl.writeErrors.Load()
		if d := int(cl.peakQueueDepth.Load()); d > out.PeakQueueDepth {
			out.PeakQueueDepth = d
		}
		if b := cl.peakQueueBytes.Load(); b > out.PeakQueueBytes {
			out.PeakQueueBytes = b
		}
	}
	return out
}

func (s *Sender) SenderClose() {
	s.Lock()
	conns := s.conns
	s.conns = nil
	for _, cl := range conns {
		s.foldClientStatsLocked(cl)
	}
	s.Unlock()

	for _, cl := range conns {
		cl.close()
	}

	s.Wait()
}
