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
	"runtime/cgo"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

type teleportOutput struct {
	sync.Mutex
	sync.WaitGroup
	Announcer
	Sender
	pool            *Pool
	outPool         *Pool
	audioPool       *Pool
	enc             *encodePipeline
	done            chan any
	output          *C.obs_output_t
	cachedQuality   atomic.Int32
	qualityLoadedAt atomic.Int64
	rawCopyNs       atomic.Int64
	rawCopyMaxNs    atomic.Int64
	rawCopyCount    atomic.Uint64
	audioPkts       atomic.Uint64
	audioBytes      atomic.Uint64
	lastW           atomic.Int32
	lastH           atomic.Int32
	lastFmt         atomic.Int32
	diag            *diagLoop
}

//export output_get_name
func output_get_name(type_data C.uintptr_t) *C.char {
	return frontend_str
}

//export output_create
func output_create(settings *C.obs_data_t, output *C.obs_output_t) C.uintptr_t {
	inPool := NewBoundedPool(10, defaultMaxPoolBufferSize)
	outPool := NewBoundedPool(24, defaultMaxSendBufCap)
	audioPool := NewBoundedPool(96, defaultMaxAudioBufCap)
	h := &teleportOutput{
		output:    output,
		pool:      inPool,
		outPool:   outPool,
		audioPool: audioPool,
	}
	h.enc = newEncodePipeline(
		defaultEncoderConfig(),
		inPool,
		outPool,
		func() frameEncoder { return newTJEncoder() },
		h.SenderSendPacket,
		func(level int, msg string) { blog(C.int(level), msg) },
	)
	h.enc.Start()

	if isDiagEnabled() {
		var (
			prevEnc      encoderStats
			prevSnd      senderStats
			prevMem      = readGoMemSnap()
			prevEncBytes uint64
			prevCopyNs   int64
			prevCopyCnt  uint64
			prevAudPkts  uint64
			prevAudBytes uint64
		)
		h.diag = startDiagLoop(defaultDiagInterval, func(dt float64) string {
			enc := h.enc.Stats()
			maxEncNs, maxJpegB, curEncBytes := h.enc.takeDiagInterval()
			snd := h.SenderStats()
			mem := readGoMemSnap()

			dSub := enc.Submitted - prevEnc.Submitted
			dEnc := enc.Encoded - prevEnc.Encoded
			dEmit := enc.Emitted - prevEnc.Emitted
			dEncNs := enc.TotalEncodeNs - prevEnc.TotalEncodeNs
			dEncBytes := curEncBytes - prevEncBytes
			dAudPkts := h.audioPkts.Load() - prevAudPkts
			dAudBytes := h.audioBytes.Load() - prevAudBytes
			dSentVB := snd.SentVideoBytes - prevSnd.SentVideoBytes
			dSentAB := snd.SentAudioBytes - prevSnd.SentAudioBytes
			curCopyNs := h.rawCopyNs.Load()
			curCopyCnt := h.rawCopyCount.Load()
			dCopyNs := curCopyNs - prevCopyNs
			dCopyCnt := curCopyCnt - prevCopyCnt
			maxCopyNs := h.rawCopyMaxNs.Swap(0)

			prevEnc = enc
			prevSnd = snd
			prevEncBytes = curEncBytes
			prevCopyNs = curCopyNs
			prevCopyCnt = curCopyCnt
			prevAudPkts = h.audioPkts.Load()
			prevAudBytes = h.audioBytes.Load()
			dAlloc := mem.allocBytes - prevMem.allocBytes
			prevMem = mem

			if snd.ActiveClients == 0 && dSub == 0 && dAudPkts == 0 {
				return ""
			}

			encAvgMs := 0.0
			if dEnc > 0 {
				encAvgMs = float64(dEncNs) / float64(dEnc) / 1e6
			}
			jpegAvgKB := 0.0
			if dEnc > 0 {
				jpegAvgKB = float64(dEncBytes) / float64(dEnc) / 1024.0
			}
			copyAvgUs := 0.0
			if dCopyCnt > 0 {
				copyAvgUs = float64(dCopyNs) / float64(dCopyCnt) / 1e3
			}
			mbpsVid := float64(dSentVB) * 8.0 / dt / 1e6
			mbpsAud := float64(dSentAB) * 8.0 / dt / 1e6
			if mbpsAud == 0 && dAudBytes > 0 {
				mbpsAud = float64(dAudBytes) * 8.0 / dt / 1e6
			}

			payload := map[string]any{
				"role":            "sender",
				"dt_s":            round2(dt),
				"fps_in":          round1(float64(dSub) / dt),
				"fps_enc":         round1(float64(dEnc) / dt),
				"fps_emit":        round1(float64(dEmit) / dt),
				"enc_avg_ms":      round2(encAvgMs),
				"enc_max_ms":      round2(float64(maxEncNs) / 1e6),
				"raw_copy_avg_us": round1(copyAvgUs),
				"raw_copy_max_us": round1(float64(maxCopyNs) / 1e3),
				"jpeg_avg_kb":     round1(jpegAvgKB),
				"jpeg_max_kb":     round1(float64(maxJpegB) / 1024.0),
				"mbps_video":      round2(mbpsVid),
				"mbps_audio":      round2(mbpsAud),
				"audio_pkts":      dAudPkts,
				"enc_drops":       enc.Dropped,
				"enc_errs":        enc.EncodeErrors,
				"enc_q_depth":     enc.QueueDepth,
				"enc_q_peak":      enc.PeakQueueDepth,
				"enc_in_flight":   enc.InFlight,
				"send_clients":    snd.ActiveClients,
				"send_q_peak":     snd.PeakQueueDepth,
				"send_bytes_peak": snd.PeakQueueBytes,
				"send_drop_v":     snd.DroppedVideo,
				"send_drop_a":     snd.DroppedAudio,
				"send_errs":       snd.WriteErrors,
				"quality":         h.cachedQuality.Load(),
				"res":             fmt.Sprintf("%dx%d", h.lastW.Load(), h.lastH.Load()),
				"fmt":             videoFormatLabel(C.enum_video_format(h.lastFmt.Load())),
				"goroutines":      mem.goroutines,
				"go_heap_mb":      round2(float64(mem.heapBytes) / (1024 * 1024)),
				"go_sys_mb":       round2(float64(mem.sysBytes) / (1024 * 1024)),
				"go_alloc_mb_s":   round2(float64(dAlloc) / dt / (1024 * 1024)),
				"gc_cycles":       mem.gcCycles,
			}
			return marshalDiagStats(payload)
		})
	}

	return C.uintptr_t(cgo.NewHandle(h))
}

//export output_destroy
func output_destroy(data C.uintptr_t) {
	h := cgo.Handle(data).Value().(*teleportOutput)

	h.diag.Stop()
	h.stop()
	h.enc.Stop()
	cgo.Handle(data).Delete()
}

//export output_start
func output_start(data C.uintptr_t) C.bool {
	h := cgo.Handle(data).Value().(*teleportOutput)

	if !C.obs_output_can_begin_data_capture(h.output, 0) {
		return false
	}

	video := C.obs_output_video(h.output)
	info := C.video_output_get_info(video)

	switch info.format {
	case C.VIDEO_FORMAT_NV12:
	case C.VIDEO_FORMAT_I420:
	case C.VIDEO_FORMAT_I444:
	case C.VIDEO_FORMAT_BGRA:
	default:
		scale_info := C.struct_video_scale_info{
			format:     C.VIDEO_FORMAT_I420,
			width:      info.width,
			height:     info.height,
			_range:     info._range,
			colorspace: info.colorspace,
		}
		C.obs_output_set_video_conversion(h.output, &scale_info)
	}

	h.done = make(chan any)
	h.refreshQuality(true)
	h.enc.Reset()

	h.Add(1)
	go h.outputLoop()

	return true
}

func (h *teleportOutput) refreshQuality(force bool) int {
	now := time.Now().UnixNano()
	if !force {
		last := h.qualityLoadedAt.Load()
		if last != 0 && now-last < int64(time.Second) {
			return int(h.cachedQuality.Load())
		}
	}
	settings := C.obs_source_get_settings(dummy)
	q := int32(C.obs_data_get_int(settings, quality_str))
	C.obs_data_release(settings)
	h.cachedQuality.Store(q)
	h.qualityLoadedAt.Store(now)
	return int(q)
}

//export output_stop
func output_stop(data C.uintptr_t, ts C.uint64_t) {
	h := cgo.Handle(data).Value().(*teleportOutput)

	h.stop()
}

func (h *teleportOutput) stop() {
	// hack: prevent deadlock, why called multiple times?
	if h.done == nil {
		return
	}

	close(h.done)
	h.Wait()
	h.enc.Reset()
	h.done = nil
}

//export output_raw_video
func output_raw_video(data C.uintptr_t, frame *C.struct_video_data) {
	h := cgo.Handle(data).Value().(*teleportOutput)

	if h.SenderGetNumConns() == 0 {
		C.obs_output_end_data_capture(h.output)
		blog(C.LOG_INFO, "output stopped")

		return
	}

	p := &Packet{
		Header: Header{
			Timestamp: uint64(frame.timestamp),
		},
		ImageBuffer: h.pool.Get().(*bytes.Buffer),
		Quality:     h.refreshQuality(false),
	}

	video := C.obs_output_video(h.output)
	info := C.video_output_get_info(video)

	format := info.format

	switch info.format {
	case C.VIDEO_FORMAT_NV12:
	case C.VIDEO_FORMAT_I420:
	case C.VIDEO_FORMAT_I444:
	case C.VIDEO_FORMAT_BGRA:
	default:
		format = C.VIDEO_FORMAT_I420
	}

	var copyStart time.Time
	diagOn := h.diag != nil
	if diagOn {
		copyStart = time.Now()
	}
	if format == C.VIDEO_FORMAT_NV12 {
		w := int(C.obs_output_get_width(h.output))
		ht := int(C.obs_output_get_height(h.output))
		s0 := int(frame.linesize[0])
		s1 := int(frame.linesize[1])
		ch := (ht + 1) / 2
		if diagOn {
			h.lastW.Store(int32(w))
			h.lastH.Store(int32(ht))
			h.lastFmt.Store(int32(format))
		}
		if frame.data[0] != nil && frame.data[1] != nil && w > 0 && ht > 0 && s0 >= w && s1 >= ((w+1)/2)*2 {
			p.StageNV12(
				w, ht,
				unsafe.Slice((*byte)(frame.data[0]), s0*ht), s0,
				unsafe.Slice((*byte)(frame.data[1]), s1*ch), s1,
			)
		}
	} else {
		w := C.obs_output_get_width(h.output)
		ht := C.obs_output_get_height(h.output)
		if diagOn {
			h.lastW.Store(int32(w))
			h.lastH.Store(int32(ht))
			h.lastFmt.Store(int32(format))
		}
		p.ToImage(w, ht, format, frame.data)
	}
	if diagOn {
		ns := time.Since(copyStart).Nanoseconds()
		h.rawCopyNs.Add(ns)
		h.rawCopyCount.Add(1)
		atomicStoreMaxInt64(&h.rawCopyMaxNs, ns)
	}
	if !p.hasFrame() {
		p.releaseBuffers(h.pool)
		return
	}

	C.video_format_get_parameters(info.colorspace, info._range, (*C.float)(unsafe.Pointer(&p.ImageHeader.ColorMatrix[0])), (*C.float)(unsafe.Pointer(&p.ImageHeader.ColorRangeMin[0])), (*C.float)(unsafe.Pointer(&p.ImageHeader.ColorRangeMax[0])))

	h.enc.Enqueue(p)
}

//export output_raw_audio
func output_raw_audio(data C.uintptr_t, frames *C.struct_audio_data) {
	h := cgo.Handle(data).Value().(*teleportOutput)

	if h.SenderGetNumConns() == 0 {
		return
	}

	audio := C.obs_output_audio(h.output)
	info := C.audio_output_get_info(audio)

	p := Packet{
		Header: Header{
			Timestamp: uint64(frames.timestamp),
		},
	}

	pkt := p.ToWAVEPooled(info, frames.frames, frames.data, h.audioPool)
	if h.diag != nil {
		h.audioPkts.Add(1)
		h.audioBytes.Add(uint64(len(pkt.data)))
	}
	h.SenderSendPacket(pkt)
}

//export output_get_dropped_frames
func output_get_dropped_frames(data C.uintptr_t) C.int {
	h := cgo.Handle(data).Value().(*teleportOutput)

	return C.int(h.enc.Stats().Dropped + h.SenderStats().DroppedVideo)
}

func (h *teleportOutput) outputLoop() {
	defer h.Done()
	defer h.SenderClose()

	settings := C.obs_source_get_settings(dummy)
	name := C.GoString(C.obs_data_get_string(settings, identifier_str))
	listenPort := int(C.obs_data_get_int(settings, port_str))
	C.obs_data_release(settings)

	l, err := net.Listen("tcp", ":"+strconv.Itoa(listenPort))
	if err != nil {
		blog(C.LOG_ERROR, "unable binding to port: "+strconv.Itoa(listenPort))
		return
	}
	defer l.Close()

	h.Add(1)
	go func() {
		defer h.Done()

		for {
			c, err := l.Accept()
			if err != nil {
				break
			}

			h.SenderAdd(c)

			if !C.obs_output_active(h.output) {
				C.obs_output_begin_data_capture(h.output, 0)
				blog(C.LOG_INFO, "output started")
			}
		}
	}()

	_, p, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		panic(err)
	}

	port, _ := strconv.Atoi(p)

	h.StartAnnouncer(name, port, true)
	defer h.StopAnnouncer()

	<-h.done
}
