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

	return C.uintptr_t(cgo.NewHandle(h))
}

//export output_destroy
func output_destroy(data C.uintptr_t) {
	h := cgo.Handle(data).Value().(*teleportOutput)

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

	if format == C.VIDEO_FORMAT_NV12 {
		w := int(C.obs_output_get_width(h.output))
		ht := int(C.obs_output_get_height(h.output))
		s0 := int(frame.linesize[0])
		s1 := int(frame.linesize[1])
		ch := (ht + 1) / 2
		if frame.data[0] != nil && frame.data[1] != nil && w > 0 && ht > 0 && s0 >= w && s1 >= ((w+1)/2)*2 {
			p.StageNV12(
				w, ht,
				unsafe.Slice((*byte)(frame.data[0]), s0*ht), s0,
				unsafe.Slice((*byte)(frame.data[1]), s1*ch), s1,
			)
		}
	} else {
		p.ToImage(C.obs_output_get_width(h.output), C.obs_output_get_height(h.output), format, frame.data)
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

	h.SenderSendPacket(p.ToWAVEPooled(info, frames.frames, frames.data, h.audioPool))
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
