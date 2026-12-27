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
// extern bool refresh_list(obs_properties_t *props, obs_property_t *property, uintptr_t data);
// extern bool source_list_callback(uintptr_t priv, obs_properties_t *properties, obs_property_t *prop, obs_data_t *settings);
// extern bool source_advanced_callback(obs_properties_t *properties, obs_property_t *prop, obs_data_t *settings);
//
// extern void set_modified_callback2(obs_property_t *prop, obs_property_modified2_t callback, uintptr_t priv);
//
import "C"
import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"io"
	"math"
	"net"
	"os"
	"runtime/cgo"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

type Peer struct {
	Payload AnnouncePayload
	Time    time.Time
}

type teleportSource struct {
	sync.Mutex
	sync.WaitGroup
	Discoverer
	done       chan any
	services   map[string]Peer
	source     *C.obs_source_t
	frame      *C.struct_obs_source_frame2
	audio      *C.struct_obs_source_audio
	pool       *Pool
	readPool   *Pool
	rx         *receiver
	diag       *diagLoop
	videoBytes atomic.Uint64
	audioBytes atomic.Uint64
	lastW      atomic.Int32
	lastH      atomic.Int32
}

var (
	teleport_list_str         = C.CString("teleport_list")
	refresh_readable_str      = C.CString("Refresh List")
	no_services_str           = C.CString("Press 'Refresh List' to search for streams")
	disabled_str              = C.CString("- Disabled -")
	manual_ip_str             = C.CString("manual-ip")
	manual_ip_readable_str    = C.CString("Manual IP")
	manual_ip_description_str = C.CString("Connect directly to IP:Port without discovery. Takes precedence over the stream list, also while this section is hidden. Leave empty to disable.")
	av_str                    = C.CString("has-audio-and-video")
	av_readable_str           = C.CString("Video And Audio")
	av_description_str        = C.CString("Check if manual stream contains audio and video data.")
)

//export source_get_name
func source_get_name(type_data C.uintptr_t) *C.char {
	return frontend_str
}

//export source_create
func source_create(settings *C.obs_data_t, source *C.obs_source_t) C.uintptr_t {
	pool := NewBoundedPool(10, defaultMaxPoolBufferSize)
	readPool := NewBoundedPool(96, defaultMaxReadBufCap)
	h := &teleportSource{
		done:     make(chan any),
		services: map[string]Peer{},
		source:   source,
		frame:    (*C.struct_obs_source_frame2)(C.bzalloc(C.sizeof_struct_obs_source_frame2)),
		audio:    (*C.struct_obs_source_audio)(C.bzalloc(C.sizeof_struct_obs_source_audio)),
		pool:     pool,
		readPool: readPool,
	}

	h.rx = newReceiver(
		defaultReceiverConfig(),
		pool,
		func() receiverDecoder { return newTJDecoder() },
		h.deliverPacket,
		h.resetAudioOutput,
		func(level int, msg string) { blog(C.int(level), msg) },
	)
	h.rx.Start()

	if isDiagEnabled() {
		var (
			prevRX       receiverStats
			prevMem      = readGoMemSnap()
			prevVidBytes uint64
			prevAudBytes uint64
		)
		h.diag = startDiagLoop(defaultDiagInterval, func(dt float64) string {
			rx := h.rx.Stats()
			maxDecNs := h.rx.takeIntervalMaxDecodeNs()
			mem := readGoMemSnap()
			curVB := h.videoBytes.Load()
			curAB := h.audioBytes.Load()

			dRxV := rx.ReceivedVideo - prevRX.ReceivedVideo
			dDecV := rx.DecodedVideo - prevRX.DecodedVideo
			dDelivV := rx.DeliveredVideo - prevRX.DeliveredVideo
			dRxA := rx.ReceivedAudio - prevRX.ReceivedAudio
			dDelivA := rx.DeliveredAudio - prevRX.DeliveredAudio
			dDropV := rx.DroppedVideo - prevRX.DroppedVideo
			dDropA := rx.DroppedAudio - prevRX.DroppedAudio
			dDecNs := rx.TotalDecodeNs - prevRX.TotalDecodeNs
			dVB := curVB - prevVidBytes
			dAB := curAB - prevAudBytes
			dAlloc := mem.allocBytes - prevMem.allocBytes

			prevRX = rx
			prevVidBytes = curVB
			prevAudBytes = curAB
			prevMem = mem

			if dRxV == 0 && dRxA == 0 && dDelivV == 0 && dDropV == 0 && dDropA == 0 {
				return ""
			}

			decAvgMs := 0.0
			if dDecV > 0 {
				decAvgMs = float64(dDecNs) / float64(dDecV) / 1e6
			}
			jpegAvgKB := 0.0
			if dRxV > 0 {
				jpegAvgKB = float64(dVB) / float64(dRxV) / 1024.0
			}
			avDeltaMs := 0.0
			if rx.HasVideoRelTS && rx.HasAudioRelTS {
				avDeltaMs = float64(int64(rx.LastVideoRelTS)-int64(rx.LastAudioRelTS)) / 1e6
			}

			payload := map[string]any{
				"role":            "receiver",
				"dt_s":            round2(dt),
				"fps_rx":          round1(float64(dRxV) / dt),
				"fps_dec":         round1(float64(dDecV) / dt),
				"fps_deliv":       round1(float64(dDelivV) / dt),
				"rx_drop_v":       rx.DroppedVideo,
				"rx_drop_a":       rx.DroppedAudio,
				"rx_dec_errs":     rx.DecodeErrors,
				"rx_q_depth":      rx.QueueDepth,
				"rx_q_peak":       rx.PeakQueueDepth,
				"rx_q_bytes":      rx.QueueBytes,
				"rx_q_bytes_peak": rx.PeakQueueBytes,
				"rx_q_span_ms":    round1(float64(rx.QueueSpan) / 1e6),
				"rx_in_flight":    rx.InFlight,
				"rx_dec_avg_ms":   round2(decAvgMs),
				"rx_dec_max_ms":   round2(float64(maxDecNs) / 1e6),
				"jpeg_avg_kb":     round1(jpegAvgKB),
				"mbps_video":      round2(float64(dVB) * 8.0 / dt / 1e6),
				"mbps_audio":      round2(float64(dAB) * 8.0 / dt / 1e6),
				"audio_rx":        dRxA,
				"audio_deliv":     dDelivA,
				"av_delta_ms":     round1(avDeltaMs),
				"ts_resets":       rx.TimestampResets,
				"recoveries":      rx.QueueRecoveries,
				"reconnects":      rx.Reconnects,
				"res":             fmt.Sprintf("%dx%d", h.lastW.Load(), h.lastH.Load()),
				"goroutines":      mem.goroutines,
				"go_heap_mb":      round2(float64(mem.heapBytes) / (1024 * 1024)),
				"go_sys_mb":       round2(float64(mem.sysBytes) / (1024 * 1024)),
				"go_alloc_mb_s":   round2(float64(dAlloc) / dt / (1024 * 1024)),
				"gc_cycles":       mem.gcCycles,
			}
			return marshalDiagStats(payload)
		})
	}

	h.Add(1)
	go h.sourceLoop()

	return C.uintptr_t(cgo.NewHandle(h))
}

//export source_destroy
func source_destroy(data C.uintptr_t) {
	h := cgo.Handle(data).Value().(*teleportSource)

	h.diag.Stop()
	h.done <- nil
	h.Wait()

	h.rx.Stop()

	close(h.done)

	C.bfree(unsafe.Pointer(h.frame))
	C.bfree(unsafe.Pointer(h.audio))

	cgo.Handle(data).Delete()
}

//export refresh_list
func refresh_list(props *C.obs_properties_t, property *C.obs_property_t, data C.uintptr_t) C.bool {
	h := cgo.Handle(data).Value().(*teleportSource)

	prop := C.obs_properties_get(props, teleport_list_str)
	C.obs_property_list_clear(prop)

	if len(h.services) == 0 {
		C.obs_property_set_enabled(prop, false)
		C.obs_property_list_add_string(prop, no_services_str, empty_str)
	} else {
		C.obs_property_set_enabled(prop, true)
		C.obs_property_list_add_string(prop, disabled_str, empty_str)
	}

	h.Lock()
	keys := make([]string, 0, len(h.services))

	for k := range h.services {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		service := h.services[k]

		key := C.CString(k)
		val := C.CString(fmt.Sprintf("%s / %s:%d", service.Payload.Name, service.Payload.Address, service.Payload.Port))

		C.obs_property_list_add_string(prop, val, key)

		C.free(unsafe.Pointer(key))
		C.free(unsafe.Pointer(val))
	}
	h.Unlock()

	return true
}

//export source_list_callback
func source_list_callback(priv C.uintptr_t, properties *C.obs_properties_t, prop *C.obs_property_t, settings *C.obs_data_t) C.bool {
	h := cgo.Handle(priv).Value().(*teleportSource)

	C.obs_source_update(h.source, nil)

	return false
}

//export source_advanced_callback
func source_advanced_callback(properties *C.obs_properties_t, prop *C.obs_property_t, settings *C.obs_data_t) C.bool {
	enabled := C.obs_data_get_bool(settings, advanced_str)

	p := C.obs_properties_get(properties, manual_ip_str)
	C.obs_property_set_visible(p, enabled)

	p = C.obs_properties_get(properties, av_str)
	C.obs_property_set_visible(p, enabled)

	return true
}

//export source_get_properties
func source_get_properties(data C.uintptr_t) *C.obs_properties_t {
	properties := C.obs_properties_create()

	C.obs_properties_set_flags(properties, C.OBS_PROPERTIES_DEFER_UPDATE)

	prop := C.obs_properties_add_list(properties, teleport_list_str, frontend_str, C.OBS_COMBO_TYPE_LIST, C.OBS_COMBO_FORMAT_STRING)
	C.set_modified_callback2(prop, C.obs_property_modified2_t(unsafe.Pointer(C.source_list_callback)), data)
	refresh_list(properties, nil, data)

	C.obs_properties_add_button2(properties, refresh_readable_str, refresh_readable_str, C.obs_property_clicked_t(unsafe.Pointer(C.refresh_list)), nil)

	prop = C.obs_properties_add_bool(properties, advanced_str, advanced_readable_str)
	C.obs_property_set_modified_callback(prop, C.obs_property_modified_t(unsafe.Pointer(C.source_advanced_callback)))

	prop = C.obs_properties_add_text(properties, manual_ip_str, manual_ip_readable_str, C.OBS_TEXT_DEFAULT)
	C.obs_property_set_long_description(prop, manual_ip_description_str)

	prop = C.obs_properties_add_bool(properties, av_str, av_readable_str)
	C.obs_property_set_long_description(prop, av_description_str)

	return properties
}

//export source_get_defaults
func source_get_defaults(settings *C.obs_data_t) {
	C.obs_data_set_default_string(settings, teleport_list_str, empty_str)
	C.obs_data_set_default_bool(settings, advanced_str, false)
	C.obs_data_set_default_string(settings, manual_ip_str, empty_str)
	C.obs_data_set_default_bool(settings, av_str, false)
}

//export source_update
func source_update(data C.uintptr_t, settings *C.obs_data_t) {
	h := cgo.Handle(data).Value().(*teleportSource)

	h.done <- nil
	h.Wait()

	h.rx.Reset(false, false)

	h.Add(1)
	go h.sourceLoop()
}

//export source_activate
func source_activate(data C.uintptr_t) {
	h := cgo.Handle(data).Value().(*teleportSource)

	C.obs_source_output_video2(h.source, nil)
}

func (t *teleportSource) resetAudioOutput() {
	t.audio.timestamp = math.MaxUint64
	t.audio.samples_per_sec = 48000
	t.audio.speakers = 2
	t.audio.format = C.AUDIO_FORMAT_FLOAT
	t.audio.frames = 0

	C.obs_source_output_audio(t.source, t.audio)
}

func (t *teleportSource) deliverPacket(p *Packet) {
	if p.IsAudio {
		if len(p.Buffer) == 0 || p.WaveHeader.Frames <= 0 {
			return
		}
		t.audio.timestamp = C.uint64_t(p.relTimestamp)
		t.audio.samples_per_sec = C.uint(p.WaveHeader.SampleRate)
		t.audio.speakers = uint32(p.WaveHeader.Speakers)
		t.audio.format = uint32(p.WaveHeader.Format)
		t.audio.frames = C.uint(p.WaveHeader.Frames)
		t.audio.data[0] = (*C.uint8_t)(unsafe.Pointer(&p.Buffer[0]))

		C.obs_source_output_audio(t.source, t.audio)

		t.audio.data[0] = nil
		return
	}

	switch img := p.Image.(type) {
	case *image.YCbCr:
		if len(img.Y) == 0 || len(img.Cb) == 0 || len(img.Cr) == 0 {
			return
		}
		if t.diag != nil {
			t.lastW.Store(int32(img.Bounds().Dx()))
			t.lastH.Store(int32(img.Bounds().Dy()))
		}

		t.frame.linesize[0] = C.uint(img.YStride)
		t.frame.linesize[1] = C.uint(img.CStride)
		t.frame.linesize[2] = C.uint(img.CStride)
		t.frame.data[0] = (*C.uint8_t)(unsafe.Pointer(&img.Y[0]))
		t.frame.data[1] = (*C.uint8_t)(unsafe.Pointer(&img.Cb[0]))
		t.frame.data[2] = (*C.uint8_t)(unsafe.Pointer(&img.Cr[0]))

		switch img.SubsampleRatio {
		case image.YCbCrSubsampleRatio444:
			t.frame.format = C.VIDEO_FORMAT_I444
		case image.YCbCrSubsampleRatio422:
			t.frame.format = C.VIDEO_FORMAT_I422
		default:
			t.frame.format = C.VIDEO_FORMAT_I420
		}

		if p.ImageHeader.ColorRangeMin == [3]float32{0, 0, 0} && p.ImageHeader.ColorRangeMax == [3]float32{1, 1, 1} {
			t.frame._range = C.VIDEO_RANGE_FULL
		} else {
			t.frame._range = C.VIDEO_RANGE_PARTIAL
		}

		t.frame.width = C.uint(img.Bounds().Dx())
		t.frame.height = C.uint(img.Bounds().Dy())
		t.frame.timestamp = C.uint64_t(p.relTimestamp)

		copy(unsafe.Slice((*float32)(&t.frame.color_matrix[0]), 16), p.ImageHeader.ColorMatrix[:])
		copy(unsafe.Slice((*float32)(&t.frame.color_range_min[0]), 3), p.ImageHeader.ColorRangeMin[:])
		copy(unsafe.Slice((*float32)(&t.frame.color_range_max[0]), 3), p.ImageHeader.ColorRangeMax[:])

		C.obs_source_output_video2(t.source, t.frame)

		t.frame.data[0] = nil
		t.frame.data[1] = nil
		t.frame.data[2] = nil
	case *image.RGBA:
		if len(img.Pix) == 0 {
			return
		}
		if t.diag != nil {
			t.lastW.Store(int32(img.Bounds().Dx()))
			t.lastH.Store(int32(img.Bounds().Dy()))
		}

		t.frame.linesize[0] = C.uint(img.Stride)
		t.frame.data[0] = (*C.uint8_t)(unsafe.Pointer(&img.Pix[0]))
		t.frame.format = C.VIDEO_FORMAT_BGR3

		if p.ImageHeader.ColorRangeMin == [3]float32{0, 0, 0} && p.ImageHeader.ColorRangeMax == [3]float32{1, 1, 1} {
			t.frame._range = C.VIDEO_RANGE_FULL
		} else {
			t.frame._range = C.VIDEO_RANGE_PARTIAL
		}

		t.frame.width = C.uint(img.Bounds().Dx())
		t.frame.height = C.uint(img.Bounds().Dy())
		t.frame.timestamp = C.uint64_t(p.relTimestamp)

		copy(unsafe.Slice((*float32)(&t.frame.color_matrix[0]), 16), p.ImageHeader.ColorMatrix[:])
		copy(unsafe.Slice((*float32)(&t.frame.color_range_min[0]), 3), p.ImageHeader.ColorRangeMin[:])
		copy(unsafe.Slice((*float32)(&t.frame.color_range_max[0]), 3), p.ImageHeader.ColorRangeMax[:])

		C.obs_source_output_video2(t.source, t.frame)

		t.frame.data[0] = nil
	}
}

func (h *teleportSource) sourceLoop() {
	defer h.Done()

	h.StartDiscoverer(h.services, h)
	defer h.StopDiscoverer()

	discover := make(chan any)
	defer close(discover)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var (
		c         net.Conn
		connMutex sync.Mutex
		shutdown  bool
	)

	dial := make(chan any)
	defer func() {
		close(dial)

		connMutex.Lock()
		shutdown = true
		if c != nil {
			c.Close()
		}
		connMutex.Unlock()
	}()

	var run = func() {}

	run = func() {
		defer h.Done()

		defer func() {
			if r, ok := recover().(error); ok {
				blog(C.LOG_ERROR, "stream corrupt, re-trying.. "+r.Error())

				select {
				case <-dial:
					return
				case <-time.After(time.Second):
				}

				h.Add(1)
				go run()
			}
		}()

		settings := C.obs_source_get_settings(h.source)

		teleport := C.GoString(C.obs_data_get_string(settings, teleport_list_str))
		manual := C.GoString(C.obs_data_get_string(settings, manual_ip_str))
		av := bool(C.obs_data_get_bool(settings, av_str))

		C.obs_data_release(settings)

		if teleport == "" && manual == "" {
			C.obs_source_output_video2(h.source, nil)

			return
		}

		for {
			select {
			case <-dial:
				return
			default:
			}

			C.obs_source_output_video2(h.source, nil)

			var addr string
			var audioAndVideo bool
			var versionStr string

			if manual != "" {
				addr = manual
				audioAndVideo = av
			} else {
				h.Lock()
				service, ok := h.services[teleport]
				h.Unlock()

				if !ok {
					time.Sleep(100 * time.Millisecond)
					continue
				}

				addr = service.Payload.Address + ":" + strconv.Itoa(service.Payload.Port)
				audioAndVideo = service.Payload.AudioAndVideo
				versionStr = service.Payload.Version
			}

			var err error

			connMutex.Lock()
			if shutdown {
				connMutex.Unlock()
				return
			}

			if c != nil {
				blog(C.LOG_INFO, "disconnected from: "+c.RemoteAddr().String())
				c.Close()
			}
			c, err = net.DialTimeout("tcp", addr, 100*time.Millisecond)
			connMutex.Unlock()

			if err != nil {
				if !errors.Is(err, os.ErrDeadlineExceeded) {
					time.Sleep(100 * time.Millisecond)
				}
				blog(C.LOG_DEBUG, err.Error())
				continue
			}

			blog(C.LOG_INFO, "connected to: "+c.RemoteAddr().String())
			if versionStr != "" && versionStr != version {
				blog(C.LOG_WARNING, "version mismatch: "+versionStr+" != "+version)
			}

			h.rx.Reset(audioAndVideo, true)

			for {
				p := &Packet{}

				err = binary.Read(c, binary.LittleEndian, &p.Header)
				if err != nil {
					break
				}
				invalid := false
				switch p.Header.Type {
				case [4]byte{'J', 'P', 'E', 'G'}:
					err = binary.Read(c, binary.LittleEndian, &p.ImageHeader)
					if err != nil {
						invalid = true
					}
				case [4]byte{'W', 'A', 'V', 'E'}:
					err = binary.Read(c, binary.LittleEndian, &p.WaveHeader)
					if err != nil {
						invalid = true
					}
					p.IsAudio = true
				case [4]byte{'A', 'N', 'J', 'A'}:
					invalid = true
				default:
					invalid = true
				}
				if invalid {
					if err == nil {
						blog(C.LOG_WARNING, "invalid packet header type, reconnecting")
					}
					break
				}
				if p.Header.Size < 0 || p.Header.Size > defaultMaxPacketSize {
					blog(C.LOG_ERROR, "invalid packet size: "+strconv.Itoa(int(p.Header.Size)))
					break
				}

				if p.Header.Size > 0 {
					rb := h.readPool.Get().(*bytes.Buffer)
					rb.Reset()
					rb.Grow(int(p.Header.Size))
					p.Buffer = rb.Bytes()[:int(p.Header.Size)]
					p.readBuffer = rb
					p.readPool = h.readPool

					_, err := io.ReadFull(c, p.Buffer)
					if err != nil {
						p.releaseReadBuffer()
						break
					}
				}
				if h.diag != nil {
					if p.IsAudio {
						h.audioBytes.Add(uint64(len(p.Buffer)))
					} else {
						h.videoBytes.Add(uint64(len(p.Buffer)))
					}
				}

				h.rx.Enqueue(p)
			}
			h.rx.Reset(false, false)
		}
	}

	h.Add(1)
	go run()

	for {
		select {
		case t := <-ticker.C:
			h.Lock()
			for key, peer := range h.services {
				if peer.Time.Before(t) {
					delete(h.services, key)
				}
			}
			h.Unlock()
		case <-h.done:
			return
		}
	}
}
