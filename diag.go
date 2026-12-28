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
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"
)

const defaultDiagInterval = 10 * time.Second

// Set via -ldflags="-X main.diagEnabled=1" for dedicated diagnostic builds.
// Remains disabled by default in normal builds unless OBS_TELEPORT_DIAG=1 is set.
var (
	diagEnabled = "0"
	diagSeq     atomic.Uint64
)

func isDiagEnabled() bool {
	return diagEnabled == "1" || os.Getenv("OBS_TELEPORT_DIAG") == "1"
}

func atomicStoreMaxInt64(dst *atomic.Int64, v int64) {
	for {
		cur := dst.Load()
		if v <= cur || dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

func round1(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*10) / 10
}

func round2(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*100) / 100
}

type goMemSnap struct {
	goroutines int
	heapBytes  uint64
	sysBytes   uint64
	allocBytes uint64
	gcCycles   uint64
}

func readGoMemSnap() goMemSnap {
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/gc/heap/allocs:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
	}
	metrics.Read(samples)
	getU64 := func(s metrics.Sample) uint64 {
		if s.Value.Kind() == metrics.KindUint64 {
			return s.Value.Uint64()
		}
		return 0
	}
	return goMemSnap{
		goroutines: runtime.NumGoroutine(),
		heapBytes:  getU64(samples[0]),
		sysBytes:   getU64(samples[1]),
		allocBytes: getU64(samples[2]),
		gcCycles:   getU64(samples[3]),
	}
}

func marshalDiagStats(v any) string {
	seq := diagSeq.Add(1)
	if m, ok := v.(map[string]any); ok {
		m["seq"] = seq
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("stats #%d %s", seq, b)
}

type diagLoop struct {
	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func startDiagLoop(interval time.Duration, fn func(dtSec float64) string) *diagLoop {
	if !isDiagEnabled() || fn == nil {
		return nil
	}
	if interval <= 0 {
		interval = defaultDiagInterval
	}
	dl := &diagLoop{
		stopCh: make(chan struct{}),
	}
	dl.wg.Add(1)
	go func() {
		defer dl.wg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		last := time.Now()
		for {
			select {
			case now := <-t.C:
				dt := now.Sub(last).Seconds()
				last = now
				if dt <= 0 {
					continue
				}
				if line := fn(dt); line != "" {
					blog(C.LOG_INFO, line)
				}
			case <-dl.stopCh:
				return
			}
		}
	}()
	return dl
}

func (dl *diagLoop) Stop() {
	if dl == nil {
		return
	}
	dl.stopOnce.Do(func() {
		close(dl.stopCh)
	})
	dl.wg.Wait()
}

func videoFormatLabel(format C.enum_video_format) string {
	switch format {
	case C.VIDEO_FORMAT_NV12:
		return "NV12"
	case C.VIDEO_FORMAT_I420:
		return "I420"
	case C.VIDEO_FORMAT_I422:
		return "I422"
	case C.VIDEO_FORMAT_I444:
		return "I444"
	case C.VIDEO_FORMAT_BGRA:
		return "BGRA"
	case C.VIDEO_FORMAT_BGRX:
		return "BGRX"
	case C.VIDEO_FORMAT_RGBA:
		return "RGBA"
	default:
		return "OTHER"
	}
}
