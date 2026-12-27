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
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
)

func TestDiagHelpers(t *testing.T) {
	var m atomic.Int64
	atomicStoreMaxInt64(&m, 10)
	atomicStoreMaxInt64(&m, 5)
	atomicStoreMaxInt64(&m, 25)
	if got := m.Load(); got != 25 {
		t.Fatalf("atomicStoreMaxInt64=%d, want 25", got)
	}

	snap := readGoMemSnap()
	if snap.goroutines <= 0 || snap.sysBytes == 0 {
		t.Fatalf("unexpected Go memory snapshot: %+v", snap)
	}

	line := marshalDiagStats(map[string]any{"role": "sender", "fps_in": 60.0})
	if !strings.HasPrefix(line, "stats ") {
		t.Fatalf("expected 'stats ' prefix, got %q", line)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "stats ")), &parsed); err != nil {
		t.Fatalf("invalid stats JSON: %v", err)
	}
	if parsed["role"] != "sender" {
		t.Fatalf("unexpected role field: %v", parsed["role"])
	}

	ep := newEncodePipeline(defaultEncoderConfig(), nil, nil, nil, nil, nil)
	ep.intervalMaxEncodeNs.Store(4_500_000)
	ep.intervalMaxJpegBytes.Store(64_000)
	ep.encodedBytes.Add(128_000)
	maxEnc, maxJpeg, totalB := ep.takeDiagInterval()
	if maxEnc != 4_500_000 || maxJpeg != 64_000 || totalB != 128_000 {
		t.Fatalf("unexpected takeDiagInterval: %d %d %d", maxEnc, maxJpeg, totalB)
	}
	maxEnc2, maxJpeg2, totalB2 := ep.takeDiagInterval()
	if maxEnc2 != 0 || maxJpeg2 != 0 || totalB2 != 128_000 {
		t.Fatalf("expected interval peaks reset to 0 while total kept: %d %d %d", maxEnc2, maxJpeg2, totalB2)
	}

	rx := newReceiver(defaultReceiverConfig(), nil, nil, nil, nil, nil)
	rx.intervalMaxDecodeNs.Store(6_200_000)
	if got := rx.takeIntervalMaxDecodeNs(); got != 6_200_000 {
		t.Fatalf("takeIntervalMaxDecodeNs=%d, want 6200000", got)
	}
	if got := rx.takeIntervalMaxDecodeNs(); got != 0 {
		t.Fatalf("expected interval decode max reset to 0, got %d", got)
	}
}
