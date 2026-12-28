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
// #cgo LDFLAGS: -lturbojpeg
//
// #include <stdint.h>
// #include <obs-module.h>
// #include <turbojpeg.h>
//
// extern tjhandle tj3_init(int initType);
// extern void nv12_to_i420_uv(const uint8_t *src, int src_stride, uint8_t *dst_cb, uint8_t *dst_cr, int chroma_width, int chroma_height);
// extern int tj3_compress_from_yuv_planes(tjhandle handle, const uint8_t *y, int y_stride, const uint8_t *cb, int cb_stride, const uint8_t *cr, int cr_stride, int width, int height, unsigned char **jpegBuf, size_t *jpegSize);
//
import "C"
import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"math"
	"runtime"
	"time"
	"unsafe"
)

const (
	maxJPEGDimension      = 16384
	maxDecodedFrameBytes  = 128 * 1024 * 1024
	defaultMaxReadBufCap  = 1 * 1024 * 1024
	defaultMaxAudioBufCap = 64 * 1024
	jpegWireHeaderBytes   = 16 + 88 // Header (16) + ImageHeader (88)
	waveWireHeaderBytes   = 16 + 16 // Header (16) + WaveHeader (16)
)

type tjEncoder struct {
	ctx         C.tjhandle
	cbScratch   []byte
	crScratch   []byte
	jpegScratch []byte
}

func newTJEncoder() *tjEncoder {
	return &tjEncoder{}
}

func (e *tjEncoder) ensureHandle() error {
	if e.ctx != nil {
		return nil
	}
	ctx := C.tj3_init(C.TJINIT_COMPRESS)
	if ctx == nil {
		return errors.New("tj3Init compress failed")
	}
	e.ctx = ctx
	return nil
}

func (e *tjEncoder) Close() {
	if e.ctx != nil {
		C.tj3Destroy(e.ctx)
		e.ctx = nil
	}
	e.cbScratch = nil
	e.crScratch = nil
	e.jpegScratch = nil
}

func (e *tjEncoder) reset() {
	e.Close()
}

// Encode compresses a packet frame into a per-worker scratch buffer and copies only the
// actual compressed JPEG payload into outPool so pooled send buffers stay compact.
func (e *tjEncoder) Encode(p *Packet, outPool *Pool) (*sendPacket, error) {
	if !p.hasFrame() {
		return nil, errors.New("nil packet or image")
	}
	if err := e.ensureHandle(); err != nil {
		return nil, err
	}

	if C.tj3Set(e.ctx, C.TJPARAM_NOREALLOC, 1) != 0 ||
		C.tj3Set(e.ctx, C.TJPARAM_QUALITY, C.int(p.Quality)) != 0 {
		msg := C.GoString(C.tj3GetErrorStr(e.ctx))
		e.reset()
		return nil, fmt.Errorf("jpeg param setup failed: %s", msg)
	}

	var (
		maxJPEG C.size_t
		size    C.size_t
		tmp     *C.uchar
		pinner  runtime.Pinner
	)

	ensureScratch := func(n int) {
		if cap(e.jpegScratch) < n {
			e.jpegScratch = make([]byte, n)
		}
		tmp = (*C.uchar)(&e.jpegScratch[0])
		size = C.size_t(n)
	}

	compressYUVPlanes := func(w, h int, subsampling C.int, y []byte, yStride int, cb []byte, cbStride int, cr []byte, crStride int) error {
		if C.tj3Set(e.ctx, C.TJPARAM_SUBSAMP, subsampling) != 0 ||
			C.tj3Set(e.ctx, C.TJPARAM_COLORSPACE, C.TJCS_YCbCr) != 0 {
			msg := C.GoString(C.tj3GetErrorStr(e.ctx))
			e.reset()
			return fmt.Errorf("jpeg yuv param failed: %s", msg)
		}

		maxJPEG = C.tj3JPEGBufSize(C.int(w), C.int(h), subsampling)
		if maxJPEG == 0 {
			return errors.New("invalid jpeg output buffer size")
		}

		ensureScratch(int(maxJPEG))
		pinner.Pin(tmp)
		rc := C.tj3_compress_from_yuv_planes(
			e.ctx,
			(*C.uchar)(&y[0]), C.int(yStride),
			(*C.uchar)(&cb[0]), C.int(cbStride),
			(*C.uchar)(&cr[0]), C.int(crStride),
			C.int(w), C.int(h),
			&tmp, &size,
		)
		pinner.Unpin()
		if rc != 0 {
			msg := C.GoString(C.tj3GetErrorStr(e.ctx))
			e.reset()
			return fmt.Errorf("jpeg yuv compress failed: %s", msg)
		}
		return nil
	}

	if len(p.nv12.y) > 0 {
		w, h := p.nv12.width, p.nv12.height
		cw := (w + 1) / 2
		ch := (h + 1) / 2
		pw := cw * 2
		ph := ch * 2
		cSize := cw * ch
		if w <= 0 || h <= 0 || w > maxJPEGDimension || h > maxJPEGDimension ||
			len(p.nv12.y) < pw*ph || len(p.nv12.uv) < pw*ch {
			return nil, errors.New("invalid staged nv12 image")
		}
		if cap(e.cbScratch) < cSize {
			e.cbScratch = make([]byte, cSize)
		}
		if cap(e.crScratch) < cSize {
			e.crScratch = make([]byte, cSize)
		}
		cb := e.cbScratch[:cSize]
		cr := e.crScratch[:cSize]
		C.nv12_to_i420_uv((*C.uint8_t)(&p.nv12.uv[0]), C.int(pw), (*C.uint8_t)(&cb[0]), (*C.uint8_t)(&cr[0]), C.int(cw), C.int(ch))
		if err := compressYUVPlanes(w, h, C.TJSAMP_420, p.nv12.y, pw, cb, cw, cr, cw); err != nil {
			return nil, err
		}
	} else {
		switch img := p.Image.(type) {
		case *image.YCbCr:
			if len(img.Y) == 0 || len(img.Cb) == 0 || len(img.Cr) == 0 || img.Rect.Dx() <= 0 || img.Rect.Dy() <= 0 {
				return nil, errors.New("empty yuv image")
			}
			var subsampling C.int
			switch img.SubsampleRatio {
			case image.YCbCrSubsampleRatio420:
				subsampling = C.TJSAMP_420
			case image.YCbCrSubsampleRatio422:
				subsampling = C.TJSAMP_422
			case image.YCbCrSubsampleRatio444:
				subsampling = C.TJSAMP_444
			default:
				return nil, errors.New("invalid subsampling")
			}
			if err := compressYUVPlanes(img.Rect.Dx(), img.Rect.Dy(), subsampling, img.Y, img.YStride, img.Cb, img.CStride, img.Cr, img.CStride); err != nil {
				return nil, err
			}
		case *image.RGBA:
			if len(img.Pix) == 0 || img.Rect.Dx() <= 0 || img.Rect.Dy() <= 0 {
				return nil, errors.New("empty rgba image")
			}
			if C.tj3Set(e.ctx, C.TJPARAM_SUBSAMP, C.TJSAMP_444) != 0 ||
				C.tj3Set(e.ctx, C.TJPARAM_COLORSPACE, C.TJCS_RGB) != 0 {
				msg := C.GoString(C.tj3GetErrorStr(e.ctx))
				e.reset()
				return nil, fmt.Errorf("jpeg rgb param failed: %s", msg)
			}

			maxJPEG = C.tj3JPEGBufSize(C.int(img.Rect.Dx()), C.int(img.Rect.Dy()), C.TJSAMP_444)
			if maxJPEG == 0 {
				return nil, errors.New("invalid jpeg output buffer size")
			}

			ensureScratch(int(maxJPEG))
			pinner.Pin(tmp)
			// Preserve upstream TJPF_BGRX wire byte order for compatibility with existing receivers.
			rc := C.tj3Compress8(e.ctx, (*C.uchar)(&img.Pix[0]), C.int(img.Rect.Dx()), 0, C.int(img.Rect.Dy()), C.TJPF_BGRX, &tmp, &size)
			pinner.Unpin()
			if rc != 0 {
				msg := C.GoString(C.tj3GetErrorStr(e.ctx))
				e.reset()
				return nil, fmt.Errorf("jpeg rgb compress failed: %s", msg)
			}
		default:
			return nil, errors.New("invalid image type")
		}
	}

	payloadLen := int(size)
	totalLen := jpegWireHeaderBytes + payloadLen
	p.Header.Type = [4]byte{'J', 'P', 'E', 'G'}
	p.Header.Size = int32(payloadLen)

	outBuf := outPool.Get().(*bytes.Buffer)
	outBuf.Reset()
	outBuf.Grow(totalLen)
	wireBuf := outBuf.Bytes()[:totalLen]

	copy(wireBuf[0:4], []byte{'J', 'P', 'E', 'G'})
	binary.LittleEndian.PutUint64(wireBuf[4:12], p.Header.Timestamp)
	binary.LittleEndian.PutUint32(wireBuf[12:16], uint32(payloadLen))
	off := 16
	for _, v := range p.ImageHeader.ColorMatrix {
		binary.LittleEndian.PutUint32(wireBuf[off:off+4], math.Float32bits(v))
		off += 4
	}
	for _, v := range p.ImageHeader.ColorRangeMin {
		binary.LittleEndian.PutUint32(wireBuf[off:off+4], math.Float32bits(v))
		off += 4
	}
	for _, v := range p.ImageHeader.ColorRangeMax {
		binary.LittleEndian.PutUint32(wireBuf[off:off+4], math.Float32bits(v))
		off += 4
	}
	copy(wireBuf[jpegWireHeaderBytes:totalLen], e.jpegScratch[:payloadLen])

	return newPooledSendPacket(outBuf, totalLen, false, outPool), nil
}

type nv12Frame struct {
	width  int
	height int
	y      []byte
	uv     []byte
}

type Packet struct {
	Header         Header
	ImageHeader    ImageHeader
	WaveHeader     WaveHeader
	Buffer         []byte
	IsAudio        bool
	DoneProcessing bool
	Quality        int
	Image          image.Image
	ImageBuffer    *bytes.Buffer

	nv12            nv12Frame
	readBuffer      *bytes.Buffer
	readPool        *Pool
	state           packetState
	gen             uint64
	enqueuedAt      time.Time
	decodeStartedAt time.Time
	compressedBytes int64
	decodedBytes    int64
	relTimestamp    uint64
}

func (p *Packet) hasFrame() bool {
	return p != nil && (p.Image != nil || len(p.nv12.y) > 0)
}

func (p *Packet) frameBytes() int64 {
	if p == nil {
		return 0
	}
	if len(p.nv12.y) > 0 {
		return int64(len(p.nv12.y) + len(p.nv12.uv))
	}
	switch img := p.Image.(type) {
	case *image.YCbCr:
		return int64(len(img.Y) + len(img.Cb) + len(img.Cr))
	case *image.RGBA:
		return int64(len(img.Pix))
	default:
		if p.ImageBuffer != nil {
			return int64(p.ImageBuffer.Len())
		}
		return 0
	}
}

func (p *Packet) releaseReadBuffer() {
	if p == nil {
		return
	}
	if p.readBuffer != nil && p.readPool != nil {
		p.readPool.Put(p.readBuffer)
	}
	p.readBuffer = nil
	p.readPool = nil
	p.Buffer = nil
}

func (p *Packet) releaseBuffers(pool *Pool) {
	if p == nil {
		return
	}
	if p.ImageBuffer != nil && pool != nil {
		pool.Put(p.ImageBuffer)
	}
	p.ImageBuffer = nil
	p.Image = nil
	p.releaseReadBuffer()
	p.nv12 = nv12Frame{}
	p.compressedBytes = 0
	p.decodedBytes = 0
}

type tjDecoder struct {
	ctx C.tjhandle
}

func newTJDecoder() *tjDecoder {
	return &tjDecoder{}
}

func (d *tjDecoder) ensureHandle() error {
	if d.ctx != nil {
		return nil
	}
	ctx := C.tj3_init(C.TJINIT_DECOMPRESS)
	if ctx == nil {
		return errors.New("tj3Init failed")
	}
	d.ctx = ctx
	return nil
}

func (d *tjDecoder) Close() {
	if d.ctx != nil {
		C.tj3Destroy(d.ctx)
		d.ctx = nil
	}
}

func (d *tjDecoder) reset() {
	d.Close()
}

func (d *tjDecoder) Decode(p *Packet, pool *Pool) (int64, error) {
	if p == nil || len(p.Buffer) == 0 {
		return 0, errors.New("empty jpeg buffer")
	}
	if err := d.ensureHandle(); err != nil {
		return 0, err
	}

	if C.tj3DecompressHeader(d.ctx, (*C.uchar)(&p.Buffer[0]), C.size_t(len(p.Buffer))) != 0 {
		msg := C.GoString(C.tj3GetErrorStr(d.ctx))
		d.reset()
		return 0, fmt.Errorf("jpeg header decode failed: %s", msg)
	}

	width := int(C.tj3Get(d.ctx, C.TJPARAM_JPEGWIDTH))
	height := int(C.tj3Get(d.ctx, C.TJPARAM_JPEGHEIGHT))
	subsampling := C.tj3Get(d.ctx, C.TJPARAM_SUBSAMP)
	cs := C.tj3Get(d.ctx, C.TJPARAM_COLORSPACE)

	if width <= 0 || height <= 0 || width > maxJPEGDimension || height > maxJPEGDimension {
		d.reset()
		return 0, fmt.Errorf("invalid jpeg dimensions: %dx%d", width, height)
	}

	rectangle := image.Rectangle{
		Max: image.Point{
			X: width,
			Y: height,
		},
	}

	b := pool.Get().(*bytes.Buffer)
	releaseOnErr := func() {
		p.Image = nil
		p.ImageBuffer = nil
		pool.Put(b)
	}

	switch cs {
	case C.TJCS_YCbCr:
		var ratio image.YCbCrSubsampleRatio
		switch subsampling {
		case C.TJSAMP_420:
			ratio = image.YCbCrSubsampleRatio420
		case C.TJSAMP_422:
			ratio = image.YCbCrSubsampleRatio422
		case C.TJSAMP_444:
			ratio = image.YCbCrSubsampleRatio444
		default:
			releaseOnErr()
			return 0, errors.New("invalid subsampling")
		}

		s := uint64(C.tj3YUVBufSize(C.int(width), 1, C.int(height), subsampling))
		if s == 0 || s > maxDecodedFrameBytes {
			releaseOnErr()
			return 0, fmt.Errorf("invalid yuv buffer size: %d", s)
		}

		ySize := int(C.tj3YUVPlaneSize(0, C.int(width), 0, C.int(height), subsampling))
		cbSize := int(C.tj3YUVPlaneSize(1, C.int(width), 0, C.int(height), subsampling))
		crSize := int(C.tj3YUVPlaneSize(2, C.int(width), 0, C.int(height), subsampling))
		yStride := int(C.tj3YUVPlaneWidth(0, C.int(width), subsampling))
		cStride := int(C.tj3YUVPlaneWidth(1, C.int(width), subsampling))
		if ySize <= 0 || cbSize <= 0 || crSize <= 0 || uint64(ySize)+uint64(cbSize)+uint64(crSize) > s {
			releaseOnErr()
			return 0, errors.New("invalid yuv plane sizes")
		}

		b.Grow(int(s))
		buf := b.Bytes()[:int(s)]

		if C.tj3DecompressToYUV8(d.ctx, (*C.uchar)(&p.Buffer[0]), C.size_t(len(p.Buffer)), (*C.uchar)(&buf[0]), 1) != 0 {
			msg := C.GoString(C.tj3GetErrorStr(d.ctx))
			d.reset()
			releaseOnErr()
			return 0, fmt.Errorf("jpeg yuv decode failed: %s", msg)
		}

		p.ImageBuffer = b
		p.Image = &image.YCbCr{
			Rect:           rectangle,
			YStride:        yStride,
			CStride:        cStride,
			Y:              buf[:ySize],
			Cb:             buf[ySize : ySize+cbSize],
			Cr:             buf[ySize+cbSize : ySize+cbSize+crSize],
			SubsampleRatio: ratio,
		}
		return int64(s), nil
	case C.TJCS_RGB:
		s := uint64(width) * uint64(height) * 3
		if s == 0 || s > maxDecodedFrameBytes {
			releaseOnErr()
			return 0, fmt.Errorf("invalid rgb buffer size: %d", s)
		}

		b.Grow(int(s))
		buf := b.Bytes()[:int(s)]

		if C.tj3Decompress8(d.ctx, (*C.uchar)(&p.Buffer[0]), C.size_t(len(p.Buffer)), (*C.uchar)(&buf[0]), 0, C.TJPF_RGB) != 0 {
			msg := C.GoString(C.tj3GetErrorStr(d.ctx))
			d.reset()
			releaseOnErr()
			return 0, fmt.Errorf("jpeg rgb decode failed: %s", msg)
		}

		p.ImageBuffer = b
		p.Image = &image.RGBA{
			Rect:   rectangle,
			Stride: width * 3,
			Pix:    buf,
		}
		return int64(s), nil
	default:
		releaseOnErr()
		return 0, errors.New("invalid colorspace")
	}
}

func (p *Packet) ToJPEG(pool *Pool) {
	enc := newTJEncoder()
	defer enc.Close()

	outPool := NewPool(1)
	pkt, err := enc.Encode(p, outPool)
	if err != nil {
		panic(err)
	}
	p.Image = nil
	p.Buffer = make([]byte, len(pkt.data))
	copy(p.Buffer, pkt.data)
	pkt.release()
}

func (p *Packet) FromJPEG(pool *Pool) {
	d := newTJDecoder()
	defer d.Close()

	decodedBytes, err := d.Decode(p, pool)
	if err != nil {
		panic(err)
	}
	p.decodedBytes = decodedBytes
}

// StageNV12 copies packed NV12 Y and UV planes into p.ImageBuffer without UV deinterleaving
// so encode workers can convert and compress off the caller thread.
// Odd dimensions are edge-padded to 2-pixel alignment to satisfy TurboJPEG 4:2:0 plane requirements.
func (p *Packet) StageNV12(w, h int, srcY []byte, stride0 int, srcUV []byte, stride1 int) {
	if p == nil || p.ImageBuffer == nil || w <= 0 || h <= 0 || w > maxJPEGDimension || h > maxJPEGDimension || stride0 < w {
		return
	}
	cw := (w + 1) / 2
	ch := (h + 1) / 2
	pw := cw * 2
	ph := ch * 2
	if stride1 < pw || len(srcY) < stride0*(h-1)+w || len(srcUV) < stride1*(ch-1)+pw {
		return
	}
	ySize := pw * ph
	uvSize := pw * ch
	total := ySize + uvSize

	p.ImageBuffer.Reset()
	p.ImageBuffer.Grow(total)
	buf := p.ImageBuffer.Bytes()[:total]
	dstY := buf[:ySize]
	dstUV := buf[ySize:total]

	if stride0 == w && pw == w {
		copy(dstY, srcY[:w*h])
	} else {
		for y := 0; y < h; y++ {
			dstRow := dstY[y*pw : y*pw+w]
			copy(dstRow, srcY[y*stride0:y*stride0+w])
			if pw > w {
				dstY[y*pw+w] = dstRow[w-1]
			}
		}
	}
	if ph > h {
		copy(dstY[h*pw:ph*pw], dstY[(h-1)*pw:h*pw])
	}
	if stride1 == pw {
		copy(dstUV, srcUV[:uvSize])
	} else {
		for y := 0; y < ch; y++ {
			copy(dstUV[y*pw:(y+1)*pw], srcUV[y*stride1:y*stride1+pw])
		}
	}

	p.Image = nil
	p.nv12 = nv12Frame{
		width:  w,
		height: h,
		y:      dstY,
		uv:     dstUV,
	}
}

func (p *Packet) ToImageNV12(w, h int, srcY []byte, stride0 int, srcUV []byte, stride1 int) {
	if p == nil || p.ImageBuffer == nil || w <= 0 || h <= 0 || w > maxJPEGDimension || h > maxJPEGDimension || stride0 < w {
		return
	}
	cw := (w + 1) / 2
	ch := (h + 1) / 2
	if stride1 < cw*2 || len(srcY) < stride0*(h-1)+w || len(srcUV) < stride1*(ch-1)+cw*2 {
		return
	}
	ySize := w * h
	cSize := cw * ch
	total := ySize + 2*cSize

	p.ImageBuffer.Reset()
	p.ImageBuffer.Grow(total)
	buf := p.ImageBuffer.Bytes()[:total]
	Y := buf[:ySize]
	Cb := buf[ySize : ySize+cSize]
	Cr := buf[ySize+cSize : total]

	if stride0 == w {
		copy(Y, srcY[:ySize])
	} else {
		for y := 0; y < h; y++ {
			copy(Y[y*w:(y+1)*w], srcY[y*stride0:y*stride0+w])
		}
	}

	C.nv12_to_i420_uv((*C.uint8_t)(&srcUV[0]), C.int(stride1), (*C.uint8_t)(&Cb[0]), (*C.uint8_t)(&Cr[0]), C.int(cw), C.int(ch))

	p.nv12 = nv12Frame{}
	p.Image = &image.YCbCr{
		Rect:           image.Rect(0, 0, w, h),
		YStride:        w,
		CStride:        cw,
		Y:              Y,
		Cb:             Cb,
		Cr:             Cr,
		SubsampleRatio: image.YCbCrSubsampleRatio420,
	}
}

func (p *Packet) ToImage(w C.uint32_t, h C.uint32_t, format C.enum_video_format, data [C.MAX_AV_PLANES]*C.uint8_t) {
	width := int(w)
	height := int(h)

	rectangle := image.Rectangle{
		Max: image.Point{
			X: width,
			Y: height,
		},
	}

	switch format {
	case C.VIDEO_FORMAT_NV12:
		if data[0] == nil || data[1] == nil {
			return
		}
		cw := (width + 1) / 2
		ch := (height + 1) / 2
		p.ToImageNV12(
			width, height,
			unsafe.Slice((*byte)(data[0]), width*height), width,
			unsafe.Slice((*byte)(data[1]), cw*2*ch), cw*2,
		)
	case C.VIDEO_FORMAT_I420:
		p.ImageBuffer.Write(unsafe.Slice((*byte)(data[0]), width*height))
		p.ImageBuffer.Write(unsafe.Slice((*byte)(data[1]), width*height/4))
		p.ImageBuffer.Write(unsafe.Slice((*byte)(data[2]), width*height/4))

		p.Image = &image.YCbCr{
			Rect:           rectangle,
			YStride:        width,
			CStride:        width / 2,
			Y:              p.ImageBuffer.Bytes()[:width*height],
			Cb:             p.ImageBuffer.Bytes()[width*height : width*height+width*height/4],
			Cr:             p.ImageBuffer.Bytes()[width*height+width*height/4 : width*height+width*height/2],
			SubsampleRatio: image.YCbCrSubsampleRatio420,
		}
	case C.VIDEO_FORMAT_I422:
		p.ImageBuffer.Write(unsafe.Slice((*byte)(data[0]), width*height))
		p.ImageBuffer.Write(unsafe.Slice((*byte)(data[1]), width*height/2))
		p.ImageBuffer.Write(unsafe.Slice((*byte)(data[2]), width*height/2))

		p.Image = &image.YCbCr{
			Rect:           rectangle,
			YStride:        width,
			CStride:        width / 2,
			Y:              p.ImageBuffer.Bytes()[:width*height],
			Cb:             p.ImageBuffer.Bytes()[width*height : width*height+width*height/2],
			Cr:             p.ImageBuffer.Bytes()[width*height+width*height/2:],
			SubsampleRatio: image.YCbCrSubsampleRatio422,
		}
	case C.VIDEO_FORMAT_YVYU:
		p.ImageBuffer.Grow(width * height * 2)

		Y := p.ImageBuffer.Bytes()[:width*height]
		Cb := p.ImageBuffer.Bytes()[width*height : width*height+width*height/2]
		Cr := p.ImageBuffer.Bytes()[width*height+width*height/2 : width*height*2]

		tmp := unsafe.Slice((*byte)(data[0]), width*height*2)

		for i := 0; i < width*height; i++ {
			Y[i] = tmp[i*2]
		}
		for i := 0; i < width*height/2; i++ {
			Cb[i] = tmp[4*i+3]
			Cr[i] = tmp[4*i+1]
		}

		p.Image = &image.YCbCr{
			Rect:           rectangle,
			YStride:        width,
			CStride:        width / 2,
			Y:              Y,
			Cb:             Cb,
			Cr:             Cr,
			SubsampleRatio: image.YCbCrSubsampleRatio422,
		}
	case C.VIDEO_FORMAT_YUY2:
		p.ImageBuffer.Grow(width * height * 2)

		Y := p.ImageBuffer.Bytes()[:width*height]
		Cb := p.ImageBuffer.Bytes()[width*height : width*height+width*height/2]
		Cr := p.ImageBuffer.Bytes()[width*height+width*height/2 : width*height*2]

		tmp := unsafe.Slice((*byte)(data[0]), width*height*2)

		for i := 0; i < width*height; i++ {
			Y[i] = tmp[i*2]
		}
		for i := 0; i < width*height/2; i++ {
			Cb[i] = tmp[4*i+1]
			Cr[i] = tmp[4*i+3]
		}

		p.Image = &image.YCbCr{
			Rect:           rectangle,
			YStride:        width,
			CStride:        width / 2,
			Y:              Y,
			Cb:             Cb,
			Cr:             Cr,
			SubsampleRatio: image.YCbCrSubsampleRatio422,
		}
	case C.VIDEO_FORMAT_UYVY:
		p.ImageBuffer.Grow(width * height * 2)

		Y := p.ImageBuffer.Bytes()[:width*height]
		Cb := p.ImageBuffer.Bytes()[width*height : width*height+width*height/2]
		Cr := p.ImageBuffer.Bytes()[width*height+width*height/2 : width*height*2]

		tmp := unsafe.Slice((*byte)(data[0]), width*height*2)

		for i := 0; i < width*height; i++ {
			Y[i] = tmp[i*2+1]
		}
		for i := 0; i < width*height/2; i++ {
			Cb[i] = tmp[4*i+0]
			Cr[i] = tmp[4*i+2]
		}

		p.Image = &image.YCbCr{
			Rect:           rectangle,
			YStride:        width,
			CStride:        width / 2,
			Y:              Y,
			Cb:             Cb,
			Cr:             Cr,
			SubsampleRatio: image.YCbCrSubsampleRatio422,
		}
	case C.VIDEO_FORMAT_I444:
		p.ImageBuffer.Write(unsafe.Slice((*byte)(data[0]), width*height))
		p.ImageBuffer.Write(unsafe.Slice((*byte)(data[1]), width*height))
		p.ImageBuffer.Write(unsafe.Slice((*byte)(data[2]), width*height))

		p.Image = &image.YCbCr{
			Rect:           rectangle,
			YStride:        width,
			CStride:        width,
			Y:              p.ImageBuffer.Bytes()[:width*height],
			Cb:             p.ImageBuffer.Bytes()[width*height : width*height*2],
			Cr:             p.ImageBuffer.Bytes()[width*height*2 : width*height*3],
			SubsampleRatio: image.YCbCrSubsampleRatio444,
		}
	case C.VIDEO_FORMAT_BGRX:
		p.ImageBuffer.Grow(width * height * 4)

		Pix := p.ImageBuffer.Bytes()[:width*height*4]

		tmp := unsafe.Slice((*byte)(data[0]), width*height*4)

		for i := 0; i < len(tmp); i += 4 {
			Pix[i+0] = tmp[i+2]
			Pix[i+1] = tmp[i+1]
			Pix[i+2] = tmp[i+0]
		}

		p.Image = &image.RGBA{
			Rect:   rectangle,
			Stride: width * 4,
			Pix:    Pix,
		}

	case C.VIDEO_FORMAT_BGRA:
		p.ImageBuffer.Grow(width * height * 4)

		Pix := p.ImageBuffer.Bytes()[:width*height*4]

		tmp := unsafe.Slice((*byte)(data[0]), width*height*4)

		for i := 0; i < len(tmp); i += 4 {
			Pix[i+0] = tmp[i+2]
			Pix[i+1] = tmp[i+1]
			Pix[i+2] = tmp[i+0]
			Pix[i+3] = tmp[i+3]
		}

		p.Image = &image.RGBA{
			Rect:   rectangle,
			Stride: width * 4,
			Pix:    Pix,
		}
	case C.VIDEO_FORMAT_BGR3:
		p.ImageBuffer.Grow(width * height * 4)

		Pix := p.ImageBuffer.Bytes()[:width*height*4]

		tmp := unsafe.Slice((*byte)(data[0]), width*height*4)

		for i := 0; i < len(tmp); i += 4 {
			Pix[i+0] = tmp[i+2]
			Pix[i+1] = tmp[i+1]
			Pix[i+2] = tmp[i+0]
		}

		p.Image = &image.RGBA{
			Rect:   rectangle,
			Stride: width * 4,
			Pix:    Pix,
		}
	case C.VIDEO_FORMAT_RGBA:
		p.ImageBuffer.Write(unsafe.Slice((*byte)(data[0]), width*height*4))

		p.Image = &image.RGBA{
			Rect:   rectangle,
			Stride: width * 4,
			Pix:    p.ImageBuffer.Bytes(),
		}
	default:
		panic(errors.New("invalid video format"))
	}

	return
}

func (p *Packet) prepareWAVE(info *C.struct_audio_output_info, frames C.uint32_t) (bytesPerSample int, totalLen int) {
	var format C.enum_video_format

	switch info.format {
	case C.AUDIO_FORMAT_U8BIT:
		fallthrough
	case C.AUDIO_FORMAT_U8BIT_PLANAR:
		bytesPerSample = 1
		format = C.AUDIO_FORMAT_U8BIT
	case C.AUDIO_FORMAT_16BIT:
		fallthrough
	case C.AUDIO_FORMAT_16BIT_PLANAR:
		bytesPerSample = 2
		format = C.AUDIO_FORMAT_16BIT
	case C.AUDIO_FORMAT_32BIT:
		fallthrough
	case C.AUDIO_FORMAT_32BIT_PLANAR:
		bytesPerSample = 4
		format = C.AUDIO_FORMAT_32BIT
	case C.AUDIO_FORMAT_FLOAT:
		fallthrough
	case C.AUDIO_FORMAT_FLOAT_PLANAR:
		bytesPerSample = 4
		format = C.AUDIO_FORMAT_FLOAT
	}

	p.Header = Header{
		Type:      [4]byte{'W', 'A', 'V', 'E'},
		Timestamp: p.Header.Timestamp,
		Size:      int32(bytesPerSample * int(info.speakers) * int(frames)),
	}

	p.WaveHeader = WaveHeader{
		Format:     int32(format),
		SampleRate: int32(info.samples_per_sec),
		Speakers:   int32(info.speakers),
		Frames:     int32(frames),
	}

	return bytesPerSample, waveWireHeaderBytes + int(p.Header.Size)
}

func (p *Packet) writeWAVEInto(dst []byte, info *C.struct_audio_output_info, frames C.uint32_t, bytesPerSample int, data [C.MAX_AUDIO_CHANNELS]*C.uint8_t) {
	copy(dst[0:4], []byte{'W', 'A', 'V', 'E'})
	binary.LittleEndian.PutUint64(dst[4:12], p.Header.Timestamp)
	binary.LittleEndian.PutUint32(dst[12:16], uint32(p.Header.Size))
	binary.LittleEndian.PutUint32(dst[16:20], uint32(p.WaveHeader.Format))
	binary.LittleEndian.PutUint32(dst[20:24], uint32(p.WaveHeader.SampleRate))
	binary.LittleEndian.PutUint32(dst[24:28], uint32(p.WaveHeader.Speakers))
	binary.LittleEndian.PutUint32(dst[28:32], uint32(p.WaveHeader.Frames))

	wave := dst[waveWireHeaderBytes:]

	switch info.format {
	case C.AUDIO_FORMAT_32BIT_PLANAR:
		fallthrough
	case C.AUDIO_FORMAT_FLOAT_PLANAR:
		var tmp [C.MAX_AUDIO_CHANNELS][]byte

		for i := 0; i < int(info.speakers); i++ {
			tmp[i] = unsafe.Slice((*byte)(data[i]), int(frames)*bytesPerSample)
		}

		for i := 0; i < int(frames); i++ {
			for j := 0; j < int(info.speakers); j++ {
				wave[i*int(info.speakers)*4+j*4+0] = tmp[j][i*4+0]
				wave[i*int(info.speakers)*4+j*4+1] = tmp[j][i*4+1]
				wave[i*int(info.speakers)*4+j*4+2] = tmp[j][i*4+2]
				wave[i*int(info.speakers)*4+j*4+3] = tmp[j][i*4+3]
			}
		}
	case C.AUDIO_FORMAT_16BIT_PLANAR:
		var tmp [C.MAX_AUDIO_CHANNELS][]byte

		for i := 0; i < int(info.speakers); i++ {
			tmp[i] = unsafe.Slice((*byte)(data[i]), int(frames)*bytesPerSample)
		}

		for i := 0; i < int(frames); i++ {
			for j := 0; j < int(info.speakers); j++ {
				wave[i*int(info.speakers)*2+j*2+0] = tmp[j][i*2+0]
				wave[i*int(info.speakers)*2+j*2+1] = tmp[j][i*2+1]
			}
		}
	case C.AUDIO_FORMAT_U8BIT_PLANAR:
		var tmp [C.MAX_AUDIO_CHANNELS][]byte

		for i := 0; i < int(info.speakers); i++ {
			tmp[i] = unsafe.Slice((*byte)(data[i]), int(frames)*bytesPerSample)
		}

		for i := 0; i < int(frames); i++ {
			for j := 0; j < int(info.speakers); j++ {
				wave[i*int(info.speakers)+j] = tmp[j][i]
			}
		}
	default:
		copy(wave, unsafe.Slice((*byte)(data[0]), len(wave)))
	}
}

func (p *Packet) ToWAVE(info *C.struct_audio_output_info, frames C.uint32_t, data [C.MAX_AUDIO_CHANNELS]*C.uint8_t) {
	bps, totalLen := p.prepareWAVE(info, frames)
	p.Buffer = make([]byte, totalLen)
	p.writeWAVEInto(p.Buffer, info, frames, bps, data)
}

func (p *Packet) ToWAVEPooled(info *C.struct_audio_output_info, frames C.uint32_t, data [C.MAX_AUDIO_CHANNELS]*C.uint8_t, pool *Pool) *sendPacket {
	bps, totalLen := p.prepareWAVE(info, frames)
	buf := pool.Get().(*bytes.Buffer)
	buf.Reset()
	buf.Grow(totalLen)
	dst := buf.Bytes()[:totalLen]
	p.writeWAVEInto(dst, info, frames, bps, data)
	return newPooledSendPacket(buf, totalLen, true, pool)
}
