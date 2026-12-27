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

#include <stddef.h>
#include <stdint.h>
#include <obs-module.h>
#include <jconfig.h>
#include <turbojpeg.h>

#define STRINGIFY(x) #x
#define TOSTRING(x) STRINGIFY(x)

void blog_string(const int log_level, const char* string) {
    blog(log_level, "[obs-teleport] %s", string);
}

const char* jpeg_version() {
    return TOSTRING(LIBJPEG_TURBO_VERSION);
}

void set_modified_callback2(obs_property_t* prop, obs_property_modified2_t callback, uintptr_t priv) {
    obs_property_set_modified_callback2(prop, callback, (void*)priv);
}

tjhandle tj3_init(int initType) {
	return tj3Init(initType);
}

void nv12_to_i420_uv(const uint8_t *restrict src, int src_stride,
                     uint8_t *restrict dst_cb, uint8_t *restrict dst_cr,
                     int chroma_width, int chroma_height) {
    for (int y = 0; y < chroma_height; y++) {
        const uint8_t *row = src + (size_t)y * (size_t)src_stride;
        uint8_t *cb = dst_cb + (size_t)y * (size_t)chroma_width;
        uint8_t *cr = dst_cr + (size_t)y * (size_t)chroma_width;
        for (int x = 0; x < chroma_width; x++) {
            cb[x] = row[2 * x + 0];
            cr[x] = row[2 * x + 1];
        }
    }
}

int tj3_compress_from_yuv_planes(tjhandle handle,
                                 const uint8_t *y, int y_stride,
                                 const uint8_t *cb, int cb_stride,
                                 const uint8_t *cr, int cr_stride,
                                 int width, int height,
                                 unsigned char **jpegBuf, size_t *jpegSize) {
    const unsigned char *planes[3] = { y, cb, cr };
    int strides[3] = { y_stride, cb_stride, cr_stride };
    return tj3CompressFromYUVPlanes8(handle, planes, width, strides, height, jpegBuf, jpegSize);
}
