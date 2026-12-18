package raster

import (
	"bytes"
	"context"
	"encoding/binary"
	"image/gif"
	"image/jpeg"
	"image/png"

	webpencode "github.com/SeriousBug/webp-go-pure"
	"github.com/db3ai/framework-go/media"
	"github.com/gen2brain/gav1d/avif"
)

const maxAnimationFrames = 1000

// Reconstruct validates and re-encodes a complete raster in its original format.
// The resulting image contains only newly encoded pixels and animation timing.
func Reconstruct(ctx context.Context, data []byte, mimeType string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if mimeType == "image/gif" {
		return reconstructGIF(data)
	}
	if mimeType == "image/webp" {
		features, err := webpencode.Features(data)
		if err != nil {
			return nil, media.ErrImageFormat
		}
		if features.HasAnimation {
			return reconstructWebPAnimation(ctx, data)
		}
	}
	pixels, err := decodeRaster(data, mimeType, maxCanonicalPixels, true)
	if err != nil {
		return nil, err
	}
	var output canonicalBuffer
	switch mimeType {
	case "image/avif":
		err = avif.Encode(&output, pixels, avif.EncodeOptions{Quality: 65, Speed: 8, Threads: 1})
	case "image/jpeg":
		err = jpeg.Encode(&output, pixels, &jpeg.Options{Quality: 90})
	case "image/png":
		err = png.Encode(&output, pixels)
	case "image/webp":
		return encodeWebP(pixels, 90)
	default:
		return nil, media.ErrImageFormat
	}
	if err != nil {
		return nil, media.ErrImageFormat
	}
	return output.Bytes(), ctx.Err()
}

type canonicalBuffer struct{ bytes.Buffer }

// Write enforces the output allowance even when the codec writes in chunks.
func (buffer *canonicalBuffer) Write(data []byte) (int, error) {
	if len(data) > media.MaxImageVariantBytes-buffer.Len() {
		return 0, media.ErrImageFormat
	}
	return buffer.Buffer.Write(data)
}

// reconstructGIF checks the complete frame budget before asking the standard library to allocate frames.
func reconstructGIF(data []byte) ([]byte, error) {
	if !withinGIFBudget(data) {
		return nil, media.ErrImageFormat
	}
	animation, err := gif.DecodeAll(bytes.NewReader(data))
	if err != nil {
		return nil, media.ErrImageFormat
	}
	var output canonicalBuffer
	if err := gif.EncodeAll(&output, animation); err != nil {
		return nil, media.ErrImageFormat
	}
	return output.Bytes(), nil
}

// withinGIFBudget scans the logical screen and bounded block lengths before full decoding.
func withinGIFBudget(data []byte) bool {
	if len(data) < 13 || string(data[:6]) != "GIF87a" && string(data[:6]) != "GIF89a" {
		return false
	}
	width, height := int(binary.LittleEndian.Uint16(data[6:8])), int(binary.LittleEndian.Uint16(data[8:10]))
	canvas := int64(width) * int64(height)
	if canvas == 0 || canvas > maxCanonicalPixels {
		return false
	}
	index := 13 + gifPaletteBytes(data[10])
	frames := 0
	for index < len(data) {
		switch data[index] {
		case 0x3b:
			return frames > 0
		case 0x21:
			index += 2 // extension label followed by size-prefixed sub-blocks
		case 0x2c:
			if len(data)-index < 10 {
				return false
			}
			x := int(binary.LittleEndian.Uint16(data[index+1:]))
			y := int(binary.LittleEndian.Uint16(data[index+3:]))
			w := int(binary.LittleEndian.Uint16(data[index+5:]))
			h := int(binary.LittleEndian.Uint16(data[index+7:]))
			frames++
			if w == 0 || h == 0 || x+w > width || y+h > height ||
				frames > maxAnimationFrames || int64(frames)*canvas > maxCanonicalPixels {
				return false
			}
			index += 11 + gifPaletteBytes(data[index+9]) // descriptor, palette, then LZW byte
		default:
			return false
		}
		index = gifSubBlocksEnd(data, index)
		if index < 0 {
			return false
		}
	}
	return false
}

// gifPaletteBytes decodes the optional palette length from its packed field.
func gifPaletteBytes(flags byte) int {
	if flags&0x80 == 0 {
		return 0
	}
	return 3 * (2 << (flags & 7))
}

// gifSubBlocksEnd returns the byte after a bounded sequence's terminator.
func gifSubBlocksEnd(data []byte, index int) int {
	for index < len(data) {
		size := int(data[index])
		index++
		if size == 0 {
			return index
		}
		index += size
	}
	return -1
}
