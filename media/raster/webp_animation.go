package raster

import (
	"context"
	"encoding/binary"
	"image"

	webpencode "github.com/SeriousBug/webp-go-pure"
	"github.com/db3ai/framework-go/media"
)

// firstWebPFrame returns the original canvas headers and first frame in a bounded RIFF container.
func firstWebPFrame(source []byte) ([]byte, error) {
	var canvas, animation, frame []byte
	scanWebP(source, func(kind string, data []byte) bool {
		switch kind {
		case "VP8X":
			canvas = data
		case "ANIM":
			animation = data
		case "ANMF":
			frame = data
			return false
		}
		return true
	})
	if len(canvas) != 10 || len(animation) != 6 || len(frame) < 16 {
		return nil, media.ErrImageFormat
	}
	header := append([]byte(nil), canvas...)
	header[0] &= 0x12 // Retain animation and alpha flags. The preview omits metadata.
	preview := appendWebPChunk([]byte("RIFF\x00\x00\x00\x00WEBP"), "VP8X", header)
	preview = appendWebPChunk(preview, "ANIM", animation)
	preview = appendWebPChunk(preview, "ANMF", frame)
	binary.LittleEndian.PutUint32(preview[4:], uint32(len(preview)-8))
	return preview, nil
}

// decodeWebPAnimation validates the total frame budget before the decoder allocates canvases.
func decodeWebPAnimation(source []byte) (webpencode.Animation, error) {
	features, err := webpencode.Features(source)
	if err != nil || features.Width < 1 || features.Height < 1 {
		return webpencode.Animation{}, media.ErrImageFormat
	}
	canvas := int64(features.Width) * int64(features.Height)
	frames := 0
	valid := scanWebP(source, func(kind string, data []byte) bool {
		if kind == "ANMF" {
			frames++
			return len(data) >= 16 && frames <= maxAnimationFrames && int64(frames)*canvas <= maxCanonicalPixels
		}
		return true
	})
	if !valid || frames == 0 {
		return webpencode.Animation{}, media.ErrImageFormat
	}
	animation, err := webpencode.DecodeAnimation(source)
	if err != nil || len(animation.Frames) != frames {
		return webpencode.Animation{}, media.ErrImageFormat
	}
	return animation, nil
}

// reconstructWebPAnimation decodes every bounded frame and writes a clean WebP container.
func reconstructWebPAnimation(ctx context.Context, source []byte) ([]byte, error) {
	animation, err := decodeWebPAnimation(source)
	if err != nil {
		return nil, media.ErrImageFormat
	}
	width, height := animation.Width, animation.Height
	orientation := imageOrientation(source, "image/webp")
	outWidth, outHeight := width, height
	if orientation >= 5 {
		outWidth, outHeight = height, width
	}
	output := append([]byte("RIFF\x00\x00\x00\x00WEBP"), []byte("VP8X\x0a\x00\x00\x00")...)
	header := make([]byte, 10)
	header[0] = 0x02 // animation flag
	put24(header[4:], outWidth-1)
	put24(header[7:], outHeight-1)
	output = append(output, header...)
	global := make([]byte, 6)
	binary.LittleEndian.PutUint32(global, animation.BackgroundColor)
	binary.LittleEndian.PutUint16(global[4:], animation.LoopCount)
	output = appendWebPChunk(output, "ANIM", global)
	for _, frame := range animation.Frames {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var pixels image.Image = &image.NRGBA{
			Pix: frame.RGBA, Stride: width * 4, Rect: image.Rect(0, 0, width, height),
		}
		if orientation > 1 {
			pixels = orientPixels(pixels, orientation)
		}
		still, err := encodeWebP(pixels, 90)
		if err != nil {
			return nil, err
		}
		payload := make([]byte, 16, len(still)+16)
		put24(payload[6:], outWidth-1)
		put24(payload[9:], outHeight-1)
		put24(payload[12:], frame.Duration)
		payload[15] = 2 // complete composited canvas replaces the previous frame
		if !scanWebP(still, func(kind string, bytes []byte) bool {
			switch kind {
			case "ALPH":
				output[20] |= 0x10
				payload = appendWebPChunk(payload, kind, bytes)
			case "VP8 ", "VP8L":
				payload = appendWebPChunk(payload, kind, bytes)
			}
			return true
		}) {
			return nil, media.ErrImageFormat
		}
		if len(payload) <= 16 || len(payload)+9 > media.MaxImageVariantBytes-len(output) {
			return nil, media.ErrImageFormat
		}
		output = appendWebPChunk(output, "ANMF", payload)
	}
	binary.LittleEndian.PutUint32(output[4:], uint32(len(output)-8))
	return output, ctx.Err()
}

// scanWebP walks only complete chunks inside the declared RIFF container.
func scanWebP(source []byte, visit func(string, []byte) bool) bool {
	if len(source) < 12 || string(source[:4]) != "RIFF" || string(source[8:12]) != "WEBP" {
		return false
	}
	end := uint64(binary.LittleEndian.Uint32(source[4:])) + 8
	if end < 12 || end > uint64(len(source)) {
		return false
	}
	source = source[12:end]
	for len(source) >= 8 {
		size := uint64(binary.LittleEndian.Uint32(source[4:]))
		padded := size + size%2
		if padded > uint64(len(source)-8) || !visit(string(source[:4]), source[8:8+size]) {
			return false
		}
		source = source[8+padded:]
	}
	return len(source) == 0
}

// appendWebPChunk writes a RIFF chunk and its even-byte padding.
func appendWebPChunk(output []byte, kind string, data []byte) []byte {
	output = append(output, kind...)
	output = binary.LittleEndian.AppendUint32(output, uint32(len(data)))
	output = append(output, data...)
	if len(data)%2 != 0 {
		output = append(output, 0)
	}
	return output
}

// put24 writes a little-endian 24-bit WebP canvas value.
func put24(output []byte, value int) {
	output[0], output[1], output[2] = byte(value), byte(value>>8), byte(value>>16)
}
