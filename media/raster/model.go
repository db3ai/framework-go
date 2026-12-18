// Package raster prepares bounded model input from managed image bytes.
package raster

import (
	"bytes"
	"errors"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"

	"golang.org/x/image/draw"
	"golang.org/x/image/webp"
)

const maxSourcePixels = 16 * 1024 * 1024
const maxOutputBytes = 8 << 20
const modelWidth = 1600

// ForModel decodes one bounded raster, scales it and encodes only its pixels.
// A GIF contributes its first frame. Private metadata remains in the source file.
func ForModel(input io.Reader, mimeType string, inputLimit int64) ([]byte, string, error) {
	data, err := io.ReadAll(io.LimitReader(input, inputLimit+1))
	if err != nil || len(data) == 0 || int64(len(data)) > inputLimit {
		return nil, "", errors.New("managed image bytes are unavailable or too large")
	}
	var config func(io.Reader) (image.Config, error)
	var decode func(io.Reader) (image.Image, error)
	switch mimeType {
	case "image/png":
		config, decode = png.DecodeConfig, png.Decode
	case "image/jpeg":
		config, decode = jpeg.DecodeConfig, jpeg.Decode
	case "image/gif":
		config, decode = gif.DecodeConfig, gif.Decode
	case "image/webp":
		config, decode = webp.DecodeConfig, webp.Decode
	default:
		return nil, "", errors.New("managed image format is unsupported")
	}
	dimensions, err := config(bytes.NewReader(data))
	if err != nil || dimensions.Width < 1 || dimensions.Height < 1 || dimensions.Width > maxSourcePixels/dimensions.Height {
		return nil, "", errors.New("managed image dimensions are invalid or too large")
	}
	pixels, err := decode(bytes.NewReader(data))
	if err != nil {
		return nil, "", errors.New("managed image could not be decoded")
	}
	if pixels.Bounds().Dx() > modelWidth {
		bounds := pixels.Bounds()
		height := max(1, bounds.Dy()*modelWidth/bounds.Dx())
		scaled := image.NewNRGBA(image.Rect(0, 0, modelWidth, height))
		draw.ApproxBiLinear.Scale(scaled, scaled.Bounds(), pixels, bounds, draw.Src, nil)
		pixels = scaled
	}
	var rendered imageBuffer
	if mimeType == "image/jpeg" {
		err = jpeg.Encode(&rendered, pixels, &jpeg.Options{Quality: 85})
	} else {
		mimeType = "image/png"
		encoder := png.Encoder{CompressionLevel: png.BestSpeed}
		err = encoder.Encode(&rendered, pixels)
	}
	if err != nil {
		return nil, "", errors.New("managed image variant exceeds its model limit")
	}
	return rendered.Bytes(), mimeType, nil
}

type imageBuffer struct{ bytes.Buffer }

// Write stops encoding before an exceptionally large decoded image can fill memory.
func (buffer *imageBuffer) Write(data []byte) (int, error) {
	if len(data) > maxOutputBytes-buffer.Len() {
		return 0, errors.New("model image variant exceeds the encoded size limit")
	}
	return buffer.Buffer.Write(data)
}
