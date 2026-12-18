package raster

import (
	"bytes"
	"context"
	"image"
	"strings"

	webpencode "github.com/SeriousBug/webp-go-pure"
	"github.com/db3ai/framework-go/media"
	"github.com/gen2brain/gav1d/avif"
	"golang.org/x/image/draw"
)

// Variant decodes a bounded raster and encodes upright, metadata-free WebP at quality 82.
func Variant(ctx context.Context, data []byte, mimeType string, width int) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	source, err := decodeRaster(data, mimeType, maxCanonicalPixels, true)
	if err != nil {
		return nil, err
	}
	bounds := source.Bounds()
	if width > 0 && width < bounds.Dx() {
		height := max(1, (bounds.Dy()*width+bounds.Dx()/2)/bounds.Dx())
		source = resizeRaster(source, image.Pt(width, height))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result, err := encodeWebP(source, 82)
	if err != nil {
		return nil, err
	}
	return result, ctx.Err()
}

// FitWebP renders the first frame within a square without enlarging or rotating the source.
// It returns the dimensions of the encoded preview.
func FitWebP(ctx context.Context, data []byte, mimeType string, side int) ([]byte, image.Point, error) {
	if err := ctx.Err(); err != nil {
		return nil, image.Point{}, err
	}
	if side < 1 {
		return nil, image.Point{}, media.ErrImageFormat
	}
	if mimeType == "image/webp" {
		features, err := webpencode.Features(data)
		if err != nil {
			return nil, image.Point{}, media.ErrImageFormat
		}
		if features.HasAnimation {
			data, err = firstWebPFrame(data)
			if err != nil {
				return nil, image.Point{}, err
			}
		}
	}
	source, err := decodeRaster(data, mimeType, maxCanonicalPixels, false)
	if err != nil {
		return nil, image.Point{}, err
	}
	size := source.Bounds().Size()
	if longest := max(size.X, size.Y); longest > side {
		size = image.Pt(max(1, (size.X*side+longest/2)/longest), max(1, (size.Y*side+longest/2)/longest))
		source = resizeRaster(source, size)
	}
	if err := ctx.Err(); err != nil {
		return nil, image.Point{}, err
	}
	result, err := encodeWebP(source, 82)
	if err != nil {
		return nil, image.Point{}, err
	}
	return result, size, ctx.Err()
}

// resizeRaster scales a validated image into the supplied display size.
func resizeRaster(source image.Image, size image.Point) image.Image {
	resized := image.NewNRGBA(image.Rectangle{Max: size})
	draw.CatmullRom.Scale(resized, resized.Bounds(), source, source.Bounds(), draw.Src, nil)
	return resized
}

const maxCanonicalPixels = 40_000_000

// decodeRaster checks format and dimensions before decoding and applies EXIF orientation when requested.
func decodeRaster(data []byte, mimeType string, pixelLimit int, upright bool) (image.Image, error) {
	if mimeType == "image/avif" {
		dimensions, err := avif.DecodeConfig(bytes.NewReader(data))
		if err != nil || dimensions.Width < 1 || dimensions.Height < 1 || dimensions.Width > pixelLimit/dimensions.Height {
			return nil, media.ErrImageFormat
		}
		pixels, err := avif.Decode(bytes.NewReader(data), avif.Options{AutoRotate: upright, FrameSizeLimit: pixelLimit})
		if err != nil {
			return nil, media.ErrImageFormat
		}
		return pixels, nil
	}
	if mimeType == "image/webp" {
		features, err := webpencode.Features(data)
		if err == nil && features.HasAnimation {
			animation, err := decodeWebPAnimation(data)
			if err != nil {
				return nil, err
			}
			var frame image.Image = &image.NRGBA{
				Pix: animation.Frames[0].RGBA, Stride: animation.Width * 4,
				Rect: image.Rect(0, 0, animation.Width, animation.Height),
			}
			if orientation := imageOrientation(data, mimeType); upright && orientation > 1 {
				frame = orientPixels(frame, orientation)
			}
			return frame, nil
		}
	}
	dimensions, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || format != strings.TrimPrefix(mimeType, "image/") ||
		dimensions.Width < 1 || dimensions.Height < 1 || dimensions.Width > pixelLimit/dimensions.Height {
		return nil, media.ErrImageFormat
	}
	source, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, media.ErrImageFormat
	}
	if !upright && mimeType == "image/gif" {
		canvas := image.Rect(0, 0, dimensions.Width, dimensions.Height)
		if source.Bounds() != canvas {
			first := image.NewNRGBA(canvas)
			draw.Draw(first, source.Bounds(), source, source.Bounds().Min, draw.Src)
			source = first
		}
	}
	if orientation := imageOrientation(data, mimeType); upright && orientation > 1 {
		source = orientPixels(source, orientation)
	}
	return source, nil
}

// encodeWebP writes a fresh still frame with straight alpha and no source metadata.
func encodeWebP(source image.Image, quality uint8) ([]byte, error) {
	bounds := source.Bounds()
	pixels, ok := source.(*image.NRGBA)
	if !ok || pixels.Stride != 4*bounds.Dx() || bounds.Min != (image.Point{}) {
		pixels = image.NewNRGBA(image.Rect(0, 0, bounds.Dx(), bounds.Dy()))
		draw.Draw(pixels, pixels.Bounds(), source, bounds.Min, draw.Src)
	}
	result, err := webpencode.EncodeLossy(&webpencode.Image{
		Width: bounds.Dx(), Height: bounds.Dy(), RGBA: pixels.Pix,
	}, &webpencode.LossyOptions{Quality: quality})
	if err != nil {
		return nil, media.ErrImageFormat
	}
	return result, nil
}

// orientPixels applies the EXIF transform before width and aspect-ratio calculations.
func orientPixels(source image.Image, orientation uint16) *image.NRGBA {
	bounds := source.Bounds()
	width, height := bounds.Dx(), bounds.Dy()
	outWidth, outHeight := width, height
	if orientation >= 5 {
		outWidth, outHeight = height, width
	}
	output := image.NewNRGBA(image.Rect(0, 0, outWidth, outHeight))
	for y := 0; y < outHeight; y++ {
		for x := 0; x < outWidth; x++ {
			sx, sy := x, y
			switch orientation {
			case 2:
				sx = width - 1 - x
			case 3:
				sx, sy = width-1-x, height-1-y
			case 4:
				sy = height - 1 - y
			case 5:
				sx, sy = y, x
			case 6:
				sx, sy = y, height-1-x
			case 7:
				sx, sy = width-1-y, height-1-x
			case 8:
				sx, sy = width-1-y, x
			}
			output.Set(x, y, source.At(bounds.Min.X+sx, bounds.Min.Y+sy))
		}
	}
	return output
}
