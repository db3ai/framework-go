package raster

import (
	"bytes"
	"encoding/binary"
)

// imageOrientation reads only the first EXIF orientation tag in a validated image.
func imageOrientation(data []byte, mimeType string) uint16 {
	switch mimeType {
	case "image/jpeg":
		return tiffOrientation(jpegExif(data))
	case "image/png":
		return tiffOrientation(chunkExif(data[8:], "eXIf", true))
	case "image/webp":
		return tiffOrientation(chunkExif(data[12:], "EXIF", false))
	default:
		return 1
	}
}

// jpegExif scans bounded JPEG header segments without entering compressed scan data.
func jpegExif(data []byte) []byte {
	for index := 2; index+4 <= len(data) && data[index] == 0xff; {
		marker := data[index+1]
		if marker == 0xff {
			index++
			continue
		}
		if marker == 0xda || marker == 0xd9 {
			break
		}
		size := int(binary.BigEndian.Uint16(data[index+2:]))
		if size < 2 || size > len(data)-index-2 {
			break
		}
		start, end := index+4, index+2+size
		if marker == 0xe1 && bytes.HasPrefix(data[start:end], []byte("Exif\x00\x00")) {
			return data[start:end]
		}
		index = end
	}
	return nil
}

// chunkExif selects the metadata chunk without allocating or following an unchecked offset.
func chunkExif(data []byte, name string, png bool) []byte {
	for len(data) >= 8 {
		var size uint32
		var kind []byte
		if png {
			size, kind = binary.BigEndian.Uint32(data), data[4:8]
		} else {
			size, kind = binary.LittleEndian.Uint32(data[4:]), data[:4]
		}
		if uint64(size) > uint64(len(data)-8) {
			break
		}
		end := 8 + int(size)
		if string(kind) == name {
			return data[8:end]
		}
		padding := int(size % 2)
		if png {
			padding = 4
		}
		if padding > len(data)-end {
			break
		}
		data = data[end+padding:]
	}
	return nil
}

// tiffOrientation finds a correctly sized orientation entry in the first TIFF directory.
func tiffOrientation(data []byte) uint16 {
	data = bytes.TrimPrefix(data, []byte("Exif\x00\x00"))
	if len(data) < 8 {
		return 1
	}
	var order binary.ByteOrder
	switch string(data[:2]) {
	case "II":
		order = binary.LittleEndian
	case "MM":
		order = binary.BigEndian
	default:
		return 1
	}
	offset := uint64(order.Uint32(data[4:]))
	if order.Uint16(data[2:]) != 42 || offset < 8 || offset > uint64(len(data)-2) {
		return 1
	}
	directory := data[offset:]
	count := int(order.Uint16(directory))
	entries := directory[2:]
	for index := 0; index < count && index < len(entries)/12; index++ {
		entry := entries[index*12 : (index+1)*12]
		if order.Uint16(entry) == 0x0112 && order.Uint16(entry[2:]) == 3 && order.Uint32(entry[4:]) == 1 {
			value := order.Uint16(entry[8:])
			if value >= 1 && value <= 8 {
				return value
			}
		}
	}
	return 1
}
