// Package cl100k counts ordinary text using the edition's pinned cl100k_base vocabulary.
package cl100k

import (
	_ "embed"
	"encoding/binary"
	"sort"
	"sync"
)

//go:embed data.bin
var data string

type characterRange struct {
	start rune
	end   rune
	kind  byte
}

type vocabulary struct {
	ranks  map[string]uint32
	ranges []characterRange
}

var tokenizer = sync.OnceValue(loadVocabulary)

// Count measures ordinary valid UTF-8 text. Special-token spellings remain literal text.
func Count(text string) int {
	if text == "" {
		return 0
	}
	state := tokenizer()
	total := 0
	for text != "" {
		end := state.pieceEnd(text)
		total += state.countPiece(text[:end])
		text = text[end:]
	}
	return total
}

// loadVocabulary maps byte slices in immutable embedded data to their original ranks.
func loadVocabulary() vocabulary {
	const header = 20
	if len(data) < header || data[:8] != "CL100K\x01\x00" {
		panic("invalid embedded cl100k vocabulary")
	}
	rankCount := int(binary.LittleEndian.Uint32([]byte(data[8:12])))
	rangeCount := int(binary.LittleEndian.Uint32([]byte(data[12:16])))
	regexLength := int(binary.LittleEndian.Uint32([]byte(data[16:20])))
	state := vocabulary{ranks: make(map[string]uint32, rankCount), ranges: make([]characterRange, 0, rangeCount)}
	position := header
	for rank := 0; rank < rankCount; rank++ {
		if position >= len(data) {
			panic("truncated embedded cl100k ranks")
		}
		size := int(data[position])
		position++
		if size == 0 || position+size > len(data) {
			panic("invalid embedded cl100k rank")
		}
		state.ranks[data[position:position+size]] = uint32(rank)
		position += size
	}
	if len(state.ranks) != rankCount || len(data)-position != rangeCount*9+regexLength {
		panic("invalid embedded cl100k character classes")
	}
	for range rangeCount {
		value := data[position : position+9]
		state.ranges = append(state.ranges, characterRange{
			start: rune(binary.LittleEndian.Uint32([]byte(value[0:4]))),
			end:   rune(binary.LittleEndian.Uint32([]byte(value[4:8]))),
			kind:  value[8],
		})
		position += 9
	}
	return state
}

// category uses the same Unicode character properties as the pinned JavaScript tokenizer.
func (state vocabulary) category(character rune) byte {
	switch {
	case character >= 'a' && character <= 'z', character >= 'A' && character <= 'Z':
		return 'L'
	case character >= '0' && character <= '9':
		return 'N'
	case character < 128:
		return 0
	}
	index := sort.Search(len(state.ranges), func(index int) bool { return state.ranges[index].end >= character })
	if index < len(state.ranges) && state.ranges[index].start <= character {
		return state.ranges[index].kind
	}
	return 0
}
