package flows

import (
	"bytes"
	"maps"
	"slices"
)

// BlockMetadata describes a registered block without its callbacks or runtime state.
type BlockMetadata struct {
	Type        string   `json:"type"`
	Name        string   `json:"name"`
	Kind        string   `json:"kind"`
	Description string   `json:"description,omitempty"`
	Inputs      Fields   `json:"inputs"`
	Outputs     Fields   `json:"outputs"`
	Config      Fields   `json:"config,omitempty"`
	Exits       []string `json:"exits,omitempty"`
}

// BlockMetadata returns detached palette and inspector contracts in stable type order.
func (compiler *Compiler) BlockMetadata() []BlockMetadata {
	types := slices.Sorted(maps.Keys(compiler.blocks))
	result := make([]BlockMetadata, 0, len(types))
	for _, kind := range types {
		block := compiler.blocks[kind]
		metadata := BlockMetadata{
			Type: block.Type, Name: block.Name, Kind: block.Kind, Description: block.Description,
			Inputs: copyPaletteFields(block.Inputs), Outputs: copyPaletteFields(block.Outputs),
			Config: copyPaletteFields(block.Config), Exits: slices.Clone(block.Exits),
		}
		if metadata.Name == "" {
			metadata.Name = block.Type
		}
		if metadata.Kind == "" {
			metadata.Kind = "function"
		}
		result = append(result, metadata)
	}
	return result
}

// copyPaletteFields detaches both the field map and the authored JSON values it contains.
func copyPaletteFields(fields Fields) Fields {
	copied := make(Fields, len(fields))
	for name, field := range fields {
		field.Default = bytes.Clone(field.Default)
		field.Editor = bytes.Clone(field.Editor)
		copied[name] = field
	}
	return copied
}
