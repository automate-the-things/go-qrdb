// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package indexkey holds the key-namespace constants and byte helpers shared
// by the secondary-index implementations in pkg/index and its backend
// subpackages, so each of them writes the same "idx:" namespace.
package indexkey

// Prefix is the index key namespace prefix.
const Prefix = "idx:"

// Separator separates components within an index key.
const Separator = ":"

// GenerationPrefix is the namespace of every index generation g >= 1.
// Generation 0 is the original layout under Prefix, so an index written
// before generations existed reads back unchanged. GenerationPrefix lies
// outside Prefix, so no scan, clear or prefix iterator of a generation-0
// index reaches a generation's keys. It lies in the reserved 0x00
// namespace, which no user write may name, so no user key ever falls in a
// generation's range, and a retire or cleanup of a generation never
// deletes one.
const GenerationPrefix = "\x00idxg:"

// GenerationStatePrefix is the namespace of the per-name generation state
// record GenerationStateKey names. "\x00idxg:" is not a prefix of
// "\x00idxgs:", so no generation range reaches a state record.
const GenerationStatePrefix = "\x00idxgs:"

// GenerationStateKey returns the key of the generation state record of
// the index named name: GenerationStatePrefix + name.
func GenerationStateKey(name string) []byte {
	return append([]byte(GenerationStatePrefix), name...)
}

// IsGenerationKey reports whether k is a key of some index generation
// g >= 1 or a generation state record.
func IsGenerationKey(k []byte) bool {
	return hasPrefix(k, GenerationPrefix) || hasPrefix(k, GenerationStatePrefix)
}

// hasPrefix reports whether k begins with prefix.
func hasPrefix(k []byte, prefix string) bool {
	return len(k) >= len(prefix) && string(k[:len(prefix)]) == prefix
}

// generationNameLenSize is the width of the name length GenerationNamePrefix
// writes ahead of the name.
const generationNameLenSize = 4

// generationSize is the width of the generation number GenerationIndexPrefix
// writes after the name.
const generationSize = 8

// GenerationNamePrefix returns the prefix every generation g >= 1 of the
// index named name lives under:
//
//	"\x00idxg:" + uint32BE(len(name)) + name
//
// The name is length-prefixed, so the prefix of one name is never a prefix
// of another name's keys, even when one name begins with the other.
func GenerationNamePrefix(name string) []byte {
	b := make([]byte, 0, len(GenerationPrefix)+generationNameLenSize+len(name))
	b = append(b, GenerationPrefix...)
	b = append(b, byte(len(name)>>24), byte(len(name)>>16), byte(len(name)>>8), byte(len(name)))
	return append(b, name...)
}

// GenerationIndexPrefix returns the prefix of generation gen of the index
// named name, the counterpart for gen >= 1 of Prefix + name + Separator:
//
//	"\x00idxg:" + uint32BE(len(name)) + name + uint64BE(gen) + ":"
//
// The generation is fixed-width, so the prefix of one generation is never a
// prefix of another's keys.
func GenerationIndexPrefix(name string, gen uint64) []byte {
	b := GenerationNamePrefix(name)
	for shift := 56; shift >= 0; shift -= 8 {
		b = append(b, byte(gen>>uint(shift)))
	}
	return append(b, Separator...)
}

// ParseGeneration returns the generation of key, a key of some generation
// >= 1 of the index named name, and false when key is not one.
func ParseGeneration(name string, key []byte) (uint64, bool) {
	prefix := GenerationNamePrefix(name)
	if len(key) < len(prefix)+generationSize+len(Separator) || string(key[:len(prefix)]) != string(prefix) {
		return 0, false
	}
	var gen uint64
	for _, c := range key[len(prefix) : len(prefix)+generationSize] {
		gen = gen<<8 | uint64(c)
	}
	return gen, gen != 0
}

// ParseGenerationKey returns the index name and the generation of key, a
// key of some generation g >= 1 of any index, and false when key is not
// one.
func ParseGenerationKey(key []byte) (string, uint64, bool) {
	if !hasPrefix(key, GenerationPrefix) || len(key) < len(GenerationPrefix)+generationNameLenSize {
		return "", 0, false
	}
	rest := key[len(GenerationPrefix):]
	n := int(rest[0])<<24 | int(rest[1])<<16 | int(rest[2])<<8 | int(rest[3])
	rest = rest[generationNameLenSize:]
	if n < 0 || len(rest) < n+generationSize+len(Separator) {
		return "", 0, false
	}
	name := string(rest[:n])
	gen, ok := ParseGeneration(name, key)
	return name, gen, ok
}

// Successor returns a copy of b with its value incremented by one, for use
// as an exclusive upper bound in range scans. If all bytes are 0xFF, it
// returns a slice with an appended 0x00 byte so the upper bound stays valid.
func Successor(b []byte) []byte {
	result := make([]byte, len(b))
	copy(result, b)
	for i := len(result) - 1; i >= 0; i-- {
		if result[i] < 0xFF {
			result[i]++
			return result[:i+1]
		}
	}
	// All bytes are 0xFF; append a zero byte to create a valid upper bound.
	return append(result, 0x00)
}
