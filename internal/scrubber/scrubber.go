package scrubber

import (
	"fmt"
	"math/rand"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ScrubDocuments applies a single scrub rule to a batch of JSON documents
// (represented as raw JSON strings).  For the Shuffle rule type the values
// are collected from all documents first, shuffled with Fisher-Yates, and
// then reassigned across the batch.  All other rule types are applied to
// each document independently.
func ScrubDocuments(docs []string, rule ScrubRule) ([]string, error) {
	path := rule.PropertyPath()

	switch rule.Type {
	case Shuffle:
		return scrubShuffle(docs, path, rule)
	case SingleValue, NullValue, PartialMaskLeft, PartialMaskRight:
		return scrubNonShuffle(docs, path, rule)
	default:
		return nil, fmt.Errorf("unsupported rule type %q for rule %d", rule.Type, rule.ID)
	}
}

// scrubNonShuffle applies a rule that operates on each document independently.
func scrubNonShuffle(docs []string, path string, rule ScrubRule) ([]string, error) {
	result := make([]string, len(docs))
	for i, doc := range docs {
		modified, err := scrubProperty(doc, path, rule, nil, nil)
		if err != nil {
			return nil, fmt.Errorf("rule %d on doc %d: %w", rule.ID, i, err)
		}
		result[i] = modified
	}
	return result, nil
}

// scrubShuffle collects values from all documents at the given path, applies a
// Fisher-Yates shuffle, and redistributes the values across the batch.
func scrubShuffle(docs []string, path string, rule ScrubRule) ([]string, error) {
	// Pass 1 -- collect every existing value and record which (docIndex, arrayIndices)
	// contributed a value so we can write them back in the same positions.
	type loc struct {
		docIdx    int
		indexPath string // sjson-compatible path with array indices resolved
	}

	var values []interface{}
	var locs []loc

	for i, doc := range docs {
		collected := collectValues(doc, path)
		for _, cv := range collected {
			values = append(values, cv.value)
			locs = append(locs, loc{docIdx: i, indexPath: cv.path})
		}
	}

	// Fisher-Yates shuffle.
	for i := len(values) - 1; i > 0; i-- {
		j := rand.Intn(i + 1)
		values[i], values[j] = values[j], values[i]
	}

	// Pass 2 -- write shuffled values back.
	result := make([]string, len(docs))
	copy(result, docs)

	for idx, l := range locs {
		modified, err := sjson.Set(result[l.docIdx], l.indexPath, values[idx])
		if err != nil {
			return nil, fmt.Errorf("rule %d shuffle write at path %q: %w", rule.ID, l.indexPath, err)
		}
		result[l.docIdx] = modified
	}

	return result, nil
}

// collectedValue pairs a resolved sjson path with the value found at that path.
type collectedValue struct {
	path  string
	value interface{}
}

// collectValues walks the property path through the JSON document, expanding
// arrays where necessary, and returns all leaf values with their fully resolved
// sjson paths.
func collectValues(doc string, path string) []collectedValue {
	parts := strings.Split(path, ".")
	return collectValuesRecursive(doc, parts, "")
}

func collectValuesRecursive(doc string, remainingParts []string, currentPath string) []collectedValue {
	if len(remainingParts) == 0 {
		val := gjson.Get(doc, currentPath)
		if !val.Exists() {
			return nil
		}
		return []collectedValue{{path: currentPath, value: val.Value()}}
	}

	// Build up the next segment of the path.
	nextPart := remainingParts[0]
	rest := remainingParts[1:]

	var checkPath string
	if currentPath == "" {
		checkPath = nextPart
	} else {
		checkPath = currentPath + "." + nextPart
	}

	val := gjson.Get(doc, checkPath)
	if !val.Exists() {
		return nil
	}

	// If the value at this path is an array and there are more parts to
	// descend into, iterate each element.
	if val.IsArray() && len(rest) > 0 {
		var results []collectedValue
		elements := val.Array()
		for i := range elements {
			elementPath := fmt.Sprintf("%s.%d", checkPath, i)
			results = append(results, collectValuesRecursive(doc, rest, elementPath)...)
		}
		return results
	}

	// If we're at the leaf (no more remaining parts), return the value.
	if len(rest) == 0 {
		// The value might itself be an array -- if so, return each element.
		if val.IsArray() {
			var results []collectedValue
			for i, elem := range val.Array() {
				elemPath := fmt.Sprintf("%s.%d", checkPath, i)
				results = append(results, collectedValue{path: elemPath, value: elem.Value()})
			}
			return results
		}
		return []collectedValue{{path: checkPath, value: val.Value()}}
	}

	// Continue descending.
	return collectValuesRecursive(doc, rest, checkPath)
}

// scrubProperty navigates the JSON document along the given property path,
// expanding into arrays where encountered, and applies the scrub rule at
// each leaf.  For Shuffle rules the caller supplies pre-shuffled values and
// a shared index counter; for all other rule types those parameters are nil.
func scrubProperty(doc string, fullPath string, rule ScrubRule, shuffleValues []interface{}, shuffleIdx *int) (string, error) {
	parts := strings.Split(fullPath, ".")
	return scrubPropertyRecursive(doc, parts, "", rule, shuffleValues, shuffleIdx)
}

func scrubPropertyRecursive(doc string, remainingParts []string, currentPath string, rule ScrubRule, shuffleValues []interface{}, shuffleIdx *int) (string, error) {
	if len(remainingParts) == 0 {
		return applyRule(doc, currentPath, rule, shuffleValues, shuffleIdx)
	}

	nextPart := remainingParts[0]
	rest := remainingParts[1:]

	var checkPath string
	if currentPath == "" {
		checkPath = nextPart
	} else {
		checkPath = currentPath + "." + nextPart
	}

	val := gjson.Get(doc, checkPath)
	if !val.Exists() {
		// Property not present in this document -- nothing to scrub.
		return doc, nil
	}

	// If the current value is an array and there are further parts to
	// navigate, iterate each element and recurse.
	if val.IsArray() && len(rest) > 0 {
		elements := val.Array()
		var err error
		for i := range elements {
			elementPath := fmt.Sprintf("%s.%d", checkPath, i)
			doc, err = scrubPropertyRecursive(doc, rest, elementPath, rule, shuffleValues, shuffleIdx)
			if err != nil {
				return "", err
			}
		}
		return doc, nil
	}

	// If this is the leaf level (no more parts) apply the rule.
	if len(rest) == 0 {
		// Handle array-of-scalars at the leaf.
		if val.IsArray() {
			elements := val.Array()
			var err error
			for i := range elements {
				elemPath := fmt.Sprintf("%s.%d", checkPath, i)
				doc, err = applyRule(doc, elemPath, rule, shuffleValues, shuffleIdx)
				if err != nil {
					return "", err
				}
			}
			return doc, nil
		}
		return applyRule(doc, checkPath, rule, shuffleValues, shuffleIdx)
	}

	// Continue descending into the object.
	return scrubPropertyRecursive(doc, rest, checkPath, rule, shuffleValues, shuffleIdx)
}

// applyRule applies the scrub rule at a specific resolved path in the document.
func applyRule(doc string, resolvedPath string, rule ScrubRule, shuffleValues []interface{}, shuffleIdx *int) (string, error) {
	switch rule.Type {
	case SingleValue:
		return sjson.Set(doc, resolvedPath, rule.Value)

	case NullValue:
		return sjson.Set(doc, resolvedPath, nil)

	case Shuffle:
		if shuffleValues == nil || shuffleIdx == nil {
			return doc, nil
		}
		if *shuffleIdx >= len(shuffleValues) {
			return doc, nil
		}
		result, err := sjson.Set(doc, resolvedPath, shuffleValues[*shuffleIdx])
		if err != nil {
			return "", err
		}
		*shuffleIdx++
		return result, nil

	case PartialMaskLeft:
		val := gjson.Get(doc, resolvedPath)
		if !val.Exists() {
			return doc, nil
		}
		original := val.String()
		var masked string
		if len(rule.Value) < len(original) {
			masked = rule.Value + original[len(rule.Value):]
		} else {
			masked = rule.Value
		}
		return sjson.Set(doc, resolvedPath, masked)

	case PartialMaskRight:
		val := gjson.Get(doc, resolvedPath)
		if !val.Exists() {
			return doc, nil
		}
		original := val.String()
		var masked string
		if len(rule.Value) < len(original) {
			masked = original[:len(original)-len(rule.Value)] + rule.Value
		} else {
			masked = rule.Value
		}
		return sjson.Set(doc, resolvedPath, masked)

	default:
		return "", fmt.Errorf("unsupported rule type %q", rule.Type)
	}
}
