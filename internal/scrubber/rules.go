package scrubber

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// RuleType defines the type of scrubbing to apply to a document property.
type RuleType string

const (
	SingleValue      RuleType = "single_value"
	NullValue        RuleType = "null_value"
	Shuffle          RuleType = "shuffle"
	PartialMaskLeft  RuleType = "partial_mask_left"
	PartialMaskRight RuleType = "partial_mask_right"
)

// validRuleTypes is the set of recognised rule types used for validation.
var validRuleTypes = map[RuleType]bool{
	SingleValue:      true,
	NullValue:        true,
	Shuffle:          true,
	PartialMaskLeft:  true,
	PartialMaskRight: true,
}

// ScrubRule describes a single data-scrubbing instruction loaded from a YAML
// rules file.  Filter is an optional Cosmos DB SQL predicate; when non-empty
// the rule is applied in a post-copy pass against the target collection.
type ScrubRule struct {
	ID       int      `yaml:"id"`
	Filter   string   `yaml:"filter"`
	Property string   `yaml:"property"`
	Type     RuleType `yaml:"type"`
	Value    string   `yaml:"value"`
}

// ScrubRulesFile is the top-level structure of the YAML rules file.
type ScrubRulesFile struct {
	Rules []ScrubRule `yaml:"rules"`
}

// LoadRules reads scrub rules from a YAML file, validates every rule, and
// normalises property paths by stripping the "c." prefix that mirrors the
// Cosmos DB SQL alias.
func LoadRules(path string) ([]ScrubRule, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading scrub rules file: %w", err)
	}

	var file ScrubRulesFile
	if err := yaml.Unmarshal(data, &file); err != nil {
		return nil, fmt.Errorf("parsing scrub rules file: %w", err)
	}

	for i, r := range file.Rules {
		if strings.TrimSpace(r.Property) == "" {
			return nil, fmt.Errorf("rule %d: property is required", r.ID)
		}
		if !validRuleTypes[r.Type] {
			return nil, fmt.Errorf("rule %d: invalid type %q", r.ID, r.Type)
		}

		// Strip the "c." prefix so the property path is gjson/sjson-compatible.
		file.Rules[i].Property = stripCPrefix(r.Property)
	}

	return file.Rules, nil
}

// SplitRules separates rules into two groups: rules with no filter (applied
// in-line during the document copy) and rules with a filter (applied after
// the copy in a separate pass against the target).
func SplitRules(rules []ScrubRule) (noFilter []ScrubRule, filtered []ScrubRule) {
	for _, r := range rules {
		if strings.TrimSpace(r.Filter) == "" {
			noFilter = append(noFilter, r)
		} else {
			filtered = append(filtered, r)
		}
	}
	return
}

// PropertyPath returns the gjson/sjson-compatible property path, ensuring the
// "c." prefix is stripped.
func (r *ScrubRule) PropertyPath() string {
	return stripCPrefix(r.Property)
}

// stripCPrefix removes the leading "c." alias from a property path.
func stripCPrefix(p string) string {
	if strings.HasPrefix(p, "c.") {
		return p[2:]
	}
	return p
}
