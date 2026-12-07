package llm

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

type pricingRuleJSON struct {
	ModelID           string `json:"model_id"`
	PricingVersion    string `json:"pricing_version"`
	InputMicrosPer1M  int64  `json:"input_micros_per_1m"`
	OutputMicrosPer1M int64  `json:"output_micros_per_1m"`
}

// ParsePricingTableJSON parses custom model pricing definitions from either a JSON array
// of pricing objects or a nested map {model_id: {pricing_version: {input_micros_per_1m, output_micros_per_1m}}}.
func ParsePricingTableJSON(raw []byte) (map[PricingKey]ModelPricing, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return map[PricingKey]ModelPricing{}, nil
	}
	out := make(map[PricingKey]ModelPricing)
	if strings.HasPrefix(trimmed, "[") {
		var items []pricingRuleJSON
		if err := json.Unmarshal([]byte(trimmed), &items); err != nil {
			return nil, fmt.Errorf("parse pricing array: %w", err)
		}
		for _, item := range items {
			if strings.TrimSpace(item.ModelID) == "" || strings.TrimSpace(item.PricingVersion) == "" {
				return nil, fmt.Errorf("pricing entry requires non-empty model_id and pricing_version")
			}
			if item.InputMicrosPer1M < 0 || item.OutputMicrosPer1M < 0 {
				return nil, fmt.Errorf("pricing rates must be non-negative")
			}
			out[PricingKey{ModelID: item.ModelID, PricingVersion: item.PricingVersion}] = ModelPricing{
				InputMicrosPer1M:  item.InputMicrosPer1M,
				OutputMicrosPer1M: item.OutputMicrosPer1M,
			}
		}
		return out, nil
	}
	var nested map[string]map[string]struct {
		InputMicrosPer1M  int64 `json:"input_micros_per_1m"`
		OutputMicrosPer1M int64 `json:"output_micros_per_1m"`
	}
	if err := json.Unmarshal([]byte(trimmed), &nested); err != nil {
		return nil, fmt.Errorf("parse pricing map: %w", err)
	}
	for modelID, versions := range nested {
		for ver, rate := range versions {
			if strings.TrimSpace(modelID) == "" || strings.TrimSpace(ver) == "" {
				return nil, fmt.Errorf("pricing entry requires non-empty model_id and pricing_version")
			}
			if rate.InputMicrosPer1M < 0 || rate.OutputMicrosPer1M < 0 {
				return nil, fmt.Errorf("pricing rates must be non-negative")
			}
			out[PricingKey{ModelID: modelID, PricingVersion: ver}] = ModelPricing{
				InputMicrosPer1M:  rate.InputMicrosPer1M,
				OutputMicrosPer1M: rate.OutputMicrosPer1M,
			}
		}
	}
	return out, nil
}

// LoadPricingTable builds the active pricing table from built-in defaults merged with
// LLM_PRICING_JSON and an optional JSON pricing file path.
func LoadPricingTable(pricingFile string) (map[PricingKey]ModelPricing, error) {
	table := DefaultPricingTable()
	if rawEnv := strings.TrimSpace(os.Getenv("LLM_PRICING_JSON")); rawEnv != "" {
		overrides, err := ParsePricingTableJSON([]byte(rawEnv))
		if err != nil {
			return nil, fmt.Errorf("LLM_PRICING_JSON: %w", err)
		}
		for k, v := range overrides {
			table[k] = v
		}
	}
	if strings.TrimSpace(pricingFile) != "" {
		rawFile, err := os.ReadFile(pricingFile)
		if err != nil {
			return nil, fmt.Errorf("read pricing file %s: %w", pricingFile, err)
		}
		overrides, err := ParsePricingTableJSON(rawFile)
		if err != nil {
			return nil, fmt.Errorf("pricing file %s: %w", pricingFile, err)
		}
		for k, v := range overrides {
			table[k] = v
		}
	}
	return table, nil
}
