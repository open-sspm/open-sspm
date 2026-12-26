package querystate

import (
	"errors"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
)

type SourceSelection struct {
	Kind string
	Name string
}

func encodeURL(basePath string, values url.Values) string {
	if len(values) == 0 {
		return basePath
	}
	return basePath + "?" + values.Encode()
}

func lastValue(values url.Values, key string) string {
	items := values[key]
	if len(items) == 0 {
		return ""
	}
	return items[len(items)-1]
}

func lastNonEmptyValue(values url.Values, key string) string {
	items := values[key]
	for _, item := range slices.Backward(items) {
		if strings.TrimSpace(item) != "" {
			return item
		}
	}
	return ""
}

func parsePage(raw string) int {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 1
	}
	page, err := strconv.Atoi(raw)
	if err != nil || page < 1 {
		return 1
	}
	return page
}

func normalizeAllowed(raw string, allowed ...string) string {
	value := strings.ToLower(strings.TrimSpace(raw))
	if slices.Contains(allowed, value) {
		return value
	}
	return ""
}

func setIfNotEmpty(values url.Values, key, value string) {
	value = strings.TrimSpace(value)
	if value != "" {
		values.Set(key, value)
	}
}

func setIfPositive(values url.Values, key string, value int) {
	if value > 0 {
		values.Set(key, strconv.Itoa(value))
	}
}

func setIfPage(values url.Values, page int) {
	if page > 1 {
		values.Set("page", strconv.Itoa(page))
	}
}

func setIfTrue(values url.Values, key string, enabled bool) {
	if enabled {
		values.Set(key, "1")
	}
}

func parseBool(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func parseNonNegativeInt(raw string, maxValue int) int {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if maxValue <= 0 || maxValue > math.MaxInt32 {
		maxValue = math.MaxInt32
	}
	parsed, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) && parsed > 0 {
			return maxValue
		}
		return 0
	}
	if parsed < 0 {
		return 0
	}
	value := int(parsed)
	if value > maxValue {
		return maxValue
	}
	return value
}

func hasSourceKind(kind string, sources []SourceSelection) bool {
	kind = configstore.NormalizeSourceKind(kind)
	if kind == "" {
		return false
	}
	for _, source := range sources {
		if configstore.NormalizeSourceKind(source.Kind) == kind {
			return true
		}
	}
	return false
}

func firstSourceKindByName(name string, sources []SourceSelection) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return ""
	}
	for _, source := range sources {
		if strings.EqualFold(strings.TrimSpace(source.Name), name) {
			return configstore.NormalizeSourceKind(source.Kind)
		}
	}
	return ""
}

func canonicalSourceSelection(values url.Values, sources []SourceSelection) SourceSelection {
	selectedKind := configstore.NormalizeSourceKind(values.Get("source_kind"))
	if selectedKind != "" && hasSourceKind(selectedKind, sources) {
		return SourceSelection{Kind: selectedKind}
	}

	selectedName := strings.TrimSpace(values.Get("source_name"))
	if selectedKind = firstSourceKindByName(selectedName, sources); selectedKind != "" {
		return SourceSelection{Kind: selectedKind}
	}

	return SourceSelection{}
}
