package views

// breakableParts keeps punctuation with the part it belongs to so that an
// address or ID can wrap at separators without changing what users copy.
func breakableParts(value string) []string {
	var parts []string
	start := 0
	for i, r := range value {
		var end int
		switch r {
		case '.':
			end = i
		case '@', '_', '/', ':', '+':
			end = i + 1
		default:
			continue
		}
		if end > start {
			parts = append(parts, value[start:end])
			start = end
		}
	}
	if start < len(value) {
		parts = append(parts, value[start:])
	}
	return parts
}
