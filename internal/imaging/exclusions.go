package imaging

import (
	"fmt"
	"strings"
)

// ImageExclusions accepts absolute file names and directory trees. A trailing
// backslash denotes a tree even if the directory does not currently exist.
func ImageExclusions(lines []string) ([]string, error) {
	var out []string
	for _, line := range lines {
		p := strings.TrimSpace(line)
		if p == "" {
			continue
		}
		recursive := strings.HasSuffix(strings.ToLower(p), " /s")
		if recursive {
			p = strings.TrimSpace(p[:len(p)-3])
		}
		if len(p) < 4 || !strings.ContainsRune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ", rune(p[0])) || p[1:3] != `:\` || strings.ContainsAny(p[3:], "\x00\r\n/:\"<>|?") {
			return nil, fmt.Errorf("invalid VSS exclusion %q: use an absolute Windows path", line)
		}
		if strings.HasSuffix(p, `\`) {
			p += "*.*"
			recursive = true
		}
		parts := strings.Split(p[3:], `\`)
		for i, v := range parts {
			if v == "" || strings.Trim(v, " .") == "" || strings.TrimRight(v, " .") != v || (strings.Contains(v, "*") && (i != len(parts)-1 || v != "*.*" && v != "*")) {
				return nil, fmt.Errorf("invalid VSS exclusion %q", line)
			}
		}
		if len(parts) == 1 && strings.Contains(parts[0], "*") {
			return nil, fmt.Errorf("refusing a drive-wide exclusion %q", line)
		}
		if recursive {
			p += " /s"
		}
		out = append(out, p)
	}
	return out, nil
}
