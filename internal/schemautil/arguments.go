package schemautil

import "strings"

// RepairArguments 只去除代码围栏及字符串外位于结束括号前的逗号，不补造值、引号、缺失的括号或工具名。
func RepairArguments(raw string) string {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "```") {
		if line := strings.IndexByte(raw, '\n'); line >= 0 && strings.HasSuffix(raw, "```") {
			tag := strings.TrimSpace(raw[3:line])
			if tag == "" || tag == "json" {
				raw = strings.TrimSpace(raw[line+1 : len(raw)-3])
			}
		}
	}
	var out strings.Builder
	quoted, escaped := false, false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if quoted {
			out.WriteByte(c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				quoted = false
			}
			continue
		}
		if c == '"' {
			quoted = true
		}
		if c == ',' {
			j := i + 1
			for j < len(raw) && strings.ContainsRune(" \t\r\n", rune(raw[j])) {
				j++
			}
			if j < len(raw) && (raw[j] == '}' || raw[j] == ']') {
				continue
			}
		}
		out.WriteByte(c)
	}
	return out.String()
}
