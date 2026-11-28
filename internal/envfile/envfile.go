// envfile 包按字面值读取 dotenv 赋值，不执行 shell 代码、展开变量、记录值或修改进程环境。
package envfile

import (
	"bufio"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
)

var keyPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func Load(path string) (map[string]string, error) {
	values := map[string]string{}
	if path == "" {
		return values, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 4096), 65536)
	line := 0
	for scanner.Scan() {
		line++
		text := strings.TrimSpace(strings.TrimPrefix(scanner.Text(), "\ufeff"))
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		text = strings.TrimPrefix(text, "export ")
		key, value, ok := strings.Cut(text, "=")
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		invalid := func() error { return fmt.Errorf("invalid dotenv assignment on line %d", line) }
		if !ok || !keyPattern.MatchString(key) {
			return nil, invalid()
		}
		if strings.HasPrefix(value, `"`) {
			parsed, e := strconv.Unquote(value)
			if e != nil {
				return nil, invalid()
			}
			value = parsed
		} else if strings.HasPrefix(value, "'") {
			if len(value) < 2 || !strings.HasSuffix(value, "'") {
				return nil, invalid()
			}
			value = value[1 : len(value)-1]
		} else {
			if i := strings.Index(value, " #"); i >= 0 {
				value = strings.TrimSpace(value[:i])
			}
		}
		values[key] = value
	}
	if scanner.Err() != nil {
		return nil, fmt.Errorf("cannot read dotenv line %d", line+1)
	}
	return values, nil
}
