package envfile

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLiteralAssignmentsAndSecretFreeErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.env")
	raw := "\ufeff# comment\r\nexport API_KEY='literal-$(never-run)-$HOME'\r\nMODEL=first\nMODEL=second # comment\nEMPTY=\nTEXT=\"line\\nnext\"\n"
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	values, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if values["API_KEY"] != "literal-$(never-run)-$HOME" || values["MODEL"] != "second" || values["EMPTY"] != "" || values["TEXT"] != "line\nnext" {
		t.Fatal("literal dotenv parsing mismatch")
	}
	for _, raw := range []string{"sensitive-invalid-line", "API_KEY='sensitive-unclosed", "API_KEY=\"sensitive-unclosed", "API_KEY=" + strings.Repeat("s", 70000)} {
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := Load(path)
		if err == nil || strings.Contains(err.Error(), "sensitive") || !strings.Contains(err.Error(), "line 1") {
			t.Fatal("parser must return a line number without values")
		}
	}
}
