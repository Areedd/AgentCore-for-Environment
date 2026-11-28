package schemautil

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

type offline struct{}

func (offline) Load(url string) (any, error) {
	return nil, fmt.Errorf("external schema resource disabled: %s", url)
}

func Decode(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("expected exactly one JSON value")
	}
	return v, nil
}
func Compile(raw []byte) (*jsonschema.Schema, error) {
	v, err := Decode(raw)
	if err != nil {
		return nil, err
	}
	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft2020)
	c.UseLoader(offline{})
	if err = c.AddResource("https://agent.invalid/schema.json", v); err != nil {
		return nil, err
	}
	return c.Compile("https://agent.invalid/schema.json")
}
func Validate(schema *jsonschema.Schema, raw []byte) error {
	v, err := Decode(raw)
	if err != nil {
		return err
	}
	return schema.Validate(v)
}
