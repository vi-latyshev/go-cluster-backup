package configuration

import (
	"reflect"
	"strings"
	"testing"
	"text/template"

	"encoding/json/jsontext"
)

// TestParseTemplatesLeavesANonAddressableTemplateAlone: a Template that is not
// addressable cannot be finalized in place, and the walk reports nothing rather
// than panicking on Addr. reflect.ValueOf yields such a value; a struct reached
// through an interface field is the other way to get one.
func TestParseTemplatesLeavesANonAddressableTemplateAlone(t *testing.T) {
	errs := parseTemplates(reflect.ValueOf(Template{text: "{{ .X }}"}), template.FuncMap{}, "/t")
	if len(errs) != 0 {
		t.Fatalf("parseTemplates = %v, want none", errs)
	}
}

// TestWalkPresenceSkipsWhatTheDecoderSkipsAndEntersMapStructs: a field the
// decoder ignores is not required, a map of structs (and pointers to structs)
// has its elements' fields required with RFC 6901 escaped pointers, and a
// wrong-shaped value is left to the strict decoder.
func TestWalkPresenceSkipsWhatTheDecoderSkipsAndEntersMapStructs(t *testing.T) {
	type inner struct {
		A string `json:"a"`
	}
	type ptrInner struct {
		Value string `json:"value"`
	}
	type ignored struct {
		Hidden     string `json:"-"`
		NoTag      string
		Unexported string
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[ignored](), jsontext.Value(`{}`), "/h"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence required a field the decoder ignores: %v, %v", missErrs, nullErrs)
	}
	type holder struct {
		M map[string]inner `json:"m"`
	}
	missErrs, nullErrs := walkPresence(reflect.TypeFor[holder](), jsontext.Value(`{"m":{"x":{}}}`), "/h")
	if len(missErrs) != 1 || !strings.Contains(missErrs[0].Error(), "/h/m/x/a") || len(nullErrs) != 0 {
		t.Errorf("walkPresence did not enter a map of structs: %v, %v", missErrs, nullErrs)
	}
	type ptrHolder struct {
		M map[string]*ptrInner `json:"m"`
	}
	missErrs, nullErrs = walkPresence(reflect.TypeFor[ptrHolder](), jsontext.Value(`{"m":{"a/b":{}}}`), "")
	if len(missErrs) != 1 || !strings.Contains(missErrs[0].Error(), "/m/a~1b/value") || len(nullErrs) != 0 {
		t.Errorf("walkPresence did not enter map[string]*inner with escaped pointer: %v, %v", missErrs, nullErrs)
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[holder](), jsontext.Value(`{"m":[]}`), "/h"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence walked a wrong-shaped map: %v, %v", missErrs, nullErrs)
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[holder](), jsontext.Value(`{"m":{"x":[]}}`), "/h"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence walked a wrong-shaped element: %v, %v", missErrs, nullErrs)
	}
	// A map of scalars has nothing to require.
	type scalars struct {
		M map[string]string `json:"m"`
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[scalars](), jsontext.Value(`{"m":{"a":"x"}}`), "/s"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence required a member of a map of scalars: %v, %v", missErrs, nullErrs)
	}
}

// TestWalkPresenceNullsSkipsWhatTheDecoderSkipsAndWalksEveryShape.
func TestWalkPresenceNullsSkipsWhatTheDecoderSkipsAndWalksEveryShape(t *testing.T) {
	type ignored struct {
		Hidden     string `json:"-"`
		NoTag      string
		Unexported string
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[ignored](), jsontext.Value(`{"Hidden":null,"NoTag":null}`), "/n"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence judged a field the decoder ignores: %v, %v", missErrs, nullErrs)
	}
	missErrs, nullErrs := walkPresence(reflect.TypeFor[map[string]string](), jsontext.Value(`{"a":null}`), "/m")
	if len(missErrs) != 0 || len(nullErrs) != 1 || !strings.Contains(nullErrs[0].Error(), "/m/a is null") {
		t.Errorf("walkPresence did not walk a map: %v, %v", missErrs, nullErrs)
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[[]byte](), jsontext.Value(`[1]`), "/b"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence walked raw bytes: %v, %v", missErrs, nullErrs)
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[jsontext.Value](), jsontext.Value(`{"keep":null}`), "/v"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence walked opaque jsontext.Value: %v, %v", missErrs, nullErrs)
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[[2]string](), jsontext.Value(`["a",null]`), "/a"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence walked an array type: %v, %v", missErrs, nullErrs)
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[struct{ A string }](), jsontext.Value(`5`), "/s"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence walked a wrong-shaped struct: %v, %v", missErrs, nullErrs)
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[[]string](), jsontext.Value(`{}`), "/s"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence walked a wrong-shaped list: %v, %v", missErrs, nullErrs)
	}
	if missErrs, nullErrs := walkPresence(reflect.TypeFor[map[string]string](), jsontext.Value(`[]`), "/s"); missErrs != nil || nullErrs != nil {
		t.Errorf("walkPresence walked a wrong-shaped map: %v, %v", missErrs, nullErrs)
	}
	type parent struct {
		Child struct {
			A string `json:"a"`
			B string `json:"b"`
		} `json:"child"`
	}
	missErrs, nullErrs = walkPresence(reflect.TypeFor[parent](), jsontext.Value(`{"child":null}`), "")
	if len(missErrs) != 0 || len(nullErrs) != 1 || !strings.Contains(nullErrs[0].Error(), "/child is null") {
		t.Errorf("walkPresence on null parent = (%v, %v), want only /child is null", missErrs, nullErrs)
	}
}

// TestParseTemplatesWalksSlicesMapsAndUntaggedFields: every reachable Template
// is finalized, a parse failure keeps the map entry as written, and a field the
// decoder ignores is not touched.
func TestParseTemplatesWalksSlicesMapsAndUntaggedFields(t *testing.T) {
	type item struct {
		Body Template `json:"body"`
	}
	type holder struct {
		NoTag      Template
		Hidden     Template `json:"-"`
		unexported Template
		Items      []item
		ByName     map[string]Template
		ByStruct   map[string]item
	}
	h := holder{
		NoTag:      Template{text: "{{ .X }}"},
		unexported: Template{text: "{{"}, // the walk must never parse it
		ByName:     map[string]Template{"keep": {text: "{{ .X }}"}, "drop": {text: "{{"}},
		ByStruct:   map[string]item{"ok": {Body: Template{text: "{{ .X }}"}}, "bad": {Body: Template{text: "{{"}}},
	}
	if h.unexported.text != "{{" {
		t.Fatal("the unexported field did not keep its value")
	}
	errs := parseTemplates(reflect.ValueOf(&h), template.FuncMap{}, "")
	if len(errs) != 2 {
		t.Fatalf("parseTemplates = %v, want the two broken templates", errs)
	}
	joined := errorsText(errs)
	for _, want := range []string{"/ByName/drop", "/ByStruct/bad/body"} {
		if !strings.Contains(joined, want) {
			t.Errorf("parseTemplates lacks %q:\n%s", want, joined)
		}
	}
	if h.ByName["keep"].text != "{{ .X }}" || h.ByStruct["ok"].Body.text != "{{ .X }}" {
		t.Error("parseTemplates did not keep the valid map entries")
	}
}
