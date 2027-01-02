package driver

import (
	"fmt"
	"go/types"

	"github.com/seagull-rpc/seagull-rpc/rpcgen"
)

func isType(t *types.Named, pkg, name string) bool {
	obj := t.Obj()
	return obj.Pkg() != nil && obj.Pkg().Path() == pkg && obj.Name() == name
}

func builtinMessagePackType(t *types.Named) bool {
	// With jsonv2, encoding/json.RawMessage aliases jsontext.Value.
	return isType(t, "time", "Time") || isType(t, "encoding/json", "RawMessage") ||
		isType(t, "encoding/json/jsontext", "Value")
}

func method(t types.Type, name string) *types.Signature {
	obj, _, _ := types.LookupFieldOrMethod(t, true, nil, name)
	if f, ok := obj.(*types.Func); ok {
		return f.Signature()
	}
	return nil
}

var (
	byteSlice = types.NewSlice(types.Typ[types.Byte])
	errorType = types.Universe.Lookup("error").Type()
)

func jsonType(t *types.Named) string {
	if builtinMessagePackType(t) {
		return ""
	}
	m := method(t, "MarshalJSON")
	if m != nil && m.Params().Len() == 0 && m.Results().Len() == 2 &&
		types.Identical(m.Results().At(0).Type(), byteSlice) && types.Identical(m.Results().At(1).Type(), errorType) {
		return types.TypeString(t, (*types.Package).Path)
	}
	return ""
}

func checkCodec(t *types.Named) error {
	for _, name := range []string{
		"MarshalMsgpack", "UnmarshalMsgpack", "EncodeMsgpack", "DecodeMsgpack",
		"MarshalBinary", "UnmarshalBinary", "MarshalText", "UnmarshalText",
	} {
		if method(t, name) != nil {
			return fmt.Errorf("custom codec %s: implement MarshalJSON() ([]byte, error) and UnmarshalJSON([]byte) error", t)
		}
	}
	return nil
}

func isBinaryElement(t types.Type) bool {
	if !types.Identical(t.Underlying(), types.Typ[types.Uint8]) {
		return false
	}
	named, ok := types.Unalias(t).(*types.Named)
	return !ok || jsonType(named) == ""
}

// The declarations describe application values. The separate wire schema
// identifies fields that need a conversion without treating strings as JSON.
type wireSchema struct {
	Types   []any             `json:"types"`
	Methods map[string][2]int `json:"methods"`
	ids     map[types.Type]int
	json    bool
	floats  bool
}

func newWireSchema(c rpcgen.Client) (*wireSchema, error) {
	w := &wireSchema{Methods: make(map[string][2]int), ids: make(map[types.Type]int)}
	for _, s := range c.Services {
		for _, m := range s.Methods {
			request, err := w.add(m.Request)
			if err != nil {
				return nil, fmt.Errorf("%s request: %w", m.Key, err)
			}
			response, err := w.add(m.Response)
			if err != nil {
				return nil, fmt.Errorf("%s response: %w", m.Key, err)
			}
			w.Methods[m.Key] = [2]int{request, response}
			if m.Route != "" && m.Route != m.Key {
				if s.Direction == rpcgen.ToServer {
					w.Methods[m.Route] = [2]int{request, response}
				} else if m.Prepare != "" {
					w.Methods[m.Route] = [2]int{request, request}
				}
			}
		}
	}
	return w, nil
}

func (w *wireSchema) add(typ types.Type) (int, error) {
	typ = types.Unalias(typ)
	if id, ok := w.ids[typ]; ok {
		return id, nil
	}
	id := len(w.Types)
	w.Types = append(w.Types, nil)
	w.ids[typ] = id // Reserve an index before descending into recursive types.

	if t, ok := typ.(*types.Named); ok {
		if builtinMessagePackType(t) {
			return id, nil
		}
		if name := jsonType(t); name != "" {
			w.json = true
			w.Types[id] = name
			return id, nil
		}
		if err := checkCodec(t); err != nil {
			return id, err
		}
	}
	var kind string
	var item types.Type
	switch t := typ.Underlying().(type) {
	case *types.Basic:
		if t.Kind() == types.Float32 || t.Kind() == types.Float64 {
			w.floats = true
			w.Types[id] = t.Name()
		}
	case *types.Pointer:
		kind, item = "ptr", t.Elem()
	case *types.Array:
		if !isBinaryElement(t.Elem()) {
			kind, item = "list", t.Elem()
		}
	case *types.Slice:
		if !isBinaryElement(t.Elem()) {
			kind, item = "list", t.Elem()
		}
	case *types.Map:
		if key, ok := types.Unalias(t.Key()).(*types.Named); ok && jsonType(key) != "" {
			return id, fmt.Errorf("map key %s implements MarshalJSON; use a string key without a custom JSON codec", key)
		}
		kind, item = "map", t.Elem()
	case *types.Struct:
		fields, err := fieldsOf(t, map[*types.Struct]bool{})
		if err != nil {
			return id, err
		}
		node := make(map[string]int, len(fields))
		for _, f := range fields {
			child, err := w.add(f.typ)
			if err != nil {
				return id, fmt.Errorf("%s: %w", f.name, err)
			}
			node[f.name] = child
		}
		w.Types[id] = node
	}
	if item != nil {
		child, err := w.add(item)
		if err != nil {
			return id, err
		}
		w.Types[id] = [2]any{kind, child}
	}
	return id, nil
}

// Follow the generated field graph, including mutually recursive declarations.
func (w *wireSchema) usesJSON(t *types.Named) bool {
	id, ok := w.ids[t]
	return ok && w.hasJSON(id, make(map[int]bool))
}

func (w *wireSchema) hasJSON(id int, seen map[int]bool) bool {
	if seen[id] {
		return false
	}
	seen[id] = true
	switch node := w.Types[id].(type) {
	case string:
		return node != "float32" && node != "float64"
	case [2]any:
		return w.hasJSON(node[1].(int), seen)
	case map[string]int:
		for _, child := range node {
			if w.hasJSON(child, seen) {
				return true
			}
		}
	}
	return false
}
