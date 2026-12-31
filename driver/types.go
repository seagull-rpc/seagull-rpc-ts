// The array, pointer and basic type traversal in render is adapted from
// Wails v3.2.0, v3/internal/generator/render/type.go (renderType, renderBasicType).
// Copyright (c) 2018-Present Lea Anthony. MIT, see third_party/wails/LICENSE.
// Seagull generates declarations per client and uses MessagePack wire rules.

package driver

import (
	"fmt"
	"go/token"
	"go/types"
	"reflect"
	"strconv"
	"strings"
)

// Reserve a name before descending so recursive models reference themselves.
// A fresh set belongs to a single client. Unselected methods cannot leak types.
type models struct {
	names        map[*types.Named]string
	used         map[string]bool
	declarations []string
}

func (m *models) named(t *types.Named) (string, error) {
	if name, ok := m.names[t]; ok {
		return name, nil
	}
	if m.names == nil {
		m.names = make(map[*types.Named]string)
		m.used = make(map[string]bool)
	}
	base := "RPC_" + t.Obj().Name()
	name := base
	for n := 2; m.used[name]; n++ {
		name = base + "_" + strconv.Itoa(n)
	}
	m.names[t] = name
	m.used[name] = true
	value, err := m.render(t.Underlying())
	if err != nil {
		return "", fmt.Errorf("%s: %w", t, err)
	}
	m.declarations = append(m.declarations, "export type "+name+" = "+value+"\n")
	return name, nil
}

func nullable(value string) string {
	if strings.HasSuffix(value, " | null") {
		return value
	}
	return value + " | null"
}

func (m *models) render(typ types.Type) (string, error) {
	switch t := types.Unalias(typ).(type) {
	case *types.Named:
		if obj := t.Obj(); obj.Pkg() != nil && obj.Pkg().Path() == "time" && obj.Name() == "Time" {
			return "Date", nil
		}
		for i := 0; i < t.NumMethods(); i++ {
			switch t.Method(i).Name() {
			case "MarshalMsgpack", "UnmarshalMsgpack", "EncodeMsgpack", "DecodeMsgpack", "MarshalBinary", "UnmarshalBinary", "MarshalText", "UnmarshalText":
				return "", fmt.Errorf("custom codec %s requires an explicit type declaration", t)
			}
		}
		return m.named(t)
	case *types.Pointer:
		elem, err := m.render(t.Elem())
		return nullable(elem), err
	case *types.Array, *types.Slice:
		elem := t.(interface{ Elem() types.Type }).Elem()
		value := "Uint8Array"
		if !types.Identical(elem.Underlying(), types.Typ[types.Uint8]) {
			item, err := m.render(elem)
			if err != nil {
				return "", err
			}
			value = "Array<" + item + ">"
		}
		if arr, ok := t.(*types.Array); ok {
			return fmt.Sprintf("%s & { length: %d }", value, arr.Len()), nil
		}
		return nullable(value), nil
	case *types.Basic:
		switch {
		case t.Info()&types.IsBoolean != 0:
			return "boolean", nil
		case t.Info()&types.IsString != 0:
			return "string", nil
		case t.Info()&types.IsNumeric != 0 && t.Info()&types.IsComplex == 0:
			switch t.Kind() {
			case types.Int, types.Int64, types.Uint, types.Uint64:
				return "number | bigint", nil
			case types.Uintptr:
				return "", fmt.Errorf("unsupported TypeScript type %s", t)
			}
			return "number", nil
		}
	case *types.Map:
		if !types.Identical(t.Key().Underlying(), types.Typ[types.String]) {
			return "", fmt.Errorf("browser MessagePack requires string keys: %s", t)
		}
		item, err := m.render(t.Elem())
		return "Record<string, " + item + "> | null", err
	case *types.Struct:
		fields, err := m.fields(t, map[*types.Struct]bool{})
		if err != nil {
			return "", err
		}
		if len(fields) == 0 {
			return "Record<string, never>", nil
		}
		var props []string
		for _, f := range fields {
			key := f.name
			if !token.IsIdentifier(key) {
				key = strconv.Quote(key)
			}
			if f.optional {
				key += "?"
			}
			props = append(props, key+": "+f.value)
		}
		return "{ " + strings.Join(props, "; ") + " }", nil
	case *types.Interface:
		if t.Empty() {
			return "unknown", nil
		}
	}
	return "", fmt.Errorf("unsupported TypeScript type %s", typ)
}

type property struct {
	name, value string
	optional    bool
}

// vmihailenco/msgpack flattens anonymous structs unless noinline is set
// or previously emitted names would be shadowed. JSON tags have no effect.
func (m *models) fields(t *types.Struct, path map[*types.Struct]bool) ([]property, error) {
	if path[t] {
		return nil, fmt.Errorf("cyclic embedding of %s", t)
	}
	path[t] = true
	defer delete(path, t)
	var result []property
	used := map[string]bool{}
	for i := 0; i < t.NumFields(); i++ {
		f := t.Field(i)
		tag := reflect.StructTag(t.Tag(i)).Get("msgpack")
		key, options, _ := strings.Cut(tag, ",")
		if key == "-" {
			continue
		}
		if f.Name() == "_msgpack" && tag != "" {
			return nil, fmt.Errorf("unsupported struct mode %q", tag)
		}
		if !f.Exported() && !f.Embedded() {
			continue
		}
		if key == "" {
			key = f.Name()
		}
		var optional, inline, noinline bool
		for _, opt := range strings.Split(options, ",") {
			switch opt {
			case "omitempty":
				optional = true
			case "inline":
				inline = true
			case "noinline":
				noinline = true
			case "":
			default:
				return nil, fmt.Errorf("%s: unsupported msgpack option %q", f.Name(), opt)
			}
		}
		if f.Embedded() && !noinline {
			base := f.Type().Underlying()
			ptr, isPtr := base.(*types.Pointer)
			if isPtr {
				base = ptr.Elem().Underlying()
			}
			if st, ok := base.(*types.Struct); ok {
				nested, err := m.fields(st, path)
				if err != nil {
					return nil, fmt.Errorf("%s: %w", f.Name(), err)
				}
				collision := false
				for _, p := range nested {
					if used[p.name] {
						collision = true
					}
				}
				if !collision {
					for _, p := range nested {
						p.optional = p.optional || isPtr
						used[p.name] = true
						result = append(result, p)
					}
					used[key] = true
					continue
				}
				if inline {
					return nil, fmt.Errorf("%s: conflicting msgpack inline fields", f.Name())
				}
			}
		}
		if used[key] {
			return nil, fmt.Errorf("duplicate msgpack field %q", key)
		}
		value, err := m.render(f.Type())
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f.Name(), err)
		}
		used[key] = true
		result = append(result, property{key, value, optional})
	}
	return result, nil
}
