// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package extensible removes, from a received JSON value, the object members that its Rel-18
// schema does not define, before the value is checked or planned.
//
// TS 29.500 V18.10.0 clause 6.6.2: "Unknown attributes and values shall be ignored by the
// receiving entity." Clause 6.6.3: JSON objects are extensible with vendor-specific members
// named "vendorSpecific-nnnnnn" (an IANA enterprise code), whose content 3GPP does not define.
// No object schema of the Nnwdaf APIs restricts its members (the only "additionalProperties:
// false" in the pinned Rel-18 YAML is TS 29.571 EmptyObject, not used by them).
//
// The schema is the generated type (internal/models/gen, from the pinned YAML): a member is
// defined when the struct has a field with that JSON name. Only undefined members are removed;
// a defined member that this NWDAF does not serve is kept, so that the plan and the engines
// still refuse it (ignoring it could widen what is reported). Values are not changed: types,
// enumeration values and structure are checked afterwards. A vendor-specific member's
// content is never read. A type with its own UnmarshalJSON (enumerations, oneOf/anyOf unions)
// and a map (additionalProperties with a value schema) are kept as received, without pruning
// inside them.
//
// A member defined in the counterpart context of the same analytics target is not unknown either:
// TS 29.520 defines the target filters twice, EventSubscription (Nnwdaf_EventsSubscription) and
// EventFilter (Nnwdaf_AnalyticsInfo event-filter), with different members (snssais only in
// EventFilter; snssaia, loadLevelThreshold, nfLoadLvlThds, nsiLevelThrds only in EventSubscription).
// Ignoring such a member would widen the request (a subscription for one slice would become one
// for every slice), so it is kept and refused by the checks.
package extensible

import (
	"bytes"
	"encoding/json"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

// counterparts are the schemas whose members are known in another context (see the package
// comment); such members are kept as received, not pruned inside.
var counterparts = map[reflect.Type][]reflect.Type{
	reflect.TypeFor[gen.EventSubscription](): {reflect.TypeFor[gen.EventFilter]()},
	reflect.TypeFor[gen.EventFilter]():       {reflect.TypeFor[gen.EventSubscription]()},
}

var vendorName = regexp.MustCompile(`^vendorSpecific-[0-9]{6}$`)

// Vendor reports whether name is a vendor-specific member name of TS 29.500 clause 6.6.3.
func Vendor(name string) bool { return vendorName.MatchString(name) }

// Prune returns raw without the object members the schema type t does not define, and the JSON
// pointers of the members removed (sorted). raw is returned unchanged (the same slice) when
// nothing is removed or when it is not valid JSON (the caller's own decoding reports that).
func Prune(raw []byte, t reflect.Type) ([]byte, []string) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil || dec.More() {
		return raw, nil
	}
	var dropped []string
	v = prune(v, t, "", &dropped)
	if len(dropped) == 0 {
		return raw, nil
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return raw, nil
	}
	sort.Strings(dropped)
	return bytes.TrimRight(b.Bytes(), "\n"), dropped
}

var unmarshaler = reflect.TypeFor[json.Unmarshaler]()

func prune(v any, t reflect.Type, at string, dropped *[]string) any {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if reflect.PointerTo(t).Implements(unmarshaler) || t.Implements(unmarshaler) {
		return v // its own decoding (an enumeration, a union): kept as received
	}
	switch t.Kind() {
	case reflect.Struct:
		obj, ok := v.(map[string]any)
		if !ok {
			return v // a type error, reported by the caller's decoding
		}
		fields := members(t)
		for k, mv := range obj {
			ft, defined := fields[k]
			if !defined && known(t, k) {
				continue // defined in the counterpart context: kept, so that it is refused
			}
			if !defined {
				delete(obj, k)
				*dropped = append(*dropped, at+"/"+escape(k))
				continue
			}
			obj[k] = prune(mv, ft, at+"/"+escape(k), dropped)
		}
		return obj
	case reflect.Slice, reflect.Array:
		arr, ok := v.([]any)
		if !ok {
			return v
		}
		for i := range arr {
			arr[i] = prune(arr[i], t.Elem(), at+"/"+itoa(i), dropped)
		}
		return arr
	case reflect.Map:
		obj, ok := v.(map[string]any)
		if !ok {
			return v
		}
		for k, mv := range obj { // keys are data (additionalProperties), not members
			obj[k] = prune(mv, t.Elem(), at+"/"+escape(k), dropped)
		}
		return obj
	}
	return v
}

// known reports whether name is a member of a counterpart schema of t.
func known(t reflect.Type, name string) bool {
	for _, c := range counterparts[t] {
		if _, ok := members(c)[name]; ok {
			return true
		}
	}
	return false
}

var cache sync.Map // reflect.Type → map[string]reflect.Type

// members maps the JSON names of t's fields (embedded structs included) to their types.
func members(t reflect.Type) map[string]reflect.Type {
	if m, ok := cache.Load(t); ok {
		return m.(map[string]reflect.Type)
	}
	m := map[string]reflect.Type{}
	for i := range t.NumField() {
		f := t.Field(i)
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if f.Anonymous && name == "" {
			et := f.Type
			for et.Kind() == reflect.Pointer {
				et = et.Elem()
			}
			if et.Kind() == reflect.Struct {
				for k, v := range members(et) {
					m[k] = v
				}
				continue
			}
		}
		if name == "-" || !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		m[name] = f.Type
	}
	cache.Store(t, m)
	return m
}

// escape is a JSON pointer token (RFC 6901).
func escape(s string) string { return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1") }

func itoa(i int) string { return strconv.Itoa(i) }
