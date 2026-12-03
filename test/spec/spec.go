// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package spec loads schemas from the original, unmodified 3GPP Rel-18 OpenAPI files
// (fetched by "make fetch-apis") and validates JSON documents against them. It is used
// by tests only.
package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
)

// 3GPP files used by the tests.
const (
	NFManagement   = "TS29510_Nnrf_NFManagement.yaml"
	NFDiscovery    = "TS29510_Nnrf_NFDiscovery.yaml"
	CommonData     = "TS29571_CommonData.yaml"
	NamfEE         = "TS29518_Namf_EventExposure.yaml"
	NsmfEE         = "TS29508_Nsmf_EventExposure.yaml"
	NnwdafEvents   = "TS29520_Nnwdaf_EventsSubscription.yaml"
	NnwdafAnalysis = "TS29520_Nnwdaf_AnalyticsInfo.yaml"
)

var (
	mu     sync.Mutex
	loader *openapi3.Loader
	docs   = map[string]*openapi3.T{}
)

// Dir returns the directory holding the fetched 3GPP YAMLs. It walks up from the
// working directory (the test package's directory) to the module root.
func Dir() string {
	dir, err := os.Getwd()
	if err != nil {
		return filepath.Join("api", "3gpp", "rel-18", "yaml")
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return filepath.Join(dir, "api", "3gpp", "rel-18", "yaml")
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return filepath.Join("api", "3gpp", "rel-18", "yaml")
		}
		dir = parent
	}
}

// Schema returns the named schema from a 3GPP file, failing the test if the file has
// not been fetched or the schema does not exist.
func Schema(t *testing.T, file, name string) *openapi3.Schema {
	t.Helper()
	ref, ok := Doc(t, file).Components.Schemas[name]
	if !ok || ref.Value == nil {
		t.Fatalf("%s: schema %s not found", file, name)
	}
	return ref.Value
}

// Doc returns a loaded 3GPP file, failing the test if it has not been fetched.
func Doc(t *testing.T, file string) *openapi3.T {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if loader == nil {
		if _, err := os.Stat(filepath.Join(Dir(), ".verified")); err != nil {
			t.Fatalf("3GPP YAMLs not fetched; run \"make fetch-apis\" (%v)", err)
		}
		loader = openapi3.NewLoader()
		loader.IsExternalRefsAllowed = true
	}
	doc, ok := docs[file]
	if !ok {
		var err error
		if doc, err = loader.LoadFromFile(filepath.Join(Dir(), file)); err != nil {
			t.Fatalf("load %s: %v", file, err)
		}
		docs[file] = doc
	}
	return doc
}

// Validate checks a JSON document against a schema, including formats.
func Validate(schema *openapi3.Schema, document []byte) error {
	var v any
	if err := json.Unmarshal(document, &v); err != nil {
		return err
	}
	return schema.VisitJSON(v, openapi3.MultiErrors(), openapi3.EnableFormatValidation())
}
