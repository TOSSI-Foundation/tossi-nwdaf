// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

func parse(t *testing.T, src string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := yaml.Unmarshal([]byte(src), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestNormaliseExtensibleEnum(t *testing.T) {
	b := &bundler{stats: map[string][]string{}}
	n := parse(t, `
anyOf:
  - type: string
    enum: [NF_REGISTERED, NF_DEREGISTERED]
  - type: string
    description: forward compatibility
description: event type`)
	b.normalise(n, "NotificationEventType")
	want := parse(t, `
type: string
enum: [NF_REGISTERED, NF_DEREGISTERED]
description: event type`)
	if !reflect.DeepEqual(n, want) {
		t.Fatalf("got %v, want %v", n, want)
	}
}

func TestNormaliseKeepsRealUnions(t *testing.T) {
	b := &bundler{stats: map[string][]string{}}
	n := parse(t, `
oneOf:
  - $ref: '#/components/schemas/NfTypeCond'
  - $ref: '#/components/schemas/NfInstanceIdCond'`)
	b.normalise(n, "SubscrCond")
	if _, ok := n["oneOf"]; !ok {
		t.Fatal("a oneOf of object schemas must be kept")
	}
}

func TestNormaliseDropsRequiredOnlyBlocks(t *testing.T) {
	b := &bundler{stats: map[string][]string{}}
	n := parse(t, `
type: object
properties:
  subscriptionId: {type: string}
oneOf:
  - required: [eventNotifications]
  - allOf:
      - required: [resourceUri]
      - required: [oldSubscriptionId]
not:
  required: [allowedPlmns]`)
	b.normalise(n, "NnwdafEventsSubscriptionNotification")
	for _, kw := range []string{"oneOf", "allOf", "not"} {
		if _, ok := n[kw]; ok {
			t.Errorf("%s should have been removed: %v", kw, n)
		}
	}
	if n["properties"] == nil {
		t.Error("properties must be kept")
	}
}

func TestNormaliseFormats(t *testing.T) {
	b := &bundler{stats: map[string][]string{}}
	n := parse(t, `
properties:
  id: {type: string, format: uuid}
  at: {type: string, format: date-time}`)
	b.normalise(n, "X")
	props := n["properties"].(map[string]any)
	if _, ok := props["id"].(map[string]any)["format"]; ok {
		t.Error("uuid format should be stripped")
	}
	if props["at"].(map[string]any)["format"] != "date-time" {
		t.Error("date-time format must be kept")
	}
}

// TestBundleRenamesCollisions runs the whole bundler on two small files that both
// define "EventSubscription" and refer to a shared common file.
func TestBundleRenamesCollisions(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("TS1_Common.yaml", `
components:
  schemas:
    Snssai:
      type: object
      properties: {sst: {type: integer}}`)
	write("TS2_Nwdaf_Api.yaml", `
paths:
  /subscriptions:
    post:
      requestBody:
        content:
          application/json:
            schema: {$ref: '#/components/schemas/EventSubscription'}
components:
  schemas:
    EventSubscription:
      type: object
      properties:
        snssai: {$ref: 'TS1_Common.yaml#/components/schemas/Snssai'}`)
	write("TS3_Nsmf_Api.yaml", `
paths:
  /subscriptions:
    post:
      requestBody:
        content:
          application/json:
            schema: {$ref: '#/components/schemas/EventSubscription'}
components:
  schemas:
    EventSubscription:
      type: object
      properties:
        event: {type: string}`)
	write("ops.yaml", `
priority: [TS2_Nwdaf_Api.yaml]
prefixes: {TS3_Nsmf_Api.yaml: Nsmf}
apis:
  - file: TS2_Nwdaf_Api.yaml
    operations: [{path: /subscriptions, method: post}]
  - file: TS3_Nsmf_Api.yaml
    operations: [{path: /subscriptions, method: post}]`)

	out := filepath.Join(dir, "out", "bundle.yaml")
	report := filepath.Join(dir, "RENAMES.md")
	if err := run(filepath.Join(dir, "ops.yaml"), dir, out, report); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	schemas := parse(t, string(raw))["components"].(map[string]any)["schemas"].(map[string]any)
	for _, name := range []string{"EventSubscription", "NsmfEventSubscription", "Snssai"} {
		if _, ok := schemas[name]; !ok {
			t.Errorf("schema %s missing; got %v", name, schemas)
		}
	}
	ref := schemas["EventSubscription"].(map[string]any)["properties"].(map[string]any)["snssai"].(map[string]any)["$ref"]
	if ref != "#/components/schemas/Snssai" {
		t.Errorf("external $ref not made local: %v", ref)
	}
	rep, err := os.ReadFile(report)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rep), "TS3_Nsmf_Api.yaml#EventSubscription -> NsmfEventSubscription") {
		t.Errorf("rename not reported:\n%s", rep)
	}
}
