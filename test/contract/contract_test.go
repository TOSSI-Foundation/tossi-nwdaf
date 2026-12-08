// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package contract checks NWDAF wire types against the original, unmodified 3GPP
// Rel-18 OpenAPI files (fetched by "make fetch-apis").
//
// For every fixture it verifies that:
//  1. the fixture itself is valid for its 3GPP schema (and every negative fixture is
//     rejected), so the fixtures cannot pass vacuously;
//  2. decoding into the generated type and encoding again is lossless and still valid;
//  3. decoding into the hand-written type and encoding again is still valid, and adds or
//     changes nothing (dropping unmodelled attributes is allowed and reported).
package contract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/hand"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/testids"
	"github.com/TOSSI-Foundation/tossi-nwdaf/test/spec"
	"github.com/getkin/kin-openapi/openapi3"
)

var fixturesDir = filepath.Join("..", "fixtures")

const (
	nfm    = "TS29510_Nnrf_NFManagement.yaml"
	disc   = "TS29510_Nnrf_NFDiscovery.yaml"
	common = "TS29571_CommonData.yaml"
	namf   = "TS29518_Namf_EventExposure.yaml"
	nsmf   = "TS29508_Nsmf_EventExposure.yaml"
	evts   = "TS29520_Nnwdaf_EventsSubscription.yaml"
	ana    = "TS29520_Nnwdaf_AnalyticsInfo.yaml"
)

// 3GPP schema names used by the tables below.
const (
	sNFProfile          = "NFProfile"
	sSearchResult       = "SearchResult"
	sSubscriptionData   = "SubscriptionData"
	sNotificationData   = "NotificationData"
	sPatchItem          = "PatchItem"
	sNsmfNotification   = "NsmfEventExposureNotification"
	sNnwdafSubscription = "NnwdafEventsSubscription"
	sNnwdafNotification = "NnwdafEventsSubscriptionNotification"
	sNsmfEventExposure  = "NsmfEventExposure"
	sProblemDetails     = "ProblemDetails"
	sAmfCreated         = "AmfCreatedEventSubscription"
	sAmfNotification    = "AmfEventNotification"
)

type contractCase struct {
	fixture string     // path under test/fixtures/valid
	file    string     // 3GPP YAML defining the schema
	schema  string     // schema name in that file
	gen     func() any // generated type, nil if not generated
	hand    func() any // hand-written type, nil if not modelled
}

func ptr[T any]() func() any { return func() any { return new(T) } }

var cases = []contractCase{
	{"nrf/nfprofile_nwdaf_register.json", nfm, sNFProfile, ptr[gen.NFProfile](), ptr[hand.NFProfile]()},
	{"nrf/nfprofile_amf.json", nfm, sNFProfile, ptr[gen.NFProfile](), ptr[hand.NFProfile]()},
	{"nrf/searchresult_amf.json", disc, sSearchResult, ptr[gen.SearchResult](), ptr[hand.SearchResult]()},
	{"nrf/searchresult_smf_ipv4.json", disc, sSearchResult, ptr[gen.SearchResult](), ptr[hand.SearchResult]()},
	{"nrf/searchresult_empty.json", disc, sSearchResult, ptr[gen.SearchResult](), ptr[hand.SearchResult]()},
	{"nrf/subscriptiondata_nftype_amf.json", nfm, sSubscriptionData, ptr[gen.SubscriptionData](), ptr[hand.SubscriptionData]()},
	{"nrf/subscriptiondata_created.json", nfm, sSubscriptionData, ptr[gen.SubscriptionData](), ptr[hand.SubscriptionData]()},
	{"nrf/notificationdata_registered.json", nfm, sNotificationData, ptr[gen.NotificationData](), ptr[hand.NotificationData]()},
	{"nrf/notificationdata_with_profile.json", nfm, sNotificationData, ptr[gen.NotificationData](), ptr[hand.NotificationData]()},
	{"common/patchitem_heartbeat.json", common, sPatchItem, ptr[gen.PatchItem](), ptr[hand.PatchItem]()},
	{"common/patchitem_add_nwdafinfo.json", common, sPatchItem, ptr[gen.PatchItem](), ptr[hand.PatchItem]()},
	{"common/problem_mandatory_ie_incorrect.json", common, sProblemDetails, ptr[gen.ProblemDetails](), ptr[hand.ProblemDetails]()},
	{"common/problem_subscription_not_found.json", common, sProblemDetails, ptr[gen.ProblemDetails](), ptr[hand.ProblemDetails]()},
	{"amf/create_subscription_anyue.json", namf, "AmfCreateEventSubscription", ptr[gen.AmfCreateEventSubscription](), ptr[hand.AmfCreateEventSubscription]()},
	{"amf/created_subscription_with_reports.json", namf, sAmfCreated, ptr[gen.AmfCreatedEventSubscription](), ptr[hand.AmfCreatedEventSubscription]()},
	{"amf/created_subscription_sdcore_bare_id.json", namf, sAmfCreated, ptr[gen.AmfCreatedEventSubscription](), ptr[hand.AmfCreatedEventSubscription]()},
	{"amf/event_notification_registration.json", namf, sAmfNotification, ptr[gen.AmfEventNotification](), ptr[hand.AmfEventNotification]()},
	{"amf/event_notification_connectivity.json", namf, sAmfNotification, ptr[gen.AmfEventNotification](), ptr[hand.AmfEventNotification]()},
	{"amf/update_option_expiry_item.json", namf, "AmfUpdateEventOptionItem", ptr[gen.AmfUpdateEventOptionItem](), ptr[hand.AmfUpdateEventOptionItem]()},
	{"amf/updated_subscription.json", namf, "AmfUpdatedEventSubscription", ptr[gen.AmfUpdatedEventSubscription](), ptr[hand.AmfUpdatedEventSubscription]()},
	{"smf/create_subscription_anyue.json", nsmf, sNsmfEventExposure, ptr[gen.NsmfEventExposure](), ptr[hand.NsmfEventExposure]()},
	{"smf/created_subscription.json", nsmf, sNsmfEventExposure, ptr[gen.NsmfEventExposure](), ptr[hand.NsmfEventExposure]()},
	{"smf/notification_pdu_ses_est.json", nsmf, sNsmfNotification, ptr[gen.NsmfEventExposureNotification](), ptr[hand.NsmfEventExposureNotification]()},
	{"smf/notification_pdu_ses_rel.json", nsmf, sNsmfNotification, ptr[gen.NsmfEventExposureNotification](), ptr[hand.NsmfEventExposureNotification]()},
	{"nwdaf/subscription_nf_load.json", evts, sNnwdafSubscription, ptr[gen.NnwdafEventsSubscription](), ptr[hand.NnwdafEventsSubscription]()},
	{"nwdaf/subscription_slice_load.json", evts, sNnwdafSubscription, ptr[gen.NnwdafEventsSubscription](), ptr[hand.NnwdafEventsSubscription]()},
	{"nwdaf/notification_nf_load.json", evts, sNnwdafNotification, ptr[gen.NnwdafEventsSubscriptionNotification](), ptr[hand.NnwdafEventsSubscriptionNotification]()},
	{"nwdaf/notification_transfer.json", evts, sNnwdafNotification, ptr[gen.NnwdafEventsSubscriptionNotification](), ptr[hand.NnwdafEventsSubscriptionNotification]()},
	{"nwdaf/analytics_data_nf_load.json", ana, "AnalyticsData", ptr[gen.AnalyticsData](), nil},
}

type negativeCase struct {
	fixture, file, schema string
}

var negatives = []negativeCase{
	{"nrf/nfprofile_missing_nftype.json", nfm, sNFProfile},
	{"nrf/nfprofile_no_address.json", nfm, sNFProfile},
	{"nrf/nfprofile_bad_mcc.json", nfm, sNFProfile},
	{"amf/create_missing_notify_uri.json", namf, "AmfCreateEventSubscription"},
	{"smf/notification_missing_notifid.json", nsmf, sNsmfNotification},
	{"nwdaf/notification_neither_branch.json", evts, sNnwdafNotification},
	{"nwdaf/subscription_sst_out_of_range.json", evts, sNnwdafSubscription},
	{"common/patchitem_missing_path.json", common, sPatchItem},
	// Messages shaped like those the TossiCore NRF/AMF send. They violate the 3GPP
	// schema, which is why the NWDAF must decode inbound data leniently.
	{"sdcore/nfprofile_short_fqdn.json", nfm, sNFProfile},
	{"sdcore/subscriptiondata_uuid_subscription_id.json", nfm, sSubscriptionData},
	{"sdcore/notificationdata_registered_without_profile.json", nfm, sNotificationData},
}

// ---- 3GPP schema loading ----------------------------------------------------

func schemaFor(t *testing.T, file, name string) *openapi3.Schema {
	t.Helper()
	return spec.Schema(t, file, name)
}

func validate(schema *openapi3.Schema, doc []byte) error { return spec.Validate(schema, doc) }

func readFixture(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(fixturesDir, path))
	if err != nil {
		t.Fatal(err)
	}
	// UE identifiers are filled in at run time: the committed fixtures hold placeholders.
	return testids.Fill(b)
}

// ---- tests ------------------------------------------------------------------

func TestFixturesValidAgainst3GPP(t *testing.T) {
	for _, c := range cases {
		t.Run(c.fixture, func(t *testing.T) {
			if err := validate(schemaFor(t, c.file, c.schema), readFixture(t, "valid/"+c.fixture)); err != nil {
				t.Fatalf("fixture is not valid %s#%s:\n%v", c.file, c.schema, err)
			}
		})
	}
}

func TestNegativeFixturesRejected(t *testing.T) {
	for _, c := range negatives {
		t.Run(c.fixture, func(t *testing.T) {
			err := validate(schemaFor(t, c.file, c.schema), readFixture(t, "invalid/"+c.fixture))
			switch {
			case err == nil:
				t.Fatalf("invalid fixture was accepted by %s#%s", c.file, c.schema)
			case strings.Contains(err.Error(), "unresolved ref"):
				t.Fatalf("rejected for the wrong reason (schema not fully loaded): %v", err)
			}
			t.Logf("rejected as expected: %s", firstLine(err.Error()))
		})
	}
}

func TestGeneratedTypesRoundTrip(t *testing.T) {
	for _, c := range cases {
		if c.gen == nil {
			continue
		}
		t.Run(c.fixture, func(t *testing.T) {
			in := readFixture(t, "valid/"+c.fixture)
			out := roundTrip(t, in, c.gen(), true)
			if err := validate(schemaFor(t, c.file, c.schema), out); err != nil {
				t.Fatalf("re-encoded document is invalid:\n%v\n%s", err, out)
			}
			if lost, changed := diff(t, in, out); len(lost)+len(changed) > 0 {
				t.Fatalf("not lossless: dropped %v, changed %v\n%s", lost, changed, out)
			}
		})
	}
}

func TestHandwrittenTypesRoundTrip(t *testing.T) {
	for _, c := range cases {
		if c.hand == nil {
			t.Logf("%s: not modelled by the hand-written subset", c.fixture)
			continue
		}
		t.Run(c.fixture, func(t *testing.T) {
			in := readFixture(t, "valid/"+c.fixture)
			out := roundTrip(t, in, c.hand(), false)
			if err := validate(schemaFor(t, c.file, c.schema), out); err != nil {
				t.Fatalf("re-encoded document is invalid:\n%v\n%s", err, out)
			}
			lost, changed := diff(t, in, out)
			if len(changed) > 0 {
				t.Fatalf("hand-written type changed values: %v\n%s", changed, out)
			}
			if len(lost) > 0 {
				t.Logf("dropped (not modelled): %s", strings.Join(lost, ", "))
			}
		})
	}
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}

func roundTrip(t *testing.T, in []byte, v any, strict bool) []byte {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(in))
	if strict {
		dec.DisallowUnknownFields()
	}
	if err := dec.Decode(v); err != nil {
		t.Fatalf("decode into %T: %v", v, err)
	}
	out, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode %T: %v", v, err)
	}
	return out
}

// diff compares two JSON documents and returns the paths present in a but missing
// from b ("lost") and the paths whose values differ or that b adds ("changed").
func diff(t *testing.T, a, b []byte) (lost, changed []string) {
	t.Helper()
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		t.Fatal(err)
	}
	walk("", va, vb, &lost, &changed)
	sort.Strings(lost)
	sort.Strings(changed)
	return lost, changed
}

func walk(path string, a, b any, lost, changed *[]string) {
	switch av := a.(type) {
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok {
			*changed = append(*changed, path)
			return
		}
		for k, x := range av {
			y, ok := bv[k]
			if !ok {
				*lost = append(*lost, path+"/"+k)
				continue
			}
			walk(path+"/"+k, x, y, lost, changed)
		}
		for k := range bv {
			if _, ok := av[k]; !ok {
				*changed = append(*changed, path+"/"+k+" (added)")
			}
		}
	case []any:
		bv, ok := b.([]any)
		if !ok || len(bv) != len(av) {
			*changed = append(*changed, path)
			return
		}
		for i := range av {
			walk(fmt.Sprintf("%s/%d", path, i), av[i], bv[i], lost, changed)
		}
	default:
		if !reflect.DeepEqual(a, b) {
			*changed = append(*changed, path)
		}
	}
}

// TestDecodeSDCorePascalCaseProfile checks an interop assumption: the TossiCore NRF returns NF
// profiles serialised from an untagged struct, i.e. with Go field names ("NfInstanceId")
// instead of the 3GPP names ("nfInstanceId"). encoding/json matches keys case-insensitively,
// so the tagged types still read them.
func TestDecodeSDCorePascalCaseProfile(t *testing.T) {
	const body = `{"NfInstanceId":"8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b","NfType":"AMF",` +
		`"NfStatus":"REGISTERED","HeartBeatTimer":60,"Fqdn":"amf",` +
		`"PlmnList":[{"mcc":"001","mnc":"01"}]}`

	var g gen.NFProfile
	if err := json.Unmarshal([]byte(body), &g); err != nil {
		t.Fatal(err)
	}
	if g.NfInstanceId != "8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b" || g.NfType != gen.NFTypeAMF ||
		g.Fqdn == nil || *g.Fqdn != "amf" || g.HeartBeatTimer == nil || *g.HeartBeatTimer != 60 {
		t.Errorf("generated type did not read PascalCase keys: %+v", g)
	}

	var h hand.NFProfile
	if err := json.Unmarshal([]byte(body), &h); err != nil {
		t.Fatal(err)
	}
	if h.NfInstanceId != g.NfInstanceId || h.NfType != hand.NFTypeAMF || h.Fqdn != "amf" || h.HeartBeatTimer != 60 {
		t.Errorf("hand-written type did not read PascalCase keys: %+v", h)
	}
}
