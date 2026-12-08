// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// TestBuiltinKindsMatchCatalogue: New's kinds are exactly the catalogue's, in its order, so there
// is no catalogue kind without an implementation and no implementation outside the catalogue.
// Only the SMF can be read back (restart recovery keeps an SMF subscription, replaces an AMF one).
func TestBuiltinKindsMatchCatalogue(t *testing.T) {
	kinds := builtinKinds(Options{})
	got := make([]eekind.Info, 0, len(kinds))
	for _, k := range kinds {
		got = append(got, k.info())
	}
	if !reflect.DeepEqual(got, eekind.All) {
		t.Errorf("built-in kinds %+v, want eekind.All %+v", got, eekind.All)
	}
	for _, k := range kinds {
		_, canRead := k.(reader)
		if want := k.info().Kind == store.KindSMFEventExposure; canRead != want {
			t.Errorf("%s: reader %t, want %t", k.info().Kind, canRead, want)
		}
	}
}

// stubKind is a producerKind with only its metadata, for the construction checks.
type stubKind struct{ meta eekind.Info }

func (k stubKind) info() eekind.Info { return k.meta }
func (stubKind) enabled() bool       { return false }
func (stubKind) events() []string    { return nil }

func (stubKind) subscribe(context.Context, store.Subscription, string, time.Time) ([]byte, created, error) {
	return nil, created{}, nil
}

func (stubKind) renew(context.Context, store.Subscription, string, time.Time) (consumer.Renewed, error) {
	return consumer.Renewed{}, nil
}

func (stubKind) unsubscribe(context.Context, string) ([]interop.Deviation, error) { return nil, nil }

func (stubKind) decode([]byte) (notice, error) { return notice{}, nil }

// TestNewManagerRefusesConflictingKinds: kinds whose metadata conflict or is invalid stop the
// construction with a message naming the problem.
func TestNewManagerRefusesConflictingKinds(t *testing.T) {
	amf, smf := eekind.All[0], eekind.All[1]
	for name, tc := range map[string]struct {
		kinds []producerKind
		want  string
	}{
		"the same kind twice":     {[]producerKind{stubKind{amf}, stubKind{amf}}, "same kind AMF_EE"},
		"the same callback twice": {[]producerKind{stubKind{amf}, stubKind{func() eekind.Info { s := smf; s.Callback = amf.Callback; return s }()}}, "same callback segment"},
		"an invalid NF type":      {[]producerKind{stubKind{func() eekind.Info { a := amf; a.NfType = "NOPE"; return a }()}}, "not a TS 29.510 NFType"},
	} {
		func() {
			defer func() {
				r := recover()
				if msg, _ := r.(string); !strings.Contains(msg, "datacollection: producer kinds: ") || !strings.Contains(msg, tc.want) {
					t.Errorf("%s: panic %v, want one naming %q", name, r, tc.want)
				}
			}()
			newManager(Options{}, tc.kinds)
		}()
	}
}

// TestNotices: how each kind's notification body maps onto the notice the manager checks,
// stores and counts, for absent, empty and unknown values.
func TestNotices(t *testing.T) {
	ts := time.Date(2026, 10, 19, 12, 0, 5, 0, time.UTC)
	corr := "c1"
	cases := []struct {
		name string
		got  notice
		want notice
	}{
		{
			"AMF: no notifyCorrelationId, no reportList", amfNotice(gen.AmfEventNotification{}),
			notice{corrIDPointer: "/notifyCorrelationId"},
		},
		{"AMF: reports, an unknown event, an unknown access and state kept as sent", amfNotice(gen.AmfEventNotification{
			NotifyCorrelationId: &corr, ReportList: &[]gen.AmfEventReport{
				{Type: gen.REGISTRATIONSTATEREPORT, TimeStamp: ts, RmInfoList: &[]gen.RmInfo{{RmState: rmRegistered, AccessType: access3GPP}}},
				{Type: gen.CONNECTIVITYSTATEREPORT, CmInfoList: &[]gen.CmInfo{{CmState: "WEIRD", AccessType: "X_ACCESS"}}},
				{Type: gen.LOCATIONREPORT, TimeStamp: ts, RmInfoList: &[]gen.RmInfo{{RmState: rmRegistered, AccessType: access3GPP}}},
			},
		}), notice{corrID: &corr, corrIDPointer: "/notifyCorrelationId", reports: []report{
			{event: evRegistration, at: ts, states: []accessState{{access3GPP, rmRegistered}}},
			{event: string(gen.CONNECTIVITYSTATEREPORT), states: []accessState{{"X_ACCESS", "WEIRD"}}},
			{event: string(gen.LOCATIONREPORT), at: ts}, // states only for registration and connectivity reports
		}}},
		{"SMF: no eventNotifs", smfNotice(gen.NsmfEventExposureNotification{NotifId: "c1"}), notice{missingIE: "/eventNotifs"}},
		{
			"SMF: empty notifId, empty eventNotifs", smfNotice(gen.NsmfEventExposureNotification{EventNotifs: []gen.NsmfEventNotification{}}),
			notice{corrIDPointer: "/notifId", reports: []report{}},
		},
		{"SMF: reports carry no states", smfNotice(gen.NsmfEventExposureNotification{NotifId: "c1", EventNotifs: []gen.NsmfEventNotification{
			{Event: gen.SmfEventPDUSESEST, TimeStamp: ts}, {Event: "SOMETHING_NEW"},
		}}), notice{corrID: &corr, corrIDPointer: "/notifId", reports: []report{
			// Every PDU_SES_EST carries its identity for the sink, here empty (it withholds the window).
			{event: string(gen.SmfEventPDUSESEST), at: ts, session: &sessionReport{}}, {event: "SOMETHING_NEW"},
		}}},
	}
	for _, tc := range cases {
		if !reflect.DeepEqual(tc.got, tc.want) {
			t.Errorf("%s:\n got  %+v\n want %+v", tc.name, tc.got, tc.want)
		}
	}
}

// testInfo is valid metadata of a kind outside the catalogue.
var testInfo = eekind.Info{Kind: "TEST_EE", NfType: gen.NFTypeUDM, Service: gen.ServiceNameNudmEe, Callback: "test-events"}

// TestMatchCatalogue: the kinds New is given must be the catalogue, one per entry, with its
// metadata and in its order; each difference is named.
func TestMatchCatalogue(t *testing.T) {
	amf, smf, upf := eekind.All[0], eekind.All[1], eekind.All[2]
	altered := amf
	altered.Callback = "amf-notifications"
	for name, tc := range map[string]struct {
		kinds []producerKind
		want  []string // nil: no error
	}{
		"exactly the catalogue":       {[]producerKind{stubKind{amf}, stubKind{smf}, stubKind{upf}}, nil},
		"an entry with no kind":       {[]producerKind{stubKind{amf}, stubKind{smf}}, []string{"UPF_EE has no implementation"}},
		"a kind not in the catalogue": {[]producerKind{stubKind{amf}, stubKind{smf}, stubKind{upf}, stubKind{testInfo}}, []string{"TEST_EE is not in the catalogue"}},
		"a kind twice":                {[]producerKind{stubKind{amf}, stubKind{amf}, stubKind{smf}, stubKind{upf}}, []string{"AMF_EE is registered twice"}},
		"other metadata":              {[]producerKind{stubKind{altered}, stubKind{smf}, stubKind{upf}}, []string{"AMF_EE has metadata", "amf-notifications"}},
		"another order":               {[]producerKind{stubKind{smf}, stubKind{amf}, stubKind{upf}}, []string{"not in the catalogue's order"}},
		"two differences":             {[]producerKind{stubKind{testInfo}}, []string{"TEST_EE is not in the catalogue", "AMF_EE has no implementation", "SMF_EE has no implementation", "UPF_EE has no implementation"}},
	} {
		err := matchCatalogue(tc.kinds, eekind.All)
		if len(tc.want) == 0 {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		for _, w := range tc.want {
			if err == nil || !strings.Contains(err.Error(), w) {
				t.Errorf("%s: %v, want an error naming %q", name, err, w)
			}
		}
	}
}

// newPanics returns what New panics with ("" for no panic) while the catalogue is catalogue; the
// catalogue is restored afterwards.
func newPanics(t *testing.T, catalogue []eekind.Info) (msg string) {
	t.Helper()
	saved := eekind.All
	eekind.All = catalogue
	defer func() {
		eekind.All = saved
		msg, _ = recover().(string)
	}()
	New(Options{})
	return ""
}

// TestNewRefusesAMismatchedCatalogue: the production constructor stops, naming the problem, when
// the catalogue has an entry without a built-in kind, or lacks the entry of a built-in kind.
func TestNewRefusesAMismatchedCatalogue(t *testing.T) {
	amf, smf, upf := eekind.All[0], eekind.All[1], eekind.All[2]
	if msg := newPanics(t, []eekind.Info{amf, smf, upf, testInfo}); !strings.Contains(msg, "do not match internal/eekind") ||
		!strings.Contains(msg, "TEST_EE has no implementation") {
		t.Errorf("an entry with no implementation: panic %q", msg)
	}
	if msg := newPanics(t, []eekind.Info{amf}); !strings.Contains(msg, "SMF_EE is not in internal/eekind") {
		t.Errorf("a built-in kind outside the catalogue: panic %q", msg)
	}
	if msg := newPanics(t, eekind.All); msg != "" {
		t.Errorf("the catalogue itself: panic %q", msg)
	}
}

// TestNewManagerAcceptsATestKind: the test constructor takes a kind outside the catalogue, so
// that a test kind can run the shared manager lifecycle.
func TestNewManagerAcceptsATestKind(t *testing.T) {
	m := newManager(Options{}, []producerKind{stubKind{testInfo}})
	if len(m.kinds) != 1 || m.byKind["TEST_EE"] == nil {
		t.Errorf("kinds %v", m.kinds)
	}
}
