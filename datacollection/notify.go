// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// Event Exposure notifications and immediate reports. They are processed in memory: checked,
// decoded into event types and states, and counted. Nothing of them is stored (privacy rule:
// zero-day retention of raw UE-level payloads at rest); the decoded identities are discarded.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
)

// Results of nwdaf_ee_notifications_total.
const (
	resultAccepted            = "accepted"
	resultDuplicate           = "duplicate"
	resultUnknownSubscription = "unknown_subscription"
	resultInvalid             = "invalid"
	resultStoreError          = "store_error"
	resultUnexpectedEvent     = "unexpected_event"
	// eventOther labels reports of events that were not subscribed.
	eventOther = "other"
)

// report is one event report of a notification or create response, as the manager counts it,
// for every kind. It holds no UE identity.
type report struct {
	// event is the event type as the producer named it, subscribed or not.
	event string
	// at is the producer's timestamp of the report; zero when the report has none.
	at time.Time
	// states are the UE states per access type the report carries; empty when it carries none
	// (today only the AMF's rmInfoList and cmInfoList, amfStates).
	states []accessState
	// slice (or tai) and ues are the S-NSSAI area (or the one-TAI tracking area list) and
	// numberOfUes of an AMF UES_IN_AREA_REPORT; nil otherwise.
	slice *gen.Snssai
	tai   *gen.Tai
	ues   *int
	// usage is the session usage of a UPF USER_DATA_USAGE_MEASURES report; nil otherwise.
	usage *Usage
	// cell is the UE's TAI and cell of an AMF LOCATION_REPORT, with the SUPI, which is handed to
	// the UeCells sink (ueprivate: replaced there by a per-window pseudonym) and to nothing else:
	// it is never stored, logged or counted. nil otherwise.
	cell *cellReport
	// session is the identity of an SMF PDU_SES_EST report (a successful establishment):
	// transient like cell, handed to Options.UeSessions only.
	session *sessionReport
}

// sessionReport is one PDU_SES_EST as reported: SUPI (pseudonymised at once by the sink), DNN and
// PDU session ID, each "" or nil when the report lacks it (the sink then withholds the window).
type sessionReport struct {
	supi, dnn string
	pduSeID   *int
}

// cellReport is the location of one LOCATION_REPORT: transient, see report.cell.
type cellReport struct {
	supi string
	tai  gen.Tai
	cell string
}

// accessState is a UE state of one access type (TS 29.571 AccessType), the dimension of
// nwdaf_ee_report_states_total. A state means nothing without its access: the AMF lists every
// access type, and an unused one reads DEREGISTERED or IDLE.
type accessState struct{ access, state string }

// StateRecorder is optionally implemented by a Recorder (metrics.Metrics does): it counts the
// UE states of accepted AMF reports, an aggregate with a fixed label set and no UE identity. It
// lets a live check tell REGISTERED from DEREGISTERED reports without running a command in the
// NWDAF's container.
type StateRecorder interface {
	ObserveEEReportState(kind, event, access, state, source string)
}

// reportStates and reportAccesses are the label values; any other value is counted as eventOther.
var (
	reportStates   = []string{"REGISTERED", "DEREGISTERED", "CONNECTED", "IDLE"}
	reportAccesses = []string{"3GPP_ACCESS", "NON_3GPP_ACCESS"}
)

// AmfNotification handles a Namf_EventExposure Notify (TS 29.518 §5.3.2.4) received at
// /nnwdaf-callback/v1/amf-events/{corrID}. It returns nil (answer 204) or
// the ProblemDetails to send:
//   - 404 SUBSCRIPTION_NOT_FOUND for a correlation ID that is not one of the NWDAF's AMF
//     subscriptions (TS 29.500 Table 5.2.7.2-1); TS 29.518 §5.3.2.4.1 has the AMF then
//     consider its subscription terminated;
//   - 400 MANDATORY_IE_MISSING without notifyCorrelationId, 400 MANDATORY_IE_INCORRECT
//     when it differs from the path;
//   - 500 SYSTEM_FAILURE when, before the records of a previous run are recovered, the store
//     cannot say whether the correlation ID is one of them, so that the AMF may retry.
//
// Reports of an event type the NWDAF did not subscribe to are accepted and counted as
// unexpected. A resend within the duplicate window (recent.go) is answered 204 and counted as
// a duplicate.
func (m *Manager) AmfNotification(ctx context.Context, corrID string, raw []byte, n gen.AmfEventNotification) *gen.ProblemDetails {
	return m.notification(ctx, store.KindAMFEventExposure, corrID, raw, amfNotice(n))
}

// SmfNotification handles an Nsmf_EventExposure Notify (TS 29.508 §4.2.2) received at
// /nnwdaf-callback/v1/smf-events/{corrID}, with the rules of AmfNotification;
// notifId and eventNotifs are mandatory (YAML "required"). ackUri is not acted on.
func (m *Manager) SmfNotification(ctx context.Context, corrID string, raw []byte, n gen.NsmfEventExposureNotification) *gen.ProblemDetails {
	return m.notification(ctx, store.KindSMFEventExposure, corrID, raw, smfNotice(n))
}

// Notify handles a notification of the producer kind kind received at that kind's callback
// (callback.EventNotify), with raw the JSON body as received. The kind decodes raw into its
// generated notification type: a body that does not decode returns the decoding error and nothing
// is counted, as for a body the callback could not read (the caller answers 400
// INVALID_MSG_FORMAT, sbi.DecodeProblem). Otherwise the rules of AmfNotification apply, and Notify
// returns nil (answer 204) or the ProblemDetails to send. A kind this manager does not have is
// answered 404 SUBSCRIPTION_NOT_FOUND, uncounted.
func (m *Manager) Notify(ctx context.Context, kind store.Kind, corrID string, raw []byte) (*gen.ProblemDetails, error) {
	k := m.byKind[kind]
	if k == nil {
		return problem.New(http.StatusNotFound, problem.SubscriptionNotFound, "no such subscription"), nil
	}
	n, err := k.decode(raw)
	if err != nil {
		return nil, err
	}
	return m.notification(ctx, kind, corrID, raw, n), nil
}

// notification applies the callback rules of AmfNotification to a notification of any kind, in
// this order: a missing mandatory attribute (400, before the lookup); an unknown correlation ID
// (404); a missing or different correlation ID in the body (400); then it is accepted.
func (m *Manager) notification(ctx context.Context, kind store.Kind, corrID string, raw []byte, n notice) *gen.ProblemDetails {
	if n.missingIE != "" {
		m.observeNotification(kind, resultInvalid)
		return problem.New(http.StatusBadRequest, problem.MandatoryIEMissing, strings.TrimPrefix(n.missingIE, "/")+" is missing",
			problem.Param(n.missingIE, "missing"))
	}
	m.mu.Lock()
	e := m.byCorr[corrID]
	var producer string
	known := e != nil && e.sub.Kind == kind && !m.gone[corrID]
	if known {
		producer = e.sub.ProducerNfInstanceID // immutable after create
	}
	m.mu.Unlock()
	if !known && !m.recovered.Load() {
		var err error
		if producer, known, err = m.storedSubscription(ctx, kind, corrID); err != nil {
			// Not known to be unknown: a 404 would end a subscription recovery may keep.
			m.observeNotification(kind, resultStoreError)
			logger.EeLog.Warnf("store: look up %s subscription %s before recovery: %v", kind, corrID, err)
			return problem.New(http.StatusInternalServerError, problem.SystemFailure, "")
		}
	}
	switch {
	case !known:
		m.observeNotification(kind, resultUnknownSubscription)
		return problem.New(http.StatusNotFound, problem.SubscriptionNotFound, "no such subscription")
	case n.corrID == nil:
		m.observeNotification(kind, resultInvalid)
		return problem.New(http.StatusBadRequest, problem.MandatoryIEMissing, "the correlation identifier is missing",
			problem.Param(n.corrIDPointer, "missing"))
	case *n.corrID != corrID:
		m.observeNotification(kind, resultInvalid)
		return problem.New(http.StatusBadRequest, problem.MandatoryIEIncorrect,
			"the correlation identifier does not match the notification URI", problem.Param(n.corrIDPointer, "does not match the URI"))
	}
	m.accept(ctx, kind, corrID, producer, store.SourceNotify, raw, n.reports)
	return nil
}

// storedSubscription looks a correlation ID up in the store, before the records of a previous
// run have been recovered (Manager.recoverStored): a subscription the recovery may keep is not
// unknown, and a 404 would make its producer end it (TS 29.518 §5.3.2.4.1; the TossiCore SMF's
// notifier likewise). It returns the producer's NF instance ID, and an error when the store
// cannot say (for instance before it is connected), which the caller answers 500.
func (m *Manager) storedSubscription(ctx context.Context, kind store.Kind, corrID string) (string, bool, error) {
	sctx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
	defer cancel()
	s, err := m.opts.Store.Subscriptions().Get(sctx, corrID)
	switch {
	case errors.Is(err, store.ErrNotFound):
		return "", false, nil
	case err != nil:
		return "", false, err
	case s.Kind != kind || s.State == store.StateGone:
		return "", false, nil
	}
	return s.ProducerNfInstanceID, true, nil
}

// acceptImmediate counts the immediate reports of a create response (the AMF's 201; TS 23.288
// §6.2.2.2 NOTE 3) like a notification. They are not stored.
func (m *Manager) acceptImmediate(e *entry, im *immediate) {
	if len(im.reports) == 0 {
		return
	}
	m.accept(context.Background(), e.sub.Kind, e.sub.CorrID, e.sub.ProducerNfInstanceID, store.SourceImmediate, im.body, im.reports)
}

// accept counts one notification or set of immediate reports, in memory only: raw is used for
// the duplicate check (its digest) and dropped. A notification also sets its subscription's
// lastNotificationAt.
func (m *Manager) accept(ctx context.Context, kind store.Kind, corrID, producer, source string, raw []byte, reports []report) {
	now := m.opts.Clock.Now()
	first := true
	if input, err := store.NotificationIDInput(kind, corrID, producer, raw); err == nil {
		first = m.recent.first(input, now)
		clear(input) // the canonical body (the SUPI in it included) is not kept
	} else {
		logger.EeLog.Debugf("%s notification for %s: not canonical JSON; counted without the duplicate check", kind, corrID)
	}
	subscribed := m.subscribedEvents(kind)
	unexpected := 0
	for _, r := range reports {
		if !slices.Contains(subscribed, r.event) {
			unexpected++
			logger.EeLog.Debugf("%s report of event %s, which was not subscribed, accepted (%s)", kind, r.event, corrID)
		}
	}
	if source == store.SourceNotify {
		if first {
			m.observeNotification(kind, resultAccepted)
		} else {
			m.observeNotification(kind, resultDuplicate)
		}
		for i := 0; i < unexpected; i++ {
			m.observeNotification(kind, resultUnexpectedEvent)
		}
		sctx, cancel := context.WithTimeout(ctx, m.opts.OperationTimeout)
		if err := m.opts.Store.Subscriptions().TouchNotification(sctx, corrID, now); err != nil {
			logger.EeLog.Debugf("store: touch %s: %v", corrID, err)
		}
		cancel()
	}
	if first && m.opts.Tap != nil {
		m.opts.Tap(kind, corrID, source, raw)
	}
	if first && m.opts.UesInArea != nil {
		for _, r := range reports {
			if r.ues == nil || !slices.Contains(subscribed, r.event) {
				continue
			}
			switch ta, ok := m.opts.UesInArea.(TASink); {
			case r.slice != nil:
				m.opts.UesInArea.ObserveUesInArea(producer, *r.slice, *r.ues, r.at)
			case r.tai != nil && ok:
				ta.ObserveUesInTA(producer, *r.tai, *r.ues, r.at)
			}
		}
	}
	if first && m.opts.UeCells != nil {
		for _, r := range reports {
			if r.cell != nil && slices.Contains(subscribed, r.event) {
				m.opts.UeCells.ObserveCell(r.cell.supi, r.cell.tai, r.cell.cell)
			}
		}
	}
	if first && m.opts.UeSessions != nil {
		for _, r := range reports {
			if r.session != nil && slices.Contains(subscribed, r.event) {
				m.opts.UeSessions.ObserveEstablishment(SessionEstablishment{
					Subscription: corrID, Producer: producer, SUPI: r.session.supi, DNN: r.session.dnn,
					PDUSessionID: r.session.pduSeID, At: r.at,
				})
			}
		}
	}
	if first && m.opts.UserPlane != nil {
		for _, r := range reports {
			if r.usage != nil && slices.Contains(subscribed, r.event) {
				m.opts.UserPlane.ObserveUsage(producer, *r.usage)
			}
		}
	}
	if first && m.opts.Recorder != nil {
		for _, r := range reports {
			// The label is one of the subscribed events: the event string comes from the
			// producer, and any other value would add a series.
			event := r.event
			if !slices.Contains(subscribed, event) {
				event = eventOther
			}
			m.opts.Recorder.ObserveEEReport(string(kind), event)
			if sr, ok := m.opts.Recorder.(StateRecorder); ok && event != eventOther {
				for _, as := range r.states {
					access, st := as.access, as.state
					if !slices.Contains(reportAccesses, access) {
						access = eventOther
					}
					if !slices.Contains(reportStates, st) {
						st = eventOther
					}
					sr.ObserveEEReportState(string(kind), event, access, st, source)
				}
			}
		}
	}
}

func (m *Manager) observeNotification(kind store.Kind, result string) {
	if m.opts.Recorder != nil {
		m.opts.Recorder.ObserveEENotification(string(kind), result)
	}
}

// RawBody decodes a JSON body into V and keeps the bytes as received, so that a
// notification is stored exactly as the producer sent it.
type RawBody[V any] struct {
	Value V
	Raw   []byte
}

// UnmarshalJSON implements json.Unmarshaler.
func (r *RawBody[V]) UnmarshalJSON(b []byte) error {
	r.Raw = append([]byte(nil), b...)
	return json.Unmarshal(b, &r.Value)
}
