// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package mlmodelmonitor is the Nnwdaf_MLModelMonitor service of the NWDAF containing the AnLF
// (TS 29.520 clause 4.7, TS 23.288 V18.13.0 clauses 6.2E.3 and 7.9, "AnLF-assisted MTLF ML
// Models Accuracy Monitoring"): the MTLF that provided a model subscribes to the accuracy the
// AnLF measures for it, and uses it to retrain.
//
// Subscriptions (MLModelMonitorSub) name the models by the modelUniqueId the MTLF gave them in
// Nnwdaf_MLModelProvision. The accuracy of a model is the share of its evaluated predictions
// that were correct (analytics/accuracy; how a prediction is judged correct is left to the
// implementation), over all horizons, in the accuracy monitor's window. A notification
// (MLModelMonitorNotify) carries, per model with at least MinEvaluated evaluated predictions,
// mlModelAcc (percent), inferenceNum and monitorInterval; accuMeetInd is true when every
// reported model reaches accuThreshold. With an Accuracy that implements IntervalAccuracy (the
// NWDAF's accuracy.Monitor) all three describe one interval, as TS 29.520 table 5.6.6.2.5-1 and
// TS 23.288 clauses 6.2E.3.3 step 6 and 7.9.4 do: from the model's registration (the AnLF
// registers a model when it starts using it, InstalledModel.Since) or from the last notification
// delivered for it, to now. mlModelAcc and the MinEvaluated gate count the predictions judged in
// that interval; inferenceNum the inferences performed in it (predictions made with the model,
// judged or not). Without IntervalAccuracy, mlModelAcc is over the accuracy window and
// inferenceNum is omitted (it cannot be measured; the judged count is not a substitute).
// A notification is sent every eventReportReq.repPeriod (default DefaultPeriod), and at once
// when accuMeetInd changes. Only the ACCURACY metric is provided; the other optional attributes
// (ML event filters, target UE, other reporting information) are refused, not ignored.
// Registrations (MLModelMonitorReg) are the MTLF's resource; this NWDAF registers the models it
// uses there as the consumer (mlmodel.Client RegisterAt), not here.
//
// Subscriptions are kept in memory: after an NWDAF restart the consumer's next update (PUT) gets
// 404 and it subscribes again. A subscription ends at eventReportReq.monDur (the MTLF renews it
// with every update, so that one it no longer renews ends). suppFeat is answered with "0": TS
// 29.520 table 5.6.8-1 defines no feature of this API. Aggregates only: models, keys and
// counts, nothing of a UE.
package mlmodelmonitor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/clock"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/google/uuid"
)

// API name and version (TS 29.520 Nnwdaf_MLModelMonitor).
const (
	API               = "nnwdaf-mlmodelmonitor"
	Version           = "v1"
	SubscriptionsPath = "/subscriptions"
)

// Defaults.
const (
	DefaultPeriod       = 10 * time.Minute
	DefaultInterval     = 30 * time.Second
	DefaultMinEvaluated = 30
	MinPeriod           = time.Minute
	maxSubscriptions    = 64
	maxModels           = 256
	metricAccuracy      = "ACCURACY"
)

// ReportingInformation is the subset of TS 29.523 ReportingInformation provided.
type ReportingInformation struct {
	RepPeriod *int       `json:"repPeriod,omitempty"`
	MonDur    *time.Time `json:"monDur,omitempty"`
}

// MLModelMonitorSub is MLModelMonitorSub (the attributes provided; the others are refused).
type MLModelMonitorSub struct {
	ModelIDs        []int                 `json:"modelIds"`
	NotificationURI string                `json:"notificationUri"`
	NotifCorrID     string                `json:"notifCorrId"`
	ModelMetric     *string               `json:"modelMetric,omitempty"`
	AccuThreshold   *int                  `json:"accuThreshold,omitempty"`
	EventReportReq  *ReportingInformation `json:"eventReportReq,omitempty"`
	SuppFeat        *string               `json:"suppFeat,omitempty"`
}

// MLModelAccuracyInfo is MLModelAccuracyInfo.
type MLModelAccuracyInfo struct {
	ModelID         int             `json:"modelId"`
	InferenceNum    *int            `json:"inferenceNum,omitempty"`
	ModelMetric     *string         `json:"modelMetric,omitempty"`
	MlModelAcc      *int            `json:"mlModelAcc,omitempty"`
	MonitorInterval *gen.TimeWindow `json:"monitorInterval,omitempty"`
}

// MLModelMonitorNotify is MLModelMonitorNotify.
type MLModelMonitorNotify struct {
	NotifCorrID    string                `json:"notifCorrId"`
	ModelAccuInfos []MLModelAccuracyInfo `json:"modelAccuInfos,omitempty"`
	AccuMeetInd    *bool                 `json:"accuMeetInd,omitempty"`
}

// InstalledModel is a model the AnLF uses, by its modelUniqueId; Since is when it started using
// it (and registered it at the MTLF), zero if unknown.
type InstalledModel struct {
	Key, ModelID string
	Since        time.Time
}

// Models gives the installed models by modelUniqueId (mlmodel.Client implements it).
type Models interface {
	InstalledByUID() map[int]InstalledModel
}

// Accuracy gives a model's evaluated and correct predictions (accuracy.Monitor implements it).
type Accuracy interface {
	TallyModel(key, modelID string) (evaluated, correct int, since time.Time)
}

// IntervalAccuracy is the accuracy and the inferences of a model over a notification interval
// (accuracy.Monitor implements it).
type IntervalAccuracy interface {
	TallyModelBetween(key, modelID string, from, to time.Time) (evaluated, correct int)
	Inferences(key, modelID string) uint64
}

// Notifier sends a notification to the consumer.
type Notifier interface {
	NotifyMonitor(ctx context.Context, uri string, body MLModelMonitorNotify) error
}

// Options configures a Service.
type Options struct {
	Models       Models
	Accuracy     Accuracy
	Notifier     Notifier
	Clock        clock.Clock
	NewID        func() string
	Interval     time.Duration // how often the subscriptions are checked
	MinEvaluated int
	// Root is the absolute URI of this API ({apiRoot}/nnwdaf-mlmodelmonitor/v1), for Location.
	Root string
}

type subscription struct {
	body     MLModelMonitorSub
	period   time.Duration
	next     time.Time
	lastMeet *bool
	// Per modelUniqueId, the start of the current interval (the last delivered notification) and
	// the model's inference count then; absent: the model's InstalledModel.Since and 0.
	from map[int]time.Time
	base map[int]uint64
	mid  map[int]string // the model each entry belongs to (a uid reused by a rebuilt MTLF registry)
}

// mark is what a delivered notification moves forward: per model, the end of its interval and
// the inference count at that end.
type mark struct {
	at    time.Time
	model map[int]markOf
}

type markOf struct {
	modelID string
	count   uint64
}

// Service keeps the subscriptions and sends the notifications.
type Service struct {
	o    Options
	mu   sync.Mutex
	subs map[string]*subscription
}

// New returns a Service; Run sends the notifications.
func New(o Options) *Service {
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
	if o.Interval <= 0 {
		o.Interval = DefaultInterval
	}
	if o.MinEvaluated <= 0 {
		o.MinEvaluated = DefaultMinEvaluated
	}
	if o.NewID == nil {
		o.NewID = uuid.NewString
	}
	return &Service{o: o, subs: map[string]*subscription{}}
}

// known are the MLModelMonitorSub attributes provided.
var known = map[string]bool{
	"modelIds": true, "notificationUri": true, "notifCorrId": true, "modelMetric": true,
	"accuThreshold": true, "eventReportReq": true, "suppFeat": true,
}

var reportingKnown = map[string]bool{"repPeriod": true, "monDur": true}

// decode checks a MLModelMonitorSub body.
func (s *Service) decode(raw []byte) (*subscription, *gen.ProblemDetails) {
	var attrs map[string]json.RawMessage
	if err := json.Unmarshal(raw, &attrs); err != nil {
		return nil, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "the body is not a JSON object")
	}
	var body MLModelMonitorSub
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, err.Error())
	}
	var bad, missing []gen.InvalidParam
	names := make([]string, 0, len(attrs))
	for k := range attrs {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		if !known[k] {
			bad = append(bad, problem.Param("/"+k, "not supported by this NWDAF"))
		}
	}
	if len(body.ModelIDs) == 0 {
		missing = append(missing, problem.Param("/modelIds", "required, at least one"))
	}
	if len(body.ModelIDs) > maxModels {
		bad = append(bad, problem.Param("/modelIds", fmt.Sprintf("at most %d models", maxModels)))
	}
	for i, id := range body.ModelIDs {
		if id < 0 {
			bad = append(bad, problem.Param(fmt.Sprintf("/modelIds/%d", i), "must not be negative"))
		}
	}
	if body.NotifCorrID == "" {
		missing = append(missing, problem.Param("/notifCorrId", "required"))
	}
	if u, err := url.Parse(body.NotificationURI); body.NotificationURI == "" || err != nil ||
		(u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		missing = append(missing, problem.Param("/notificationUri", "required, an http or https URI"))
	}
	if body.ModelMetric != nil && *body.ModelMetric != metricAccuracy {
		bad = append(bad, problem.Param("/modelMetric", "only ACCURACY is provided"))
	}
	if body.AccuThreshold != nil && (*body.AccuThreshold < 0 || *body.AccuThreshold > 100) {
		bad = append(bad, problem.Param("/accuThreshold", "must be between 0 and 100"))
	}
	if body.SuppFeat != nil {
		// TS 29.520 table 5.6.8-1 defines no feature of this API: the response names none.
		none := "0"
		body.SuppFeat = &none
	}
	sub := &subscription{body: body, period: DefaultPeriod}
	if v, ok := attrs["eventReportReq"]; ok {
		var rr map[string]json.RawMessage
		if err := json.Unmarshal(v, &rr); err != nil {
			bad = append(bad, problem.Param("/eventReportReq", "not an object"))
		}
		for k := range rr {
			if !reportingKnown[k] {
				bad = append(bad, problem.Param("/eventReportReq/"+k, "not supported by this NWDAF"))
			}
		}
		if r := body.EventReportReq; r != nil {
			if r.RepPeriod != nil {
				sub.period = time.Duration(*r.RepPeriod) * time.Second
				if sub.period < MinPeriod {
					bad = append(bad, problem.Param("/eventReportReq/repPeriod", fmt.Sprintf("at least %d s", int(MinPeriod.Seconds()))))
				}
			}
			if r.MonDur != nil && !r.MonDur.After(s.o.Clock.Now()) {
				bad = append(bad, problem.Param("/eventReportReq/monDur", "not in the future"))
			}
		}
	}
	switch {
	case len(missing) > 0:
		return nil, problem.New(http.StatusBadRequest, problem.MandatoryIEMissing, "mandatory attributes are missing or invalid", append(missing, bad...)...)
	case len(bad) > 0:
		return nil, problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "the subscription asks for what this NWDAF does not provide", bad...)
	}
	return sub, nil
}

// Create handles POST /subscriptions: the Location and the created body.
func (s *Service) Create(raw []byte) (string, string, *MLModelMonitorSub, *gen.ProblemDetails) {
	sub, pd := s.decode(raw)
	if pd != nil {
		return "", "", nil, pd
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.subs) >= maxSubscriptions {
		return "", "", nil, problem.New(http.StatusForbidden, problem.SystemFailure, "too many ML model monitoring subscriptions")
	}
	id := s.o.NewID()
	sub.next = s.o.Clock.Now()
	s.subs[id] = sub
	logger.ProducerLog.Infof("ML model monitoring: subscription %s for %d models", id, len(sub.body.ModelIDs))
	return id, s.o.Root + SubscriptionsPath + "/" + id, &sub.body, nil
}

// Update handles PUT /subscriptions/{id}.
func (s *Service) Update(id string, raw []byte) (*MLModelMonitorSub, *gen.ProblemDetails) {
	sub, pd := s.decode(raw)
	if pd != nil {
		return nil, pd
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	old, ok := s.subs[id]
	if !ok {
		return nil, problem.New(http.StatusNotFound, problem.SubscriptionNotFound, "no such subscription")
	}
	sub.next, sub.lastMeet, sub.from, sub.base, sub.mid = old.next, old.lastMeet, old.from, old.base, old.mid
	if sub.period < old.period && sub.next.After(s.o.Clock.Now().Add(sub.period)) {
		sub.next = s.o.Clock.Now()
	}
	s.subs[id] = sub
	return &sub.body, nil
}

// Delete handles DELETE /subscriptions/{id}.
func (s *Service) Delete(id string) *gen.ProblemDetails {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.subs[id]; !ok {
		return problem.New(http.StatusNotFound, problem.SubscriptionNotFound, "no such subscription")
	}
	delete(s.subs, id)
	return nil
}

// report is the notification of a subscription now, or false when none of its models has
// enough evaluated predictions.
func (s *Service) report(sub *subscription, now time.Time) (MLModelMonitorNotify, mark, bool) {
	n := MLModelMonitorNotify{NotifCorrID: sub.body.NotifCorrID}
	mk := mark{at: now, model: map[int]markOf{}}
	installed := map[int]InstalledModel{}
	if s.o.Models != nil {
		installed = s.o.Models.InstalledByUID()
	}
	meet := true
	metric := metricAccuracy
	ia, interval := s.o.Accuracy.(IntervalAccuracy)
	for _, uid := range sub.body.ModelIDs {
		m, ok := installed[uid]
		if !ok || s.o.Accuracy == nil {
			continue
		}
		var info MLModelAccuracyInfo
		var evaluated, correct int
		if interval {
			from, base := m.Since, uint64(0)
			if t, ok := sub.from[uid]; ok && sub.mid[uid] == m.ModelID {
				from, base = t, sub.base[uid]
			}
			if from.IsZero() {
				continue // when the model was started is not known: no interval
			}
			evaluated, correct = ia.TallyModelBetween(m.Key, m.ModelID, from, now)
			total := ia.Inferences(m.Key, m.ModelID)
			if evaluated < s.o.MinEvaluated || total < base {
				continue
			}
			num := int(total - base)
			info = MLModelAccuracyInfo{
				ModelID: uid, InferenceNum: &num,
				MonitorInterval: &gen.TimeWindow{StartTime: from.UTC(), StopTime: now.UTC()},
			}
			mk.model[uid] = markOf{m.ModelID, total}
		} else {
			var since time.Time
			evaluated, correct, since = s.o.Accuracy.TallyModel(m.Key, m.ModelID)
			if evaluated < s.o.MinEvaluated {
				continue
			}
			info = MLModelAccuracyInfo{ModelID: uid}
			if !since.IsZero() {
				info.MonitorInterval = &gen.TimeWindow{StartTime: since.UTC(), StopTime: now.UTC()}
			}
		}
		acc := int(float64(100*correct)/float64(evaluated) + 0.5)
		info.ModelMetric, info.MlModelAcc = &metric, &acc
		if sub.body.AccuThreshold != nil && acc < *sub.body.AccuThreshold {
			meet = false
		}
		n.ModelAccuInfos = append(n.ModelAccuInfos, info)
	}
	if len(n.ModelAccuInfos) == 0 {
		return n, mk, false
	}
	n.AccuMeetInd = &meet
	return n, mk, true
}

// Check sends the notifications due at now: periodic ones, and any whose accuMeetInd changed.
func (s *Service) Check(ctx context.Context, now time.Time) {
	type due struct {
		id, uri string
		body    MLModelMonitorNotify
		mark    mark
	}
	var out []due
	s.mu.Lock()
	for id, sub := range s.subs {
		if r := sub.body.EventReportReq; r != nil && r.MonDur != nil && !now.Before(*r.MonDur) {
			delete(s.subs, id)
			logger.ProducerLog.Infof("ML model monitoring: subscription %s ended (monDur reached)", id)
			continue
		}
		n, mk, ok := s.report(sub, now)
		if !ok {
			continue
		}
		changed := sub.lastMeet != nil && *sub.lastMeet != *n.AccuMeetInd
		if now.Before(sub.next) && !changed {
			continue
		}
		// lastMeet and next move before delivery: a failed notification (also a change of
		// accuMeetInd) is sent again at the next period, not at every check (a consumer that is
		// down is not hammered); its interval is kept (advance runs only after a delivery).
		meet := *n.AccuMeetInd
		sub.lastMeet = &meet
		sub.next = now.Add(sub.period)
		out = append(out, due{id, sub.body.NotificationURI, n, mk})
	}
	s.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	for _, d := range out {
		if s.o.Notifier == nil {
			continue
		}
		if err := s.o.Notifier.NotifyMonitor(ctx, d.uri, d.body); err != nil {
			logger.ProducerLog.Warnf("ML model monitoring: notify %s: %v", d.id, err)
			continue
		}
		logger.ProducerLog.Infof("ML model monitoring: notified %s of %d models (accuracy met: %t)", d.id, len(d.body.ModelAccuInfos), *d.body.AccuMeetInd)
		s.advance(d.id, d.mark)
	}
}

// advance starts the next interval of the models a delivered notification reported on (a failed
// one keeps the interval, so its successor reports the whole of it).
func (s *Service) advance(id string, mk mark) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.subs[id]
	if !ok || len(mk.model) == 0 {
		return
	}
	if sub.from == nil {
		sub.from, sub.base, sub.mid = map[int]time.Time{}, map[int]uint64{}, map[int]string{}
	}
	for uid, m := range mk.model {
		sub.from[uid], sub.base[uid], sub.mid[uid] = mk.at, m.count, m.modelID
	}
}

// Run checks the subscriptions every Interval until ctx ends.
func (s *Service) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.o.Clock.After(s.o.Interval):
		}
		s.Check(ctx, s.o.Clock.Now())
	}
}
