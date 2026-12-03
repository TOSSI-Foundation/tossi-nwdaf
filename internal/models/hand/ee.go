// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package hand

import (
	"encoding/json"
	"time"
)

// TS 29.518 Namf_EventExposure subset.

type AmfEventType string

const (
	AmfEventRegistrationStateReport AmfEventType = "REGISTRATION_STATE_REPORT"
	AmfEventConnectivityStateReport AmfEventType = "CONNECTIVITY_STATE_REPORT"
	AmfEventPresenceInAoiReport     AmfEventType = "PRESENCE_IN_AOI_REPORT"
	AmfEventLocationReport          AmfEventType = "LOCATION_REPORT"
)

type AmfEventTrigger string

const (
	AmfEventTriggerOneTime    AmfEventTrigger = "ONE_TIME"
	AmfEventTriggerContinuous AmfEventTrigger = "CONTINUOUS"
	AmfEventTriggerPeriodic   AmfEventTrigger = "PERIODIC"
)

type AmfEvent struct {
	Type          AmfEventType    `json:"type"`
	ImmediateFlag *bool           `json:"immediateFlag,omitempty"`
	AreaList      json.RawMessage `json:"areaList,omitempty"`
	MaxReports    *int            `json:"maxReports,omitempty"`
}

type AmfEventMode struct {
	Trigger    AmfEventTrigger `json:"trigger"`
	MaxReports *int            `json:"maxReports,omitempty"`
	Expiry     *time.Time      `json:"expiry,omitempty"`
	RepPeriod  *int            `json:"repPeriod,omitempty"`
}

type AmfEventSubscription struct {
	EventList                     []AmfEvent    `json:"eventList"`
	EventNotifyUri                string        `json:"eventNotifyUri"`
	NotifyCorrelationId           string        `json:"notifyCorrelationId"`
	NfId                          string        `json:"nfId"`
	SubsChangeNotifyUri           string        `json:"subsChangeNotifyUri,omitempty"`
	SubsChangeNotifyCorrelationId string        `json:"subsChangeNotifyCorrelationId,omitempty"`
	Supi                          string        `json:"supi,omitempty"`
	GroupId                       string        `json:"groupId,omitempty"`
	AnyUE                         *bool         `json:"anyUE,omitempty"`
	Options                       *AmfEventMode `json:"options,omitempty"`
	SourceNfType                  NFType        `json:"sourceNfType,omitempty"`
}

type AmfCreateEventSubscription struct {
	Subscription      AmfEventSubscription `json:"subscription"`
	SupportedFeatures string               `json:"supportedFeatures,omitempty"`
}

type AmfEventState struct {
	Active         bool `json:"active"`
	RemainReports  *int `json:"remainReports,omitempty"`
	RemainDuration *int `json:"remainDuration,omitempty"`
}

type RmInfo struct {
	RmState    string `json:"rmState"`
	AccessType string `json:"accessType"`
}

type CmInfo struct {
	CmState    string `json:"cmState"`
	AccessType string `json:"accessType"`
}

type AmfEventReport struct {
	Type           AmfEventType    `json:"type"`
	State          AmfEventState   `json:"state"`
	TimeStamp      time.Time       `json:"timeStamp"`
	SubscriptionId string          `json:"subscriptionId,omitempty"`
	AnyUe          *bool           `json:"anyUe,omitempty"`
	Supi           string          `json:"supi,omitempty"`
	Gpsi           string          `json:"gpsi,omitempty"`
	Pei            string          `json:"pei,omitempty"`
	AreaList       json.RawMessage `json:"areaList,omitempty"`
	Location       json.RawMessage `json:"location,omitempty"`
	AccessTypeList []string        `json:"accessTypeList,omitempty"`
	RmInfoList     []RmInfo        `json:"rmInfoList,omitempty"`
	CmInfoList     []CmInfo        `json:"cmInfoList,omitempty"`
	Reachability   string          `json:"reachability,omitempty"`
}

type AmfCreatedEventSubscription struct {
	Subscription      AmfEventSubscription `json:"subscription"`
	SubscriptionId    string               `json:"subscriptionId"`
	ReportList        []AmfEventReport     `json:"reportList,omitempty"`
	SupportedFeatures string               `json:"supportedFeatures,omitempty"`
}

type AmfEventNotification struct {
	NotifyCorrelationId           string           `json:"notifyCorrelationId,omitempty"`
	SubsChangeNotifyCorrelationId string           `json:"subsChangeNotifyCorrelationId,omitempty"`
	ReportList                    []AmfEventReport `json:"reportList,omitempty"`
}

// AmfUpdateEventOptionItem modifies /options/expiry (the only option the NWDAF patches).
type AmfUpdateEventOptionItem struct {
	Op    PatchOperation `json:"op"`
	Path  string         `json:"path"`
	Value time.Time      `json:"value"`
}

type AmfUpdatedEventSubscription struct {
	Subscription AmfEventSubscription `json:"subscription"`
	ReportList   []AmfEventReport     `json:"reportList,omitempty"`
}

// TS 29.508 Nsmf_EventExposure subset.

type SmfEvent string

const (
	SmfEventPduSesEst SmfEvent = "PDU_SES_EST"
	SmfEventPduSesRel SmfEvent = "PDU_SES_REL"
	SmfEventUeIpCh    SmfEvent = "UE_IP_CH"
	SmfEventUpfInfo   SmfEvent = "UPF_INFO"
)

type SmfEventSubscription struct {
	Event SmfEvent `json:"event"`
}

type NsmfEventExposure struct {
	Supi              string                 `json:"supi,omitempty"`
	Gpsi              string                 `json:"gpsi,omitempty"`
	AnyUeInd          *bool                  `json:"anyUeInd,omitempty"`
	GroupId           string                 `json:"groupId,omitempty"`
	PduSeId           *int                   `json:"pduSeId,omitempty"`
	Dnn               string                 `json:"dnn,omitempty"`
	Snssai            *Snssai                `json:"snssai,omitempty"`
	NfId              string                 `json:"nfId,omitempty"`
	SubId             string                 `json:"subId,omitempty"`
	NotifId           string                 `json:"notifId"`
	NotifUri          string                 `json:"notifUri"`
	EventSubs         []SmfEventSubscription `json:"eventSubs"`
	ImmeRep           *bool                  `json:"ImmeRep,omitempty"` // capital I as in TS 29.508
	NotifMethod       string                 `json:"notifMethod,omitempty"`
	MaxReportNbr      *int                   `json:"maxReportNbr,omitempty"`
	Expiry            *time.Time             `json:"expiry,omitempty"`
	RepPeriod         *int                   `json:"repPeriod,omitempty"`
	SupportedFeatures string                 `json:"supportedFeatures,omitempty"`
}

type SmfEventNotification struct {
	Event       SmfEvent        `json:"event"`
	TimeStamp   time.Time       `json:"timeStamp"`
	Supi        string          `json:"supi,omitempty"`
	Gpsi        string          `json:"gpsi,omitempty"`
	PduSeId     *int            `json:"pduSeId,omitempty"`
	Dnn         string          `json:"dnn,omitempty"`
	Snssai      *Snssai         `json:"snssai,omitempty"`
	Ipv4Addr    string          `json:"ipv4Addr,omitempty"`
	PduSessType string          `json:"pduSessType,omitempty"`
	UpfInfo     json.RawMessage `json:"upfInfo,omitempty"`
}

type NsmfEventExposureNotification struct {
	NotifId     string                 `json:"notifId"`
	EventNotifs []SmfEventNotification `json:"eventNotifs"`
	AckUri      string                 `json:"ackUri,omitempty"`
}
