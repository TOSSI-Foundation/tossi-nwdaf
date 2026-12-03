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

// TS 29.520 Nnwdaf_EventsSubscription subset: enough to validate subscription requests
// and to build notifications.

type NwdafEvent string

const (
	NwdafEventNfLoad         NwdafEvent = "NF_LOAD"
	NwdafEventSliceLoadLevel NwdafEvent = "SLICE_LOAD_LEVEL"
	NwdafEventNsiLoadLevel   NwdafEvent = "NSI_LOAD_LEVEL"
)

type EventSubscription struct {
	Event         NwdafEvent `json:"event"`
	AnySlice      *bool      `json:"anySlice,omitempty"`
	NfInstanceIds []string   `json:"nfInstanceIds,omitempty"`
	NfSetIds      []string   `json:"nfSetIds,omitempty"`
	NfTypes       []NFType   `json:"nfTypes,omitempty"`
	// The Rel-18 OpenAPI file names this attribute "snssaia", while the TS 29.520 tables
	// say "snssais". The wire name follows the OpenAPI file.
	Snssais            []Snssai        `json:"snssaia,omitempty"`
	LoadLevelThreshold *int            `json:"loadLevelThreshold,omitempty"`
	NfLoadLvlThds      json.RawMessage `json:"nfLoadLvlThds,omitempty"`
	MatchingDir        string          `json:"matchingDir,omitempty"`
	NotificationMethod string          `json:"notificationMethod,omitempty"`
	RepetitionPeriod   *int            `json:"repetitionPeriod,omitempty"`
	ExtraReportReq     json.RawMessage `json:"extraReportReq,omitempty"`
}

// ReportingInformation is TS 29.523's type, reused by TS 29.520 as evtReq.
type ReportingInformation struct {
	ImmRep       *bool      `json:"immRep,omitempty"`
	NotifMethod  string     `json:"notifMethod,omitempty"`
	MaxReportNbr *int       `json:"maxReportNbr,omitempty"`
	MonDur       *time.Time `json:"monDur,omitempty"`
	RepPeriod    *int       `json:"repPeriod,omitempty"`
}

type EventNotification struct {
	Event              NwdafEvent      `json:"event"`
	Start              *time.Time      `json:"start,omitempty"`
	Expiry             *time.Time      `json:"expiry,omitempty"`
	TimeStampGen       *time.Time      `json:"timeStampGen,omitempty"`
	FailNotifyCode     string          `json:"failNotifyCode,omitempty"`
	RvWaitTime         *int            `json:"rvWaitTime,omitempty"`
	NfLoadLevelInfos   json.RawMessage `json:"nfLoadLevelInfos,omitempty"`
	SliceLoadLevelInfo json.RawMessage `json:"sliceLoadLevelInfo,omitempty"`
}

type NnwdafEventsSubscription struct {
	EventSubscriptions []EventSubscription   `json:"eventSubscriptions"`
	EvtReq             *ReportingInformation `json:"evtReq,omitempty"`
	NotificationURI    string                `json:"notificationURI,omitempty"`
	NotifCorrId        string                `json:"notifCorrId,omitempty"`
	SupportedFeatures  string                `json:"supportedFeatures,omitempty"`
	EventNotifications []EventNotification   `json:"eventNotifications,omitempty"`
}

type NnwdafEventsSubscriptionNotification struct {
	EventNotifications []EventNotification `json:"eventNotifications,omitempty"`
	SubscriptionId     string              `json:"subscriptionId"`
	NotifCorrId        string              `json:"notifCorrId,omitempty"`
	OldSubscriptionId  string              `json:"oldSubscriptionId,omitempty"`
	ResourceUri        string              `json:"resourceUri,omitempty"`
	TermCause          string              `json:"termCause,omitempty"`
}
