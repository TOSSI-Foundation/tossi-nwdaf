// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package hand

import "time"

// TS 29.510 Nnrf_NFManagement / Nnrf_NFDiscovery subset.

type NFType string

const (
	NFTypeNRF   NFType = "NRF"
	NFTypeAMF   NFType = "AMF"
	NFTypeSMF   NFType = "SMF"
	NFTypeNWDAF NFType = "NWDAF"
)

type NFStatus string

const (
	NFStatusRegistered     NFStatus = "REGISTERED"
	NFStatusSuspended      NFStatus = "SUSPENDED"
	NFStatusUndiscoverable NFStatus = "UNDISCOVERABLE"
)

type NFServiceVersion struct {
	ApiVersionInUri string     `json:"apiVersionInUri"`
	ApiFullVersion  string     `json:"apiFullVersion"`
	Expiry          *time.Time `json:"expiry,omitempty"`
}

type IpEndPoint struct {
	Ipv4Address string `json:"ipv4Address,omitempty"`
	Ipv6Address string `json:"ipv6Address,omitempty"`
	Transport   string `json:"transport,omitempty"`
	Port        int    `json:"port,omitempty"`
}

type NFService struct {
	ServiceInstanceId string             `json:"serviceInstanceId"`
	ServiceName       string             `json:"serviceName"`
	Versions          []NFServiceVersion `json:"versions"`
	Scheme            string             `json:"scheme"`
	NfServiceStatus   string             `json:"nfServiceStatus"`
	Fqdn              string             `json:"fqdn,omitempty"`
	IpEndPoints       []IpEndPoint       `json:"ipEndPoints,omitempty"`
	ApiPrefix         string             `json:"apiPrefix,omitempty"`
	AllowedNfTypes    []NFType           `json:"allowedNfTypes,omitempty"`
	SupportedFeatures string             `json:"supportedFeatures,omitempty"`
}

type NwdafInfo struct {
	EventIds           []string `json:"eventIds,omitempty"`
	NwdafEvents        []string `json:"nwdafEvents,omitempty"`
	ServingNfSetIdList []string `json:"servingNfSetIdList,omitempty"`
	ServingNfTypeList  []NFType `json:"servingNfTypeList,omitempty"`
}

// NFProfile covers the attributes the NWDAF registers and the ones it reads from
// discovered AMF/SMF profiles.
type NFProfile struct {
	NfInstanceId   string               `json:"nfInstanceId"`
	NfInstanceName string               `json:"nfInstanceName,omitempty"`
	NfType         NFType               `json:"nfType"`
	NfStatus       NFStatus             `json:"nfStatus"`
	HeartBeatTimer int                  `json:"heartBeatTimer,omitempty"`
	PlmnList       []PlmnId             `json:"plmnList,omitempty"`
	SNssais        []Snssai             `json:"sNssais,omitempty"`
	Fqdn           string               `json:"fqdn,omitempty"`
	Ipv4Addresses  []string             `json:"ipv4Addresses,omitempty"`
	Ipv6Addresses  []string             `json:"ipv6Addresses,omitempty"`
	AllowedNfTypes []NFType             `json:"allowedNfTypes,omitempty"`
	Priority       *int                 `json:"priority,omitempty"`
	Capacity       *int                 `json:"capacity,omitempty"`
	Load           *int                 `json:"load,omitempty"`
	LoadTimeStamp  *time.Time           `json:"loadTimeStamp,omitempty"`
	RecoveryTime   *time.Time           `json:"recoveryTime,omitempty"`
	NwdafInfo      *NwdafInfo           `json:"nwdafInfo,omitempty"`
	NfServices     []NFService          `json:"nfServices,omitempty"`
	NfServiceList  map[string]NFService `json:"nfServiceList,omitempty"`
}

type SearchResult struct {
	ValidityPeriod       int         `json:"validityPeriod"`
	NfInstances          []NFProfile `json:"nfInstances"`
	SearchId             string      `json:"searchId,omitempty"`
	NumNfInstComplete    *int        `json:"numNfInstComplete,omitempty"`
	NrfSupportedFeatures string      `json:"nrfSupportedFeatures,omitempty"`
}

// SubscrCond flattens the TS 29.510 SubscrCond alternatives used by the NWDAF: each
// alternative is an object with its own attribute name, so setting exactly one field
// produces exactly that alternative on the wire.
type SubscrCond struct {
	NfType       NFType `json:"nfType,omitempty"`
	NfInstanceId string `json:"nfInstanceId,omitempty"`
	ServiceName  string `json:"serviceName,omitempty"`
}

type NotificationEventType string

const (
	NFRegistered     NotificationEventType = "NF_REGISTERED"
	NFDeregistered   NotificationEventType = "NF_DEREGISTERED"
	NFProfileChanged NotificationEventType = "NF_PROFILE_CHANGED"
)

type SubscriptionData struct {
	NfStatusNotificationUri string                  `json:"nfStatusNotificationUri"`
	ReqNfInstanceId         string                  `json:"reqNfInstanceId,omitempty"`
	SubscrCond              *SubscrCond             `json:"subscrCond,omitempty"`
	SubscriptionId          string                  `json:"subscriptionId,omitempty"`
	ValidityTime            *time.Time              `json:"validityTime,omitempty"`
	ReqNotifEvents          []NotificationEventType `json:"reqNotifEvents,omitempty"`
	ReqNfType               NFType                  `json:"reqNfType,omitempty"`
	ReqNfFqdn               string                  `json:"reqNfFqdn,omitempty"`
}

type NotificationData struct {
	Event         NotificationEventType `json:"event"`
	NfInstanceUri string                `json:"nfInstanceUri"`
	NfProfile     *NFProfile            `json:"nfProfile,omitempty"`
}
