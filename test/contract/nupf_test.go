// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

// Nupf_EventExposure (TS29564_Nupf_EventExposure.yaml) and the UPF's NRF profile: the NWDAF's
// requests, and the bodies of the UPF fork (tossi-upf, pkg/nupf and pkg/nrf) as that fork's
// tests expect them byte for byte, against the pinned Rel-18 schemas.

import (
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
)

const nupf = "TS29564_Nupf_EventExposure.yaml"

func TestNupfSubscribeRequest(t *testing.T) {
	req := consumer.UpfSubscriptionRequest(consumer.UpfSubscriptionParams{
		Period: 30 * time.Second, Expiry: eeExpiry,
		NotifyURI: "http://nwdaf.example.org:29520/nnwdaf-callback/v1/upf-events/" + corrID,
		CorrID:    corrID, NfID: nwdafInstanceID,
	})
	mustValid(t, nupf, "CreateEventSubscription", req)
	mustValid(t, common, sPatchItem, gen.PatchItem{
		Op: gen.PatchOperationReplace, Path: "/eventReportingMode/expiry", Value: eeExpiry.Format(time.RFC3339),
	})
}

// The UPF fork's bodies: a periodic report (pkg/nupf TestPeriodicUsageReports) and a created
// subscription with an immediate report.
func TestNupfUPFForkBodies(t *testing.T) {
	for _, c := range []struct{ schema, doc string }{
		{"NotificationData", `{"notificationItems":[{"eventType":"USER_DATA_USAGE_MEASURES","ueIpv4Addr":"192.168.100.1",` +
			`"dnn":"internet","snssai":{"sst":1,"sd":"010203"},"timeStamp":"2026-10-31T12:00:10Z","startTime":"2026-10-31T12:00:00Z",` +
			`"userDataUsageMeasurements":[{"volumeMeasurement":{"totalVolume":"50000 B","ulVolume":"10000 B","dlVolume":"40000 B",` +
			`"totalNbOfPackets":50,"ulNbOfPackets":10,"dlNbOfPackets":40},"throughputMeasurement":{"ulThroughput":"8.000 Kbps",` +
			`"dlThroughput":"32.000 Kbps","ulPacketThroughput":"1.000 pps","dlPacketThroughput":"4.000 pps"}}]}],"correlationId":"corr-1"}`},
		{"CreatedEventSubscription", `{"subscription":{"eventList":[{"type":"USER_DATA_USAGE_MEASURES","immediateFlag":true,` +
			`"measurementTypes":["VOLUME_MEASUREMENT"],"granularityOfMeasurement":"PER_SESSION"}],` +
			`"eventNotifyUri":"http://nwdaf:29520/nnwdaf-callback/v1/upf-events/corr-1","notifyCorrelationId":"corr-1",` +
			`"eventReportingMode":{"trigger":"PERIODIC","expiry":"2026-11-01T12:00:00Z","repPeriod":10},` +
			`"nfId":"6a1b2c3d-0000-4000-8000-0000000000a1","anyUe":true},` +
			`"subscriptionId":"http://upf:8080/nupf-ee/v1/ee-subscriptions/0123456789abcdef0123456789abcdef",` +
			`"reportList":[{"eventType":"USER_DATA_USAGE_MEASURES","ueIpv4Addr":"192.168.100.1","dnn":"internet",` +
			`"snssai":{"sst":1,"sd":"010203"},"timeStamp":"2026-10-31T12:00:00Z","userDataUsageMeasurements":[{"volumeMeasurement":` +
			`{"totalVolume":"3000 B","ulVolume":"1000 B","dlVolume":"2000 B","totalNbOfPackets":3,"ulNbOfPackets":1,"dlNbOfPackets":2}}]}]}`},
	} {
		if err := validate(schemaFor(t, nupf, c.schema), []byte(c.doc)); err != nil {
			t.Errorf("UPF fork %s is not valid: %v", c.schema, err)
		}
	}
	// The schema is strict where the fork's formats matter: these must be refused.
	item := func(ip, vol, rate string) string {
		return `{"notificationItems":[{"eventType":"USER_DATA_USAGE_MEASURES",` + ip + `"timeStamp":"2026-10-31T12:00:10Z",` +
			`"userDataUsageMeasurements":[{"volumeMeasurement":{"ulVolume":"` + vol + `"},"throughputMeasurement":{"ulThroughput":"` + rate + `"}}]}]}`
	}
	ip := `"ueIpv4Addr":"192.168.100.1",`
	for name, doc := range map[string]string{
		"lower-case rate unit": item(ip, "1 B", "8.000 kbps"),
		"volume without unit":  item(ip, "1000", "8.000 Kbps"),
		"no UE address":        item("", "1 B", "8.000 Kbps"),
	} {
		if err := validate(schemaFor(t, nupf, "NotificationData"), []byte(doc)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// The UPF fork's NRF profile (pkg/nrf TestRegisterProfile and TestProfileServices).
func TestUPFForkProfile(t *testing.T) {
	doc := `{"nfInstanceId":"6a1b2c3d-0000-4000-8000-0000000000a1","nfType":"UPF","nfStatus":"REGISTERED",` +
		`"plmnList":[{"mcc":"001","mnc":"01"}],"sNssais":[{"sst":1,"sd":"010203"}],"fqdn":"upf.aether-5gc.svc.cluster.local",` +
		`"upfInfo":{"sNssaiUpfInfoList":[{"sNssai":{"sst":1,"sd":"010203"},"dnnUpfInfoList":[{"dnn":"internet"}]}],` +
		`"interfaceUpfInfoList":[{"interfaceType":"N3","ipv4EndpointAddresses":["192.168.252.3"]},` +
		`{"interfaceType":"N6","ipv4EndpointAddresses":["192.168.250.3"]}]},` +
		`"nfServiceList":{"nupf-ee":{"serviceInstanceId":"nupf-ee","serviceName":"nupf-ee","versions":[{"apiVersionInUri":"v1",` +
		`"apiFullVersion":"1.3.0"}],"scheme":"http","nfServiceStatus":"REGISTERED","fqdn":"upf.aether-5gc.svc.cluster.local",` +
		`"ipEndPoints":[{"port":8080}]}}}`
	if err := validate(schemaFor(t, nfm, sNFProfile), []byte(doc)); err != nil {
		t.Errorf("UPF fork profile is not a valid NFProfile: %v", err)
	}
}
