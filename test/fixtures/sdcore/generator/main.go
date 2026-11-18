// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
//
// SPDX-License-Identifier: Apache-2.0
//

// Command generator serialises omec-project/openapi models exactly the way the SD-Core
// NRF / AMF / SMF write HTTP bodies (json.NewEncoder(...).Encode in openapi.SetBody, gin c.JSON),
// to produce SD-Core-shaped fixtures for the NWDAF compatibility tests.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/utils"
)

const (
	nwdafID = "3fa1c2d4-5b6e-4f70-8a91-b2c3d4e5f601"
	amfID   = "8f2b9c1e-7d3a-4e5f-9a0b-1c2d3e4f5a6b"
	fqdn    = "nwdaf.aether-5gc.svc.cluster.local"
)

func write(dir, name string, v any) {
	var b bytes.Buffer
	if err := json.NewEncoder(&b).Encode(v); err != nil { // same call as openapi.SetBody
		panic(err)
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, b.Bytes(), "", "  "); err != nil {
		panic(err)
	}
	pretty.WriteString("\n")
	if err := os.WriteFile(filepath.Join(dir, name), pretty.Bytes(), 0o644); err != nil {
		panic(err)
	}
	fmt.Println("wrote", name)
}

func svc(id string, name models.ServiceName, full string) models.NFService {
	f := fqdn
	port := int32(29520)
	tcp := models.TRANSPORTPROTOCOL_TCP
	return models.NFService{
		ServiceInstanceId: id, ServiceName: name,
		Versions: []models.NFServiceVersion{{ApiVersionInUri: "v1", ApiFullVersion: full}},
		Scheme:   models.URISCHEME_HTTPS, NfServiceStatus: models.NFSERVICESTATUS_REGISTERED,
		Fqdn: &f, IpEndPoints: []models.IpEndPoint{{Transport: &tcp, Port: &port}},
	}
}

func nwdafProfile(withInfo bool) models.NFProfile {
	var p models.NFProfile // NewNFProfile ignores its arguments (omec defect), so use setters
	p.SetNfInstanceId(nwdafID)
	p.SetNfType(models.NFTYPE_NWDAF)
	p.SetNfStatus(models.NFSTATUS_REGISTERED)
	p.SetNfInstanceName("NWDAF")
	p.SetHeartBeatTimer(60)
	p.SetPlmnList([]models.PlmnId{{Mcc: "001", Mnc: "01"}})
	p.SetFqdn(fqdn)
	p.SetNfServiceList(map[string]models.NFService{
		nwdafID + "-evts": svc(nwdafID+"-evts", models.SERVICENAME_NNWDAF_EVENTSSUBSCRIPTION, "1.3.3"),
		nwdafID + "-ana":  svc(nwdafID+"-ana", models.SERVICENAME_NNWDAF_ANALYTICSINFO, "1.3.5"),
	})
	if withInfo {
		p.SetNwdafInfo(models.NwdafInfo{ServingNfTypeList: []models.NFType{models.NFTYPE_AMF, models.NFTYPE_SMF}})
	}
	return p
}

func main() {
	dir := os.Args[1]

	// NRF NFRegister response body (nrf/producer/nf_management.go returns the stored
	// models.NFProfile; nwdafInfo is not copied at registration, management_data.go:377-396).
	write(dir, "nrf_register_response.json", nwdafProfile(false))
	// NRF heartbeat / NFUpdate PATCH response: 200 with the full patched profile (nf_management.go:147).
	write(dir, "nrf_patch_response.json", nwdafProfile(true))
	// NRF NFStatusNotify body: only event + nfInstanceUri (nf_management.go:860-863).
	write(dir, "nrf_status_notify_registered.json", models.NewNotificationData(
		models.NOTIFICATIONEVENTTYPE_NF_REGISTERED, "https://nrf:29510/nnrf-nfm/v1/nf-instances/"+amfID))
	write(dir, "nrf_status_notify_deregistered.json", models.NewNotificationData(
		models.NOTIFICATIONEVENTTYPE_NF_DEREGISTERED, "https://nrf:29510/nnrf-nfm/v1/nf-instances/"+amfID))
	// NRF NFStatusSubscribe 201 body: stored request plus a UUID subscriptionId (management_data.go:332-340).
	sub := models.NewSubscriptionData("https://" + fqdn + ":29520/nnwdaf-callback/v1/nf-status-notify")
	sub.SetSubscriptionId("0b6c0f0e-7a5d-4c1b-9e2f-3a4b5c6d7e8f")
	sub.SetSubscrCond(func() models.SubscrCond {
		t := models.NFTYPE_AMF
		return models.NfTypeCondAsSubscrCond(&models.NfTypeCond{NfType: &t})
	}())
	sub.SetReqNfType(models.NFTYPE_NWDAF)
	write(dir, "nrf_subscription_created.json", sub)
	// AMF Namf_EventExposure create 201 body: no Location header, bare integer id
	// (amf/producer/event_exposure.go:28, :61, :156).
	anyUE := true
	es := models.AmfEventSubscription{
		EventList:           []models.AmfEvent{{Type: models.AMFEVENTTYPE_REGISTRATION_STATE_REPORT}},
		EventNotifyUri:      "https://" + fqdn + ":29520/nnwdaf-callback/v1/amf-events/5d1e3f2a-9b8c-4d7e-a6f5-0e1d2c3b4a59",
		NotifyCorrelationId: "5d1e3f2a-9b8c-4d7e-a6f5-0e1d2c3b4a59", NfId: nwdafID, AnyUE: &anyUE,
	}
	write(dir, "amf_ee_created.json", models.NewAmfCreatedEventSubscription(es, "1"))
	// SMF Nsmf_EventExposure: every operation answers 501 with this body (smf/eventexposure/routers.go:94-96).
	write(dir, "smf_ee_not_implemented.json", utils.ProblemDetailsNotImplemented("Handle Post /subscriptions is not implemented"))
}
