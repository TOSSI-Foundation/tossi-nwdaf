// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/datacollection/adapter/corekpi"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	"github.com/google/uuid"
	utilLogger "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"go.uber.org/zap/zapcore"
)

var (
	// TS 29.571 Mcc / Mnc patterns.
	mccPattern = regexp.MustCompile(`^\d{3}$`)
	mncPattern = regexp.MustCompile(`^\d{2,3}$`)
	// TS 29.571 Fqdn pattern (length 4..253). A bare Kubernetes Service name such as
	// "nwdaf" does not match: the NRF profile needs the full name, for example
	// "nwdaf.aether-5gc.svc.cluster.local", which the TossiCore chart certificate covers.
	fqdnPattern = regexp.MustCompile(`^([0-9A-Za-z]([-0-9A-Za-z]{0,61}[0-9A-Za-z])?\.)+[A-Za-z]{2,63}\.?$`)
	// An environment variable name, as TossiCore allows in registerIPv4 (e.g. POD_IP).
	envNamePattern = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)

	supportedServices = []string{"nnwdaf-eventssubscription", "nnwdaf-analyticsinfo"}
)

func isFQDN(s string) bool {
	return len(s) >= 4 && len(s) <= 253 && fqdnPattern.MatchString(s)
}

func isIPv4(s string) bool {
	ip := net.ParseIP(s)
	return ip != nil && ip.To4() != nil
}

// resolveRegisterAddr resolves sbi.registerIPv4: the value of the environment variable
// it names if that variable is set, otherwise the literal value. The result must be an
// IPv4 address or a fully qualified domain name (it is advertised in the NRF profile).
func resolveRegisterAddr(v string) (string, error) {
	value, source := v, "sbi.registerIPv4"
	if envNamePattern.MatchString(v) {
		if env := os.Getenv(v); env != "" {
			value, source = env, fmt.Sprintf("environment variable %s (named by sbi.registerIPv4)", v)
		}
	}
	switch {
	case isIPv4(value), isFQDN(value):
		return value, nil
	case !strings.Contains(value, "."):
		return "", fmt.Errorf("%s=%q is neither an IPv4 address nor a fully qualified domain name; "+
			"3GPP TS 29.571 requires a dotted FQDN in the NRF profile (for example %q)",
			source, value, value+".aether-5gc.svc.cluster.local")
	default:
		return "", fmt.Errorf("%s=%q is neither an IPv4 address nor a valid fully qualified domain name", source, value)
	}
}

// resolveBindingAddr resolves sbi.bindingIPv4 (an IPv4 address, or an environment variable naming one).
func resolveBindingAddr(v string) (string, error) {
	value := v
	if envNamePattern.MatchString(v) {
		if env := os.Getenv(v); env != "" {
			value = env
		}
	}
	if !isIPv4(value) {
		return "", fmt.Errorf("sbi.bindingIPv4=%q is not an IPv4 address", value)
	}
	return value, nil
}

func validate(cfg *Config) []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if v := cfg.GetVersion(); v != NWDAF_EXPECTED_CONFIG_VERSION {
		add("info.version is %q, but expected %q", v, NWDAF_EXPECTED_CONFIG_VERSION)
	}
	c := cfg.Configuration

	if c.NfInstanceId != "" {
		if _, err := uuid.Parse(c.NfInstanceId); err != nil {
			add("nfInstanceId %q is not a UUID", c.NfInstanceId)
		}
	}
	if len(c.PlmnList) == 0 {
		add("plmnList must contain at least one PLMN (sent to the NRF so it does not fall back to the webconsole)")
	}
	for i, p := range c.PlmnList {
		if !mccPattern.MatchString(p.Mcc) {
			add("plmnList[%d].mcc %q must be 3 digits", i, p.Mcc)
		}
		if !mncPattern.MatchString(p.Mnc) {
			add("plmnList[%d].mnc %q must be 2 or 3 digits", i, p.Mnc)
		}
	}
	errs = append(errs, validateURL("nrfUri", c.NrfUri, "http", "https")...)
	errs = append(errs, validateSbi(c)...)
	errs = append(errs, validateServices(c)...)
	errs = append(errs, validateNrf(c)...)
	errs = append(errs, validateNrfLoadTypes(c)...)
	errs = append(errs, validateMongodb(c)...)
	errs = append(errs, validateDataCollection(c.DataCollection)...)
	errs = append(errs, validateUpfFollowed(c)...)
	errs = append(errs, validateAnalytics(c)...)

	if c.ShutdownGracePeriod < 0 {
		add("shutdownGracePeriod must be positive")
	}
	if c.Liveness.WatchdogTimeout < 0 {
		add("liveness.watchdogTimeout must be positive")
	}
	if c.Readiness.NrfLossTolerance < 1 {
		add("readiness.nrfLossTolerance must be at least 1")
	}
	errs = append(errs, validatePorts(c)...)
	errs = append(errs, validateLogger(cfg.Logger)...)
	return errs
}

func validateURL(key, raw string, schemes ...string) []error {
	if raw == "" {
		return []error{fmt.Errorf("%s is required", key)}
	}
	// The URL may hold credentials (mongodb.url from a Secret): errors show it redacted, and
	// not url.Parse's own message, which repeats the raw URL.
	u, err := url.Parse(raw)
	if err != nil {
		return []error{fmt.Errorf("%s %s: %v", key, redactURL(raw), parseCause(err))}
	}
	var errs []error
	if !slices.Contains(schemes, u.Scheme) {
		errs = append(errs, fmt.Errorf("%s %q: scheme must be one of %v", key, u.Redacted(), schemes))
	}
	if u.Host == "" {
		errs = append(errs, fmt.Errorf("%s %q: missing host", key, u.Redacted()))
	}
	return errs
}

// parseCause is the reason of a url.Parse error without the URL it quotes.
func parseCause(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

// validateClientCert: the client certificate is for mutual TLS with the MTLF only, so it needs the
// MTLF's https apiRoot (its authority receives the certificate); clientCertHosts are host:port
// authorities and need the certificate.
func validateClientCert(c *Configuration) []error {
	var errs []error
	hasCert := c.SbiClient.CertFile != "" || c.SbiClient.KeyFile != ""
	if hasCert {
		root := ""
		if a := c.Analytics; a != nil && a.Prediction != nil && a.Prediction.Mtlf != nil {
			root = a.Prediction.Mtlf.ApiRoot
		}
		if u, err := url.Parse(root); root == "" || err != nil || u.Scheme != "https" || u.Hostname() == "" {
			errs = append(errs, fmt.Errorf("sbiClient.certFile is presented only to the MTLF: analytics.prediction.mtlf.apiRoot must be an https URI (got %q)", root))
		}
	}
	if len(c.SbiClient.ClientCertHosts) > 0 && !hasCert {
		errs = append(errs, fmt.Errorf("sbiClient.clientCertHosts needs sbiClient.certFile and sbiClient.keyFile"))
	}
	for _, h := range c.SbiClient.ClientCertHosts {
		host, port, err := net.SplitHostPort(h)
		if err != nil || host == "" || port == "" {
			errs = append(errs, fmt.Errorf("sbiClient.clientCertHosts %q must be host:port", h))
		}
	}
	return errs
}

func validateSbi(c *Configuration) []error {
	var errs []error
	switch c.Sbi.Scheme {
	case "http":
	case "https":
		if c.Sbi.TLS == nil || c.Sbi.TLS.PEM == "" || c.Sbi.TLS.Key == "" {
			errs = append(errs, fmt.Errorf("sbi.tls.pem and sbi.tls.key are required when sbi.scheme is https"))
		} else {
			for _, f := range []string{c.Sbi.TLS.PEM, c.Sbi.TLS.Key} {
				if _, err := os.Stat(f); err != nil {
					errs = append(errs, fmt.Errorf("sbi.tls file: %v", err))
				}
			}
		}
	default:
		errs = append(errs, fmt.Errorf("sbi.scheme %q must be http or https", c.Sbi.Scheme))
	}
	if c.Sbi.MaxRequestBodyBytes < 0 {
		errs = append(errs, fmt.Errorf("sbi.maxRequestBodyBytes must be positive"))
	}
	if c.SbiClient.Timeout < 0 {
		errs = append(errs, fmt.Errorf("sbiClient.timeout must be positive"))
	}
	if (c.SbiClient.CertFile == "") != (c.SbiClient.KeyFile == "") {
		errs = append(errs, fmt.Errorf("sbiClient.certFile and sbiClient.keyFile go together"))
	}
	for name, f := range map[string]string{"sbiClient.certFile": c.SbiClient.CertFile, "sbiClient.keyFile": c.SbiClient.KeyFile} {
		if f != "" {
			if _, err := os.Stat(f); err != nil {
				errs = append(errs, fmt.Errorf("%s: %v", name, err))
			}
		}
	}
	errs = append(errs, validateClientCert(c)...)
	if c.SbiClient.CaFile != "" {
		if _, err := os.Stat(c.SbiClient.CaFile); err != nil {
			errs = append(errs, fmt.Errorf("sbiClient.caFile: %v", err))
		}
	}
	return errs
}

func validateServices(c *Configuration) []error {
	var errs []error
	seen := map[string]bool{}
	for _, s := range c.ServiceNameList {
		if !slices.Contains(supportedServices, s) {
			errs = append(errs, fmt.Errorf("serviceNameList: %q is not served by this NWDAF (supported: %v)", s, supportedServices))
		}
		if seen[s] {
			errs = append(errs, fmt.Errorf("serviceNameList: %q listed twice", s))
		}
		seen[s] = true
	}
	errs = append(errs, validateNfTypes("nwdafInfo.servingNfTypeList", c.NwdafInfo.ServingNfTypeList)...)
	return errs
}

func validateNfTypes(key string, types []string) []error {
	var errs []error
	for _, t := range types {
		if !gen.NFType(t).Valid() {
			errs = append(errs, fmt.Errorf("%s: %q is not a TS 29.510 NF type", key, t))
		}
	}
	return errs
}

// producerTypes names the Event Exposure producer NF types for messages: "AMF or SMF".
func producerTypes() string { return strings.Join(eekind.NfTypes(), " or ") }

func validateNrf(c *Configuration) []error {
	errs := validateNfTypes("nrf.statusSubscriptionNfTypes", c.Nrf.StatusSubscriptionNfTypes)
	for _, t := range c.Nrf.StatusSubscriptionNfTypes {
		// The status subscriptions select producers by their Event Exposure service
		// (ServiceNameCond), which only the producer kinds of internal/eekind have here.
		if gen.NFType(t).Valid() && !slices.Contains(eekind.NfTypes(), t) {
			errs = append(errs, fmt.Errorf("nrf.statusSubscriptionNfTypes: %q must be %s", t, producerTypes()))
		}
	}
	if c.Nrf.ReconcileInterval < 0 {
		errs = append(errs, fmt.Errorf("nrf.reconcileInterval must be positive"))
	}
	if c.Nrf.RegistrationRetry < 0 {
		errs = append(errs, fmt.Errorf("nrf.registrationRetry must be positive"))
	}
	return errs
}

// maxStoreTimeout caps the MongoDB timeouts: a store call that may take longer than this
// would hold a request or a loop iteration well past any useful point.
const maxStoreTimeout = 5 * time.Minute

// minMongoLossTolerance keeps readiness from flapping on a single slow round trip.
const minMongoLossTolerance = 10 * time.Second

func validateMongodb(c *Configuration) []error {
	m := c.Mongodb
	errs := validateURL("mongodb.url", m.Url, "mongodb", "mongodb+srv")
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	for _, t := range []struct {
		key string
		d   time.Duration
	}{
		{"mongodb.operationTimeout", m.OperationTimeout},
		{"mongodb.requestTimeout", m.RequestTimeout},
		{"mongodb.serverSelectionTimeout", m.ServerSelectionTimeout},
	} {
		if t.d <= 0 || t.d > maxStoreTimeout {
			add("%s %s must be positive and at most %s", t.key, t.d, maxStoreTimeout)
		}
	}
	if m.ServerSelectionTimeout > m.OperationTimeout {
		add("mongodb.serverSelectionTimeout %s must not exceed mongodb.operationTimeout %s",
			m.ServerSelectionTimeout, m.OperationTimeout)
	}
	if m.NotificationWriteConcern != "" {
		add("mongodb.notificationWriteConcern is no longer supported: raw notifications are not stored (privacy: aggregates only); remove it")
	}
	if c.Readiness.MongoLossTolerance < minMongoLossTolerance {
		add("readiness.mongoLossTolerance %s must be at least %s", c.Readiness.MongoLossTolerance, minMongoLossTolerance)
	}
	return errs
}

// LoadOnlyNfTypes are the NF types dataCollection.nrfLoad.nfTypes may add: the TossiCore
// control-plane NFs that register at the NRF but have no Event Exposure service the NWDAF
// consumes, and the UPF, which registers only with the NRF registration of the UPF fork
// (nrf.enable; the released TossiCore UPF does not register). The NRF has no profile of its
// own in discovery.
var LoadOnlyNfTypes = []string{"AUSF", "UDM", "UDR", "PCF", "NSSF", "UPF"}

func validateNrfLoadTypes(c *Configuration) []error {
	const key = "dataCollection.nrfLoad.nfTypes"
	l := c.DataCollection.NrfLoad
	errs := validateNfTypes(key, l.NfTypes)
	seen := map[string]bool{}
	for _, t := range l.NfTypes {
		switch {
		case !gen.NFType(t).Valid():
		case slices.Contains(c.Nrf.StatusSubscriptionNfTypes, t):
			errs = append(errs, fmt.Errorf("%s: %q is already followed through nrf.statusSubscriptionNfTypes", key, t))
		case !slices.Contains(LoadOnlyNfTypes, t):
			errs = append(errs, fmt.Errorf("%s: %q must be one of %v", key, t, LoadOnlyNfTypes))
		case seen[t]:
			errs = append(errs, fmt.Errorf("%s: %q is listed twice", key, t))
		}
		seen[t] = true
	}
	if len(l.NfTypes) > 0 && !BoolValue(l.Enabled) {
		errs = append(errs, fmt.Errorf("%s needs dataCollection.nrfLoad.enabled", key))
	}
	return errs
}

// validateUpfFollowed: dataCollection.upf subscribes at the UPF instances the NRF lists, so the
// UPF must be followed.
func validateUpfFollowed(c *Configuration) []error {
	if BoolValue(c.DataCollection.Upf.Enabled) && !slices.Contains(c.Nrf.StatusSubscriptionNfTypes, "UPF") {
		return []error{fmt.Errorf("dataCollection.upf is enabled, which needs UPF in nrf.statusSubscriptionNfTypes (the UPF instances followed)")}
	}
	return nil
}

func validateDataCollection(d *DataCollection) []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if d.StartDelay < 0 {
		add("dataCollection.startDelay must not be negative")
	}
	if d.NotificationRetention != 0 {
		add("dataCollection.notificationRetention is no longer supported: raw notifications are not stored (privacy: aggregates only); remove it")
	}
	if d.Retry.Initial < 0 || d.Retry.Max < 0 || d.Retry.UnsupportedRetry < 0 {
		add("dataCollection.retry durations must be positive")
	}
	if d.Retry.Initial > d.Retry.Max {
		add("dataCollection.retry.initial (%s) must not exceed retry.max (%s)", d.Retry.Initial, d.Retry.Max)
	}
	if d.RenewBeforeFraction <= 0 || d.RenewBeforeFraction >= 1 {
		add("dataCollection.renewBeforeFraction %v must be between 0 and 1", d.RenewBeforeFraction)
	}
	for i, e := range d.Amf.Events {
		if !gen.AmfEventType(e.Type).Valid() {
			add("dataCollection.amf.events[%d].type %q is not a TS 29.518 AmfEventType", i, e.Type)
		}
		switch {
		case gen.AmfEventType(e.Type) == gen.UESINAREAREPORT && (e.Snssai == nil) == (e.Tai == nil):
			add("dataCollection.amf.events[%d]: UES_IN_AREA_REPORT needs one of snssai (the slice whose UEs are counted) "+
				"and tai (the tracking area)", i)
		case gen.AmfEventType(e.Type) != gen.UESINAREAREPORT && (e.Snssai != nil || e.Tai != nil):
			add("dataCollection.amf.events[%d]: snssai and tai are only for UES_IN_AREA_REPORT", i)
		case gen.AmfEventType(e.Type) != gen.LOCATIONREPORT && len(e.LocationFilters) > 0:
			add("dataCollection.amf.events[%d]: locationFilters are only for LOCATION_REPORT", i)
		case gen.AmfEventType(e.Type) == gen.LOCATIONREPORT && (len(e.LocationFilters) != 1 || e.LocationFilters[0] != "CELL_ID"):
			add("dataCollection.amf.events[%d]: LOCATION_REPORT needs locationFilters [CELL_ID] (cell changes, and nothing more)", i)
		case gen.AmfEventType(e.Type) == gen.LOCATIONREPORT && (!BoolValue(d.Amf.AnyUe) || e.ImmediateFlag):
			add("dataCollection.amf.events[%d]: LOCATION_REPORT is collected for any UE and without immediate reports", i)
		case e.Tai != nil && (!mccPattern.MatchString(e.Tai.Mcc) || !mncPattern.MatchString(e.Tai.Mnc) || !tacPattern.MatchString(e.Tai.Tac)):
			add("dataCollection.amf.events[%d].tai %+v: mcc is 3 digits, mnc 2 or 3, tac 4 or 6 hexadecimal digits", i, *e.Tai)
		case e.Tai != nil && !BoolValue(d.Amf.AnyUe):
			add("dataCollection.amf.events[%d]: UES_IN_AREA_REPORT is reported for any UE; set dataCollection.amf.anyUe", i)
		case e.Snssai != nil && (e.Snssai.Sst < 0 || e.Snssai.Sst > 255):
			add("dataCollection.amf.events[%d].snssai.sst %d is not between 0 and 255", i, e.Snssai.Sst)
		case e.Snssai != nil && e.Snssai.Sd != "" && !sdPattern.MatchString(e.Snssai.Sd):
			add("dataCollection.amf.events[%d].snssai.sd %q is not 6 hexadecimal digits", i, e.Snssai.Sd)
		case e.Snssai != nil && !BoolValue(d.Amf.AnyUe):
			add("dataCollection.amf.events[%d]: UES_IN_AREA_REPORT is reported for any UE; set dataCollection.amf.anyUe", i)
		}
	}
	if d.Amf.UesInAreaRetention < 0 {
		add("dataCollection.amf.uesInAreaRetention must be positive")
	}
	if !gen.AmfEventTrigger(d.Amf.Trigger).Valid() {
		add("dataCollection.amf.trigger %q is not a TS 29.518 AmfEventTrigger", d.Amf.Trigger)
	}
	if d.Amf.RequestedExpiry < 0 || d.Smf.RequestedExpiry < 0 || d.Upf.RequestedExpiry < 0 {
		add("dataCollection requestedExpiry must be positive")
	}
	if p := d.Upf.ReportingPeriod; BoolValue(d.Upf.Enabled) && (p < minUpfReportingPeriod || p%time.Second != 0) {
		add("dataCollection.upf.reportingPeriod %s must be whole seconds, at least %s", p, minUpfReportingPeriod)
	}
	for i, e := range d.Smf.Events {
		if !gen.SmfEvent(e).Valid() {
			add("dataCollection.smf.events[%d] %q is not a TS 29.508 SmfEvent", i, e)
		}
	}
	for i, p := range d.StaticProducers {
		if !slices.Contains(eekind.NfTypes(), p.NfType) {
			add("dataCollection.staticProducers[%d].nfType %q must be %s", i, p.NfType, producerTypes())
		}
		if _, err := uuid.Parse(p.NfInstanceId); err != nil {
			add("dataCollection.staticProducers[%d].nfInstanceId %q is not a UUID", i, p.NfInstanceId)
		}
		errs = append(errs, validateURL(fmt.Sprintf("dataCollection.staticProducers[%d].apiRoot", i), p.ApiRoot, "http", "https")...)
	}
	errs = append(errs, validateResourceMetrics(d.ResourceMetrics)...)
	errs = append(errs, validateCoreKpi(d.CoreKpi)...)
	if r := d.RanPm; r != nil && BoolValue(r.Enabled) {
		errs = append(errs, validateURL("dataCollection.ranPm.url", r.Url, "http")...)
		if r.Interval != 0 && (r.Interval < 5*time.Second || r.Interval > time.Minute) {
			errs = append(errs, fmt.Errorf("dataCollection.ranPm.interval %s must be from 5s to 1m", r.Interval))
		}
	}
	if d.NrfLoad.Retention < time.Minute {
		add("dataCollection.nrfLoad.retention %s must be at least 1m", d.NrfLoad.Retention)
	}
	return errs
}

// Engine names accepted in analytics.engines.
const (
	EngineNFLoad    = "NF_LOAD"
	EngineSliceLoad = "SLICE_LOAD_LEVEL"
	// EngineNsiLoad is NSI_LOAD_LEVEL: from the same slice samples as
	// SLICE_LOAD_LEVEL.
	EngineNsiLoad = "NSI_LOAD_LEVEL"
	// EngineAbnormal is ABNORMAL_BEHAVIOUR, PING_PONG_ACROSS_CELLS for any UE in a tracking
	// area, aggregate only (when configured, the AbnormalBehaviour feature is supported and
	// registered in the NRF).
	EngineAbnormal = "ABNORMAL_BEHAVIOUR"
	// EngineNetworkPerformance is NETWORK_PERFORMANCE, the NUM_OF_UE type only (per tracking
	// area, from the AMF UES_IN_AREA_REPORT tai events).
	EngineNetworkPerformance = "NETWORK_PERFORMANCE"
)

func validateAnalytics(c *Configuration) []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	a := c.Analytics
	if p := a.Prediction; p != nil && BoolValue(p.Enabled) {
		switch {
		case a.History == nil || !BoolValue(a.History.Enabled):
			add("analytics.prediction needs analytics.history.enabled: predictions are made from the history")
		case p.MaxHorizon < time.Minute || p.MaxHorizon > 7*24*time.Hour:
			add("analytics.prediction.maxHorizon %s must be from 1m to 168h", p.MaxHorizon)
		case p.Lookback < time.Hour || p.Lookback > a.History.Retention:
			add("analytics.prediction.lookback %s must be from 1h to the history retention %s", p.Lookback, a.History.Retention)
		case p.DisableBelow != nil && (*p.DisableBelow < 0 || *p.DisableBelow > 100):
			add("analytics.prediction.disableBelow %d must be 0 (no coverage floor) to 100", *p.DisableBelow)
		case p.Mtlf != nil && !strings.HasPrefix(p.Mtlf.ApiRoot, "http://") && !strings.HasPrefix(p.Mtlf.ApiRoot, "https://"):
			add("analytics.prediction.mtlf.apiRoot %q must be an http or https URI", p.Mtlf.ApiRoot)
		}
	}
	if an := a.Anomaly; an != nil && BoolValue(an.Enabled) && (a.History == nil || !BoolValue(a.History.Enabled)) {
		add("analytics.anomaly needs analytics.history.enabled: it scores the history points")
	}
	errs = append(errs, validateAnomaly(a.Anomaly)...)
	if np := a.NetworkPerformance; np != nil {
		cell := store.SubjectPattern(store.SubjectCell)
		for i, n := range np.RanNodes {
			at := fmt.Sprintf("analytics.networkPerformance.ranNodes[%d]", i)
			if n.Name == "" || len(n.Cells) == 0 {
				add("%s: name and at least one cell are required", at)
			}
			for _, c := range append(append([]string(nil), n.Cells...), n.Cucp) {
				if c != "" && !cell.MatchString(c) {
					add("%s: %q is not a ran_cell subject (pci-N, du-N or cucp)", at, c)
				}
			}
			if !mccPattern.MatchString(n.Tai.Mcc) || !mncPattern.MatchString(n.Tai.Mnc) || !tacPattern.MatchString(n.Tai.Tac) {
				add("%s.tai is not a TAI", at)
			}
		}
	}
	if h := a.History; h != nil {
		switch {
		case h.Interval < 10*time.Second || h.Interval > time.Hour || time.Hour%h.Interval != 0 || h.Interval%time.Second != 0:
			add("analytics.history.interval %s must be whole seconds from 10s to 1h and divide one hour", h.Interval)
		case h.Retention < time.Hour || h.Retention > 2147483647*time.Second:
			add("analytics.history.retention %s must be at least 1h (and within the MongoDB TTL limit)", h.Retention)
		case h.Delay < 0 || h.Delay >= h.Interval:
			add("analytics.history.delay %s must be shorter than the interval %s", h.Delay, h.Interval)
		}
	}
	seen := map[string]bool{}
	for i, e := range a.Engines {
		switch {
		case e != EngineNFLoad && e != EngineSliceLoad && e != EngineNsiLoad && e != EngineNetworkPerformance && e != EngineAbnormal:
			add("analytics.engines[%d] %q is not an analytics this NWDAF provides (%s, %s, %s, %s, %s)", i, e,
				EngineNFLoad, EngineSliceLoad, EngineNsiLoad, EngineNetworkPerformance, EngineAbnormal)
		case seen[e]:
			add("analytics.engines[%d] %q is listed twice", i, e)
		}
		seen[e] = true
	}
	if seen[EngineNFLoad] && !BoolValue(c.DataCollection.NrfLoad.Enabled) {
		add("analytics.engines has %s, which needs dataCollection.nrfLoad.enabled (the NF status and load input)", EngineNFLoad)
	}
	for _, d := range []struct {
		key string
		v   time.Duration
		min time.Duration
	}{
		{"defaultWindow", a.DefaultWindow, time.Minute},
		{"instantTolerance", a.InstantTolerance, 10 * time.Second},
		{"evaluationInterval", a.EvaluationInterval, 5 * time.Second},
		{"thresholdWindow", a.ThresholdWindow, 10 * time.Second},
		{"immediateWindow", a.ImmediateWindow, 10 * time.Second},
		{"minRepetitionPeriod", a.MinRepetitionPeriod, 5 * time.Second},
		{"notification.timeout", a.Notification.Timeout, time.Second},
		{"sliceLoad.requestedExpiry", a.SliceLoad.RequestedExpiry, time.Minute},
		{"sliceLoad.sampleInterval", a.SliceLoad.SampleInterval, time.Second},
	} {
		if d.v < d.min {
			add("analytics.%s %s must be at least %s", d.key, d.v, d.min)
		}
	}
	if a.Notification.Attempts < 1 || a.Notification.Attempts > 5 {
		add("analytics.notification.attempts %d must be between 1 and 5", a.Notification.Attempts)
	}
	if a.Notification.MaxConsecutiveFailures < 1 {
		add("analytics.notification.maxConsecutiveFailures must be at least 1")
	}
	types := map[string]bool{}
	for i, r := range a.NfLoad.Assigned {
		if !gen.NFType(r.NfType).Valid() {
			add("analytics.nfLoad.assigned[%d].nfType %q is not a TS 29.510 NFType", i, r.NfType)
		}
		if types[r.NfType] {
			add("analytics.nfLoad.assigned[%d].nfType %q is listed twice", i, r.NfType)
		}
		types[r.NfType] = true
		if r.Cpu == "" && r.Memory == "" {
			add("analytics.nfLoad.assigned[%d] gives neither cpu nor memory", i)
		}
		for _, q := range []struct{ key, v string }{{"cpu", r.Cpu}, {"memory", r.Memory}} {
			if q.v == "" {
				continue
			}
			if v, err := ParseQuantity(q.v); err != nil || v <= 0 {
				add("analytics.nfLoad.assigned[%d].%s %q is not a positive Kubernetes quantity", i, q.key, q.v)
			}
		}
	}
	sliceKeys := map[string]bool{}
	for i, s := range a.SliceLoad.Slices {
		if s.Sst < 0 || s.Sst > 255 {
			add("analytics.sliceLoad.slices[%d].sst %d is not between 0 and 255", i, s.Sst)
		}
		if s.Sd != "" && !sdPattern.MatchString(s.Sd) {
			add("analytics.sliceLoad.slices[%d].sd %q is not 6 hexadecimal digits", i, s.Sd)
		}
		if s.Capacity < 1 {
			add("analytics.sliceLoad.slices[%d].capacity must be at least 1 PDU session", i)
		}
		k := fmt.Sprintf("%d-%s", s.Sst, strings.ToLower(s.Sd))
		if sliceKeys[k] {
			add("analytics.sliceLoad.slices[%d] (sst %d sd %q) is listed twice", i, s.Sst, s.Sd)
		}
		sliceKeys[k] = true
	}
	if seen[EngineNetworkPerformance] && (c.DataCollection == nil || c.DataCollection.Amf == nil || !slices.ContainsFunc(c.DataCollection.Amf.Events, func(e AmfEvent) bool { return e.Tai != nil })) {
		add("analytics.engines has %s, which needs a dataCollection.amf.events UES_IN_AREA_REPORT entry with tai", EngineNetworkPerformance)
	}
	if seen[EngineAbnormal] && (c.DataCollection == nil || c.DataCollection.Amf == nil ||
		!slices.ContainsFunc(c.DataCollection.Amf.Events, func(e AmfEvent) bool { return gen.AmfEventType(e.Type) == gen.LOCATIONREPORT })) {
		add("analytics.engines has %s, which needs a dataCollection.amf.events LOCATION_REPORT entry with locationFilters [CELL_ID]", EngineAbnormal)
	}
	if ab := a.Abnormal; ab != nil {
		if ab.Window != 0 && (ab.Window < 5*time.Minute || ab.Window > time.Hour) {
			add("analytics.abnormal.window %s must be between 5m and 1h (the lifetime of a pseudonym)", ab.Window)
		}
		if ab.PingPongReturns != 0 && ab.PingPongReturns < 2 {
			add("analytics.abnormal.pingPongReturns %d must be at least 2", ab.PingPongReturns)
		}
		if tf := ab.TooFrequent; tf != nil && BoolValue(tf.Enabled) {
			window := ab.Window
			if window == 0 {
				window = 15 * time.Minute
			}
			if tf.Grace < 0 || tf.Grace >= window {
				add("analytics.abnormal.tooFrequent.grace %s must be below the window %s", tf.Grace, window)
			}
			if tf.Tolerance < 0 || tf.Tolerance >= 1 {
				add("analytics.abnormal.tooFrequent.tolerance %v must be in [0, 1)", tf.Tolerance)
			}
			if !seen[EngineAbnormal] {
				add("analytics.abnormal.tooFrequent needs %s in analytics.engines", EngineAbnormal)
			}
			if d := c.DataCollection; d == nil || d.Smf == nil || !BoolValue(d.Smf.Enabled) ||
				(len(d.Smf.Events) > 0 && !slices.Contains(d.Smf.Events, "PDU_SES_EST")) {
				add("analytics.abnormal.tooFrequent needs dataCollection.smf enabled with PDU_SES_EST")
			} else if !BoolValue(d.Smf.AnyUe) {
				// The reconciliation compares the events received with every PDU_SES_EST the SMF
				// generates: the subscription must cover every UE.
				add("analytics.abnormal.tooFrequent needs dataCollection.smf.anyUe true")
			} else if d.Smf.ImmediateReport {
				// The immediate report of a (re)subscription describes sessions that already
				// exist, with the time of the report: counted as establishments they would make
				// a UE with two sessions on one DNN look "too frequent".
				add("analytics.abnormal.tooFrequent needs dataCollection.smf.immediateReport false")
			}
		}
	}
	for _, e := range []string{EngineSliceLoad, EngineNsiLoad} {
		if seen[e] && len(a.SliceLoad.Slices) == 0 {
			add("analytics.engines has %s, which needs at least one analytics.sliceLoad.slices entry", e)
		}
		if seen[e] && !slices.Contains(c.Nrf.StatusSubscriptionNfTypes, "SMF") {
			add("analytics.engines has %s, which needs SMF in nrf.statusSubscriptionNfTypes (the SMF instances followed)", e)
		}
	}
	return errs
}

// sdPattern is TS 29.571 Snssai.sd; mcc, mnc and tac the Tai parts.
var (
	sdPattern  = regexp.MustCompile(`^[A-Fa-f0-9]{6}$`)
	tacPattern = regexp.MustCompile(`^([A-Fa-f0-9]{4}|[A-Fa-f0-9]{6})$`)
)

// minRMInterval keeps the poll well above metrics-server's own resolution (about 15 s) and
// the load on the API server negligible.
const minRMInterval = 10 * time.Second

func validateResourceMetrics(r *ResourceMetrics) []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	const key = "dataCollection.resourceMetrics"

	if r.ApiServer != "" {
		errs = append(errs, validateURL(key+".apiServer", r.ApiServer, "https")...)
	}
	if r.Namespace != "" && !isDNSLabel(r.Namespace) {
		add("%s.namespace %q is not a Kubernetes namespace name", key, r.Namespace)
	}
	if !isLabelKey(r.LabelKey) {
		add("%s.labelKey %q is not a Kubernetes label key", key, r.LabelKey)
	}
	if r.Interval < minRMInterval {
		add("%s.interval %s must be at least %s", key, r.Interval, minRMInterval)
	}
	if r.Timeout <= 0 || r.Timeout >= r.Interval {
		add("%s.timeout %s must be positive and shorter than interval (%s)", key, r.Timeout, r.Interval)
	}
	if r.Retention < r.Interval {
		add("%s.retention %s must be at least interval (%s)", key, r.Retention, r.Interval)
	}
	if r.StaleAfter < r.Interval {
		add("%s.staleAfter %s must be at least interval (%s)", key, r.StaleAfter, r.Interval)
	}
	seen := map[string]bool{}
	for i, w := range r.Workloads {
		if !isDNSLabel(w.App) {
			add("%s.workloads[%d].app %q is not a label value of the TossiCore form", key, i, w.App)
		}
		if seen[w.App] {
			add("%s.workloads[%d].app %q is listed twice", key, i, w.App)
		}
		seen[w.App] = true
		if !gen.NFType(w.NfType).Valid() {
			add("%s.workloads[%d].nfType %q is not a TS 29.510 NFType", key, i, w.NfType)
		}
		if w.Service != "" && !isDNSLabel(w.Service) {
			add("%s.workloads[%d].service %q is not a Service name", key, i, w.Service)
		}
	}
	return errs
}

// isDNSLabel: an RFC 1123 label, the form of Kubernetes namespace and Service names.
func isDNSLabel(s string) bool {
	return len(s) <= 63 && dnsLabel.MatchString(s)
}

// isLabelKey: a Kubernetes label key, an optional DNS prefix and a name.
func isLabelKey(s string) bool {
	name := s
	if i := strings.LastIndexByte(s, '/'); i >= 0 {
		prefix := s[:i]
		name = s[i+1:]
		if prefix == "" || len(prefix) > 253 || !isFQDN(prefix) {
			return false
		}
	}
	return len(name) <= 63 && labelName.MatchString(name)
}

var (
	dnsLabel  = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	labelName = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`)
)

func validatePorts(c *Configuration) []error {
	var errs []error
	ports := map[string]int{"sbi.port": c.Sbi.Port, "metricsPort": c.MetricsPort}
	if c.DebugProfilePort != 0 {
		ports["debugProfilePort"] = c.DebugProfilePort
	}
	used := map[int]string{}
	for _, key := range []string{"sbi.port", "metricsPort", "debugProfilePort"} {
		p, ok := ports[key]
		if !ok {
			continue
		}
		if p < 1 || p > 65535 {
			errs = append(errs, fmt.Errorf("%s %d is not a valid port", key, p))
			continue
		}
		if other, dup := used[p]; dup {
			errs = append(errs, fmt.Errorf("%s and %s both use port %d", other, key, p))
		}
		used[p] = key
	}
	return errs
}

func validateLogger(l *utilLogger.Logger) []error {
	if l == nil {
		return nil
	}
	var errs []error
	for _, item := range []struct {
		name string
		s    *utilLogger.LogSetting
	}{{"NWDAF", l.NWDAF}, {"Util", l.Util}} {
		name, s := item.name, item.s
		if s == nil || s.DebugLevel == "" {
			continue
		}
		if _, err := zapcore.ParseLevel(s.DebugLevel); err != nil {
			errs = append(errs, fmt.Errorf("logger.%s.debugLevel %q is not a log level", name, s.DebugLevel))
		}
	}
	return errs
}

// resolveMongoURLFile reads mongodb.urlFile into mongodb.url. The file holds the URL alone;
// surrounding white space is ignored.
func resolveMongoURLFile(m *Mongodb) []error {
	if m.UrlFile == "" {
		return nil
	}
	if m.Url != "" {
		return []error{errors.New("mongodb.url and mongodb.urlFile are both set; set one")}
	}
	content, err := os.ReadFile(m.UrlFile)
	if err != nil {
		return []error{fmt.Errorf("mongodb.urlFile: %w", err)}
	}
	if m.Url = strings.TrimSpace(string(content)); m.Url == "" {
		return []error{fmt.Errorf("mongodb.urlFile %s is empty", m.UrlFile)}
	}
	return nil
}

// redactURL hides any password in a URL before it is logged.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<unparsable URL>"
	}
	return u.Redacted()
}

// validateCoreKpi checks dataCollection.coreKpi; the targets are checked with the collector's
// own rules (name pattern, known NF type, http or https URL).
func validateCoreKpi(k *CoreKpi) []error {
	if k == nil || !BoolValue(k.Enabled) {
		return nil
	}
	var errs []error
	const key = "dataCollection.coreKpi"
	if k.Interval < 5*time.Second {
		errs = append(errs, fmt.Errorf("%s.interval %s must be at least 5s", key, k.Interval))
	}
	if k.Interval > time.Minute {
		errs = append(errs, fmt.Errorf("%s.interval %s must be at most 1m (one-minute aggregates)", key, k.Interval))
	}
	if k.Timeout <= 0 || k.Timeout >= k.Interval {
		errs = append(errs, fmt.Errorf("%s.timeout %s must be positive and shorter than interval (%s)", key, k.Timeout, k.Interval))
	}
	if len(k.Targets) == 0 {
		errs = append(errs, fmt.Errorf("%s.targets is empty", key))
	}
	seen := map[string]bool{}
	for i, t := range k.Targets {
		if err := corekpi.ValidateTarget(corekpi.Target{Name: t.Name, NFType: t.NfType, URL: t.Url}); err != nil {
			errs = append(errs, fmt.Errorf("%s.targets[%d]: %w", key, i, err))
		}
		if seen[t.Name] {
			errs = append(errs, fmt.Errorf("%s.targets[%d]: name %q twice", key, i, t.Name))
		}
		seen[t.Name] = true
	}
	return errs
}

// validateAnomaly checks analytics.anomaly.
func validateAnomaly(a *Anomaly) []error {
	if a == nil || !BoolValue(a.Enabled) {
		return nil
	}
	var errs []error
	const key = "analytics.anomaly"
	known := map[string]bool{}
	for _, s := range store.HistorySeries() {
		known[s] = true
	}
	for _, s := range a.Series {
		if !known[s] {
			errs = append(errs, fmt.Errorf("%s.series: unknown history series %q", key, s))
		}
	}
	if a.Window != 0 && (a.Window < 10*time.Minute || a.Window > 7*24*time.Hour) {
		errs = append(errs, fmt.Errorf("%s.window %s must be between 10m and 168h", key, a.Window))
	}
	if a.MinPoints < 0 || a.Threshold < 0 || a.MinScale < 0 || a.RelScale < 0 {
		errs = append(errs, fmt.Errorf("%s: minPoints, threshold, minScale and relScale must not be negative", key))
	}
	switch a.Mode {
	case "", "window", "seasonal":
	default:
		errs = append(errs, fmt.Errorf("%s.mode %q must be window or seasonal", key, a.Mode))
	}
	if a.SeasonDays < 0 || a.SeasonDays > 14 {
		errs = append(errs, fmt.Errorf("%s.seasonDays %d must be between 1 and 14", key, a.SeasonDays))
	}
	if a.MinSeasons < 0 || (a.MinSeasons > 0 && a.SeasonDays > 0 && a.MinSeasons > a.SeasonDays) {
		errs = append(errs, fmt.Errorf("%s.minSeasons %d must be between 1 and seasonDays", key, a.MinSeasons))
	}
	if a.PhaseTolerance != nil && (*a.PhaseTolerance < 0 || *a.PhaseTolerance > 5) {
		errs = append(errs, fmt.Errorf("%s.phaseTolerance %d must be between 0 and 5", key, *a.PhaseTolerance))
	}
	return errs
}
