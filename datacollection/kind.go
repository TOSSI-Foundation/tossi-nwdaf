// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package datacollection

// Producer kinds: what is specific to one Event Exposure service (its requests, its renewal, the
// read-back of a subscription, the form of its notifications) behind one interface, so that the
// manager's state machine and store handling name no producer. A kind's metadata (store kind,
// NF type, service, callback segment) is its internal/eekind entry. The AMF and SMF kinds are in
// kind_amf.go and kind_smf.go.

import (
	"context"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/consumer"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/eekind"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

// producerKind is one Event Exposure service the manager subscribes to.
type producerKind interface {
	// info is the kind's metadata, its internal/eekind entry for the built-in kinds.
	info() eekind.Info
	// enabled says whether the kind is collected (dataCollection.<kind>.enabled).
	enabled() bool
	// events returns the subscribed event types: the labels of the report metrics, and what a
	// notification is checked against (other events are counted as unexpected).
	events() []string
	// subscribe sends the create request for sub, with notifyURI as the notification URI and
	// the expiry requested from now. It returns the request body (nil when it could not be
	// encoded), kept in the record also when the request fails.
	subscribe(ctx context.Context, sub store.Subscription, notifyURI string, now time.Time) ([]byte, created, error)
	// renew asks the producer to extend sub to now plus the requested expiry.
	renew(ctx context.Context, sub store.Subscription, notifyURI string, now time.Time) (consumer.Renewed, error)
	// unsubscribe deletes the subscription at uri; a 404 counts as deleted.
	unsubscribe(ctx context.Context, uri string) ([]interop.Deviation, error)
	// decode reads a notification body (a JSON value, as received) into the kind's generated
	// notification type and translates it. An error means the body is not of that type: a wrong
	// JSON type of the body or of an attribute (the callback answers 400 INVALID_MSG_FORMAT).
	decode(raw []byte) (notice, error)
}

// reader is implemented by a kind whose subscriptions can be read back (GET). Without it,
// restart recovery replaces a previous run's subscription, and an address held by another entry
// counts as held.
type reader interface {
	// read returns the subscription at uri. The redirect target and the deviations are returned
	// also with an error.
	read(ctx context.Context, uri string) (fetched, error)
	// mismatch says how a subscription read back differs from the one this NWDAF would request
	// now under corrID at notifyURI ("" when it does not).
	mismatch(f fetched, corrID, notifyURI string) string
}

// servedReader is implemented by a reader that can tell from a subscription read back which of
// its events the producer will not report.
type servedReader interface {
	unservedOf(f fetched) (unserved []string, known bool)
}

// created is a successful create.
type created struct {
	uri, id string
	// expiry is the expiry the producer granted; zero when it set none.
	expiry     time.Time
	deviations []interop.Deviation
	// immediate holds the reports carried by the create response, to store as received; nil
	// when there are none.
	immediate *immediate
	// unserved are the requested events the producer will not report (features not
	// negotiated); servedKnown says the producer's features were known.
	unserved    []string
	servedKnown bool
}

// immediate is the reports of a create response (TS 23.288 §6.2.2.2 NOTE 3) and the response
// body they came in.
type immediate struct {
	body    []byte
	reports []report
}

// fetched is a subscription read back.
type fetched struct {
	// uri is the subscription's new resource URI after a 308 Permanent Redirect, else "".
	uri string
	// expiry is the subscription's expiry as the producer holds it; nil when the answer has none.
	expiry     *time.Time
	deviations []interop.Deviation
	// subscription is the kind's own decoded subscription, read only by its mismatch.
	subscription any
}

// notice is a notification in the form the manager checks, stores and counts for every kind. A
// kind only translates its body into it; the checks, the storage and every metric are the
// manager's (notify.go).
type notice struct {
	// corrID is the correlation ID the body carries; nil when the body has none.
	corrID *string
	// corrIDPointer is the JSON pointer of the correlation ID, for the 400 answers.
	corrIDPointer string
	// missingIE is the JSON pointer of a mandatory attribute the body lacks, checked before the
	// subscription is looked up; "" when none is missing.
	missingIE string
	reports   []report
}
