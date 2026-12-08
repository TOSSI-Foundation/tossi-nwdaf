// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Versions of the two identity encodings. Changing an encoding needs a new version, so
// that keys built the old way are never compared with keys built the new way.
const (
	subscriptionKeyVersion = "sk1"
	notificationIDVersion  = "n1"
)

// SubscriptionKey is the unique key of a southbound subscription: one subscription per
// kind, producer and scope. producer is the producer's NF instance ID, or its API root
// when it has none (the TossiCore NRF registers no instance ID of its own). scope tells
// apart several subscriptions of one kind at one producer; for NRF status subscriptions
// it is the subscribed NF type (nrf.statusSubscriptionNfTypes), otherwise it is empty.
//
// Each field is length-prefixed, so different field values can never produce the same
// key ("ab"+"c" and "a"+"bc" differ), and the key stays readable in logs.
func SubscriptionKey(kind Kind, producer, scope string) string {
	var b strings.Builder
	b.WriteString(subscriptionKeyVersion)
	writeField(&b, string(kind))
	writeField(&b, producer)
	writeField(&b, scope)
	return b.String()
}

// NotificationID is the identity of a raw notification (its in-memory dedupe key): a SHA-256 of
// the kind, the correlation ID, the producer's NF instance ID and the canonical form of the
// body, each length-prefixed.
//
// Neither the AMF (TS 29.518 AmfEventNotification) nor the SMF (TS 29.508
// NsmfEventExposureNotification) gives a notification an ID of its own: the correlation ID
// is the subscription's, and the event types and time stamps are per report inside the
// body. The body therefore carries the identity, and hashing it covers every report's
// type and timeStamp.
//
// Limitations:
//   - A producer that resends a notification with regenerated time stamps produces a new
//     ID: such a resend is counted twice.
//   - Two notifications with the same canonical body for the same subscription get the
//     same ID and are counted once. Their content is identical, so nothing is lost.
//   - Canonicalization keeps numbers as written ("1.0" and "1" differ), keeps the last
//     of duplicate object keys, and replaces invalid UTF-8 in strings with U+FFFD.
func NotificationID(kind Kind, corrID, producer string, body []byte) (string, error) {
	in, err := NotificationIDInput(kind, corrID, producer, body)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(in)
	return notificationIDVersion + "-" + hex.EncodeToString(sum[:]), nil
}

// NotificationIDInput is the canonical, length-prefixed input of NotificationID: the version,
// then kind, correlation ID, producer and the canonical body, each as ";<length>:<value>". The
// duplicate check of data collection keys it with a per-window random key (HMAC-SHA-256) instead
// of hashing it plainly. It holds the whole body (the UE identity in it included): the caller
// uses it at once and keeps nothing of it.
func NotificationIDInput(kind Kind, corrID, producer string, body []byte) ([]byte, error) {
	canonical, err := CanonicalJSON(body)
	if err != nil {
		return nil, err
	}
	var b strings.Builder
	b.WriteString(notificationIDVersion)
	writeField(&b, string(kind))
	writeField(&b, corrID)
	writeField(&b, producer)
	writeField(&b, string(canonical))
	return []byte(b.String()), nil
}

// CanonicalJSON re-encodes one JSON value with object keys sorted, insignificant white
// space removed, numbers kept exactly as written, and no HTML escaping. Two encodings of
// the same JSON value give the same bytes.
func CanonicalJSON(body []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("canonical JSON: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("canonical JSON: data after the JSON value")
	}
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, fmt.Errorf("canonical JSON: %w", err)
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

// writeField appends ";<length>:<value>".
func writeField(b *strings.Builder, v string) {
	b.WriteByte(';')
	b.WriteString(strconv.Itoa(len(v)))
	b.WriteByte(':')
	b.WriteString(v)
}
