// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
)

func TestWithClientOptions(t *testing.T) {
	got, err := withClientOptions("mongodb://mongodb-headless:27017/?replicaSet=rs0", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(got)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	for k, want := range map[string]string{
		"replicaSet": "rs0", "appName": appName, "serverSelectionTimeoutMS": "5000",
		"connectTimeoutMS": "5000", "retryWrites": "true", "retryReads": "true",
	} {
		if q.Get(k) != want {
			t.Errorf("%s = %q, want %q (url %s)", k, q.Get(k), want, got)
		}
	}
	if u.Host != "mongodb-headless:27017" {
		t.Errorf("host changed: %s", u.Host)
	}
}

func TestWithClientOptionsKeepsExplicitValues(t *testing.T) {
	got, err := withClientOptions("mongodb://a:27017,b:27017/?replicaSet=rs0&appname=custom&retryWrites=false&serverSelectionTimeoutMS=900", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got, "mongodb://a:27017,b:27017/") {
		t.Fatalf("hosts changed: %s", got)
	}
	q, err := url.ParseQuery(strings.SplitN(got, "?", 2)[1])
	if err != nil {
		t.Fatal(err)
	}
	if q.Get("appname") != "custom" || q.Get("appName") != "" || q.Get("retryWrites") != "false" ||
		q.Get("serverSelectionTimeoutMS") != "900" {
		t.Fatalf("explicit options not kept: %s", got)
	}
}

func TestOpenValidatesOptions(t *testing.T) {
	ok := Options{URL: "mongodb://127.0.0.1:1/?replicaSet=x", Database: "nwdaf"}
	for name, mutate := range map[string]func(*Options){
		"no url":      func(o *Options) { o.URL = "" },
		"no database": func(o *Options) { o.Database = "" },
	} {
		o := ok
		mutate(&o)
		if _, err := Open(o); err == nil {
			t.Errorf("%s: Open accepted invalid options", name)
		}
	}
	s, err := Open(ok)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	if s.opts.OperationTimeout != DefaultOperationTimeout || s.opts.IndexCheckInterval != DefaultIndexCheckInterval {
		t.Fatalf("defaults not applied: %+v", s.opts)
	}
}

// TestNotReadyIsUnavailable: before the manager has connected, every call fails at once
// with ErrUnavailable; Open never blocks on MongoDB.
func TestNotReadyIsUnavailable(t *testing.T) {
	start := time.Now()
	s, err := Open(Options{
		URL:      "mongodb://127.0.0.1:1/?replicaSet=x&serverSelectionTimeoutMS=200",
		Database: "nwdaf",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	if _, err := s.Subscriptions().Get(context.Background(), "c1"); !errors.Is(err, store.ErrUnavailable) {
		t.Fatalf("got %v, want ErrUnavailable", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Open and a call took %s; neither may wait for MongoDB", elapsed)
	}
	if s.Ready() {
		t.Fatal("ready without a server")
	}
}

// TestWithClientOptionsRedactsPassword (defect N4): an unparsable URL is refused without its
// password in the error.
func TestWithClientOptionsRedactsPassword(t *testing.T) {
	_, err := withClientOptions("mongodb://nwdaf:s3cret@nwdaf mongodb:27017/nwdaf", 5*time.Second)
	if err == nil {
		t.Fatal("expected an error")
	}
	if strings.Contains(err.Error(), "s3cret") {
		t.Errorf("the error shows the password: %v", err)
	}
}
