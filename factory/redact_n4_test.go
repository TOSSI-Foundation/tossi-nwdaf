// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package factory

// Defect N4 (V1 readiness review): a configuration error about a URL must not print the URL's
// password. The MongoDB URL comes from a Secret (mongodb.urlFile) and holds the credentials.

import (
	"strings"
	"testing"
)

// TestURLErrorsRedactPassword: each way a URL can be refused (unparsable, wrong scheme, no host)
// names the key, and the error text does not contain the password.
func TestURLErrorsRedactPassword(t *testing.T) {
	const password = "s3cret"
	for name, url := range map[string]string{
		"unparsable host":  "mongodb://nwdaf:" + password + "@nwdaf mongodb:27017/nwdaf",
		"unparsable port":  "mongodb://nwdaf:" + password + "@nwdaf-mongodb:port/nwdaf",
		"wrong scheme":     "http://nwdaf:" + password + "@nwdaf-mongodb:27017/nwdaf",
		"missing host":     "mongodb://nwdaf:" + password + "@/nwdaf",
		"escaped password": "mongodb://nwdaf:s3%63ret@nwdaf mongodb:27017/nwdaf",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parse(t, strings.Replace(minimal, cfgSection, cfgSection+"  mongodb: {url: \""+url+"\"}\n", 1))
			if err == nil {
				t.Fatal("expected an error")
			}
			if !strings.Contains(err.Error(), "mongodb.url") {
				t.Errorf("the error does not name mongodb.url: %v", err)
			}
			for _, secret := range []string{password, "s3%63ret"} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("the error shows the password: %v", err)
				}
			}
		})
	}
}
