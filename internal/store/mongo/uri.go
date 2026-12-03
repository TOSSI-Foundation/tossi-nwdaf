// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// appName attributes the NWDAF's connections in the server log and in $currentOp.
const appName = "nwdaf"

// withClientOptions returns raw with the NWDAF's client options added as connection
// string parameters, because util/mongoapi.NewMongoClient takes only a URL. Parameters
// already present in raw are kept: an operator's explicit choice wins (matched without
// regard to case, as the driver does).
func withClientOptions(raw string, serverSelection time.Duration) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		// url.Error repeats the URL, with its password: keep only the reason.
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return "", fmt.Errorf("mongodb url: %w", err)
	}
	q := u.Query()
	present := map[string]bool{}
	for k := range q {
		present[strings.ToLower(k)] = true
	}
	set := func(key, value string) {
		if !present[strings.ToLower(key)] {
			q.Set(key, value)
		}
	}
	set("appName", appName)
	set("serverSelectionTimeoutMS", strconv.FormatInt(serverSelection.Milliseconds(), 10))
	set("connectTimeoutMS", strconv.FormatInt(serverSelection.Milliseconds(), 10))
	set("retryWrites", "true")
	set("retryReads", "true")
	u.RawQuery = q.Encode()
	return u.String(), nil
}
