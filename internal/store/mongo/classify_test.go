// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package mongo

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/store"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
)

// poolCleared stands for the driver's unexported poolClearedError.
type poolCleared struct{}

func (poolCleared) Error() string   { return "connection pool for 127.0.0.1:1 was cleared" }
func (poolCleared) Retryable() bool { return true }

func TestClassify(t *testing.T) {
	cmd := func(code int32, labels ...string) error {
		return mongodriver.CommandError{Code: code, Labels: labels, Message: "test"}
	}
	cases := []struct {
		name string
		err  error
		want store.Class
	}{
		{"nil", nil, store.Permanent},
		{"duplicate key insert", mongodriver.WriteException{WriteErrors: mongodriver.WriteErrors{{Code: 11000}}}, store.Duplicate},
		{"duplicate key command", cmd(11000), store.Duplicate},
		{"not writable primary", cmd(10107), store.Transient},
		{"not primary, no secondaryOk", cmd(13435), store.Transient},
		{"host unreachable", cmd(6), store.UnknownOutcome},
		{"host not found", cmd(7), store.UnknownOutcome},
		{"not primary or secondary", cmd(13436), store.Transient},
		{"not writable primary with retryable label", cmd(10107, "RetryableWriteError"), store.Transient},
		{"primary stepped down", cmd(189), store.UnknownOutcome},
		{"interrupted by replication state change", cmd(11602), store.UnknownOutcome},
		{"shutdown in progress", cmd(91), store.UnknownOutcome},
		{"max time expired", cmd(50), store.UnknownOutcome},
		{"network error label", cmd(0, "NetworkError"), store.UnknownOutcome},
		{"retryable write label", cmd(0, "RetryableWriteError"), store.UnknownOutcome},
		{"write concern timeout", mongodriver.WriteException{WriteConcernError: &mongodriver.WriteConcernError{Code: 64}}, store.UnknownOutcome},
		{"write concern error, any code", mongodriver.WriteException{WriteConcernError: &mongodriver.WriteConcernError{Code: 100}}, store.UnknownOutcome},
		{"deadline", context.DeadlineExceeded, store.UnknownOutcome},
		{"wrapped deadline", fmt.Errorf("insert: %w", context.DeadlineExceeded), store.UnknownOutcome},
		{"cancelled", context.Canceled, store.UnknownOutcome},
		{"client disconnected", mongodriver.ErrClientDisconnected, store.Permanent},
		{"bad value", cmd(2), store.Permanent},
		{"unauthorized", cmd(13), store.Permanent},
		{"plain error", errors.New("boom"), store.Permanent},
		{"wrapped transient", fmt.Errorf("update: %w", cmd(10107)), store.Transient},
		{"pool cleared", poolCleared{}, store.Transient},
		{"wrapped pool cleared", fmt.Errorf("find: %w", poolCleared{}), store.Transient},
	}
	for _, tc := range cases {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("%s: Classify(%v) = %s, want %s", tc.name, tc.err, got, tc.want)
		}
	}
}
