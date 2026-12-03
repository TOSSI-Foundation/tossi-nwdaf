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

	"github.com/TOSSI-Foundation/Tossi-libs/util/mongoapi"
	mongodriver "go.mongodb.org/mongo-driver/v2/mongo"
)

// indexes are the store's indexes, with the unique subscription key.
var indexes = []struct {
	coll string
	spec mongoapi.IndexSpec
}{
	{collSubscriptions, mongoapi.IndexSpec{Name: "key_unique", Keys: mongoapi.AscendingKeys("key"), Unique: true}},
	{collSubscriptions, mongoapi.IndexSpec{Name: "state_nextAttemptAt", Keys: mongoapi.AscendingKeys("state", "nextAttemptAt")}},
	{collNBSubscriptions, mongoapi.IndexSpec{Name: "notificationUri", Keys: mongoapi.AscendingKeys("notificationUri")}},
}

// ensureIndexes makes one attempt at every index, each bounded by OperationTimeout; the
// manager repeats it with back-off. An index that duplicates block (the unique key) does
// not keep the others from being made: the store is then published degraded. Any other
// failure ends the attempt. No index of the legacy sb_notifications is touched.
func (s *Store) ensureIndexes(ctx context.Context, client *mongoapi.MongoClient) error {
	var blocked error
	for _, ix := range indexes {
		opCtx, cancel := context.WithTimeout(ctx, s.opts.OperationTimeout)
		err := client.EnsureIndex(opCtx, ix.coll, ix.spec)
		cancel()
		switch {
		case err == nil:
		case mongodriver.IsDuplicateKeyError(err) && blocked == nil:
			blocked = fmt.Errorf("index %s on %s: %w", ix.spec.Name, ix.coll, err)
		default:
			return errors.Join(blocked, fmt.Errorf("index %s on %s: %w", ix.spec.Name, ix.coll, err))
		}
	}
	if fault := s.indexFault.Load(); fault != nil {
		return errors.Join(blocked, *fault)
	}
	return blocked
}
