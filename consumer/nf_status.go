// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package consumer

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
)

// NotificationProfile returns the NF profile an NFStatusNotify refers to (TS 29.510
// §5.2.2.6). TS 29.510 NotificationData requires nfProfile or completeNfProfile for
// NF_REGISTERED, and one of nfProfile, profileChanges or completeNfProfile for
// NF_PROFILE_CHANGED. Without a profile it is fetched with NFProfileRetrieval; a
// MissingNfProfile deviation is reported unless profileChanges made the notification
// conformant. The TossiCore NRF sends none of them.
// For NF_DEREGISTERED there is no profile to return (nil, nil, nil).
//
// The NFStatusSubscribe / NFStatusNotify flow itself is run by package nfstatus.
func (n *NRF) NotificationProfile(ctx context.Context, notif gen.NotificationData) (*gen.NFProfile, []interop.Deviation, error) {
	if notif.CompleteNfProfile != nil {
		return notif.CompleteNfProfile, nil, nil
	}
	if notif.NfProfile != nil {
		// nfProfile is generated as an inline struct (TS 29.510 restricts NFProfile with
		// allOf); it has the NFProfile attributes, so a JSON round trip converts it.
		b, err := json.Marshal(notif.NfProfile)
		if err != nil {
			return nil, nil, fmt.Errorf("NFStatusNotify: re-encode nfProfile: %w", err)
		}
		var p gen.NFProfile
		if err := json.Unmarshal(b, &p); err != nil {
			return nil, nil, fmt.Errorf("NFStatusNotify: convert nfProfile: %w", err)
		}
		return &p, nil, nil
	}

	fetch, devs := interop.ProfileFetchNeeded(string(notif.Event), false, notif.ProfileChanges != nil)
	if !fetch {
		return nil, nil, nil
	}
	p, err := n.GetProfile(ctx, notif.NfInstanceUri)
	if err != nil {
		return nil, devs, fmt.Errorf("NFStatusNotify %s without profile: %w", notif.Event, err)
	}
	return p, devs, nil
}
