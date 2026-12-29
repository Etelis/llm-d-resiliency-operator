// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// PodRecord is the journal's view of one engine Pod.
type PodRecord struct {
	Name     string `json:"name"`
	Identity string `json:"identity"`
	Node     string `json:"node"`
}

// Journal is the part of IRO's state ConfigMap the scenarios assert on.
type Journal struct {
	Phase   string               `json:"phase"`
	Since   string               `json:"since"`
	Reason  string               `json:"reason"`
	Pods    map[string]PodRecord `json:"pods"`
	Members map[string]string    `json:"members"`
}

// Tally counts the member states.
func (journal Journal) Tally() map[string]int {
	tally := make(map[string]int, len(journal.Members))
	for _, state := range journal.Members {
		tally[state]++
	}
	return tally
}

// Admitted returns the admitted member IDs, sorted.
func (journal Journal) Admitted() []string {
	return journal.byState("admitted")
}

// Excluded returns the excluded member IDs, sorted.
func (journal Journal) Excluded() []string {
	return journal.byState("excluded")
}

// MemberIDs returns every member ID, sorted.
func (journal Journal) MemberIDs() []string {
	ids := make([]string, 0, len(journal.Members))
	for id := range journal.Members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// KeyForRank returns the journal key for a data parallel rank, such as
// "dp3@uid". It returns an empty string when the rank is absent.
func (journal Journal) KeyForRank(rank int) string {
	prefix := fmt.Sprintf("dp%d@", rank)
	for id := range journal.Members {
		if strings.HasPrefix(id, prefix) {
			return id
		}
	}
	return ""
}

// PodListed reports whether the journal lists the Pod UID.
func (journal Journal) PodListed(uid string) bool {
	_, ok := journal.Pods[uid]
	return ok
}

// MembersMatchPods reports whether every admitted member's identity belongs to
// a Pod the journal lists.
func (journal Journal) MembersMatchPods() bool {
	identities := make(map[string]struct{}, len(journal.Pods))
	for _, record := range journal.Pods {
		identities[record.Identity] = struct{}{}
	}
	for _, id := range journal.Admitted() {
		parts := strings.SplitN(id, "@", 2)
		if len(parts) != 2 {
			return false
		}
		if _, ok := identities[parts[1]]; !ok {
			return false
		}
	}
	return true
}

func (journal Journal) byState(state string) []string {
	ids := make([]string, 0)
	for id, value := range journal.Members {
		if value == state {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

// ReadJournal reads and decodes the journal ConfigMap.
func (kube *Kube) ReadJournal(ctx context.Context, namespace, name string) (Journal, error) {
	configMap, err := kube.ConfigMap(ctx, namespace, name)
	if err != nil {
		return Journal{}, err
	}
	raw, ok := configMap.Data["state.json"]
	if !ok {
		return Journal{}, fmt.Errorf("configmap %s/%s has no state.json", namespace, name)
	}
	var journal Journal
	if err := json.Unmarshal([]byte(raw), &journal); err != nil {
		return Journal{}, fmt.Errorf("decode journal %s/%s: %w", namespace, name, err)
	}
	return journal, nil
}
