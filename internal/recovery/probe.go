// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import "encoding/json"

func ValidCompletion(data []byte) bool {
	var reply struct {
		Usage struct {
			Tokens int `json:"completion_tokens"`
		} `json:"usage"`
		Choices []struct {
			Finish string `json:"finish_reason"`
		} `json:"choices"`
	}
	return len(data) <= 1<<20 && json.Unmarshal(data, &reply) == nil && reply.Usage.Tokens == 8 &&
		len(reply.Choices) == 1 && reply.Choices[0].Finish == "length"
}
