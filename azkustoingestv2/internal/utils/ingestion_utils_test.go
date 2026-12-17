// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package utils

import (
	"encoding/json"
	"testing"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

func TestBuildIngestionMessageValidationPolicy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy *ingestoptions.ValidationPolicy
		want   string
	}{
		{"omitted", nil, ""},
		{"same-number-of-fields", &ingestoptions.ValidationPolicy{
			ValidationOptions:      ingestoptions.SameNumberOfFields,
			ValidationImplications: ingestoptions.FailIngestion,
		}, `{"ValidationOptions":1,"ValidationImplications":0}`},
		{"ignore-non-double-quoted-fields", &ingestoptions.ValidationPolicy{
			ValidationOptions:      ingestoptions.IgnoreNonDoubleQuotedFields,
			ValidationImplications: ingestoptions.IgnoreFailures,
		}, `{"ValidationOptions":2,"ValidationImplications":1}`},
		{"zero-values", &ingestoptions.ValidationPolicy{},
			`{"ValidationOptions":0,"ValidationImplications":0}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := BuildIngestionMessage("https://storage/data.csv", "source", 1, "db", "table",
				&ingestoptions.IngestRequestProperties{ValidationPolicy: tc.policy})
			if err != nil {
				t.Fatal(err)
			}
			var message map[string]json.RawMessage
			if err := json.Unmarshal(data, &message); err != nil {
				t.Fatal(err)
			}
			value, present := message["ValidationPolicy"]
			if tc.policy == nil {
				if present {
					t.Fatalf("nil validation policy must be omitted, got %s", value)
				}
				return
			}
			var encoded string
			if err := json.Unmarshal(value, &encoded); err != nil {
				t.Fatalf("validation policy must be a JSON string: %v", err)
			}
			if encoded != tc.want {
				t.Fatalf("validation policy JSON = %s, want %s", encoded, tc.want)
			}
		})
	}
}
