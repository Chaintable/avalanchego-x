// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package subprocess

import (
	"reflect"
	"testing"
)

func TestPluginEnvironment(t *testing.T) {
	want := []string{
		"GRPC_GO_LOG_SEVERITY_LEVEL=info", "GODEBUG=gctrace=1",
		"AWS_REGION=ap-northeast-1", "AWS_ACCESS_KEY_ID=fixture",
		"AWS_SECRET_ACCESS_KEY=fixture-secret", "AWS_SESSION_TOKEN=fixture-token",
		"AWS_ROLE_ARN=arn:aws:iam::123456789012:role/fixture",
		"AWS_WEB_IDENTITY_TOKEN_FILE=/run/aws/token",
		"AWS_SHARED_CREDENTIALS_FILE=/run/aws/credentials", "AWS_PROFILE=apertum",
		"AWS_EC2_METADATA_DISABLED=false",
	}
	input := append([]string{"PATH=/usr/bin", "UNRELATED_SECRET=not-forwarded", "NOT_AWS_REGION=ignored"}, want...)
	got := pluginEnvironment(input)
	if !reflect.DeepEqual(got, want) {
		t.Fatal("AWS/debug forwarding or environment isolation mismatch")
	}
	if got := pluginEnvironment(nil); len(got) != 0 {
		t.Fatal("empty environment should stay empty")
	}
}
