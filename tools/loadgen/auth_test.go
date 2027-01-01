package main

import "testing"

func TestRoleTokens_EachMethod_UsesTheRoleThatMayCallIt(t *testing.T) {
	tokens := roleTokens{producer: "p", consumer: "c", admin: "a"}
	for method, want := range map[string]string{
		"/bitacora.v1.Log/Produce":          "p",
		"/bitacora.v1.Admin/InitProducerId": "p",
		"/bitacora.v1.Admin/CreateTopic":    "a",
		"/bitacora.v1.Admin/GetMetadata":    "c",
		"/bitacora.v1.Log/Fetch":            "c",
		"/bitacora.v1.Log/ListOffsets":      "c",
		"/bitacora.v1.Groups/Heartbeat":     "c",
		"/bitacora.v1.Groups/CommitOffsets": "c",
	} {
		if got := tokens.forMethod(method); got != want {
			t.Errorf("%s: token %q; se esperaba %q", method, got, want)
		}
	}
}
