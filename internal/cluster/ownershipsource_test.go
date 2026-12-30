package cluster

import "testing"

func TestOwnershipSourceAuthenticatesEntireBatch(t *testing.T) {
	for _, req := range []wireOwnership{
		{Op: wireOwnershipClaim, Node: "b"},
		{Op: wireOwnershipClaimBatch, Claims: []wireOwnershipClaimItem{{ClientID: "first", Node: "a"}, {ClientID: "second", Node: "b"}}},
	} {
		if err := validateOwnershipSource("a", req); err == nil {
			t.Fatal("spoofed source accepted")
		}
	}
	valid := wireOwnership{Op: wireOwnershipClaimBatch, Claims: []wireOwnershipClaimItem{{ClientID: "first", Node: "a"}, {ClientID: "second", Node: "a"}}}
	if err := validateOwnershipSource("a", valid); err != nil {
		t.Fatal(err)
	}
	if err := validateOwnershipSource("", valid); err == nil {
		t.Fatal("unauthenticated claim accepted")
	}
}
