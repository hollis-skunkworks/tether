package main

import "testing"

func TestPeerAddrNeedsInstance(t *testing.T) {
	if err := checkPeerFlags("", "100.64.0.1:8791"); err == nil {
		t.Fatal("-peer-addr without -instance was accepted")
	}
	for _, c := range [][2]string{{"", ""}, {"alpha", ""}, {"alpha", "100.64.0.1:8791"}} {
		if err := checkPeerFlags(c[0], c[1]); err != nil {
			t.Fatalf("%v: %v", c, err)
		}
	}
}
