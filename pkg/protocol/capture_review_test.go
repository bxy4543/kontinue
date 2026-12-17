package protocol

import (
	"fmt"
	"strings"
	"testing"
)

func TestCaptureReviewValidation(t *testing.T) {
	id := strings.Repeat("a", 64)
	other := strings.Repeat("b", 64)
	full := &CaptureReview{ID: id}
	if !full.Valid() {
		t.Fatal("an empty approval must be valid")
	}
	for i := range CaptureReviewLimit {
		full.Hashes = append(full.Hashes, fmt.Sprintf("%064x", i))
	}
	if !full.Valid() {
		t.Fatal("full batch rejected")
	}
	full.Hashes = append(full.Hashes, other)
	for i, r := range []*CaptureReview{nil, {}, {ID: strings.ToUpper(id)}, {ID: id, Hashes: []string{"../chunk"}}, {ID: id, Hashes: []string{other, other}}, full} {
		if r.Valid() {
			t.Fatalf("invalid review %d accepted", i)
		}
	}
}
