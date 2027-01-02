package worker

import (
	"errors"
	"fmt"
	"testing"
)

func TestPermanent(t *testing.T) {
	base := errors.New("boom")

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"plain error", base, false},
		{"permanent", Permanent(base), true},
		{"permanent wrapped again", fmt.Errorf("handler: %w", Permanent(base)), true},
		{"Permanent(nil) stays nil", Permanent(nil), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsPermanent(tt.err); got != tt.want {
				t.Errorf("IsPermanent(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}

	// the original error must still be visible through the wrapper
	if p := Permanent(base); !errors.Is(p, base) || p.Error() != "boom" {
		t.Errorf("Permanent hides the original error: %v", p)
	}
}
