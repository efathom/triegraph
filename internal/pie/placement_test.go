package pie

import (
	"errors"
	"testing"
)

func TestStaticPlacementResolvesAndReportsUnknown(t *testing.T) {
	p := StaticPlacement{1: 10, 2: 20}
	got, err := p.NodeFor(2)
	if err != nil {
		t.Fatal(err)
	}
	if got != 20 {
		t.Errorf("NodeFor(2) = %d, want 20", got)
	}
	if _, err := p.NodeFor(99); !errors.Is(err, ErrNoPlacement) {
		t.Errorf("NodeFor(99) err = %v, want ErrNoPlacement", err)
	}
}
