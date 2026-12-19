package mongorpc

import (
	"testing"

	pb "github.com/mongorpc/mongorpc-go/v2/gen/mongorpc/v1"
)

func TestToSortOrders(t *testing.T) {
	got := toSortOrders(map[string]int{"title": 1, "createdAt": -1})
	if len(got) != 2 {
		t.Fatalf("want 2 orders, got %d", len(got))
	}
	if got[0].Field != "createdAt" || got[0].Direction != pb.SortDirection_DESCENDING {
		t.Errorf("first order = %v", got[0])
	}
	if got[1].Field != "title" || got[1].Direction != pb.SortDirection_ASCENDING {
		t.Errorf("second order = %v", got[1])
	}
}
