package logic

import (
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/shop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCandidateRPCStatus(t *testing.T) {
	l := NewNearbyCandidatesLogic(t.Context(), nil)
	for _, test := range []struct {
		err  error
		want codes.Code
	}{
		{shop.ErrCandidateQuery, codes.InvalidArgument},
		{shop.ErrCandidateCursor, codes.InvalidArgument},
		{shop.ErrGeoChanged, codes.Aborted},
	} {
		got := status.Convert(l.rpcError(test.err))
		if got.Code() != test.want || got.Message() != test.err.Error() {
			t.Errorf("%v mapped to %v", test.err, got)
		}
	}
}
