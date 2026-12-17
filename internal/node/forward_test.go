package node

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mahmoud-rhayel/aegiskv/internal/fsm"
)

// A forwarded write that may have reached the leader must never be reported
// as safe to retry, and its error must say why the outcome is unknown.
func TestForwardOutcome(t *testing.T) {
	live := context.Background()
	expired, cancelExpired := context.WithTimeout(context.Background(), -1)
	defer cancelExpired()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	cases := []struct {
		name  string
		ctx   context.Context
		err   error
		retry bool
		want  error
	}{
		{"refused before proposing", live, status.Error(codes.FailedPrecondition, "not leader"), true, nil},
		{"invalid command", live, status.Error(codes.InvalidArgument, "bad"), false, fsm.ErrInvalidCommand},
		{"leader timed out", live, status.Error(codes.DeadlineExceeded, "slow"), false, ErrTimeout},
		{"leader lost leadership", live, status.Error(codes.Aborted, "changed"), false, ErrLeadershipChanged},
		{"connection reset", live, status.Error(codes.Unavailable, "reset"), false, ErrForwardFailed},
		{"remote cancel", live, status.Error(codes.Canceled, "rst"), false, ErrForwardFailed},
		{"internal", live, status.Error(codes.Internal, "boom"), false, ErrForwardFailed},
		{"plain error", live, errors.New("eof"), false, ErrForwardFailed},
		{"caller deadline wins", expired, status.Error(codes.Aborted, "changed"), false, ErrTimeout},
		{"caller cancel wins", canceled, status.Error(codes.FailedPrecondition, "x"), false, context.Canceled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			retry, err := forwardOutcome(tc.ctx, tc.err)
			if retry != tc.retry {
				t.Fatalf("retry = %v, want %v", retry, tc.retry)
			}
			if tc.want == nil {
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}
