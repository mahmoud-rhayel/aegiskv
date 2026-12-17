package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mahmoud-rhayel/aegiskv/internal/bitcask"
	"github.com/mahmoud-rhayel/aegiskv/internal/fsm"
	"github.com/mahmoud-rhayel/aegiskv/internal/node"
)

// Request limits.
const (
	MaxKeyBytes   = bitcask.MaxKeySize
	MaxValueBytes = bitcask.MaxValueSize
	MaxScanLimit  = 1000
	DefaultScan   = 100
	MaxTTL        = 10 * 365 * 24 * time.Hour
)

var (
	errEmptyKey    = errors.New("key must not be empty")
	errKeyTooLarge = errors.New("key exceeds 1024 bytes")
	errValTooLarge = errors.New("value exceeds 1 MiB")
	errBadTTL      = errors.New("ttl must be between 0 and 10 years")
	errBadLimit    = errors.New("limit must be between 0 and 1000")
)

func validateKey(k []byte) error {
	switch {
	case len(k) == 0:
		return errEmptyKey
	case len(k) > MaxKeyBytes:
		return errKeyTooLarge
	}
	return nil
}

func validatePut(k, v []byte, ttl time.Duration) error {
	if err := validateKey(k); err != nil {
		return err
	}
	if len(v) > MaxValueBytes {
		return errValTooLarge
	}
	if ttl < 0 || ttl > MaxTTL {
		return errBadTTL
	}
	return nil
}

func validateScan(prefix, startAfter []byte, limit int) (int, error) {
	if len(prefix) > MaxKeyBytes || len(startAfter) > MaxKeyBytes {
		return 0, errKeyTooLarge
	}
	if limit < 0 || limit > MaxScanLimit {
		return 0, errBadLimit
	}
	if limit == 0 {
		limit = DefaultScan
	}
	return limit, nil
}

// classify maps internal errors to a gRPC code and a client-safe message.
// Internal details are never echoed to clients; they are logged instead.
//
// Code contract for clients:
//   - Unavailable: the request was not executed; retrying is safe.
//   - Aborted / DeadlineExceeded on writes: the outcome is unknown.
//   - InvalidArgument / PermissionDenied / Unauthenticated: do not retry.
func classify(err error) (codes.Code, string) {
	var nl *node.NotLeaderError
	switch {
	case err == nil:
		return codes.OK, ""
	case errors.Is(err, errEmptyKey), errors.Is(err, errKeyTooLarge), errors.Is(err, errValTooLarge),
		errors.Is(err, errBadTTL), errors.Is(err, errBadLimit), errors.Is(err, fsm.ErrInvalidCommand),
		errors.Is(err, bitcask.ErrTooLarge), errors.Is(err, bitcask.ErrEmptyKey):
		return codes.InvalidArgument, err.Error()
	case errors.Is(err, ErrReplicaDown):
		return codes.Unavailable, "replica is down; retry another node"
	case errors.Is(err, node.ErrStopped):
		return codes.Aborted, "replica stopped during the request; outcome unknown"
	case errors.Is(err, node.ErrNoLeader), errors.As(err, &nl):
		return codes.Unavailable, "no leader available; retry shortly"
	case errors.Is(err, node.ErrLeadershipChanged):
		return codes.Aborted, "leadership changed; outcome unknown"
	case errors.Is(err, node.ErrForwardFailed):
		return codes.Aborted, "lost contact with the leader mid-request; outcome unknown"
	case errors.Is(err, node.ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded, "deadline exceeded; outcome unknown"
	case errors.Is(err, context.Canceled):
		return codes.Canceled, "request canceled"
	default:
		return codes.Internal, "internal error"
	}
}

func grpcError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err // already a deliberate, client-safe status
	}
	code, msg := classify(err)
	return status.Error(code, msg)
}

var httpCodes = map[codes.Code]int{
	codes.OK:                http.StatusOK,
	codes.InvalidArgument:   http.StatusBadRequest,
	codes.Unauthenticated:   http.StatusUnauthorized,
	codes.PermissionDenied:  http.StatusForbidden,
	codes.NotFound:          http.StatusNotFound,
	codes.ResourceExhausted: http.StatusTooManyRequests,
	codes.Unavailable:       http.StatusServiceUnavailable,
	codes.Aborted:           http.StatusConflict,
	codes.DeadlineExceeded:  http.StatusGatewayTimeout,
	codes.Canceled:          499,
	codes.Internal:          http.StatusInternalServerError,
}

func httpStatus(c codes.Code) int {
	if s, ok := httpCodes[c]; ok {
		return s
	}
	return http.StatusInternalServerError
}
