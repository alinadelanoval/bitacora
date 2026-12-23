package controller

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/raft"
)

func routeWith(t *testing.T, ctx context.Context, leaders []string, answers func(try int) (bitacorav1.ErrorCode, error)) (bitacorav1.ErrorCode, int, error) {
	t.Helper()
	asked, tries := 0, 0
	f := NewForwarder("n1", nil, map[string]string{"n1": "a", "n2": "b"}, func() raft.Status {
		l := leaders[min(asked, len(leaders)-1)]
		asked++
		return raft.Status{Leader: raft.NodeID(l)}
	})
	t.Cleanup(f.Close)
	resp, err := Route(ctx, f, func(context.Context, grpc.ClientConnInterface) (*bitacorav1.CommitOffsetsResponse, error) {
		tries++
		code, err := answers(tries)
		return &bitacorav1.CommitOffsetsResponse{Error: code}, err
	})
	return resp.GetError(), tries, err
}

func TestRoute_ControllerChanges_RepeatsUntilOneAnswers(t *testing.T) {
	code, tries, err := routeWith(t, t.Context(), []string{"", "n1", "n2"}, func(try int) (bitacorav1.ErrorCode, error) {
		switch try {
		case 1:
			return bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER, nil
		case 2:
			return 0, status.Error(codes.Unavailable, "caído")
		}
		return bitacorav1.ErrorCode_ERROR_CODE_UNKNOWN_MEMBER, nil
	})
	if err != nil || code != bitacorav1.ErrorCode_ERROR_CODE_UNKNOWN_MEMBER || tries != 3 {
		t.Fatalf("%v, %v tras %d intentos; se esperaba UNKNOWN_MEMBER al tercero", code, err, tries)
	}
}

func TestRoute_PermanentError_IsNotRepeated(t *testing.T) {
	_, tries, err := routeWith(t, t.Context(), []string{"n2"}, func(int) (bitacorav1.ErrorCode, error) {
		return 0, status.Error(codes.PermissionDenied, "token")
	})
	if status.Code(err) != codes.PermissionDenied || tries != 1 {
		t.Fatalf("%v tras %d intentos", err, tries)
	}
}

func TestRoute_NoController_EndsWithTheCallersDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Millisecond)
	defer cancel()
	_, tries, err := routeWith(t, ctx, []string{""}, nil)
	if status.Code(err) != codes.DeadlineExceeded || tries != 0 {
		t.Fatalf("%v tras %d intentos; se esperaba DeadlineExceeded", err, tries)
	}
}
