package server

import (
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/coordinator"
	"github.com/alinadelanoval/bitacora/internal/group"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

func TestGroupError_DomainErrorsAreCodes_UnknownResultIsUnavailable(t *testing.T) {
	for want, err := range map[pb.ErrorCode]error{
		pb.ErrorCode_ERROR_CODE_NONE:               nil,
		pb.ErrorCode_ERROR_CODE_NOT_CONTROLLER:     &metadata.NotControllerError{},
		pb.ErrorCode_ERROR_CODE_INVALID_REQUEST:    coordinator.ErrInvalidRequest,
		pb.ErrorCode_ERROR_CODE_GROUP_NOT_EMPTY:    coordinator.ErrGroupNotEmpty,
		pb.ErrorCode_ERROR_CODE_UNKNOWN_MEMBER:     group.ErrUnknownMember,
		pb.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION: group.ErrStaleEpoch,
	} {
		if err != nil {
			err = fmt.Errorf("con contexto: %w", err)
		}
		if got, gerr := groupError(err); got != want || gerr != nil {
			t.Errorf("groupError(%v) = %v, %v; se esperaba %v", err, got, gerr, want)
		}
	}
	if got, gerr := groupError(metadata.ErrCommandTooLarge); got != pb.ErrorCode_ERROR_CODE_INVALID_REQUEST || gerr != nil {
		t.Errorf("groupError(%v) = %v, %v; se esperaba INVALID_REQUEST", metadata.ErrCommandTooLarge, got, gerr)
	}
	for _, err := range []error{metadata.ErrResultUnknown, errors.New("disco")} {
		if _, gerr := groupError(err); status.Code(gerr) != codes.Unavailable {
			t.Errorf("groupError(%v) = %v; se esperaba UNAVAILABLE", err, gerr)
		}
	}
}
