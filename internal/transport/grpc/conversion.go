package grpc

import (
	"context"
	"errors"

	docflowv1 "github.com/LivanaKi/docflow/gen/docflow/v1"
	"github.com/LivanaKi/docflow/internal/domain"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ConversionService is what the gRPC layer needs from the application.
type ConversionService interface {
	Create(ctx context.Context, sourceURL, targetFormat, idempotencyKey string) (domain.Conversion, error)
	Get(ctx context.Context, id string) (domain.Conversion, error)
}

type ConversionServer struct {
	docflowv1.UnimplementedConversionServiceServer
	svc ConversionService
}

func NewConversionServer(svc ConversionService) *ConversionServer {
	return &ConversionServer{svc: svc}
}

func (s *ConversionServer) CreateConversion(ctx context.Context, req *docflowv1.CreateConversionRequest) (
	*docflowv1.CreateConversionResponse, error) {
	create, err := s.svc.Create(ctx, req.GetSourceUrl(), req.GetTargetFormat(), req.GetIdempotencyKey())
	if err != nil {
		return nil, toStatus(err)
	}
	return &docflowv1.CreateConversionResponse{
		Conversion: toProtoConversion(create),
	}, nil
}

func (s *ConversionServer) GetConversion(ctx context.Context, req *docflowv1.GetConversionRequest) (
	*docflowv1.GetConversionResponse, error) {
	conversion, err := s.svc.Get(ctx, req.GetId())
	if err != nil {
		return nil, toStatus(err)
	}

	return &docflowv1.GetConversionResponse{
		Conversion: toProtoConversion(conversion),
	}, nil
}

func toProtoConversion(c domain.Conversion) *docflowv1.Conversion {
	var status docflowv1.ConversionStatus

	switch c.Status {
	case domain.StatusPending:
		status = docflowv1.ConversionStatus_CONVERSION_STATUS_PENDING
	case domain.StatusProcessing:
		status = docflowv1.ConversionStatus_CONVERSION_STATUS_PROCESSING
	case domain.StatusCompleted:
		status = docflowv1.ConversionStatus_CONVERSION_STATUS_COMPLETED
	case domain.StatusFailed:
		status = docflowv1.ConversionStatus_CONVERSION_STATUS_FAILED
	default:
		status = docflowv1.ConversionStatus_CONVERSION_STATUS_UNSPECIFIED
	}

	return &docflowv1.Conversion{
		Id:           c.ID,
		SourceUrl:    c.SourceURL,
		TargetFormat: c.TargetFormat,
		Status:       status,
		ResultUrl:    c.ResultURL,
		Error:        c.Error,
		CreatedAt:    timestamppb.New(c.CreatedAt),
		UpdatedAt:    timestamppb.New(c.UpdatedAt),
	}
}

// toStatus maps domain errors to gRPC status codes.
func toStatus(err error) error {
	switch {
	case errors.Is(err, domain.ErrInvalidInput):
		return grpcstatus.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrNotFound):
		return grpcstatus.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrIdempotencyConflict):
		return grpcstatus.Error(codes.AlreadyExists, err.Error())
	default:
		return grpcstatus.Error(codes.Internal, "internal error")
	}
}
