package grpc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	docflowv1 "github.com/LivanaKi/docflow/gen/docflow/v1"
	"github.com/LivanaKi/docflow/internal/domain"
	"github.com/LivanaKi/docflow/internal/storage/postgres"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type ConversionServer struct {
	docflowv1.UnimplementedConversionServiceServer

	repository *postgres.Repository
}

var _ docflowv1.ConversionServiceServer = (*ConversionServer)(nil)

func NewConversionServer(repository *postgres.Repository) *ConversionServer {
	return &ConversionServer{
		repository: repository,
	}
}

func generateID() (string, error) {
	b := make([]byte, 16)

	if _, err := rand.Read(b); err != nil {
		return "", err
	}

	return hex.EncodeToString(b), nil
}

func (s *ConversionServer) CreateConversion(ctx context.Context, req *docflowv1.CreateConversionRequest) (
	*docflowv1.CreateConversionResponse, error) {
	if req == nil {
		return nil, grpcstatus.Error(codes.InvalidArgument, "request is required")
	}

	if strings.TrimSpace(req.GetIdempotencyKey()) == "" {
		return nil, grpcstatus.Error(codes.InvalidArgument, "idempotency_key is required")
	}

	id, err := generateID()
	if err != nil {
		return nil, grpcstatus.Error(codes.Internal, "failed to generate conversion ID")
	}

	now := time.Now().UTC()

	conversion, err := domain.NewConversion(id, req.GetIdempotencyKey(), req.GetSourceUrl(), req.GetTargetFormat(), now)
	if err != nil {
		if errors.Is(err, domain.ErrInvalidInput) {
			return nil, grpcstatus.Error(codes.InvalidArgument, err.Error())
		}

		return nil, grpcstatus.Error(codes.Internal, err.Error())
	}

	event := domain.ConversionRequested{
		ConversionID: conversion.ID,
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return nil, grpcstatus.Error(codes.Internal, "failed to encode event")
	}

	outboxMessage := domain.OutboxMessage{
		Topic:   domain.TopicConversionRequested,
		Key:     conversion.ID,
		Payload: payload,
	}

	created, err := s.repository.CreateWithEvent(ctx, conversion, outboxMessage)
	if err != nil {
		return nil, grpcstatus.Error(codes.Internal, "failed to save conversion")
	}

	if created.SourceURL != conversion.SourceURL ||
		created.TargetFormat != conversion.TargetFormat {
		return nil, grpcstatus.Error(
			codes.AlreadyExists,
			"idempotency_key was already used with different input",
		)
	}

	return &docflowv1.CreateConversionResponse{
		Conversion: toProtoConversion(created),
	}, nil
}

func (s *ConversionServer) GetConversion(ctx context.Context, req *docflowv1.GetConversionRequest) (
	*docflowv1.GetConversionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetId()) == "" {
		return nil, grpcstatus.Error(codes.InvalidArgument, "id is required")
	}

	conversion, err := s.repository.Get(ctx, req.GetId())
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, grpcstatus.Error(codes.NotFound, "conversion not found")
		}

		return nil, grpcstatus.Error(codes.Internal, "failed to get conversion")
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
