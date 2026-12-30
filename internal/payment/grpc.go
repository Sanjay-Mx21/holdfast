package payment

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	paymentv1 "github.com/Sanjay-Mx21/holdfast/internal/gen/holdfast/payment/v1"
	"github.com/Sanjay-Mx21/holdfast/internal/payment/psp"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/breaker"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/grpcx"
)

// Error reasons on the internal gRPC API (proto/holdfast/payment/v1).
const (
	reasonInvalidRequest = "INVALID_REQUEST"
	reasonIntentConflict = "INTENT_CONFLICT"
	reasonIntentNotFound = "INTENT_NOT_FOUND"
	reasonPSPUnavailable = "PSP_UNAVAILABLE"
)

// GRPCServer adapts the service to holdfast.payment.v1.PaymentService.
type GRPCServer struct {
	paymentv1.UnimplementedPaymentServiceServer
	svc      *Service
	pressure PressureSource
}

// PressureSource reports how the provider is coping (*psp.Client).
type PressureSource interface {
	Pressure() psp.Pressure
}

// NewGRPCServer returns the adapter for svc, reporting the provider's
// pressure from pressure.
func NewGRPCServer(svc *Service, pressure PressureSource) *GRPCServer {
	return &GRPCServer{svc: svc, pressure: pressure}
}

// GRPCAllow lets booking-svc, and only it, create and read intents, and
// queue-svc, and only it, read the provider's pressure.
func GRPCAllow() map[string][]string {
	return map[string][]string{
		paymentv1.PaymentService_CreateIntent_FullMethodName: {"booking"},
		paymentv1.PaymentService_GetIntent_FullMethodName:    {"booking"},
		paymentv1.PaymentService_GetPressure_FullMethodName:  {"queue"},
	}
}

var intentStatuses = map[string]paymentv1.IntentStatus{
	StatusCreated:       paymentv1.IntentStatus_INTENT_STATUS_CREATED,
	StatusCaptured:      paymentv1.IntentStatus_INTENT_STATUS_CAPTURED,
	StatusFailed:        paymentv1.IntentStatus_INTENT_STATUS_FAILED,
	StatusExpired:       paymentv1.IntentStatus_INTENT_STATUS_EXPIRED,
	StatusRefundPending: paymentv1.IntentStatus_INTENT_STATUS_REFUND_PENDING,
	StatusRefunded:      paymentv1.IntentStatus_INTENT_STATUS_REFUNDED,
}

// GetIntent implements paymentv1.PaymentServiceServer (P67).
func (g *GRPCServer) GetIntent(ctx context.Context, req *paymentv1.GetIntentRequest) (*paymentv1.GetIntentResponse, error) {
	id, err := uuid.Parse(req.GetIntentId())
	if err != nil {
		return nil, grpcx.Error(codes.InvalidArgument, reasonInvalidRequest, "intent_id must be a UUID")
	}
	in, err := g.svc.GetIntent(ctx, id)
	switch {
	case errors.Is(err, ErrIntentNotFound):
		return nil, grpcx.Error(codes.NotFound, reasonIntentNotFound, "no such intent")
	case err != nil:
		return nil, grpcx.Error(codes.Internal, "INTERNAL", "internal error")
	}
	return &paymentv1.GetIntentResponse{
		IntentId: in.ID.String(), BookingId: in.BookingID.String(), AmountPaise: in.AmountPaise,
		Status: intentStatuses[in.Status],
	}, nil
}

// GetPressure implements paymentv1.PaymentServiceServer (task 5.4).
func (g *GRPCServer) GetPressure(context.Context, *paymentv1.GetPressureRequest) (*paymentv1.GetPressureResponse, error) {
	p := g.pressure.Pressure()
	return &paymentv1.GetPressureResponse{
		Breaker: breakerStates[p.Breaker], Calls: p.Calls, Failures: p.Failures,
		P99: durationpb.New(p.P99), Window: durationpb.New(p.Window),
	}, nil
}

var breakerStates = map[breaker.State]paymentv1.BreakerState{
	breaker.Closed:   paymentv1.BreakerState_BREAKER_STATE_CLOSED,
	breaker.Open:     paymentv1.BreakerState_BREAKER_STATE_OPEN,
	breaker.HalfOpen: paymentv1.BreakerState_BREAKER_STATE_HALF_OPEN,
}

// CreateIntent implements paymentv1.PaymentServiceServer.
func (g *GRPCServer) CreateIntent(ctx context.Context, req *paymentv1.CreateIntentRequest) (*paymentv1.CreateIntentResponse, error) {
	booking, err1 := uuid.Parse(req.GetBookingId())
	event, err2 := uuid.Parse(req.GetEventId())
	if err1 != nil || err2 != nil || req.GetExpiresAt() == nil {
		return nil, grpcx.Error(codes.InvalidArgument, reasonInvalidRequest, "booking_id and event_id must be UUIDs, and expires_at is required")
	}
	in, err := g.svc.CreateIntent(ctx, booking, event, req.GetAmountPaise(), req.GetExpiresAt().AsTime())
	switch {
	case errors.Is(err, ErrInvalidRequest):
		return nil, grpcx.Error(codes.InvalidArgument, reasonInvalidRequest, err.Error())
	case errors.Is(err, ErrIntentConflict):
		return nil, grpcx.Error(codes.FailedPrecondition, reasonIntentConflict, err.Error())
	case errors.Is(err, ErrPSPUnavailable):
		return nil, grpcx.Error(codes.Unavailable, reasonPSPUnavailable, "the payment provider is unavailable")
	case err != nil:
		return nil, grpcx.Error(codes.Internal, "INTERNAL", "internal error")
	}
	return &paymentv1.CreateIntentResponse{IntentId: in.ID.String(), CheckoutUrl: in.CheckoutURL}, nil
}

// Client is booking-svc's view of payment-svc: it satisfies booking.Intents.
type Client struct {
	c paymentv1.PaymentServiceClient
}

// NewClient wraps a connection from grpcx.Dial.
func NewClient(conn grpc.ClientConnInterface) *Client {
	return &Client{c: paymentv1.NewPaymentServiceClient(conn)}
}

// CreateIntent returns the booking's intent and checkout URL (idempotent).
func (c *Client) CreateIntent(ctx context.Context, bookingID, eventID uuid.UUID, amountPaise int64, expiresAt time.Time) (uuid.UUID, string, error) {
	resp, err := c.c.CreateIntent(ctx, &paymentv1.CreateIntentRequest{
		BookingId: bookingID.String(), EventId: eventID.String(), AmountPaise: amountPaise,
		ExpiresAt: timestamppb.New(expiresAt),
	})
	if err != nil {
		switch grpcx.Reason(err) {
		case reasonIntentConflict:
			return uuid.Nil, "", fmt.Errorf("%w: %w", ErrIntentConflict, err)
		case reasonPSPUnavailable:
			return uuid.Nil, "", fmt.Errorf("%w: %w", ErrPSPUnavailable, err)
		}
		return uuid.Nil, "", fmt.Errorf("payment: %w", err)
	}
	id, err := uuid.Parse(resp.GetIntentId())
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("payment: bad intent ID %q", resp.GetIntentId())
	}
	return id, resp.GetCheckoutUrl(), nil
}

// GetIntent returns payment-svc's record of an intent, or an error wrapping
// ErrIntentNotFound.
func (c *Client) GetIntent(ctx context.Context, id uuid.UUID) (IntentRecord, error) {
	resp, err := c.c.GetIntent(ctx, &paymentv1.GetIntentRequest{IntentId: id.String()})
	if err != nil {
		if grpcx.Reason(err) == reasonIntentNotFound {
			return IntentRecord{}, fmt.Errorf("%w: %w", ErrIntentNotFound, err)
		}
		return IntentRecord{}, fmt.Errorf("payment: get intent: %w", err)
	}
	booking, err := uuid.Parse(resp.GetBookingId())
	if err != nil {
		return IntentRecord{}, fmt.Errorf("payment: bad booking ID %q", resp.GetBookingId())
	}
	rec := IntentRecord{ID: id, BookingID: booking, AmountPaise: resp.GetAmountPaise()}
	for s, v := range intentStatuses {
		if v == resp.GetStatus() {
			rec.Status = s
		}
	}
	return rec, nil
}

// GetPressure reads how the provider is coping (queue-svc's view, task 5.4).
func (c *Client) GetPressure(ctx context.Context) (psp.Pressure, error) {
	resp, err := c.c.GetPressure(ctx, &paymentv1.GetPressureRequest{})
	if err != nil {
		return psp.Pressure{}, fmt.Errorf("payment: pressure: %w", err)
	}
	p := psp.Pressure{
		Calls: resp.GetCalls(), Failures: resp.GetFailures(),
		P99: resp.GetP99().AsDuration(), Window: resp.GetWindow().AsDuration(),
	}
	switch resp.GetBreaker() {
	case paymentv1.BreakerState_BREAKER_STATE_CLOSED:
		p.Breaker = breaker.Closed
	case paymentv1.BreakerState_BREAKER_STATE_OPEN:
		p.Breaker = breaker.Open
	case paymentv1.BreakerState_BREAKER_STATE_HALF_OPEN:
		p.Breaker = breaker.HalfOpen
	default:
		return psp.Pressure{}, fmt.Errorf("payment: pressure: unknown breaker state %v", resp.GetBreaker())
	}
	return p, nil
}
