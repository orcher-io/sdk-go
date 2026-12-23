package orcher

import (
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/client"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// RetryPolicy says how a failed task or workflow is retried. A field left at
// zero takes its default.
type RetryPolicy struct {
	// MaxAttempts counts the first attempt too. The default is 3; Unlimited
	// retries for as long as it takes.
	MaxAttempts int
	// InitialInterval is the wait before the first retry. The default is one
	// second.
	InitialInterval time.Duration
	// MaxInterval is the longest wait between retries. The default is one
	// minute.
	MaxInterval time.Duration
	// BackoffCoefficient multiplies the wait after each retry. The default
	// is 2.
	BackoffCoefficient float64
	// NonRetryableErrorTypes are the types of ApplicationError that are never
	// retried.
	NonRetryableErrorTypes []string
}

// Unlimited, as RetryPolicy.MaxAttempts, retries without a limit.
const Unlimited = -1

func (p RetryPolicy) withDefaults() RetryPolicy {
	if p.MaxAttempts == 0 {
		p.MaxAttempts = 3
	}
	if p.InitialInterval == 0 {
		p.InitialInterval = time.Second
	}
	if p.MaxInterval == 0 {
		p.MaxInterval = time.Minute
	}
	if p.BackoffCoefficient == 0 {
		p.BackoffCoefficient = 2
	}
	return p
}

// attempts is MaxAttempts as the protocols count it, where 0 is no limit.
func (p RetryPolicy) attempts() uint32 {
	return uint32(max(p.MaxAttempts, 0))
}

func (p RetryPolicy) kernel() *kernel.RetryPolicy {
	p = p.withDefaults()
	return &kernel.RetryPolicy{
		FirstDelay:      durationpb.New(p.InitialInterval),
		DelayMultiplier: p.BackoffCoefficient,
		MaxDelay:        durationpb.New(p.MaxInterval),
		MaxAttempts:     p.attempts(),
		NeverRetryTypes: p.NonRetryableErrorTypes,
	}
}

func (p RetryPolicy) client() *client.RetryPolicy {
	p = p.withDefaults()
	return &client.RetryPolicy{
		MaxAttempts:        p.attempts(),
		InitialInterval:    durationpb.New(p.InitialInterval),
		MaxInterval:        durationpb.New(p.MaxInterval),
		BackoffCoefficient: p.BackoffCoefficient,
		NonRetryableErrors: p.NonRetryableErrorTypes,
	}
}
