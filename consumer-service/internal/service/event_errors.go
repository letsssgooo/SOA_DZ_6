package service

import "fmt"

const (
	EventErrorValidation = "VALIDATION_ERROR"
	EventErrorBusiness   = "BUSINESS_ERROR"
)

type EventRejection struct {
	Code string
	err  error
}

func (e *EventRejection) Error() string {
	return e.err.Error()
}

func (e *EventRejection) Unwrap() error {
	return e.err
}

func rejectBusiness(format string, args ...any) error {
	return &EventRejection{Code: EventErrorBusiness, err: fmt.Errorf(format, args...)}
}
