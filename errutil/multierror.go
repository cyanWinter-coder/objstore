// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package errutil

import (
	"bytes"
	"fmt"
	"sync"

	"github.com/pkg/errors"
)

// The MultiError type implements the error interface, and contains the
// Errors used to construct it.
type MultiError []error

// Add adds the error to the error list if it is not nil.
func (es *MultiError) Add(err error) {
	if err == nil {
		return
	}
	if merr, ok := err.(NonNilMultiError); ok {
		*es = append(*es, merr...)
	} else {
		*es = append(*es, err)
	}
}

// Err returns the error list as an error or nil if it is empty.
func (es MultiError) Err() error {
	if len(es) == 0 {
		return nil
	}
	return NonNilMultiError(es)
}

// SyncMultiError is a thread-safe implementation of MultiError. It is useful
// when cleanup errors are collected concurrently.
type SyncMultiError struct {
	mtx sync.Mutex
	es  MultiError
}

// Add adds the error to the error list if it is not nil.
func (es *SyncMultiError) Add(err error) {
	if err == nil {
		return
	}
	es.mtx.Lock()
	defer es.mtx.Unlock()

	es.es.Add(err)
}

// Err returns the error list as an error or nil if it is empty.
func (es *SyncMultiError) Err() error {
	es.mtx.Lock()
	defer es.mtx.Unlock()

	return es.es.Err()
}

type NonNilMultiError MultiError

// Returns a concatenated string of the contained errors.
func (es NonNilMultiError) Error() string {
	return multiErrorString(es)
}

// Unwrap returns the contained errors, allowing errors.Is and errors.As to
// inspect every root cause of the aggregate instead of only the first one.
func (es NonNilMultiError) Unwrap() []error {
	return []error(es)
}

// Is reports whether any of the contained errors matches target.
func (es NonNilMultiError) Is(target error) bool {
	for _, err := range es {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// NonNilMultiRootError holds the root causes of a NonNilMultiError, as
// returned by RootCause.
type NonNilMultiRootError MultiError

// Returns a concatenated string of the contained errors.
func (es NonNilMultiRootError) Error() string {
	return multiErrorString(es)
}

// Unwrap returns the contained root cause errors.
func (es NonNilMultiRootError) Unwrap() []error {
	return []error(es)
}

// RootCause returns an error that unwraps to the innermost cause of every
// error in the aggregate. It is useful for logging and for classifying
// aggregated errors without losing any of the individual causes.
func (es NonNilMultiError) RootCause() error {
	if len(es) == 0 {
		return nil
	}

	causes := make(NonNilMultiRootError, 0, len(es))
	for _, err := range es {
		if multiErr, ok := err.(NonNilMultiError); ok {
			if root := multiErr.RootCause(); root != nil {
				causes = append(causes, root)
			}
			continue
		}
		causes = append(causes, rootCause(err))
	}
	return causes
}

// rootCause unwraps err until it reaches an error that does not wrap another
// one. Go's standard multi-error chains ("%w" wrapping a slice) are flattened
// one level at a time.
func rootCause(err error) error {
	for {
		if multiUnwrapper, ok := err.(interface{ Unwrap() []error }); ok {
			children := multiUnwrapper.Unwrap()
			if len(children) == 0 {
				return err
			}
			// The first child is the primary cause of a joined error.
			return rootCause(children[0])
		}
		unwrapped := errors.Unwrap(err)
		if unwrapped == nil {
			break
		}
		err = unwrapped
	}
	return err
}

func multiErrorString(es []error) string {
	var buf bytes.Buffer

	if len(es) > 1 {
		fmt.Fprintf(&buf, "%d errors: ", len(es))
	}

	for i, err := range es {
		if i != 0 {
			buf.WriteString("; ")
		}
		buf.WriteString(err.Error())
	}

	return buf.String()
}
