package worker

import "errors"

// M7: two kinds of failure.
//   - temporary (default): might work next time -> retry with backoff
//   - permanent: will never work (bad payload, unknown type, seat taken) -> dead now
//
// A handler marks an error permanent by wrapping it: return Permanent(err)

type permanentError struct {
	err error
}

func (e permanentError) Error() string { return e.err.Error() }

// Unwrap lets errors.Is / errors.As still see the original error inside.
func (e permanentError) Unwrap() error { return e.err }

// Permanent wraps err so the worker knows NOT to retry it.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err: err}
}

// IsPermanent reports whether err (or anything it wraps) was marked Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}
