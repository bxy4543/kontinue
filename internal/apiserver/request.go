package apiserver

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

const (
	requestLimit       = 1 << 20
	createSandboxLimit = 2 << 20
)

func readRequest[T any](w http.ResponseWriter, r *http.Request, dst *T, limit int64, optional bool) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	decoder.DisallowUnknownFields()
	var value *T
	err := decoder.Decode(&value)
	if optional && errors.Is(err, io.EOF) {
		return true
	}
	if err == nil && value == nil {
		err = errors.New("expected a JSON object")
	}
	if err == nil {
		var extra json.RawMessage
		switch tail := decoder.Decode(&extra); tail {
		case io.EOF:
			*dst = *value
			return true
		case nil:
			err = errors.New("unexpected second JSON value")
		default:
			err = tail
		}
	}
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		writeProblem(w, r, lifecycleProblem{http.StatusRequestEntityTooLarge, publicError{"request_too_large", "request body exceeds the size limit"}}, err)
	case errors.Is(err, protocol.ErrInvalidEgressPolicy):
		writeLifecycleError(w, r, err)
	default:
		writeProblem(w, r, invalidJSON, err)
	}
	return false
}
