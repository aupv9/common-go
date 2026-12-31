package response

import (
	"encoding/json"
	"net/http"
	"sync/atomic"

	apperrors "github.com/aupv9/common-go/errors"
)

type Envelope struct {
	Data  any        `json:"data"`
	Error *ErrorBody `json:"error"`
	Meta  *Meta      `json:"meta,omitempty"`
}

type ErrorBody struct {
	Code     string         `json:"code"`
	Message  string         `json:"message"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

type Meta struct {
	RequestID  string      `json:"request_id,omitempty"`
	TraceID    string      `json:"trace_id,omitempty"`
	Pagination *Pagination `json:"pagination,omitempty"`
}

type Pagination struct {
	Page       int   `json:"page"`
	PageSize   int   `json:"page_size"`
	TotalItems int64 `json:"total_items"`
	TotalPages int   `json:"total_pages"`
}

type MetaFunc func(r *http.Request) *Meta

var metaFrom atomic.Pointer[MetaFunc]

func SetMetaFunc(f MetaFunc) { metaFrom.Store(&f) }

func OK(w http.ResponseWriter, r *http.Request, data any) {
	write(w, r, http.StatusOK, &Envelope{Data: data})
}

func Created(w http.ResponseWriter, r *http.Request, data any) {
	write(w, r, http.StatusCreated, &Envelope{Data: data})
}

func NoContent(w http.ResponseWriter) {
	w.WriteHeader(http.StatusNoContent)
}

func List(w http.ResponseWriter, r *http.Request, data any, p *Pagination) {
	env := &Envelope{Data: data}
	if m := metaForRequest(r); m != nil {
		m.Pagination = p
		env.Meta = m
	} else if p != nil {
		env.Meta = &Meta{Pagination: p}
	}
	writeEnvelope(w, http.StatusOK, env)
}

func Error(w http.ResponseWriter, r *http.Request, err error) {
	ae := apperrors.From(err)
	body := &ErrorBody{Code: ae.Code, Message: ae.Message, Metadata: ae.Metadata}
	write(w, r, ae.HTTPStatus(), &Envelope{Error: body})
}

func write(w http.ResponseWriter, r *http.Request, status int, env *Envelope) {
	if env.Meta == nil {
		env.Meta = metaForRequest(r)
	}
	writeEnvelope(w, status, env)
}

func writeEnvelope(w http.ResponseWriter, status int, env *Envelope) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(env)
}

func metaForRequest(r *http.Request) *Meta {
	if r == nil {
		return nil
	}
	p := metaFrom.Load()
	if p == nil || *p == nil {
		return nil
	}
	return (*p)(r)
}
