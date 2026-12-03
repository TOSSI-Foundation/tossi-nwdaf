// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

// Package sbi builds the NWDAF's SBI HTTP handler: a gin engine with an access log in the
// TossiCore format (path only, no query string) plus the request handling TS 29.500
// requires: ProblemDetails error bodies, 405 with Allow, 501 for unknown methods, 415
// for unsupported media types, 413 for oversized bodies, and 400 INVALID_API / 404 for
// unknown URIs.
package sbi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"net/http"
	"net/url"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/models/gen"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/interop"
	"github.com/TOSSI-Foundation/tossi-nwdaf/internal/sbi/problem"
	"github.com/TOSSI-Foundation/tossi-nwdaf/logger"
	"github.com/gin-gonic/gin"
)

// API is one SBI API served on this engine, e.g. {"nnwdaf-eventssubscription", ["v1"]}.
type API struct {
	Name     string
	Versions []string
}

// Recorder receives one observation per handled request (the metrics package implements it).
type Recorder interface {
	ObserveInbound(api, route, method string, status int)
}

// Options configures NewEngine.
type Options struct {
	APIs                []API
	MaxRequestBodyBytes int64
	Recorder            Recorder // optional
}

// UnmatchedRoute is the route label for requests that matched no route.
const UnmatchedRoute = "unmatched"

// Methods used by SBI APIs. A request with any other method is answered 501, because no
// resource of the API supports it (TS 29.500 §5.2.7.2).
var knownMethods = []string{
	http.MethodGet, http.MethodPut, http.MethodPost, http.MethodPatch, http.MethodDelete,
	http.MethodOptions, http.MethodHead,
}

// Request media types accepted on bodies: JSON, plus the patch formats of TS 29.500 §6.1.
var acceptedMediaTypes = []string{"application/json", "application/json-patch+json", "application/merge-patch+json"}

// NewEngine returns the SBI engine. Services add their routes with Group.
func NewEngine(opts Options) *gin.Engine {
	// Not the TossiCore util's NewGinWithZap: its access log and its panic dump record the query
	// string, where a consumer's tgt-ue carries UE identifiers. Panics are handled by recovery.
	engine := gin.New()
	engine.Use(accessLog())
	// SBI clients must not be redirected to "fixed" paths: an unknown URI is an error.
	engine.RedirectTrailingSlash = false
	engine.RedirectFixedPath = false
	engine.HandleMethodNotAllowed = true

	engine.Use(recovery(), observe(opts.Recorder), knownMethod(), bodyLimit(opts.MaxRequestBodyBytes))
	engine.NoMethod(func(c *gin.Context) {
		// gin has already set the Allow header (RFC 9110 §15.5.6, TS 29.500 §5.2.7.2).
		problem.Abort(c, problem.New(http.StatusMethodNotAllowed, "",
			fmt.Sprintf("method %s is not allowed on this resource", c.Request.Method)))
	})
	engine.NoRoute(noRoute(opts.APIs))
	return engine
}

// Group returns the route group of one API version. It checks request media types; a
// group exists only for APIs that also appear in Options.APIs.
func Group(engine *gin.Engine, api, version string) *gin.RouterGroup {
	return engine.Group("/"+api+"/"+version, mediaType())
}

// accessLog writes one TossiCore line per request, with the path only (the query string is not logged):
// "GET /nnwdaf-analyticsinfo/v1/analytics  status=200 client=10.42.166.182 took=1.2ms".
func accessLog() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		fields := []interface{}{"status", c.Writer.Status(), "client", c.ClientIP(),
			"took", time.Since(start).Round(time.Microsecond)}
		if msg := c.Errors.ByType(gin.ErrorTypePrivate).String(); msg != "" {
			fields = append(fields, "error", msg)
		}
		logger.GinLog.Infow(c.Request.Method+" "+c.Request.URL.Path, fields...)
	}
}

// recovery turns a panic in a handler into 500 SYSTEM_FAILURE.
func recovery() gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if p := recover(); p != nil {
				if err, ok := p.(error); ok && errors.Is(err, http.ErrAbortHandler) {
					panic(p) // the client went away; let net/http handle it
				}
				logger.SbiLog.Errorw("Panic while serving a request", "method", c.Request.Method, "path", c.Request.URL.Path, "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
				if !c.Writer.Written() {
					problem.Abort(c, problem.New(http.StatusInternalServerError, problem.SystemFailure, ""))
				} else {
					c.Abort()
				}
			}
		}()
		c.Next()
	}
}

func observe(rec Recorder) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Next()
		if rec == nil {
			return
		}
		route := c.FullPath()
		if route == "" {
			route = UnmatchedRoute
		}
		api, _, _ := strings.Cut(strings.TrimPrefix(c.Request.URL.Path, "/"), "/")
		if route == UnmatchedRoute {
			api = UnmatchedRoute // bounded label values for unknown URIs
		}
		rec.ObserveInbound(api, route, c.Request.Method, c.Writer.Status())
	}
}

func knownMethod() gin.HandlerFunc {
	return func(c *gin.Context) {
		if !slices.Contains(knownMethods, c.Request.Method) {
			problem.Abort(c, problem.New(http.StatusNotImplemented, "",
				fmt.Sprintf("method %s is not supported by any resource of this API", c.Request.Method)))
			return
		}
		c.Next()
	}
}

// bodyLimit rejects declared oversized bodies early and caps streamed ones (ReadJSON
// reports the overflow as 413).
func bodyLimit(limit int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		if limit > 0 {
			if c.Request.ContentLength > limit {
				problem.Abort(c, problem.New(http.StatusRequestEntityTooLarge, problem.MaxJSONSizeExceeded,
					fmt.Sprintf("request body of %d bytes exceeds the limit of %d bytes", c.Request.ContentLength, limit)))
				return
			}
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
		}
		c.Next()
	}
}

// hasBody reports whether a request carries a body (declared length or chunked).
func hasBody(r *http.Request) bool {
	return r.ContentLength > 0 || (r.ContentLength == -1 && r.Body != nil && r.Body != http.NoBody)
}

func mediaType() gin.HandlerFunc {
	return func(c *gin.Context) {
		if hasBody(c.Request) {
			ct := c.GetHeader("Content-Type")
			mt, _, err := mime.ParseMediaType(ct)
			if ct == "" || err != nil || !slices.Contains(acceptedMediaTypes, mt) {
				problem.Abort(c, problem.New(http.StatusUnsupportedMediaType, "",
					fmt.Sprintf("unsupported Content-Type %q", ct)))
				return
			}
		}
		c.Next()
	}
}

func noRoute(apis []API) gin.HandlerFunc {
	return func(c *gin.Context) {
		segs := strings.Split(strings.Trim(c.Request.URL.Path, "/"), "/")
		i := slices.IndexFunc(apis, func(a API) bool { return a.Name == segs[0] })
		switch {
		case i < 0:
			problem.Abort(c, problem.New(http.StatusBadRequest, problem.InvalidAPI,
				fmt.Sprintf("unsupported API name %q", segs[0])))
		case len(segs) < 2 || !slices.Contains(apis[i].Versions, segs[1]):
			version := ""
			if len(segs) > 1 {
				version = segs[1]
			}
			problem.Abort(c, problem.New(http.StatusBadRequest, problem.InvalidAPI,
				fmt.Sprintf("unsupported version %q of API %s", version, apis[i].Name)))
		default:
			problem.Abort(c, problem.New(http.StatusNotFound, problem.ResourceURIStructureNotFound,
				fmt.Sprintf("no resource %s in API %s", c.Request.URL.Path, apis[i].Name)))
		}
	}
}

// NoQueryParams checks a request to a resource whose method defines no query parameter.
// For non-safe methods TS 29.500 §5.2.9 b) (Rel-19 numbering) requires 400
// INVALID_QUERY_PARAM with invalidParams naming the unsupported parameters; a query that
// is not valid URL encoding is 400 INVALID_MSG_FORMAT. It returns nil for a request
// without a query.
func NoQueryParams(c *gin.Context) *gen.ProblemDetails {
	raw := c.Request.URL.RawQuery
	if raw == "" {
		return nil
	}
	values, err := url.ParseQuery(raw)
	if err != nil {
		return problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "the query string is not valid URL encoding")
	}
	names := slices.Sorted(maps.Keys(values))
	if len(names) == 0 {
		return nil
	}
	params := make([]gen.InvalidParam, 0, len(names))
	for _, n := range names {
		params = append(params, problem.Param(n, "not supported by this operation"))
	}
	return problem.New(http.StatusBadRequest, problem.InvalidQueryParam,
		fmt.Sprintf("%s %s takes no query parameters", c.Request.Method, c.FullPath()), params...)
}

// ReadJSON decodes the request body into v. It returns nil on success, or the
// ProblemDetails to send: 413 MAX_JSON_SIZE_EXCEEDED for an oversized body, 400
// INVALID_MSG_FORMAT for an empty, malformed or mistyped one. Unknown attributes are
// ignored (TS 29.500 §5.2.7.2, §6.6.2).
func ReadJSON(c *gin.Context, v any) *gen.ProblemDetails {
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return problem.New(http.StatusRequestEntityTooLarge, problem.MaxJSONSizeExceeded,
				fmt.Sprintf("request body exceeds the limit of %d bytes", tooBig.Limit))
		}
		return problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "request body could not be read")
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "request body is empty")
	}
	if err := interop.Decode(body, v); err != nil {
		return DecodeProblem(err)
	}
	return nil
}

// DecodeProblem describes a JSON decoding error in API terms only (400 INVALID_MSG_FORMAT); Go
// type names from the decoder are not echoed to the client. ReadJSON answers with it, and so does a
// handler that decodes a body it has read as raw JSON (callback.EventNotify).
func DecodeProblem(err error) *gen.ProblemDetails {
	var syntax *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntax):
		return problem.New(http.StatusBadRequest, problem.InvalidMsgFormat,
			fmt.Sprintf("malformed JSON at byte %d", syntax.Offset))
	case errors.As(err, &typeErr) && typeErr.Field != "":
		pointer := "/" + strings.ReplaceAll(typeErr.Field, ".", "/")
		return problem.New(http.StatusBadRequest, problem.InvalidMsgFormat,
			fmt.Sprintf("attribute %s has the wrong JSON type (%s)", pointer, typeErr.Value),
			problem.Param(pointer, "wrong JSON type"))
	case errors.As(err, &typeErr):
		return problem.New(http.StatusBadRequest, problem.InvalidMsgFormat,
			fmt.Sprintf("request body has the wrong JSON type (%s)", typeErr.Value))
	default:
		return problem.New(http.StatusBadRequest, problem.InvalidMsgFormat, "request body is not valid JSON")
	}
}
