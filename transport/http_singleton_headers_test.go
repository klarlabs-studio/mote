package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.klarlabs.de/mote/protocol"
)

// countingSessionStore counts every session operation, so a test can show that
// a refused request never reached the store.
type countingSessionStore struct {
	SessionStore
	calls atomic.Int32
}

func (s *countingSessionStore) StoreSession(ctx context.Context, id string, data []byte) error {
	s.calls.Add(1)
	return s.SessionStore.StoreSession(ctx, id, data)
}

func (s *countingSessionStore) GetSession(ctx context.Context, id string) ([]byte, error) {
	s.calls.Add(1)
	return s.SessionStore.GetSession(ctx, id)
}

func (s *countingSessionStore) DeleteSession(ctx context.Context, id string) error {
	s.calls.Add(1)
	return s.SessionStore.DeleteSession(ctx, id)
}

type singletonFixture struct {
	handler  http.Handler
	store    *countingSessionStore
	dispatch atomic.Int32
}

func newSingletonFixture(t *testing.T, opts ...HTTPOption) *singletonFixture {
	t.Helper()
	f := &singletonFixture{store: &countingSessionStore{SessionStore: NewInMemoryStore()}}
	inner := streamableTestHandler()
	h := NewHTTP("127.0.0.1:0", append([]HTTPOption{WithStreamableStateful(), WithSessionStore(f.store)}, opts...)...)
	f.handler = h.createHandler(HandlerFunc(func(ctx context.Context, req *protocol.Request) (*protocol.Response, error) {
		f.dispatch.Add(1)
		return inner.HandleRequest(ctx, req)
	}))
	return f
}

func (f *singletonFixture) do(method, body string, header http.Header) *httptest.ResponseRecorder {
	// A GET that is wrongly admitted opens a standing stream; end it.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	r := httptest.NewRequest(method, "/mcp", strings.NewReader(body)).WithContext(ctx)
	r.Header = header
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	return w
}

// session initializes a session and resets the counters.
func (f *singletonFixture) session(t *testing.T) string {
	t.Helper()
	w := f.do(http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"initialize"}`, http.Header{})
	sid := w.Header().Get(mcpSessionHeader)
	if w.Code != http.StatusOK || sid == "" {
		t.Fatalf("initialize: status %d, session %q", w.Code, sid)
	}
	f.store.calls.Store(0)
	f.dispatch.Store(0)
	return sid
}

func (f *singletonFixture) untouched(t *testing.T) {
	t.Helper()
	if n := f.store.calls.Load(); n != 0 {
		t.Errorf("refused request reached the session store %d time(s)", n)
	}
	if n := f.dispatch.Load(); n != 0 {
		t.Errorf("refused request reached the handler %d time(s)", n)
	}
}

const pingBody = `{"jsonrpc":"2.0","id":7,"method":"ping"}`

func TestStreamableHTTP_POSTRefusesRepeatedMetadata(t *testing.T) {
	const older = "2025-06-18"
	for _, c := range []struct {
		name, header string
		values       []string
	}{
		{"session id, differing", mcpSessionHeader, []string{"SID", "other"}},
		{"session id, identical", mcpSessionHeader, []string{"SID", "SID"}},
		{"session id, empty first", mcpSessionHeader, []string{"", "SID"}},
		{"protocol version, differing", protocol.HeaderProtocolVersion, []string{protocol.MCPVersion, older}},
		{"protocol version, reversed", protocol.HeaderProtocolVersion, []string{older, protocol.MCPVersion}},
		{"protocol version, identical", protocol.HeaderProtocolVersion, []string{protocol.MCPVersion, protocol.MCPVersion}},
		{"method, matching first", mcpMethodHeader, []string{"ping", "tools/call"}},
		{"method, identical", mcpMethodHeader, []string{"ping", "ping"}},
		{"name", mcpNameHeader, []string{"a", "b"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newSingletonFixture(t)
			sid := f.session(t)
			h := http.Header{}
			h.Set(mcpSessionHeader, sid)
			h.Set(protocol.HeaderProtocolVersion, protocol.MCPVersion)
			h.Del(c.header)
			for _, v := range c.values {
				h.Add(c.header, strings.ReplaceAll(v, "SID", sid))
			}

			w := f.do(http.MethodPost, pingBody, h)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", w.Code, w.Body)
			}
			var resp protocol.Response
			if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
				t.Fatalf("body is not a JSON-RPC response: %v: %s", err, w.Body)
			}
			if resp.Error == nil || resp.Error.Code != protocol.CodeHeaderMismatch || string(resp.ID) != "7" {
				t.Errorf("response = %s, want error %d for id 7", w.Body, protocol.CodeHeaderMismatch)
			}
			if strings.Contains(w.Body.String(), sid) {
				t.Error("the error echoes the session id")
			}
			f.untouched(t)
		})
	}
}

// A refused initialize must not leave a session behind.
func TestStreamableHTTP_RefusedInitializeMintsNoSession(t *testing.T) {
	for _, c := range []struct {
		name     string
		versions []string
	}{
		{"repeated version", []string{protocol.MCPVersion, protocol.MCPVersion}},
		{"unsupported version", []string{"1999-01-01"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newSingletonFixture(t)
			w := f.do(http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"initialize"}`,
				http.Header{http.CanonicalHeaderKey(protocol.HeaderProtocolVersion): c.versions})
			if w.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", w.Code, w.Body)
			}
			if sid := w.Header().Get(mcpSessionHeader); sid != "" {
				t.Errorf("a refused initialize returned session %q", sid)
			}
			f.untouched(t)
		})
	}
}

func TestStreamableHTTP_StatelessPOSTRefusesRepeatedMetadata(t *testing.T) {
	f := newSingletonFixture(t, WithStreamableStateless())
	h := http.Header{}
	h.Set(protocol.HeaderProtocolVersion, protocol.MCPVersion)
	h.Set(mcpMethodHeader, "ping")
	if w := f.do(http.MethodPost, pingBody, h.Clone()); w.Code != http.StatusOK || f.dispatch.Load() != 1 {
		t.Fatalf("single values: status %d, dispatched %d: %s", w.Code, f.dispatch.Load(), w.Body)
	}
	f.dispatch.Store(0)
	h.Add(mcpMethodHeader, "ping")
	if w := f.do(http.MethodPost, pingBody, h); w.Code != http.StatusBadRequest {
		t.Fatalf("repeated Mcp-Method: status = %d, want 400", w.Code)
	}
	f.untouched(t)
}

func TestStreamableHTTP_GETAndDELETERefuseAmbiguousMetadata(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		for _, c := range []struct {
			name   string
			mutate func(h http.Header, sid string)
		}{
			{"repeated session id", func(h http.Header, _ string) { h.Add(mcpSessionHeader, "other") }},
			{"identical session ids", func(h http.Header, sid string) { h.Add(mcpSessionHeader, sid) }},
			{"repeated version", func(h http.Header, _ string) {
				h.Add(protocol.HeaderProtocolVersion, protocol.MCPVersion)
				h.Add(protocol.HeaderProtocolVersion, "2025-06-18")
			}},
			{"unsupported version", func(h http.Header, _ string) { h.Set(protocol.HeaderProtocolVersion, "1999-01-01") }},
		} {
			t.Run(method+" "+c.name, func(t *testing.T) {
				f := newSingletonFixture(t)
				sid := f.session(t)
				h := http.Header{}
				h.Set(mcpSessionHeader, sid)
				c.mutate(h, sid)
				if w := f.do(method, "", h); w.Code != http.StatusBadRequest {
					t.Fatalf("status = %d, want 400: %s", w.Code, w.Body)
				}
				f.untouched(t)

				// The session is still there.
				ok := http.Header{}
				ok.Set(mcpSessionHeader, sid)
				ok.Set(protocol.HeaderProtocolVersion, protocol.MCPVersion)
				if w := f.do(http.MethodPost, pingBody, ok); w.Code != http.StatusOK {
					t.Errorf("session after the refusal: status %d, want 200", w.Code)
				}
			})
		}
	}
}

// Requests that were valid stay valid: a version may be left off DELETE, and
// headers that are lists may be sent on several lines.
func TestStreamableHTTP_ValidMetadataIsUnchanged(t *testing.T) {
	f := newSingletonFixture(t)
	sid := f.session(t)
	h := http.Header{}
	h.Set(mcpSessionHeader, sid)
	h.Set(protocol.HeaderProtocolVersion, protocol.MCPVersion)
	h.Add("Accept", "application/json")
	h.Add("Accept", "text/event-stream")
	h.Add("X-Trace", "a")
	h.Add("X-Trace", "b")
	if w := f.do(http.MethodPost, pingBody, h); w.Code != http.StatusOK {
		t.Fatalf("POST with repeated list headers: status %d, want 200: %s", w.Code, w.Body)
	}
	if w := f.do(http.MethodDelete, "", http.Header{http.CanonicalHeaderKey(mcpSessionHeader): {sid}}); w.Code != http.StatusNoContent {
		t.Fatalf("DELETE without a version: status %d, want 204: %s", w.Code, w.Body)
	}
}
