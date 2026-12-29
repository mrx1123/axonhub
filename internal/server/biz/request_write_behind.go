// 职责: 本地持久化请求/执行开始、终结与 usage 的写后异步队列，包含重试、死信和重启恢复。
// 关联文件:
//
//	internal/server/biz/request.go
//	internal/server/biz/fx_module.go
//	internal/server/biz/request_write_behind_test.go
//
// 遵循的 Rules:
//
//	.agents/rules/biz-services.md
//
// 注意事项:
//
//	spool 目录必须每实例独立；请求开始、终结与 usage 写入都经过此队列。
package biz

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/request"
	"github.com/looplj/axonhub/internal/ent/requestexecution"
	"github.com/looplj/axonhub/internal/ent/thread"
	"github.com/looplj/axonhub/internal/ent/trace"
	"github.com/looplj/axonhub/internal/ent/usagelog"
	"github.com/looplj/axonhub/internal/log"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/pkg/xjson"
	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
)

// WriteBehindConfig controls the local durable queue that persists request and
// execution starts, terminal updates, and usage logs after the response is dispatched.
type WriteBehindConfig struct {
	Enabled      bool          `conf:"enabled" yaml:"enabled" json:"enabled"`
	Dir          string        `conf:"dir" yaml:"dir" json:"dir"`
	Workers      int           `conf:"workers" yaml:"workers" json:"workers"`
	RetryInitial time.Duration `conf:"retry_initial" yaml:"retry_initial" json:"retry_initial"`
	RetryMax     time.Duration `conf:"retry_max" yaml:"retry_max" json:"retry_max"`
	ScanInterval time.Duration `conf:"scan_interval" yaml:"scan_interval" json:"scan_interval"`
}

func (c WriteBehindConfig) withDefaults() WriteBehindConfig {
	if c.Dir == "" {
		c.Dir = "write-behind"
	}
	if c.Workers <= 0 {
		c.Workers = 4
	}
	if c.RetryInitial <= 0 {
		c.RetryInitial = time.Second
	}
	if c.RetryMax <= c.RetryInitial {
		c.RetryMax = time.Minute
	}
	if c.ScanInterval <= 0 {
		c.ScanInterval = time.Second
	}
	return c
}

const (
	writeBehindTaskVersion   = 1
	writeBehindProcessingDir = "processing"
	writeBehindDeadDir       = "dead"

	writeBehindKindStartRequest         = "start_request"
	writeBehindKindStartExecution       = "start_execution"
	writeBehindKindFinalizeRequest      = "finalize_request"
	writeBehindKindFinalizeExecution    = "finalize_execution"
	writeBehindKindUsage                = "usage"
	writeBehindKindFinalizeRequestAudio = "finalize_request_audio"
)

var (
	errWriteBehindDisabled  = errors.New("request write-behind is disabled")
	errWriteBehindPermanent = errors.New("permanent write-behind failure")
	writeBehindSeq          = atomic.Uint64{}
)

func permanentWriteBehindError(err error) error {
	if err == nil {
		return errWriteBehindPermanent
	}
	return fmt.Errorf("%w: %v", errWriteBehindPermanent, err)
}

type writeBehindChunk struct {
	LastEventID                string      `json:"last_event_id,omitempty"`
	Type                       string      `json:"type"`
	Data                       []byte      `json:"data,omitempty"`
	CleanEOFCompletionEvidence bool        `json:"clean_eof_completion_evidence,omitempty"`
	Size                       int         `json:"size,omitempty"`
	Headers                    http.Header `json:"headers,omitempty"`
}

func encodeWriteBehindChunks(chunks []*httpclient.StreamEvent) []writeBehindChunk {
	if len(chunks) == 0 {
		return nil
	}
	out := make([]writeBehindChunk, 0, len(chunks))
	for _, chunk := range chunks {
		if chunk == nil {
			out = append(out, writeBehindChunk{})
			continue
		}
		out = append(out, writeBehindChunk{
			LastEventID:                chunk.LastEventID,
			Type:                       chunk.Type,
			Data:                       chunk.Data,
			CleanEOFCompletionEvidence: chunk.CleanEOFCompletionEvidence,
			Size:                       chunk.Size,
			Headers:                    chunk.Headers,
		})
	}
	return out
}

func decodeWriteBehindChunks(chunks []writeBehindChunk) []*httpclient.StreamEvent {
	if len(chunks) == 0 {
		return nil
	}
	out := make([]*httpclient.StreamEvent, 0, len(chunks))
	for _, chunk := range chunks {
		out = append(out, &httpclient.StreamEvent{
			LastEventID:                chunk.LastEventID,
			Type:                       chunk.Type,
			Data:                       chunk.Data,
			CleanEOFCompletionEvidence: chunk.CleanEOFCompletionEvidence,
			Size:                       chunk.Size,
			Headers:                    chunk.Headers,
		})
	}
	return out
}

// writeBehindStartRequest carries everything needed to create a request row and
// its request-body chunks after the hot path has moved on. The request's database
// ID is assigned by the database when a worker runs this task.
type writeBehindStartRequest struct {
	Key                string          `json:"key"`
	CreatedAt          time.Time       `json:"created_at"`
	UpdatedAt          time.Time       `json:"updated_at"`
	ProjectID          int             `json:"project_id"`
	APIKeyID           int             `json:"api_key_id,omitempty"`
	UserID             *int            `json:"user_id,omitempty"`
	ModelID            string          `json:"model_id"`
	Format             string          `json:"format"`
	Source             string          `json:"source"`
	Stream             bool            `json:"stream"`
	RequestHeaders     json.RawMessage `json:"request_headers,omitempty"`
	RequestBody        []byte          `json:"request_body,omitempty"`
	StoreRequestBody   bool            `json:"store_request_body"`
	DataStorageID      int             `json:"data_storage_id,omitempty"`
	UseExternalStorage bool            `json:"use_external_storage"`
	TraceExternalID    string          `json:"trace_external_id,omitempty"`
	ThreadExternalID   string          `json:"thread_external_id,omitempty"`
	ClientIP           string          `json:"client_ip,omitempty"`
	UserAgent          string          `json:"user_agent,omitempty"`
	ReasoningEffort    string          `json:"reasoning_effort,omitempty"`
}

// writeBehindStartExecution carries everything needed to create a request
// execution row and its request-body chunks after the hot path has moved on.
type writeBehindStartExecution struct {
	Key                 string          `json:"key"`
	CreatedAt           time.Time       `json:"created_at"`
	UpdatedAt           time.Time       `json:"updated_at"`
	ProjectID           int             `json:"project_id"`
	RequestKey          string          `json:"request_key"`
	ChannelID           int             `json:"channel_id"`
	DataStorageID       int             `json:"data_storage_id,omitempty"`
	ModelID             string          `json:"model_id"`
	Format              string          `json:"format"`
	Stream              bool            `json:"stream"`
	RequestHeaders      json.RawMessage `json:"request_headers,omitempty"`
	RequestBody         []byte          `json:"request_body,omitempty"`
	StoreRequestBody    bool            `json:"store_request_body"`
	UseExternalStorage  bool            `json:"use_external_storage"`
	ReasoningEffort     *string         `json:"reasoning_effort,omitempty"`
	ChannelAPIKeySuffix *string         `json:"channel_api_key_suffix,omitempty"`
	ChannelAPIKeyIndex  *int            `json:"channel_api_key_index,omitempty"`
	RequestURL          string          `json:"request_url,omitempty"`
	PassThroughApplied  bool            `json:"pass_through_applied"`
}

type writeBehindTask struct {
	Version         int                        `json:"version"`
	ID              string                     `json:"id"`
	Kind            string                     `json:"kind"`
	RequestKey      string                     `json:"request_key,omitempty"`
	ExecutionKey    string                     `json:"execution_key,omitempty"`
	RequestStart    *writeBehindStartRequest   `json:"request_start,omitempty"`
	ExecutionStart  *writeBehindStartExecution `json:"execution_start,omitempty"`
	RequestID       int                        `json:"request_id,omitempty"`
	ExecutionID     int                        `json:"execution_id,omitempty"`
	ChannelID       int                        `json:"channel_id,omitempty"`
	RequestStatus   string                     `json:"request_status,omitempty"`
	ExecutionStatus string                     `json:"execution_status,omitempty"`
	ExternalID      string                     `json:"external_id,omitempty"`
	ErrorMessage    string                     `json:"error_message,omitempty"`
	UpstreamModelID string                     `json:"upstream_model_id,omitempty"`
	ResponseBody    json.RawMessage            `json:"response_body,omitempty"`
	Metrics         *LatencyMetrics            `json:"metrics,omitempty"`
	ResponseHeaders http.Header                `json:"response_headers,omitempty"`
	Chunks          []writeBehindChunk         `json:"chunks,omitempty"`
	Usage           json.RawMessage            `json:"usage,omitempty"`
	Audio           []byte                     `json:"audio,omitempty"`
	Filename        string                     `json:"filename,omitempty"`
}

type requestWriteBehind struct {
	svc *RequestService
	cfg WriteBehindConfig

	startOnce sync.Once
	stopOnce  sync.Once
	dirOnce   sync.Once
	dirErr    error
	started   bool

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	wake   chan struct{}
	jobs   chan string

	mu          sync.Mutex
	inflight    map[string]struct{}
	attempts    map[string]int
	nextAttempt map[string]time.Time

	identityMu    sync.Mutex
	requestKeys   map[int]writeBehindIdentity
	executionKeys map[int]writeBehindIdentity
	virtualID     atomic.Int64

	// Pending start tasks are kept in memory so dependent finalize/usage tasks
	// wait for their start row instead of racing it with failing database reads.
	depMu             sync.Mutex
	pendingRequests   map[string]int
	pendingExecutions map[string]int
}

type writeBehindIdentity struct {
	key string
	at  time.Time
}

func newRequestWriteBehind(svc *RequestService, cfg WriteBehindConfig) *requestWriteBehind {
	return &requestWriteBehind{
		svc:               svc,
		cfg:               cfg.withDefaults(),
		wake:              make(chan struct{}, 1),
		jobs:              make(chan string),
		inflight:          make(map[string]struct{}),
		attempts:          make(map[string]int),
		nextAttempt:       make(map[string]time.Time),
		requestKeys:       make(map[int]writeBehindIdentity),
		executionKeys:     make(map[int]writeBehindIdentity),
		pendingRequests:   make(map[string]int),
		pendingExecutions: make(map[string]int),
	}
}

func (w *requestWriteBehind) enabled() bool {
	return w != nil && w.cfg.Enabled
}

// nextVirtualID returns a negative in-process placeholder. It identifies the
// in-memory request before the database row exists and never reaches the database.
func (w *requestWriteBehind) nextVirtualID() int {
	return int(-w.virtualID.Add(1))
}

func (w *requestWriteBehind) rememberRequest(id int, key string) {
	w.identityMu.Lock()
	defer w.identityMu.Unlock()
	now := time.Now()
	for existingID, existing := range w.requestKeys {
		if now.Sub(existing.at) > time.Hour {
			delete(w.requestKeys, existingID)
		}
	}
	w.requestKeys[id] = writeBehindIdentity{key: key, at: now}
}

func (w *requestWriteBehind) rememberExecution(id int, key string) {
	w.identityMu.Lock()
	defer w.identityMu.Unlock()
	now := time.Now()
	for existingID, existing := range w.executionKeys {
		if now.Sub(existing.at) > time.Hour {
			delete(w.executionKeys, existingID)
		}
	}
	w.executionKeys[id] = writeBehindIdentity{key: key, at: now}
}

func (w *requestWriteBehind) requestKey(id int) string {
	w.identityMu.Lock()
	defer w.identityMu.Unlock()
	return w.requestKeys[id].key
}

func (w *requestWriteBehind) executionKey(id int) string {
	w.identityMu.Lock()
	defer w.identityMu.Unlock()
	return w.executionKeys[id].key
}

func (w *requestWriteBehind) ensureDirs() error {
	w.dirOnce.Do(func() {
		for _, dir := range []string{w.cfg.Dir, w.processingDir(), w.deadDir()} {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				w.dirErr = err
				return
			}
		}
	})
	return w.dirErr
}

func (w *requestWriteBehind) processingDir() string {
	return filepath.Join(w.cfg.Dir, writeBehindProcessingDir)
}

func (w *requestWriteBehind) deadDir() string {
	return filepath.Join(w.cfg.Dir, writeBehindDeadDir)
}

func (w *requestWriteBehind) Start(ctx context.Context) error {
	if !w.enabled() {
		return nil
	}
	if err := w.ensureDirs(); err != nil {
		return err
	}
	w.startOnce.Do(func() {
		w.started = true
		w.ctx, w.cancel = context.WithCancel(context.Background())
		if err := w.recoverProcessing(); err != nil {
			log.Warn(ctx, "request write-behind: failed to recover processing tasks", log.Cause(err))
		}
		w.jobs = make(chan string, w.cfg.Workers*4)
		for i := 0; i < w.cfg.Workers; i++ {
			w.wg.Add(1)
			go w.runLoop(w.workerLoop)
		}
		w.wg.Add(1)
		go w.runLoop(w.dispatchLoop)
		w.signal()
	})
	return nil
}

func (w *requestWriteBehind) Stop(ctx context.Context) {
	if !w.enabled() || !w.started {
		return
	}
	w.stopOnce.Do(func() {
		// Give queued work a chance to drain while the database is still open.
		// If the shutdown deadline is reached the remaining spool files stay on
		// disk and are replayed by the next process.
		for {
			if w.pendingCount() == 0 && w.inflightCount() == 0 {
				break
			}
			select {
			case <-ctx.Done():
				goto shutdown
			case <-time.After(50 * time.Millisecond):
			}
		}
	shutdown:
		if w.cancel != nil {
			w.cancel()
		}
		done := make(chan struct{})
		go func() {
			defer func() {
				if r := recover(); r != nil {
					log.Error(context.Background(), "request write-behind: stop wait panicked", log.Any("panic", r))
				}
			}()
			w.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
		}
	})
}

func (w *requestWriteBehind) pendingCount() int {
	n := 0
	for _, dir := range []string{w.cfg.Dir, w.processingDir()} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") || strings.HasPrefix(entry.Name(), ".") {
				continue
			}
			n++
		}
	}
	return n
}

func (w *requestWriteBehind) inflightCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.inflight)
}

func (w *requestWriteBehind) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *requestWriteBehind) recoverProcessing() error {
	entries, err := os.ReadDir(w.processingDir())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		src := filepath.Join(w.processingDir(), entry.Name())
		dst := filepath.Join(w.cfg.Dir, entry.Name())
		if _, err := os.Stat(dst); err == nil {
			_ = os.Remove(src)
			continue
		}
		if err := os.Rename(src, dst); err != nil {
			return err
		}
	}
	return nil
}

func (w *requestWriteBehind) runLoop(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			log.Error(context.Background(), "request write-behind: worker panicked", log.Any("panic", r))
		}
	}()
	fn()
}

func (w *requestWriteBehind) dispatchLoop() {
	defer w.wg.Done()
	ticker := time.NewTicker(w.cfg.ScanInterval)
	defer ticker.Stop()
	for {
		w.dispatch()
		select {
		case <-w.ctx.Done():
			return
		case <-w.wake:
		case <-ticker.C:
		}
	}
}

func (w *requestWriteBehind) dispatch() {
	now := time.Now()
	rootEntries, err := os.ReadDir(w.cfg.Dir)
	if err == nil {
		sort.Slice(rootEntries, func(i, j int) bool { return rootEntries[i].Name() < rootEntries[j].Name() })
		w.dispatchEntries(rootEntries, true, now)
	}
	processingEntries, err := os.ReadDir(w.processingDir())
	if err == nil {
		sort.Slice(processingEntries, func(i, j int) bool { return processingEntries[i].Name() < processingEntries[j].Name() })
		w.dispatchEntries(processingEntries, false, now)
	}
}

// dispatchEntries submits pending tasks. Tasks in processing/ are retried in
// place, so a failed rename never discards their only durable copy.
func (w *requestWriteBehind) dispatchEntries(entries []os.DirEntry, fromRoot bool, now time.Time) {
	for _, entry := range entries {
		if w.ctx != nil && w.ctx.Err() != nil {
			return
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		id := strings.TrimSuffix(entry.Name(), ".json")
		w.mu.Lock()
		if _, busy := w.inflight[id]; busy {
			w.mu.Unlock()
			continue
		}
		if at, ok := w.nextAttempt[id]; ok && now.Before(at) {
			w.mu.Unlock()
			continue
		}
		w.inflight[id] = struct{}{}
		w.mu.Unlock()

		path := filepath.Join(w.cfg.Dir, entry.Name())
		src := path
		if fromRoot {
			dst := filepath.Join(w.processingDir(), entry.Name())
			if err := os.Rename(src, dst); err != nil {
				w.clear(id)
				continue
			}
			path = dst
		}
		select {
		case w.jobs <- id:
		default:
			if fromRoot {
				_ = os.Rename(path, src)
			}
			w.clear(id)
		}
	}
}

func (w *requestWriteBehind) workerLoop() {
	defer w.wg.Done()
	for {
		select {
		case <-w.ctx.Done():
			return
		case id := <-w.jobs:
			w.process(id)
		}
	}
}

func (w *requestWriteBehind) process(id string) {
	path := filepath.Join(w.processingDir(), id+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			w.clear(id)
			return
		}
		w.retry(id, err)
		return
	}

	var task writeBehindTask
	if err := json.Unmarshal(data, &task); err != nil {
		w.discard(id, path, fmt.Errorf("decode task: %w", err))
		return
	}
	if task.Version != writeBehindTaskVersion || task.Kind == "" {
		w.discard(id, path, fmt.Errorf("unsupported task version %d kind %q", task.Version, task.Kind))
		return
	}
	if w.taskDependencyPending(&task) {
		w.deferTask(id)
		return
	}

	// The persistence methods apply their own bounded timeout; use a fresh
	// context here so a shutdown cancellation cannot cut a DB write in half.
	runCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err = w.runTask(runCtx, &task)
	if err == nil {
		w.releaseTaskDependency(&task)
		_ = os.Remove(path)
		w.clear(id)
		return
	}
	if errors.Is(err, errWriteBehindPermanent) || ent.IsValidationError(err) {
		w.releaseTaskDependency(&task)
		w.discard(id, path, err)
		return
	}
	w.retry(id, err)
}

// runTask executes one write-behind task, converting a panic into a retryable
// error so a single bad task can neither kill the worker goroutine nor strand
// the task in processing/ behind a stale inflight marker. The stack is logged
// to pinpoint the panicking frame.
func (w *requestWriteBehind) runTask(ctx context.Context, task *writeBehindTask) (err error) {
	defer func() {
		if r := recover(); r != nil {
			log.Error(ctx, "request write-behind: task panicked",
				log.String("id", task.ID),
				log.String("kind", task.Kind),
				log.Any("panic", r),
				log.String("stack", string(debug.Stack())),
			)

			err = fmt.Errorf("write-behind task panicked: %v", r)
		}
	}()

	return w.svc.processWriteBehindTask(ctx, task)
}

func (w *requestWriteBehind) discard(id, path string, err error) {
	log.Error(context.Background(), "request write-behind: discarding task",
		log.String("id", id),
		log.Cause(err),
	)
	dst := filepath.Join(w.deadDir(), id+".json")
	if renameErr := os.Rename(path, dst); renameErr != nil {
		log.Warn(context.Background(), "request write-behind: failed to move task to dead letter",
			log.String("id", id),
			log.Cause(renameErr),
		)
	}
	w.clear(id)
}

func (w *requestWriteBehind) retry(id string, err error) {
	w.mu.Lock()
	attempt := w.attempts[id] + 1
	w.attempts[id] = attempt
	backoff := w.cfg.RetryInitial
	for i := 1; i < attempt && backoff < w.cfg.RetryMax; i++ {
		backoff *= 2
	}
	if backoff > w.cfg.RetryMax {
		backoff = w.cfg.RetryMax
	}
	w.nextAttempt[id] = time.Now().Add(backoff)
	w.mu.Unlock()

	// Keep the only durable copy in processing/. dispatch() will retry it in
	// place after the backoff; a failed rename must never delete it.
	w.clearInflight(id)
	log.Warn(context.Background(), "request write-behind: task failed, will retry",
		log.String("id", id),
		log.Int("attempt", attempt),
		log.Duration("backoff", backoff),
		log.Cause(err),
	)
}

func (w *requestWriteBehind) clear(id string) {
	w.clearInflight(id)
	w.mu.Lock()
	delete(w.attempts, id)
	delete(w.nextAttempt, id)
	w.mu.Unlock()
}

func (w *requestWriteBehind) clearInflight(id string) {
	w.mu.Lock()
	delete(w.inflight, id)
	w.mu.Unlock()
}

func (w *requestWriteBehind) enqueue(task *writeBehindTask) error {
	if !w.enabled() {
		return errWriteBehindDisabled
	}
	if err := w.ensureDirs(); err != nil {
		return err
	}
	if task.ID == "" {
		task.ID = newWriteBehindID()
	}
	task.Version = writeBehindTaskVersion
	data, err := json.Marshal(task)
	if err != nil {
		return err
	}

	tmp := filepath.Join(w.cfg.Dir, "."+task.ID+".tmp")
	final := filepath.Join(w.cfg.Dir, task.ID+".json")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	writeErr := func() error {
		if _, err := f.Write(data); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
		return f.Close()
	}()
	if writeErr != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return writeErr
	}
	if err := os.Rename(tmp, final); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	dir, err := os.Open(w.cfg.Dir)
	if err != nil {
		_ = os.Remove(final)
		return err
	}
	if err := dir.Sync(); err != nil {
		_ = dir.Close()
		_ = os.Remove(final)
		return err
	}
	if err := dir.Close(); err != nil {
		_ = os.Remove(final)
		return err
	}
	w.signal()
	return nil
}

func newWriteBehindID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%020d-%08x-%s", time.Now().UnixNano(), writeBehindSeq.Add(1), hex.EncodeToString(b[:]))
}

func newWriteBehindKey() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func writeBehindHeaders(headers http.Header) http.Header {
	if len(headers) == 0 {
		return nil
	}
	return httpclient.MaskSensitiveHeaders(headers)
}

func rawResponseBody(body any) (json.RawMessage, error) {
	b, err := xjson.Marshal(body)
	if err != nil {
		return nil, err
	}
	if len(b) == 0 {
		b = []byte("null")
	}
	if !json.Valid(b) {
		return nil, fmt.Errorf("response body is not valid JSON")
	}
	return json.RawMessage(b), nil
}

func rawUsage(usage *llm.Usage) (json.RawMessage, error) {
	if usage == nil {
		return nil, nil
	}
	b, err := json.Marshal(usage)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}

func (w *requestWriteBehind) enqueueFinalizeRequest(
	req *ent.Request,
	status request.Status,
	externalID string,
	responseBody any,
	metrics *LatencyMetrics,
	responseHeaders http.Header,
	chunks []*httpclient.StreamEvent,
	storeResponseBody, storeChunks bool,
) error {
	if req == nil {
		return errWriteBehindDisabled
	}
	var body json.RawMessage
	if storeResponseBody {
		var err error
		body, err = rawResponseBody(responseBody)
		if err != nil {
			return err
		}
	}
	if !storeChunks {
		chunks = nil
	}
	requestKey := w.requestKey(req.ID)
	requestID := req.ID
	if requestKey != "" {
		requestID = 0
	}
	return w.enqueue(&writeBehindTask{
		Kind:            writeBehindKindFinalizeRequest,
		RequestKey:      requestKey,
		RequestID:       requestID,
		ChannelID:       req.ChannelID,
		RequestStatus:   string(status),
		ExternalID:      externalID,
		ResponseBody:    body,
		Metrics:         metrics,
		ResponseHeaders: writeBehindHeaders(responseHeaders),
		Chunks:          encodeWriteBehindChunks(chunks),
	})
}

func (w *requestWriteBehind) enqueueFinalizeExecution(
	execution *ent.RequestExecution,
	status requestexecution.Status,
	errorMessage, externalID string,
	responseBody any,
	metrics *LatencyMetrics,
	upstreamModelID string,
	responseHeaders http.Header,
	chunks []*httpclient.StreamEvent,
	storeResponseBody, storeChunks bool,
) error {
	if execution == nil {
		return errWriteBehindDisabled
	}
	var body json.RawMessage
	if storeResponseBody {
		var err error
		body, err = rawResponseBody(responseBody)
		if err != nil {
			return err
		}
	}
	if !storeChunks {
		chunks = nil
	}
	executionKey := w.executionKey(execution.ID)
	executionID := execution.ID
	if executionKey != "" {
		executionID = 0
	}
	return w.enqueue(&writeBehindTask{
		Kind:            writeBehindKindFinalizeExecution,
		ExecutionKey:    executionKey,
		ExecutionID:     executionID,
		ExecutionStatus: string(status),
		ErrorMessage:    errorMessage,
		ExternalID:      externalID,
		ResponseBody:    body,
		Metrics:         metrics,
		UpstreamModelID: upstreamModelID,
		ResponseHeaders: writeBehindHeaders(responseHeaders),
		Chunks:          encodeWriteBehindChunks(chunks),
	})
}

func (w *requestWriteBehind) enqueueUsage(req *ent.Request, execution *ent.RequestExecution, usage *llm.Usage) error {
	if req == nil || execution == nil || usage == nil {
		return nil
	}
	raw, err := rawUsage(usage)
	if err != nil {
		return err
	}
	requestKey := w.requestKey(req.ID)
	requestID := req.ID
	if requestKey != "" {
		requestID = 0
	}
	executionKey := w.executionKey(execution.ID)
	executionID := execution.ID
	if executionKey != "" {
		executionID = 0
	}
	return w.enqueue(&writeBehindTask{
		Kind:         writeBehindKindUsage,
		RequestKey:   requestKey,
		ExecutionKey: executionKey,
		RequestID:    requestID,
		ExecutionID:  executionID,
		Usage:        raw,
	})
}

func (w *requestWriteBehind) enqueueFinalizeRequestAudio(
	req *ent.Request,
	externalID string,
	responseBody any,
	audio []byte,
	filename string,
	metrics *LatencyMetrics,
	responseHeaders http.Header,
	storeResponseBody bool,
) error {
	if req == nil {
		return errWriteBehindDisabled
	}
	var body json.RawMessage
	if storeResponseBody {
		var err error
		body, err = rawResponseBody(responseBody)
		if err != nil {
			return err
		}
	}
	requestKey := w.requestKey(req.ID)
	requestID := req.ID
	if requestKey != "" {
		requestID = 0
	}
	return w.enqueue(&writeBehindTask{
		Kind:            writeBehindKindFinalizeRequestAudio,
		RequestKey:      requestKey,
		RequestID:       requestID,
		ChannelID:       req.ChannelID,
		ExternalID:      externalID,
		ResponseBody:    body,
		Audio:           audio,
		Filename:        filename,
		Metrics:         metrics,
		ResponseHeaders: writeBehindHeaders(responseHeaders),
	})
}

func (w *requestWriteBehind) enqueueStartRequest(task *writeBehindStartRequest) error {
	if task == nil || task.Key == "" {
		return fmt.Errorf("start request task is missing its key")
	}
	w.markPendingRequest(task.Key)
	if err := w.enqueue(&writeBehindTask{
		Kind:         writeBehindKindStartRequest,
		RequestKey:   task.Key,
		RequestStart: task,
	}); err != nil {
		w.unmarkPendingRequest(task.Key)
		return err
	}
	return nil
}

func (w *requestWriteBehind) enqueueStartExecution(task *writeBehindStartExecution) error {
	if task == nil || task.Key == "" {
		return fmt.Errorf("start execution task is missing its key")
	}
	w.markPendingExecution(task.Key)
	if err := w.enqueue(&writeBehindTask{
		Kind:           writeBehindKindStartExecution,
		RequestKey:     task.RequestKey,
		ExecutionKey:   task.Key,
		ExecutionStart: task,
	}); err != nil {
		w.unmarkPendingExecution(task.Key)
		return err
	}
	return nil
}

func (w *requestWriteBehind) markPendingRequest(key string) {
	w.depMu.Lock()
	w.pendingRequests[key]++
	w.depMu.Unlock()
}

func (w *requestWriteBehind) unmarkPendingRequest(key string) {
	w.depMu.Lock()
	if w.pendingRequests[key] <= 1 {
		delete(w.pendingRequests, key)
	} else {
		w.pendingRequests[key]--
	}
	w.depMu.Unlock()
}

func (w *requestWriteBehind) markPendingExecution(key string) {
	w.depMu.Lock()
	w.pendingExecutions[key]++
	w.depMu.Unlock()
}

func (w *requestWriteBehind) unmarkPendingExecution(key string) {
	w.depMu.Lock()
	if w.pendingExecutions[key] <= 1 {
		delete(w.pendingExecutions, key)
	} else {
		w.pendingExecutions[key]--
	}
	w.depMu.Unlock()
}

func (w *requestWriteBehind) taskDependencyPending(task *writeBehindTask) bool {
	w.depMu.Lock()
	defer w.depMu.Unlock()

	switch task.Kind {
	case writeBehindKindStartRequest:
		return false
	case writeBehindKindStartExecution, writeBehindKindFinalizeRequest, writeBehindKindFinalizeRequestAudio:
		return task.RequestKey != "" && w.pendingRequests[task.RequestKey] > 0
	case writeBehindKindFinalizeExecution:
		return task.ExecutionKey != "" && w.pendingExecutions[task.ExecutionKey] > 0
	case writeBehindKindUsage:
		if task.RequestKey != "" && w.pendingRequests[task.RequestKey] > 0 {
			return true
		}
		return task.ExecutionKey != "" && w.pendingExecutions[task.ExecutionKey] > 0
	default:
		return false
	}
}

func (w *requestWriteBehind) deferTask(id string) {
	w.mu.Lock()
	w.nextAttempt[id] = time.Now().Add(100 * time.Millisecond)
	w.mu.Unlock()
	w.clearInflight(id)
}

func (w *requestWriteBehind) releaseTaskDependency(task *writeBehindTask) {
	switch task.Kind {
	case writeBehindKindStartRequest:
		if task.RequestKey != "" {
			w.unmarkPendingRequest(task.RequestKey)
			w.signal()
		}
	case writeBehindKindStartExecution:
		if task.ExecutionKey != "" {
			w.unmarkPendingExecution(task.ExecutionKey)
			w.signal()
		}
	}
}

// StartWriteBehind starts the local durable finalization queue. It is a no-op
// unless write_behind.enabled is true.
func (s *RequestService) StartWriteBehind(ctx context.Context) error {
	if s.writeBehind == nil {
		return nil
	}
	return s.writeBehind.Start(ctx)
}

// StopWriteBehind drains in-flight finalization work and stops the queue.
// Remaining spool files are replayed on the next start.
func (s *RequestService) StopWriteBehind(ctx context.Context) {
	if s.writeBehind != nil {
		s.writeBehind.Stop(ctx)
	}
}

func (s *RequestService) writeBehindEnabled() bool {
	return s != nil && s.writeBehind != nil && s.writeBehind.enabled()
}

// RecordUsageLog is the write-behind-aware entry point for usage persistence.
// The synchronous UsageLogService method remains available for non-request
// callers and for when write-behind is disabled.
func (s *RequestService) RecordUsageLog(ctx context.Context, req *ent.Request, execution *ent.RequestExecution, usage *llm.Usage) error {
	if s == nil || usage == nil || req == nil || execution == nil {
		return nil
	}
	if s.writeBehindEnabled() {
		if err := s.writeBehind.enqueueUsage(req, execution, usage); err == nil {
			return nil
		} else {
			if s.writeBehind.requestKey(req.ID) != "" || s.writeBehind.executionKey(execution.ID) != "" {
				log.Error(ctx, "request write-behind: failed to enqueue usage log for an async request", log.Cause(err))
				return err
			}
			log.Warn(ctx, "request write-behind: failed to enqueue usage log; falling back to synchronous write", log.Cause(err))
		}
	}
	if s.UsageLogService == nil {
		return nil
	}
	_, err := s.UsageLogService.CreateUsageLogFromRequest(ctx, req, execution, usage, "")
	return err
}

func (s *RequestService) processWriteBehindTask(ctx context.Context, task *writeBehindTask) error {
	return authz.RunWithSystemBypassVoid(ctx, "request-write-behind", func(ctx context.Context) error {
		taskCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		client := s.entFromContext(taskCtx)
		// The worker starts from a background context. Attach the resolved ent
		// client so task helpers that read it from context never see nil.
		taskCtx = ent.NewContext(taskCtx, client)

		switch task.Kind {
		case writeBehindKindStartRequest:
			return s.processStartRequestTask(taskCtx, task)
		case writeBehindKindStartExecution:
			return s.processStartExecutionTask(taskCtx, task)
		case writeBehindKindFinalizeRequest:
			req, err := s.resolveWriteBehindRequest(taskCtx, client, task)
			if err != nil {
				return err
			}
			req.ChannelID = task.ChannelID
			return s.updateRequestFinalizedSync(
				taskCtx, req, request.Status(task.RequestStatus), task.ExternalID, task.ResponseBody,
				task.Metrics, task.ResponseHeaders, decodeWriteBehindChunks(task.Chunks)...,
			)
		case writeBehindKindFinalizeRequestAudio:
			req, err := s.resolveWriteBehindRequest(taskCtx, client, task)
			if err != nil {
				return err
			}
			req.ChannelID = task.ChannelID
			return s.updateRequestCompletedWithAudioSync(
				taskCtx, req, task.ExternalID, task.ResponseBody, task.Audio, task.Filename,
				task.Metrics, task.ResponseHeaders,
			)
		case writeBehindKindFinalizeExecution:
			execution, err := s.resolveWriteBehindExecution(taskCtx, client, task)
			if err != nil {
				return err
			}
			return s.updateRequestExecutionFinalizedSync(
				taskCtx, execution, requestexecution.Status(task.ExecutionStatus), task.ErrorMessage,
				task.ExternalID, task.ResponseBody, task.Metrics, task.UpstreamModelID,
				task.ResponseHeaders, decodeWriteBehindChunks(task.Chunks)...,
			)
		case writeBehindKindUsage:
			req, err := s.resolveWriteBehindRequest(taskCtx, client, task)
			if err != nil {
				return err
			}
			execution, err := s.resolveWriteBehindExecution(taskCtx, client, task)
			if err != nil {
				return err
			}
			exists, err := client.UsageLog.Query().Where(usagelog.RequestIDEQ(req.ID)).Exist(taskCtx)
			if err != nil {
				return err
			}
			if exists {
				return nil
			}
			if len(task.Usage) == 0 {
				return nil
			}
			var usage llm.Usage
			if err := json.Unmarshal(task.Usage, &usage); err != nil {
				return permanentWriteBehindError(err)
			}
			if s.UsageLogService == nil {
				return permanentWriteBehindError(errors.New("usage log service is not configured"))
			}
			usageKey := fmt.Sprintf("usage:req:%d", req.ID)
			if task.RequestKey != "" {
				usageKey = "usage:key:" + task.RequestKey
			}
			if _, err := s.UsageLogService.CreateUsageLogFromRequest(taskCtx, req, execution, &usage, usageKey); err != nil {
				if ent.IsConstraintError(err) {
					exists, checkErr := client.UsageLog.Query().Where(usagelog.RequestIDEQ(req.ID)).Exist(taskCtx)
					if checkErr == nil && exists {
						return nil
					}
				}
				return err
			}
			return nil
		default:
			return permanentWriteBehindError(fmt.Errorf("unknown write-behind task kind %q", task.Kind))
		}
	})
}

func (s *RequestService) resolveWriteBehindRequest(ctx context.Context, client *ent.Client, task *writeBehindTask) (*ent.Request, error) {
	if task.RequestKey != "" {
		return client.Request.Query().Where(request.WriteBehindKeyEQ(task.RequestKey)).Only(ctx)
	}
	if task.RequestID > 0 {
		return client.Request.Query().Where(request.ID(task.RequestID)).Only(ctx)
	}
	return nil, permanentWriteBehindError(errors.New("write-behind task is missing the request reference"))
}

func (s *RequestService) resolveWriteBehindExecution(ctx context.Context, client *ent.Client, task *writeBehindTask) (*ent.RequestExecution, error) {
	if task.ExecutionKey != "" {
		return client.RequestExecution.Query().Where(requestexecution.WriteBehindKeyEQ(task.ExecutionKey)).Only(ctx)
	}
	if task.ExecutionID > 0 {
		return client.RequestExecution.Query().Where(requestexecution.ID(task.ExecutionID)).Only(ctx)
	}
	return nil, permanentWriteBehindError(errors.New("write-behind task is missing the execution reference"))
}

func (s *RequestService) processStartRequestTask(ctx context.Context, task *writeBehindTask) error {
	start := task.RequestStart
	if start == nil || start.Key == "" {
		return permanentWriteBehindError(errors.New("start request task is missing its payload"))
	}
	client := s.entFromContext(ctx)

	existing, err := client.Request.Query().Where(request.WriteBehindKeyEQ(start.Key)).Only(ctx)
	if err == nil {
		s.saveStartRequestExternal(ctx, existing.ID, start)
		return nil
	}
	if !ent.IsNotFound(err) {
		return err
	}

	threadID, err := s.resolveWriteBehindThread(ctx, client, start.ProjectID, start.ThreadExternalID)
	if err != nil {
		return err
	}
	traceID, err := s.resolveWriteBehindTrace(ctx, client, start.ProjectID, start.TraceExternalID, threadID)
	if err != nil {
		return err
	}

	createdAt := start.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	updatedAt := start.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = createdAt
	}

	requestBody := objects.JSONRawMessage("{}")
	requestBodyChunked := false
	var chunked *ChunkedRequestBody
	if start.StoreRequestBody && !start.UseExternalStorage {
		if len(start.RequestBody) > 0 {
			requestBody = sanitizeJSONForStorage(start.RequestBody)
		} else {
			requestBody = objects.JSONRawMessage("{}")
		}
		if start.ProjectID > 0 && json.Valid(start.RequestBody) {
			chunked = PrepareChunkedRequestBody(stripJSONNul(start.RequestBody))
			if chunked != nil {
				requestBody = chunked.Manifest
				requestBodyChunked = true
			}
		}
	}

	headers := start.RequestHeaders
	if len(headers) == 0 {
		headers = json.RawMessage("{}")
	}

	var created *ent.Request
	err = s.RunInTransaction(ctx, func(txCtx context.Context) error {
		txClient := s.entFromContext(txCtx)
		mut := txClient.Request.Create().
			SetProjectID(start.ProjectID).
			SetModelID(start.ModelID).
			SetFormat(start.Format).
			SetSource(request.Source(start.Source)).
			SetStatus(request.StatusProcessing).
			SetStream(start.Stream).
			SetRequestHeaders(objects.JSONRawMessage(headers)).
			SetRequestBody(requestBody).
			SetRequestBodyChunked(requestBodyChunked).
			SetWriteBehindKey(start.Key).
			SetCreatedAt(createdAt).
			SetUpdatedAt(updatedAt)
		if start.APIKeyID > 0 {
			mut = mut.SetAPIKeyID(start.APIKeyID)
		}
		if start.UserID != nil {
			mut = mut.SetUserID(*start.UserID)
		}
		if start.DataStorageID != 0 {
			mut = mut.SetDataStorageID(start.DataStorageID)
		}
		if traceID != 0 {
			mut = mut.SetTraceID(traceID)
		}
		if start.ClientIP != "" {
			mut = mut.SetClientIP(start.ClientIP)
		}
		if start.UserAgent != "" {
			mut = mut.SetUserAgent(start.UserAgent)
		}
		if start.ReasoningEffort != "" {
			mut = mut.SetReasoningEffort(start.ReasoningEffort)
		}
		var err error
		created, err = mut.Save(txCtx)
		if err != nil {
			return err
		}
		if chunked != nil {
			if err := chunked.Save(txCtx, txClient, start.ProjectID, created.ID, 0); err != nil {
				return err
			}
		}
		if traceID != 0 {
			if err := txClient.Trace.Update().
				Where(trace.ID(traceID), trace.LastRequestAtLT(createdAt)).
				SetLastRequestAt(createdAt).
				Exec(txCtx); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		// A previous attempt may have committed the row but failed to remove the
		// spool file. The unique write-behind key makes that retry a no-op.
		if existing, checkErr := client.Request.Query().Where(request.WriteBehindKeyEQ(start.Key)).Only(ctx); checkErr == nil {
			s.saveStartRequestExternal(ctx, existing.ID, start)
			return nil
		}
		return err
	}
	s.saveStartRequestExternal(ctx, created.ID, start)

	return nil
}

func (s *RequestService) processStartExecutionTask(ctx context.Context, task *writeBehindTask) error {
	start := task.ExecutionStart
	if start == nil || start.Key == "" {
		return permanentWriteBehindError(errors.New("start execution task is missing its payload"))
	}
	client := s.entFromContext(ctx)

	existing, err := client.RequestExecution.Query().Where(requestexecution.WriteBehindKeyEQ(start.Key)).Only(ctx)
	if err == nil {
		s.saveStartExecutionExternal(ctx, start, existing.ProjectID, existing.RequestID, existing.ID)
		return nil
	}
	if !ent.IsNotFound(err) {
		return err
	}

	req, err := client.Request.Query().Where(request.WriteBehindKeyEQ(start.RequestKey)).Only(ctx)
	if err != nil {
		return err
	}

	requestBody := objects.JSONRawMessage("{}")
	requestBodyChunked := false
	var chunked *ChunkedRequestBody
	if start.StoreRequestBody && !start.UseExternalStorage {
		if len(start.RequestBody) > 0 {
			requestBody = sanitizeJSONForStorage(start.RequestBody)
		} else {
			requestBody = objects.JSONRawMessage("{}")
		}
		if start.ProjectID > 0 && json.Valid(start.RequestBody) {
			chunked = PrepareChunkedRequestBody(stripJSONNul(start.RequestBody))
			if chunked != nil {
				requestBody = chunked.Manifest
				requestBodyChunked = true
			}
		}
	}

	headers := start.RequestHeaders
	if len(headers) == 0 {
		headers = json.RawMessage("{}")
	}

	createdAt := start.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	updatedAt := start.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = createdAt
	}

	var created *ent.RequestExecution
	err = s.RunInTransaction(ctx, func(txCtx context.Context) error {
		txClient := s.entFromContext(txCtx)
		mut := txClient.RequestExecution.Create().
			SetProjectID(start.ProjectID).
			SetRequestID(req.ID).
			SetChannelID(start.ChannelID).
			SetModelID(start.ModelID).
			SetFormat(start.Format).
			SetRequestBody(requestBody).
			SetRequestBodyChunked(requestBodyChunked).
			SetStatus(requestexecution.StatusProcessing).
			SetStream(start.Stream).
			SetRequestHeaders(objects.JSONRawMessage(headers)).
			SetPassThroughApplied(start.PassThroughApplied).
			SetWriteBehindKey(start.Key).
			SetCreatedAt(createdAt).
			SetUpdatedAt(updatedAt)
		if start.DataStorageID != 0 {
			mut = mut.SetDataStorageID(start.DataStorageID)
		}
		if start.ReasoningEffort != nil {
			mut = mut.SetReasoningEffort(*start.ReasoningEffort)
		}
		if start.ChannelAPIKeySuffix != nil {
			mut = mut.SetChannelAPIKeySuffix(*start.ChannelAPIKeySuffix)
		}
		if start.ChannelAPIKeyIndex != nil {
			mut = mut.SetChannelAPIKeyIndex(*start.ChannelAPIKeyIndex)
		}
		if start.RequestURL != "" {
			mut = mut.SetRequestURL(start.RequestURL)
		}
		var err error
		created, err = mut.Save(txCtx)
		if err != nil {
			return err
		}
		if chunked != nil {
			if err := chunked.Save(txCtx, txClient, start.ProjectID, 0, created.ID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		if existing, checkErr := client.RequestExecution.Query().Where(requestexecution.WriteBehindKeyEQ(start.Key)).Only(ctx); checkErr == nil {
			s.saveStartExecutionExternal(ctx, start, existing.ProjectID, existing.RequestID, existing.ID)
			return nil
		}
		return err
	}
	s.saveStartExecutionExternal(ctx, start, req.ProjectID, req.ID, created.ID)

	return nil
}

func (s *RequestService) resolveWriteBehindThread(ctx context.Context, client *ent.Client, projectID int, externalID string) (int, error) {
	if externalID == "" {
		return 0, nil
	}
	row, err := client.Thread.Query().Where(thread.ProjectIDEQ(projectID), thread.ThreadIDEQ(externalID)).Only(ctx)
	if err == nil {
		return row.ID, nil
	}
	if !ent.IsNotFound(err) {
		return 0, err
	}
	row, err = client.Thread.Create().SetProjectID(projectID).SetThreadID(externalID).Save(ctx)
	if err == nil {
		return row.ID, nil
	}
	if ent.IsConstraintError(err) {
		row, queryErr := client.Thread.Query().Where(thread.ProjectIDEQ(projectID), thread.ThreadIDEQ(externalID)).Only(ctx)
		if queryErr == nil {
			return row.ID, nil
		}
		return 0, queryErr
	}
	return 0, err
}

func (s *RequestService) resolveWriteBehindTrace(ctx context.Context, client *ent.Client, projectID int, externalID string, threadID int) (int, error) {
	if externalID == "" {
		return 0, nil
	}
	row, err := client.Trace.Query().Where(trace.ProjectIDEQ(projectID), trace.TraceIDEQ(externalID)).Only(ctx)
	if err == nil {
		return row.ID, nil
	}
	if !ent.IsNotFound(err) {
		return 0, err
	}
	create := client.Trace.Create().SetProjectID(projectID).SetTraceID(externalID)
	if threadID != 0 {
		create = create.SetThreadID(threadID)
	}
	row, err = create.Save(ctx)
	if err == nil {
		return row.ID, nil
	}
	if ent.IsConstraintError(err) {
		row, queryErr := client.Trace.Query().Where(trace.ProjectIDEQ(projectID), trace.TraceIDEQ(externalID)).Only(ctx)
		if queryErr == nil {
			return row.ID, nil
		}
		return 0, queryErr
	}
	return 0, err
}

func (s *RequestService) saveStartRequestExternal(ctx context.Context, requestID int, start *writeBehindStartRequest) {
	if !start.UseExternalStorage || len(start.RequestBody) == 0 || s.DataStorageService == nil {
		return
	}
	ds := s.recordDataStorage(ctx, start.DataStorageID)
	if ds == nil {
		return
	}
	key := GenerateRequestBodyKey(start.ProjectID, requestID)
	if err := s.DataStorageService.SaveData(ctx, ds, key, start.RequestBody); err != nil {
		log.Error(ctx, "Failed to save write-behind request body to external storage", log.Cause(err), log.Int("request_id", requestID))
	}
}

func (s *RequestService) saveStartExecutionExternal(ctx context.Context, start *writeBehindStartExecution, projectID, requestID, executionID int) {
	if !start.UseExternalStorage || len(start.RequestBody) == 0 || s.DataStorageService == nil {
		return
	}
	ds := s.recordDataStorage(ctx, start.DataStorageID)
	if ds == nil {
		return
	}
	key := GenerateExecutionRequestBodyKey(projectID, requestID, executionID)
	if err := s.DataStorageService.SaveData(ctx, ds, key, start.RequestBody); err != nil {
		log.Error(ctx, "Failed to save write-behind execution request body to external storage", log.Cause(err), log.Int("execution_id", executionID))
	}
}
