// 职责: 覆盖三期请求/执行开始写入异步化、外部 trace/thread 解析与 key 幂等。
// 关联文件:
//
//	internal/server/biz/request_write_behind.go
//	internal/server/biz/request.go
package biz

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/contexts"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/project"
	"github.com/looplj/axonhub/internal/ent/request"
	"github.com/looplj/axonhub/internal/ent/requestexecution"
	"github.com/looplj/axonhub/internal/ent/thread"
	"github.com/looplj/axonhub/internal/ent/trace"
	"github.com/looplj/axonhub/internal/ent/usagelog"
	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
)

func TestRequestWriteBehind_StartTasksCreateRequestExecutionAndTrace(t *testing.T) {
	dir := t.TempDir()
	svc, client, ctx := setupWriteBehindRequestService(t, dir, WriteBehindConfig{})
	proj, err := client.Project.Create().
		SetName(fmt.Sprintf("write-behind-start-%d", time.Now().UnixNano())).
		SetStatus(project.StatusActive).
		Save(ctx)
	require.NoError(t, err)

	reqCtx := contexts.WithProjectID(ctx, proj.ID)
	reqCtx = contexts.WithThread(reqCtx, &ent.Thread{ProjectID: proj.ID, ThreadID: "thread-start-async"})
	reqCtx = contexts.WithTrace(reqCtx, &ent.Trace{ProjectID: proj.ID, TraceID: "trace-start-async"})

	req, err := svc.CreateRequest(
		reqCtx,
		&llm.Request{Model: "model-start-async"},
		&httpclient.Request{JSONBody: []byte(`{"model":"model-start-async","messages":[{"role":"user","content":"hello"}]}`)},
		llm.APIFormatOpenAIChatCompletion,
	)
	require.NoError(t, err)
	require.Less(t, req.ID, 0)
	svc.AssignRequestChannel(reqCtx, req, 7)

	execution, err := svc.CreateRequestExecution(
		reqCtx,
		&Channel{Channel: &ent.Channel{ID: 7}},
		"model-start-async",
		req,
		httpclient.Request{JSONBody: []byte(`{"model":"model-start-async","messages":[{"role":"user","content":"hello"}]}`)},
		llm.APIFormatOpenAIChatCompletion,
		false,
	)
	require.NoError(t, err)
	require.Less(t, execution.ID, 0)

	require.NoError(t, svc.RecordUsageLog(reqCtx, req, execution, &llm.Usage{
		PromptTokens: 5, CompletionTokens: 7, TotalTokens: 12,
	}))
	require.NoError(t, svc.UpdateRequestExecutionFinalized(
		reqCtx, execution, requestexecution.StatusCompleted, "", "ext-execution", map[string]any{"ok": true}, nil, "upstream", nil,
	))
	require.NoError(t, svc.UpdateRequestFinalized(
		reqCtx, req, request.StatusCompleted, "ext-request", map[string]any{"ok": true}, nil, nil,
	))

	startWriteBehindForTest(t, svc)

	require.Eventually(t, func() bool {
		requests := client.Request.Query().Where(request.ProjectIDEQ(proj.ID)).CountX(ctx)
		executions := client.RequestExecution.Query().Where(requestexecution.ProjectIDEQ(proj.ID)).CountX(ctx)
		usage := client.UsageLog.Query().CountX(ctx)
		return requests == 1 && executions == 1 && usage == 1
	}, 5*time.Second, 10*time.Millisecond)

	persisted, err := client.Request.Query().Where(request.ProjectIDEQ(proj.ID)).Only(ctx)
	require.NoError(t, err)
	require.NotZero(t, persisted.ID)
	require.NotZero(t, persisted.TraceID)
	require.Equal(t, "ext-request", persisted.ExternalID)
	require.Equal(t, request.StatusCompleted, persisted.Status)
	require.Equal(t, 7, persisted.ChannelID)
	require.JSONEq(t, `{"ok":true}`, string(persisted.ResponseBody))

	persistedExecution, err := client.RequestExecution.Query().Where(requestexecution.ProjectIDEQ(proj.ID)).Only(ctx)
	require.NoError(t, err)
	require.Equal(t, persisted.ID, persistedExecution.RequestID)
	require.Equal(t, "ext-execution", persistedExecution.ExternalID)
	require.Equal(t, requestexecution.StatusCompleted, persistedExecution.Status)
	require.JSONEq(t, `{"ok":true}`, string(persistedExecution.ResponseBody))

	require.EqualValues(t, 1, client.Thread.Query().Where(thread.ProjectIDEQ(proj.ID), thread.ThreadIDEQ("thread-start-async")).CountX(ctx))
	require.EqualValues(t, 1, client.Trace.Query().Where(trace.ProjectIDEQ(proj.ID), trace.TraceIDEQ("trace-start-async")).CountX(ctx))
	traceRow, err := client.Trace.Query().Where(trace.ProjectIDEQ(proj.ID), trace.TraceIDEQ("trace-start-async")).Only(ctx)
	require.NoError(t, err)
	require.Equal(t, persisted.TraceID, traceRow.ID)
	require.NotZero(t, traceRow.LastRequestAt)

	usage, err := client.UsageLog.Query().Where(usagelog.RequestIDEQ(persisted.ID)).Only(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 12, usage.TotalTokens)

	require.Eventually(t, func() bool { return countSpoolFiles(dir) == 0 }, 3*time.Second, 10*time.Millisecond)
}

func TestRequestWriteBehind_MissingStartDependencyIsRetriedNotDiscarded(t *testing.T) {
	dir := t.TempDir()
	svc, _, _ := setupWriteBehindRequestService(t, dir, WriteBehindConfig{
		Workers: 1, RetryInitial: 20 * time.Millisecond, RetryMax: 40 * time.Millisecond, ScanInterval: 5 * time.Millisecond,
	})
	key := newWriteBehindKey()
	now := time.Now()
	require.NoError(t, svc.writeBehind.enqueueStartExecution(&writeBehindStartExecution{
		Key:              key,
		CreatedAt:        now,
		UpdatedAt:        now,
		ProjectID:        100,
		RequestKey:       "missing-request-key",
		ChannelID:        7,
		ModelID:          "model",
		Format:           string(llm.APIFormatOpenAIChatCompletion),
		RequestBody:      []byte(`{"model":"model"}`),
		StoreRequestBody: true,
	}))

	startWriteBehindForTest(t, svc)
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, 0, countSpoolFiles(dir))
	processingEntries, err := os.ReadDir(filepath.Join(dir, writeBehindProcessingDir))
	require.NoError(t, err)
	require.Len(t, processingEntries, 1)
	dirEntries, err := os.ReadDir(filepath.Join(dir, writeBehindDeadDir))
	if err == nil {
		require.Empty(t, dirEntries)
	}
}
