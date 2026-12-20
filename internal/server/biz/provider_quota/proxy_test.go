// 职责: 验证 DeepSeek 额度检查使用注入的实例代理解析器而不是渠道共享代理。
// 关联文件:
//
//	internal/server/biz/provider_quota/deepseek_checker.go
//	internal/server/biz/provider_quota/proxy.go
//
// 遵循的 Rules:
//
//	.agents/rules/go-general.md
//
// 注意事项:
//
//	代理服务器直接返回余额响应，不依赖外网；共享代理指向不可达地址以证明覆盖生效。
package provider_quota

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/llm/httpclient"
)

func TestDeepSeekQuotaCheckerUsesResolvedProxy(t *testing.T) {
	var proxyHits atomic.Int32
	proxyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"is_available":true,"balance_infos":[{"currency":"CNY","total_balance":"10.00"}]}`))
	}))
	defer proxyServer.Close()

	checker := NewDeepSeekQuotaChecker(httpclient.NewHttpClient())
	checker.SetChannelProxyResolver(func(*ent.Channel) *httpclient.ProxyConfig {
		return &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: proxyServer.URL}
	})

	quota, err := checker.CheckQuota(context.Background(), &ent.Channel{
		Type:    channel.TypeDeepseek,
		BaseURL: "http://deepseek.invalid",
		Credentials: objects.ChannelCredentials{
			APIKey: "test-api-key",
		},
		Settings: &objects.ChannelSettings{
			Proxy: &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: "http://127.0.0.1:1"},
		},
	})
	require.NoError(t, err)
	require.Equal(t, "available", quota.Status)
	require.Equal(t, int32(1), proxyHits.Load())
}
