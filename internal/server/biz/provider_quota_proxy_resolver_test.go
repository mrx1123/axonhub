// 职责: 验证全部已注册额度 checker 接受实例代理解析器，且额度账号分组按解析后的代理区分。
// 关联文件:
//
//	internal/server/biz/channel_provider_quota_hook.go
//	internal/server/biz/provider_quota_account.go
//	internal/server/biz/provider_quota/proxy.go
//
// 遵循的 Rules:
//
//	.agents/rules/go-general.md
//
// 注意事项:
//
//	使用内存 checker 注册表，不连接数据库或外网。
package biz

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/server/biz/provider_quota"
	"github.com/looplj/axonhub/llm/httpclient"
)

func TestProviderQuotaCheckersAcceptProxyResolver(t *testing.T) {
	svc := &ProviderQuotaService{checkers: make(map[string]provider_quota.QuotaChecker)}
	svc.registerProviderQuotaSupport()
	require.NotEmpty(t, svc.checkers)

	resolver := provider_quota.ChannelProxyResolver(func(*ent.Channel) *httpclient.ProxyConfig { return nil })
	svc.SetChannelProxyResolver(resolver)
	for name, checker := range svc.checkers {
		aware, ok := checker.(interface {
			SetChannelProxyResolver(provider_quota.ChannelProxyResolver)
		})
		require.Truef(t, ok, "quota checker %s must accept the instance channel proxy resolver", name)
		aware.SetChannelProxyResolver(resolver)
	}
}

func TestProviderQuotaGroupingUsesResolvedProxy(t *testing.T) {
	svc := &ProviderQuotaService{}
	svc.SetChannelProxyResolver(func(ch *ent.Channel) *httpclient.ProxyConfig {
		url := "http://proxy-a:8080"
		if ch.ID == 2 {
			url = "http://proxy-b:8080"
		}
		return &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: url}
	})

	channels := []*ent.Channel{
		{
			ID:          1,
			Type:        channel.TypeZenmux,
			Credentials: objects.ChannelCredentials{ManagementAPIKey: "same-management-key"},
		},
		{
			ID:          2,
			Type:        channel.TypeZenmux,
			Credentials: objects.ChannelCredentials{ManagementAPIKey: "same-management-key"},
		},
	}
	groups := svc.groupChannelsByQuotaAccount(channels)
	require.Len(t, groups, 2, "channels with different effective proxies must not share a quota check group")
}
