// 职责: 验证按渠道 ID 直接读取当前实例代理（含密码与 disabled）以及复制渠道继承本实例覆盖。
// 关联文件:
//
//	internal/server/biz/channel_proxy.go
//	internal/server/biz/channel_duplicate.go
package biz

import (
	"context"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/ent/enttest"
	"github.com/looplj/axonhub/internal/ent/instancechannelproxy"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/llm/httpclient"
)

func TestInstanceChannelProxyResolveByID(t *testing.T) {
	client := enttest.NewEntClient(t, "sqlite3", "file:instance_channel_proxy_by_id?mode=memory&_fk=0")
	defer client.Close()

	ctx := authz.WithTestBypass(ent.NewContext(context.Background(), client))
	svc := newInstanceProxyTestService(client, "inst-a")
	noInstance := newInstanceProxyTestService(client, "")
	channelRow := createTestChannelWithAPIKeys(t, client, ctx, "resolve-by-id", []string{"sk-test"})

	shared := &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: "http://shared-proxy:8080", Username: "s", Password: "shared-secret"}
	channelRow, err := client.Channel.UpdateOneID(channelRow.ID).
		SetSettings(&objects.ChannelSettings{Proxy: shared}).
		Save(ctx)
	require.NoError(t, err)

	// No override: shared channel proxy is resolved with its stored password.
	resolved, err := svc.ResolveChannelProxyByID(ctx, channelRow.ID)
	require.NoError(t, err)
	require.Equal(t, shared, resolved)

	// Instance override with a stored password is resolved without exposing it via GraphQL.
	_, err = svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID: objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy: &httpclient.ProxyConfig{
			Type:     httpclient.ProxyTypeURL,
			URL:      "socks5h://user:secret@10.20.20.1:8443",
			Username: "user",
			Password: "secret",
		},
	})
	require.NoError(t, err)
	resolved, err = svc.ResolveChannelProxyByID(ctx, channelRow.ID)
	require.NoError(t, err)
	require.Equal(t, httpclient.ProxyTypeURL, resolved.Type)
	require.Equal(t, "socks5h://10.20.20.1:8443", resolved.URL)
	require.Equal(t, "user", resolved.Username)
	require.Equal(t, "secret", resolved.Password)

	// A disabled override resolves to disabled even while a shared URL proxy exists.
	version := 1
	_, err = svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID:       objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy:           &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled},
		ExpectedVersion: &version,
	})
	require.NoError(t, err)
	resolved, err = svc.ResolveChannelProxyByID(ctx, channelRow.ID)
	require.NoError(t, err)
	require.Equal(t, httpclient.ProxyTypeDisabled, resolved.Type)

	// A service without instance.id ignores override rows and uses the shared proxy.
	resolved, err = noInstance.ResolveChannelProxyByID(ctx, channelRow.ID)
	require.NoError(t, err)
	require.Equal(t, shared, resolved)

	// Removing the override falls back to the shared channel proxy.
	version = 2
	deleted, err := svc.DeleteInstanceChannelProxy(ctx, channelRow.ID, &version)
	require.NoError(t, err)
	require.True(t, deleted)
	resolved, err = svc.ResolveChannelProxyByID(ctx, channelRow.ID)
	require.NoError(t, err)
	require.Equal(t, shared, resolved)

	_, err = svc.ResolveChannelProxyByID(ctx, 999999)
	require.ErrorContains(t, err, "not found")
}

func TestInstanceChannelProxyDuplicateCopiesOverride(t *testing.T) {
	client := enttest.NewEntClient(t, "sqlite3", "file:instance_channel_proxy_duplicate?mode=memory&_fk=0")
	defer client.Close()

	ctx := authz.WithTestBypass(ent.NewContext(context.Background(), client))
	svc := newInstanceProxyTestService(client, "inst-a")
	other := newInstanceProxyTestService(client, "inst-b")

	source := client.Channel.Create().
		SetName("proxy-source").
		SetType(channel.TypeOpenai).
		SetBaseURL("https://api.openai.com/v1").
		SetCredentials(objects.ChannelCredentials{APIKey: "source-key"}).
		SetSupportedModels([]string{"gpt-test"}).
		SetDefaultTestModel("gpt-test").
		SetSettings(&objects.ChannelSettings{Proxy: &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled}}).
		SaveX(ctx)

	_, err := svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID: objects.GUID{Type: "channel", ID: source.ID},
		Proxy: &httpclient.ProxyConfig{
			Type:     httpclient.ProxyTypeURL,
			URL:      "socks5h://10.20.20.1:8443",
			Username: "ma",
			Password: "ma",
		},
	})
	require.NoError(t, err)
	_, err = other.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID: objects.GUID{Type: "channel", ID: source.ID},
		Proxy:     &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled},
	})
	require.NoError(t, err)

	copied, err := svc.DuplicateChannel(ctx, source.ID, ent.CreateChannelInput{
		Type:             channel.TypeOpenai,
		Name:             "proxy-copy",
		BaseURL:          lo.ToPtr(source.BaseURL),
		Credentials:      objects.ChannelCredentials{APIKey: "copy-key"},
		SupportedModels:  []string{"gpt-test"},
		DefaultTestModel: "gpt-test",
	})
	require.NoError(t, err)

	copiedRow, err := client.InstanceChannelProxy.Query().
		Where(
			instancechannelproxy.InstanceIDEQ("inst-a"),
			instancechannelproxy.ChannelIDEQ(copied.ID),
		).
		Only(ctx)
	require.NoError(t, err)
	require.Equal(t, httpclient.ProxyTypeURL, copiedRow.Proxy.Type)
	require.Equal(t, "socks5h://10.20.20.1:8443", copiedRow.Proxy.URL)
	require.Equal(t, "ma", copiedRow.Proxy.Username)
	require.Equal(t, "ma", copiedRow.Proxy.Password)
	require.Equal(t, 1, copiedRow.Version)

	// Other instances' overrides are not copied onto the new channel.
	otherCount, err := client.InstanceChannelProxy.Query().
		Where(
			instancechannelproxy.InstanceIDEQ("inst-b"),
			instancechannelproxy.ChannelIDEQ(copied.ID),
		).
		Count(ctx)
	require.NoError(t, err)
	require.Zero(t, otherCount)

	// The shared channel row proxy from the input stays independent (caller sets settings).
	copiedEnt := client.Channel.GetX(ctx, copied.ID)
	require.True(t, copiedEnt.Settings == nil || copiedEnt.Settings.Proxy == nil)

	// Duplicating a channel with no override leaves the new channel without one.
	sourceNoOverride := client.Channel.Create().
		SetName("no-override-source").
		SetType(channel.TypeOpenai).
		SetBaseURL("https://api.openai.com/v1").
		SetCredentials(objects.ChannelCredentials{APIKey: "source-key"}).
		SetSupportedModels([]string{"gpt-test"}).
		SetDefaultTestModel("gpt-test").
		SaveX(ctx)
	copiedNoOverride, err := svc.DuplicateChannel(ctx, sourceNoOverride.ID, ent.CreateChannelInput{
		Type:             channel.TypeOpenai,
		Name:             "no-override-copy",
		BaseURL:          lo.ToPtr(sourceNoOverride.BaseURL),
		Credentials:      objects.ChannelCredentials{APIKey: "copy-key"},
		SupportedModels:  []string{"gpt-test"},
		DefaultTestModel: "gpt-test",
	})
	require.NoError(t, err)
	count, err := client.InstanceChannelProxy.Query().
		Where(
			instancechannelproxy.InstanceIDEQ("inst-a"),
			instancechannelproxy.ChannelIDEQ(copiedNoOverride.ID),
		).
		Count(ctx)
	require.NoError(t, err)
	require.Zero(t, count)
}
