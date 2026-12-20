// 职责: 覆盖实例级渠道代理覆盖的解析优先级、持久化、乐观并发、密码掩码与缓存刷新判断。
// 关联文件:
//
//	internal/server/biz/channel_proxy.go
//	internal/server/biz/channel.go
//	internal/ent/schema/instance_channel_proxy.go
//
// 注意事项:
//
//	测试同时覆盖无 instance.id、无覆盖行时与原版一致的行为。
package biz

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/enttest"
	"github.com/looplj/axonhub/internal/ent/instancechannelproxy"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/llm/httpclient"
)

func newInstanceProxyTestService(client *ent.Client, instanceID string) *ChannelService {
	svc := newTestChannelService(client)
	svc.instanceConfig = InstanceConfig{ID: instanceID, ServerName: "AMD Prod"}
	svc.instanceProxySnapshot.Store(&instanceProxySnapshot{overrides: map[int]*httpclient.ProxyConfig{}})
	svc.httpClient = httpclient.NewHttpClient()

	return svc
}

func TestInstanceChannelProxyResolvePriority(t *testing.T) {
	channelProxy := &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: "http://channel-proxy:8080"}
	overrideProxy := &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: "http://instance-proxy:8080"}

	svc := newInstanceProxyTestService(nil, "inst-a")
	ch := &ent.Channel{ID: 7, Settings: &objects.ChannelSettings{Proxy: channelProxy}}

	// No override row: original channel proxy wins.
	require.Same(t, channelProxy, svc.ResolveChannelProxy(ch))

	// With an override row: the instance proxy wins regardless of channel settings.
	svc.instanceProxySnapshot.Store(&instanceProxySnapshot{overrides: map[int]*httpclient.ProxyConfig{7: overrideProxy}})
	require.Same(t, overrideProxy, svc.ResolveChannelProxy(ch))

	// server.name is display-only and must not affect resolution.
	svc.instanceConfig.ServerName = "Renamed"
	require.Same(t, overrideProxy, svc.ResolveChannelProxy(ch))

	// Explicit environment and disabled overrides also win over a channel URL proxy.
	for _, proxyType := range []httpclient.ProxyType{httpclient.ProxyTypeEnvironment, httpclient.ProxyTypeDisabled} {
		override := &httpclient.ProxyConfig{Type: proxyType}
		svc.instanceProxySnapshot.Store(&instanceProxySnapshot{overrides: map[int]*httpclient.ProxyConfig{7: override}})
		require.Same(t, override, svc.ResolveChannelProxy(ch))
	}

	// No channel settings and no override keeps the original default (nil => environment).
	svc.instanceProxySnapshot.Store(&instanceProxySnapshot{overrides: map[int]*httpclient.ProxyConfig{}})
	require.Nil(t, svc.ResolveChannelProxy(&ent.Channel{ID: 8}))
}

func TestInstanceChannelProxyLifecycle(t *testing.T) {
	client := enttest.NewEntClient(t, "sqlite3", "file:instance_channel_proxy?mode=memory&_fk=0")
	defer client.Close()

	ctx := authz.WithTestBypass(ent.NewContext(context.Background(), client))
	svc := newInstanceProxyTestService(client, "inst-a")
	other := newInstanceProxyTestService(client, "inst-b")
	channelRow := createTestChannelWithAPIKeys(t, client, ctx, "proxy-channel", []string{"sk-test"})

	urlProxy := &httpclient.ProxyConfig{
		Type:     httpclient.ProxyTypeURL,
		URL:      "http://user:secret@proxy-a:8080",
		Username: "user",
		Password: "secret",
	}
	saved, err := svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID: objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy:     urlProxy,
	})
	require.NoError(t, err)
	require.Equal(t, 1, saved.Version)
	require.True(t, saved.HasPassword)
	require.Empty(t, saved.Proxy.Password)
	require.Equal(t, "http://proxy-a:8080", saved.Proxy.URL)
	require.Equal(t, "user", saved.Proxy.Username)
	require.NotContains(t, saved.Proxy.URL, "secret")
	require.Equal(t, "inst-a", saved.InstanceID)
	require.Equal(t, channelRow.ID, saved.ChannelID.ID)

	row, err := client.InstanceChannelProxy.Query().
		Where(instancechannelproxy.ChannelIDEQ(channelRow.ID)).
		Only(ctx)
	require.NoError(t, err)
	require.Equal(t, "secret", row.Proxy.Password)

	got, err := svc.GetInstanceChannelProxy(ctx, channelRow.ID)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.True(t, got.HasPassword)
	require.Empty(t, got.Proxy.Password)

	// Other instances do not see or use this row.
	gotOther, err := other.GetInstanceChannelProxy(ctx, channelRow.ID)
	require.NoError(t, err)
	require.Nil(t, gotOther)

	// Updating with an empty password keeps the stored secret.
	nextProxy := &httpclient.ProxyConfig{
		Type:     httpclient.ProxyTypeURL,
		URL:      "http://proxy-b:9090",
		Username: "user2",
	}
	versionOne := 1
	saved, err = svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID:       objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy:           nextProxy,
		ExpectedVersion: &versionOne,
	})
	require.NoError(t, err)
	require.Equal(t, 2, saved.Version)
	require.True(t, saved.HasPassword)
	row, err = client.InstanceChannelProxy.Query().
		Where(instancechannelproxy.ChannelIDEQ(channelRow.ID)).
		Only(ctx)
	require.NoError(t, err)
	require.Equal(t, "secret", row.Proxy.Password)
	require.Equal(t, "http://proxy-b:9090", row.Proxy.URL)

	// Stale expectedVersion conflicts and does not modify the row.
	_, err = svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID:       objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy:           &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled},
		ExpectedVersion: &versionOne,
	})
	require.ErrorIs(t, err, ErrInstanceChannelProxyConflict)

	// Another instance has its own row.
	versionNil := 0
	_, err = other.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID:       objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy:           &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled},
		ExpectedVersion: &versionNil,
	})
	require.NoError(t, err)
	require.Equal(t, 2, mustCountInstanceProxies(t, ctx, client))

	// Switching away from URL clears the stored password.
	versionTwo := 2
	saved, err = svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID:       objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy:           &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled, URL: "ignored"},
		ExpectedVersion: &versionTwo,
	})
	require.NoError(t, err)
	require.Equal(t, 3, saved.Version)
	require.False(t, saved.HasPassword)
	require.Empty(t, saved.Proxy.URL)

	// Delete requires the current version.
	wrongVersion := 2
	_, err = svc.DeleteInstanceChannelProxy(ctx, channelRow.ID, &wrongVersion)
	require.ErrorIs(t, err, ErrInstanceChannelProxyConflict)
	currentVersion := 3
	deleted, err := svc.DeleteInstanceChannelProxy(ctx, channelRow.ID, &currentVersion)
	require.NoError(t, err)
	require.True(t, deleted)
	got, err = svc.GetInstanceChannelProxy(ctx, channelRow.ID)
	require.NoError(t, err)
	require.Nil(t, got)

	// Deleting the channel cleans up other instances' rows too.
	_, err = svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID: objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy:     &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: "http://proxy-c:8080"},
	})
	require.NoError(t, err)
	require.Equal(t, 2, mustCountInstanceProxies(t, ctx, client))
	require.NoError(t, svc.DeleteChannel(ctx, channelRow.ID))
	require.Equal(t, 0, mustCountInstanceProxies(t, ctx, client))
}

func mustCountInstanceProxies(t *testing.T, ctx context.Context, client *ent.Client) int {
	t.Helper()
	count, err := client.InstanceChannelProxy.Query().Count(ctx)
	require.NoError(t, err)

	return count
}

func TestInstanceChannelProxyURLPasswordIsMasked(t *testing.T) {
	client := enttest.NewEntClient(t, "sqlite3", "file:instance_channel_proxy_url_password?mode=memory&_fk=0")
	defer client.Close()

	ctx := authz.WithTestBypass(ent.NewContext(context.Background(), client))
	svc := newInstanceProxyTestService(client, "inst-a")
	channelRow := createTestChannelWithAPIKeys(t, client, ctx, "url-password-channel", []string{"sk-test"})

	saved, err := svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID: objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy: &httpclient.ProxyConfig{
			Type: httpclient.ProxyTypeURL,
			URL:  "http://url-user:url-secret@proxy-a:8080",
		},
	})
	require.NoError(t, err)
	require.True(t, saved.HasPassword)
	require.Equal(t, "http://proxy-a:8080", saved.Proxy.URL)
	require.Equal(t, "url-user", saved.Proxy.Username)
	require.Empty(t, saved.Proxy.Password)
	require.NotContains(t, saved.Proxy.URL, "url-secret")

	row, err := client.InstanceChannelProxy.Query().
		Where(instancechannelproxy.ChannelIDEQ(channelRow.ID)).
		Only(ctx)
	require.NoError(t, err)
	require.Equal(t, "http://proxy-a:8080", row.Proxy.URL)
	require.Equal(t, "url-user", row.Proxy.Username)
	require.Equal(t, "url-secret", row.Proxy.Password)

	got, err := svc.GetInstanceChannelProxy(ctx, channelRow.ID)
	require.NoError(t, err)
	require.True(t, got.HasPassword)
	require.Equal(t, "http://proxy-a:8080", got.Proxy.URL)
	require.Empty(t, got.Proxy.Password)

	versionOne := 1
	saved, err = svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID:       objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy:           &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: "http://proxy-b:9090"},
		ExpectedVersion: &versionOne,
	})
	require.NoError(t, err)
	require.True(t, saved.HasPassword)
	row, err = client.InstanceChannelProxy.Query().
		Where(instancechannelproxy.ChannelIDEQ(channelRow.ID)).
		Only(ctx)
	require.NoError(t, err)
	require.Equal(t, "url-secret", row.Proxy.Password)
	require.Equal(t, "http://proxy-b:9090", row.Proxy.URL)
}

func TestInstanceChannelProxyValidationAndDisabled(t *testing.T) {
	client := enttest.NewEntClient(t, "sqlite3", "file:instance_channel_proxy_validation?mode=memory&_fk=0")
	defer client.Close()

	ctx := authz.WithTestBypass(ent.NewContext(context.Background(), client))
	channelRow := createTestChannelWithAPIKeys(t, client, ctx, "validation-channel", []string{"sk-test"})
	input := SaveInstanceChannelProxyInput{ChannelID: objects.GUID{Type: "channel", ID: channelRow.ID}}

	// Without instance.id, overrides are disabled and no rows are queried or written.
	disabled := newInstanceProxyTestService(client, "")
	_, err := disabled.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID: input.ChannelID,
		Proxy:     &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled},
	})
	require.Error(t, err)
	got, err := disabled.GetInstanceChannelProxy(ctx, channelRow.ID)
	require.NoError(t, err)
	require.Nil(t, got)
	require.Equal(t, 0, mustCountInstanceProxies(t, ctx, client))

	svc := newInstanceProxyTestService(client, "inst-a")
	for _, proxy := range []*httpclient.ProxyConfig{
		nil,
		{Type: httpclient.ProxyTypeURL},
		{Type: httpclient.ProxyTypeURL, URL: "not a url"},
		{Type: httpclient.ProxyType("socks5"), URL: "socks5://127.0.0.1:1080"},
	} {
		_, err := svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
			ChannelID: input.ChannelID,
			Proxy:     proxy,
		})
		require.Error(t, err)
	}
	require.Equal(t, 0, mustCountInstanceProxies(t, ctx, client))

	// Validation errors must never echo credentials embedded in a malformed URL.
	_, err = svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID: input.ChannelID,
		Proxy: &httpclient.ProxyConfig{
			Type: httpclient.ProxyTypeURL,
			URL:  "http://username:super-secret-password@[::1",
		},
	})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "super-secret-password")
	require.NotContains(t, err.Error(), "username")

	// Missing principal is rejected even for reads.
	_, err = svc.GetInstanceChannelProxy(ent.NewContext(context.Background(), client), channelRow.ID)
	require.Error(t, err)
	_, err = svc.SaveInstanceChannelProxy(ent.NewContext(context.Background(), client), SaveInstanceChannelProxyInput{
		ChannelID: input.ChannelID,
		Proxy:     &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled},
	})
	require.Error(t, err)
}

func TestInstanceChannelProxyReloadDetection(t *testing.T) {
	client := enttest.NewEntClient(t, "sqlite3", "file:instance_channel_proxy_reload?mode=memory&_fk=0")
	defer client.Close()

	ctx := authz.WithTestBypass(ent.NewContext(context.Background(), client))
	svc := newInstanceProxyTestService(client, "inst-a")
	channelRow := createTestChannelWithAPIKeys(t, client, ctx, "reload-channel", []string{"sk-test"})
	channelProxy := &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: "http://channel-proxy:8080"}
	channelRow, err := client.Channel.UpdateOneID(channelRow.ID).
		SetSettings(&objects.ChannelSettings{Proxy: channelProxy}).
		Save(ctx)
	require.NoError(t, err)

	channels, updatedAt, changed, err := svc.reloadEnabledChannels(ctx, nil, time.Time{})
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, channels, 1)
	require.Equal(t, httpclient.ProxyTypeURL, svc.ResolveChannelProxy(channelRow).Type)
	require.Equal(t, "http://channel-proxy:8080", svc.ResolveChannelProxy(channelRow).URL)

	// An override change alone (channel row untouched) forces a rebuild and updates the snapshot.
	overrideProxy := &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled}
	_, err = svc.SaveInstanceChannelProxy(ctx, SaveInstanceChannelProxyInput{
		ChannelID: objects.GUID{Type: "channel", ID: channelRow.ID},
		Proxy:     overrideProxy,
	})
	require.NoError(t, err)
	rebuilt, nextUpdatedAt, changed, err := svc.reloadEnabledChannels(ctx, channels, updatedAt)
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, rebuilt, 1)
	require.True(t, nextUpdatedAt.Equal(updatedAt))
	require.Equal(t, httpclient.ProxyTypeDisabled, svc.ResolveChannelProxy(channelRow).Type)

	// A refresh with no override or channel change is a no-op.
	unchanged, sameUpdatedAt, changed, err := svc.reloadEnabledChannels(ctx, rebuilt, nextUpdatedAt)
	require.NoError(t, err)
	require.False(t, changed)
	require.Same(t, rebuilt[0], unchanged[0])
	require.True(t, sameUpdatedAt.Equal(nextUpdatedAt))

	// Invalid stored override makes refresh fail and keep the previous snapshot.
	// The wrapped error (which refresh paths log) must not expose stored credentials.
	require.NoError(t, client.InstanceChannelProxy.Update().
		Where(instancechannelproxy.ChannelIDEQ(channelRow.ID)).
		SetProxy(&httpclient.ProxyConfig{
			Type: httpclient.ProxyTypeURL,
			URL:  "http://username:stored-secret-password@[::1",
		}).
		Exec(ctx))
	failed, _, changed, err := svc.reloadEnabledChannels(ctx, rebuilt, nextUpdatedAt)
	require.Error(t, err)
	require.False(t, changed)
	require.Same(t, rebuilt[0], failed[0])
	require.Equal(t, httpclient.ProxyTypeDisabled, svc.ResolveChannelProxy(channelRow).Type)
	require.NotContains(t, err.Error(), "stored-secret-password")
	require.NotContains(t, err.Error(), "username")

	// Reading a corrupt stored row must not echo credentials either.
	corruptView, err := svc.GetInstanceChannelProxy(ctx, channelRow.ID)
	require.NoError(t, err)
	require.NotNil(t, corruptView)
	require.NotContains(t, corruptView.Proxy.URL, "stored-secret-password")
	require.NotContains(t, corruptView.Proxy.URL, "username")
	require.False(t, corruptView.HasPassword)

	// Fixing and deleting the override triggers another rebuild back to the channel proxy.
	require.NoError(t, client.InstanceChannelProxy.Update().
		Where(instancechannelproxy.ChannelIDEQ(channelRow.ID)).
		SetProxy(&httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled}).
		Exec(ctx))
	version := 1
	deleted, err := svc.DeleteInstanceChannelProxy(ctx, channelRow.ID, &version)
	require.NoError(t, err)
	require.True(t, deleted)
	rebuilt, nextUpdatedAt, changed, err = svc.reloadEnabledChannels(ctx, rebuilt, nextUpdatedAt)
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, rebuilt, 1)
	require.Equal(t, httpclient.ProxyTypeURL, svc.ResolveChannelProxy(channelRow).Type)
	require.Equal(t, "http://channel-proxy:8080", svc.ResolveChannelProxy(channelRow).URL)
}
