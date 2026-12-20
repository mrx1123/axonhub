// 职责: 解析渠道在当前实例上生效的出站代理，并维护仅本实例可见的按渠道代理覆盖（instance_channel_proxies）。
// 关联文件:
//
//	internal/server/biz/channel.go
//	internal/server/biz/channel_llm.go
//	internal/server/biz/provider_quota/proxy.go
//	internal/ent/schema/instance_channel_proxy.go
//
// 注意事项:
//
//	没有覆盖行时完全保持原版行为（渠道 settings.proxy，缺失时默认 environment）。
//	instance.id 为空时禁用覆盖，不查询覆盖表。
//	解析走进程内快照；覆盖只在渠道缓存成功重建后随快照一起生效，失败保留旧快照。
package biz

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/contexts"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/instancechannelproxy"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/scopes"
	"github.com/looplj/axonhub/llm/httpclient"
)

// ErrInstanceChannelProxyConflict is returned when a per-instance channel proxy
// override was changed or removed after the caller read its version.
var ErrInstanceChannelProxyConflict = errors.New("instance channel proxy was modified; refresh and retry")

// InstanceConfig identifies this AxonHub instance for per-instance channel
// proxy overrides. ServerName mirrors server.name for display only.
type InstanceConfig struct {
	ID         string `conf:"id" yaml:"id" json:"id"`
	ServerName string `conf:"-" yaml:"-" json:"-"`
}

// InstanceInfo is the read-only system information exposed to API clients.
type InstanceInfo struct {
	InstanceID string
	ServerName string
}

// InstanceChannelProxyView is the masked representation returned by GraphQL.
type InstanceChannelProxyView struct {
	InstanceID  string
	ChannelID   objects.GUID
	Proxy       *httpclient.ProxyConfig
	HasPassword bool
	Version     int
	UpdatedAt   time.Time
	UpdatedBy   string
}

// SaveInstanceChannelProxyInput is the GraphQL save input for one channel override.
type SaveInstanceChannelProxyInput struct {
	ChannelID       objects.GUID
	Proxy           *httpclient.ProxyConfig
	ExpectedVersion *int
}

// instanceProxySnapshot is the immutable per-instance override map used by the
// request hot path, model sync, quota checks and realtime dialing.
type instanceProxySnapshot struct {
	overrides map[int]*httpclient.ProxyConfig
}

// channelProxyLookup resolves the proxy for one channel with a fixed override
// map; used while rebuilding the enabled-channel cache before publishing it.
type channelProxyLookup func(channelID int, channelSettings *objects.ChannelSettings) *httpclient.ProxyConfig

func channelProxyLookupFromOverrides(overrides map[int]*httpclient.ProxyConfig) channelProxyLookup {
	return func(channelID int, channelSettings *objects.ChannelSettings) *httpclient.ProxyConfig {
		if proxy, ok := overrides[channelID]; ok {
			return proxy
		}
		if channelSettings != nil {
			return channelSettings.Proxy
		}

		return nil
	}
}

func (svc *ChannelService) snapshotChannelProxyLookup(channelID int, channelSettings *objects.ChannelSettings) *httpclient.ProxyConfig {
	if snapshot := svc.instanceProxySnapshot.Load(); snapshot != nil {
		if proxy, ok := snapshot.overrides[channelID]; ok {
			return proxy
		}
	}
	if channelSettings != nil {
		return channelSettings.Proxy
	}

	return nil
}

// ResolveChannelProxy resolves the effective proxy for an ent channel on this
// instance: an instance override wins, then the channel's shared proxy, then nil
// (the default HTTP client, which follows the original environment behavior).
func (svc *ChannelService) ResolveChannelProxy(ch *ent.Channel) *httpclient.ProxyConfig {
	if ch == nil {
		return nil
	}

	var settings *objects.ChannelSettings
	if ch.Settings != nil {
		settings = ch.Settings
	}

	return svc.snapshotChannelProxyLookup(ch.ID, settings)
}

// ResolveChannelProxyByID resolves the effective proxy for a persisted channel on
// this instance directly from storage: this instance's override row wins, then
// the channel's shared proxy, then nil (environment). It is used by interactive
// OAuth/model-catalog REST calls that must honor the stored password and a
// disabled override even before the async channel cache refresh catches up.
func (svc *ChannelService) ResolveChannelProxyByID(ctx context.Context, channelID int) (*httpclient.ProxyConfig, error) {
	client := svc.entFromContext(ctx)
	if svc.instanceConfig.ID != "" {
		row, err := client.InstanceChannelProxy.Query().
			Where(
				instancechannelproxy.InstanceIDEQ(svc.instanceConfig.ID),
				instancechannelproxy.ChannelIDEQ(channelID),
			).
			Only(ctx)
		if err == nil {
			proxy := normalizeProxyConfig(row.Proxy)
			if err := validateProxyConfig(proxy); err != nil {
				return nil, fmt.Errorf("invalid instance channel proxy for channel %d: %w", channelID, err)
			}

			return proxy, nil
		}
		if !ent.IsNotFound(err) {
			return nil, fmt.Errorf("failed to load instance channel proxy: %w", err)
		}
	}

	ch, err := authz.RunAsHost(ctx, client, "resolve channel proxy", func(hostCtx context.Context) (*ent.Channel, error) {
		return client.Channel.Get(hostCtx, channelID)
	})
	if err != nil {
		if ent.IsNotFound(err) {
			return nil, fmt.Errorf("channel %d not found", channelID)
		}

		return nil, fmt.Errorf("failed to load channel %d: %w", channelID, err)
	}
	if ch.Settings != nil {
		return ch.Settings.Proxy, nil
	}

	return nil, nil
}

// GetInstanceInfo returns the instance identity and display name.
func (svc *ChannelService) GetInstanceInfo() InstanceInfo {
	return InstanceInfo{
		InstanceID: svc.instanceConfig.ID,
		ServerName: svc.instanceConfig.ServerName,
	}
}

func validateProxyConfig(proxy *httpclient.ProxyConfig) error {
	if proxy == nil {
		return errors.New("proxy is required")
	}

	//nolint:exhaustive // Reject unknown proxy types explicitly.
	switch proxy.Type {
	case httpclient.ProxyTypeDisabled, httpclient.ProxyTypeEnvironment:
		return nil
	case httpclient.ProxyTypeURL:
		raw := strings.TrimSpace(proxy.URL)
		if raw == "" {
			return errors.New("proxy URL is required when proxy type is url")
		}
		// Never include the raw URL or the parser error in the returned error:
		// URLs may carry credentials, and this error is surfaced to API callers
		// and logged by the quota/cache refresh paths.
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return errors.New("invalid proxy URL: must include a valid scheme and host")
		}

		return nil
	default:
		return fmt.Errorf("unsupported proxy type %q", proxy.Type)
	}
}

func normalizeProxyConfig(proxy *httpclient.ProxyConfig) *httpclient.ProxyConfig {
	normalized := &httpclient.ProxyConfig{Type: proxy.Type}
	if proxy.Type != httpclient.ProxyTypeURL {
		return normalized
	}

	normalized.URL = strings.TrimSpace(proxy.URL)
	normalized.Username = proxy.Username
	normalized.Password = proxy.Password
	normalized.DisableConnectionReuse = proxy.DisableConnectionReuse

	// Credentials embedded in the URL are moved into the dedicated fields so
	// the stored URL and every API response never contain a plaintext password.
	// Keep username-only URLs untouched: the HTTP client only applies separate
	// credentials when both username and password are non-empty.
	parsed, err := url.Parse(normalized.URL)
	if err != nil || parsed.User == nil {
		return normalized
	}
	urlPassword, hasURLPassword := parsed.User.Password()
	if !hasURLPassword {
		return normalized
	}
	if normalized.Username == "" || normalized.Password == "" {
		normalized.Username = parsed.User.Username()
		normalized.Password = urlPassword
	}
	parsed.User = nil
	normalized.URL = parsed.String()

	return normalized
}

func sameInstanceProxyOverrides(a, b map[int]*httpclient.ProxyConfig) bool {
	if len(a) != len(b) {
		return false
	}
	for channelID, proxyA := range a {
		proxyB, ok := b[channelID]
		if !ok {
			return false
		}
		if proxyA == nil || proxyB == nil {
			if proxyA != proxyB {
				return false
			}
			continue
		}
		if *proxyA != *proxyB {
			return false
		}
	}

	return true
}

// loadInstanceChannelProxies loads the current instance's override map from
// the database. Invalid stored rows are reported as errors so a refresh keeps
// the previous snapshot instead of silently falling back to channel proxies.
func (svc *ChannelService) loadInstanceChannelProxies(ctx context.Context) (map[int]*httpclient.ProxyConfig, error) {
	overrides := make(map[int]*httpclient.ProxyConfig)
	if svc.instanceConfig.ID == "" {
		return overrides, nil
	}

	rows, err := svc.entFromContext(ctx).InstanceChannelProxy.Query().
		Where(instancechannelproxy.InstanceIDEQ(svc.instanceConfig.ID)).
		All(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to load instance channel proxies: %w", err)
	}

	for _, row := range rows {
		proxy := normalizeProxyConfig(row.Proxy)
		if err := validateProxyConfig(proxy); err != nil {
			return nil, fmt.Errorf("invalid instance channel proxy for channel %d: %w", row.ChannelID, err)
		}
		overrides[row.ChannelID] = proxy
	}

	return overrides, nil
}

func instanceChannelProxyView(row *ent.InstanceChannelProxy) *InstanceChannelProxyView {
	if row == nil || row.Proxy == nil {
		return nil
	}
	normalized := normalizeProxyConfig(row.Proxy)
	if err := validateProxyConfig(normalized); err != nil {
		// A corrupt or legacy row must not expose its raw URL (which may embed
		// credentials) to API callers. Present a safe, empty environment config;
		// refresh reports the invalid row separately and keeps the old snapshot.
		normalized = &httpclient.ProxyConfig{Type: httpclient.ProxyTypeEnvironment}
	}
	hasPassword := normalized.Password != ""
	normalized.Password = ""

	return &InstanceChannelProxyView{
		InstanceID:  row.InstanceID,
		ChannelID:   objects.GUID{Type: "channel", ID: row.ChannelID},
		Proxy:       normalized,
		HasPassword: hasPassword,
		Version:     row.Version,
		UpdatedAt:   row.UpdatedAt,
		UpdatedBy:   row.UpdatedBy,
	}
}

func currentOperator(ctx context.Context) string {
	if user, ok := contexts.GetUser(ctx); ok && user != nil {
		if user.Email != "" {
			return user.Email
		}

		return strconv.Itoa(user.ID)
	}

	return ""
}

// GetInstanceChannelProxy returns the current instance's override for a channel,
// or nil when there is none.
func (svc *ChannelService) GetInstanceChannelProxy(ctx context.Context, channelID int) (*InstanceChannelProxyView, error) {
	if err := authz.RequireScope(ctx, scopes.ScopeReadChannels); err != nil {
		return nil, err
	}
	if svc.instanceConfig.ID == "" {
		return nil, nil
	}

	row, err := svc.entFromContext(ctx).InstanceChannelProxy.Query().
		Where(
			instancechannelproxy.InstanceIDEQ(svc.instanceConfig.ID),
			instancechannelproxy.ChannelIDEQ(channelID),
		).
		Only(ctx)
	if ent.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get instance channel proxy: %w", err)
	}

	return instanceChannelProxyView(row), nil
}

// SaveInstanceChannelProxy creates or updates this instance's override for a
// channel. An empty URL password keeps the previously stored password.
func (svc *ChannelService) SaveInstanceChannelProxy(ctx context.Context, input SaveInstanceChannelProxyInput) (*InstanceChannelProxyView, error) {
	if err := authz.RequireScope(ctx, scopes.ScopeWriteChannels); err != nil {
		return nil, err
	}
	if svc.instanceConfig.ID == "" {
		return nil, errors.New("instance.id is not configured; per-instance channel proxy overrides are disabled")
	}
	if input.ChannelID.ID == 0 {
		return nil, errors.New("channelID is required")
	}
	if err := validateProxyConfig(input.Proxy); err != nil {
		return nil, err
	}

	channelID := input.ChannelID.ID
	client := svc.entFromContext(ctx)
	if _, err := authz.RunAsHost(ctx, client, "validate channel for instance proxy override", func(hostCtx context.Context) (*ent.Channel, error) {
		return client.Channel.Get(hostCtx, channelID)
	}); err != nil {
		if ent.IsNotFound(err) {
			return nil, fmt.Errorf("channel %d not found", channelID)
		}

		return nil, fmt.Errorf("failed to load channel %d: %w", channelID, err)
	}

	proxy := normalizeProxyConfig(input.Proxy)
	updatedBy := currentOperator(ctx)

	existing, err := client.InstanceChannelProxy.Query().
		Where(
			instancechannelproxy.InstanceIDEQ(svc.instanceConfig.ID),
			instancechannelproxy.ChannelIDEQ(channelID),
		).
		Only(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return nil, fmt.Errorf("failed to load existing instance channel proxy: %w", err)
	}

	var row *ent.InstanceChannelProxy
	if ent.IsNotFound(err) {
		if input.ExpectedVersion != nil && *input.ExpectedVersion != 0 {
			return nil, ErrInstanceChannelProxyConflict
		}
		row, err = client.InstanceChannelProxy.Create().
			SetInstanceID(svc.instanceConfig.ID).
			SetChannelID(channelID).
			SetProxy(proxy).
			SetVersion(1).
			SetUpdatedBy(updatedBy).
			Save(ctx)
		if err != nil {
			if ent.IsConstraintError(err) {
				return nil, ErrInstanceChannelProxyConflict
			}

			return nil, fmt.Errorf("failed to create instance channel proxy: %w", err)
		}
	} else {
		if input.ExpectedVersion == nil || *input.ExpectedVersion != existing.Version {
			return nil, ErrInstanceChannelProxyConflict
		}
		if proxy.Type == httpclient.ProxyTypeURL && proxy.Password == "" && existing.Proxy != nil {
			existingProxy := normalizeProxyConfig(existing.Proxy)
			if existingProxy.Type == httpclient.ProxyTypeURL {
				proxy.Password = existingProxy.Password
			}
		}

		row, err = client.InstanceChannelProxy.UpdateOneID(existing.ID).
			Where(instancechannelproxy.VersionEQ(existing.Version)).
			SetProxy(proxy).
			SetVersion(existing.Version + 1).
			SetUpdatedBy(updatedBy).
			Save(ctx)
		if err != nil {
			if ent.IsNotFound(err) {
				return nil, ErrInstanceChannelProxyConflict
			}

			return nil, fmt.Errorf("failed to update instance channel proxy: %w", err)
		}
	}

	svc.reloadChannelsAfterCommit(ctx)

	return instanceChannelProxyView(row), nil
}

// DeleteInstanceChannelProxy removes this instance's override so the channel
// falls back to its shared channel proxy.
func (svc *ChannelService) DeleteInstanceChannelProxy(ctx context.Context, channelID int, expectedVersion *int) (bool, error) {
	if err := authz.RequireScope(ctx, scopes.ScopeWriteChannels); err != nil {
		return false, err
	}
	if svc.instanceConfig.ID == "" {
		return false, errors.New("instance.id is not configured; per-instance channel proxy overrides are disabled")
	}

	client := svc.entFromContext(ctx)
	row, err := client.InstanceChannelProxy.Query().
		Where(
			instancechannelproxy.InstanceIDEQ(svc.instanceConfig.ID),
			instancechannelproxy.ChannelIDEQ(channelID),
		).
		Only(ctx)
	if ent.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to load instance channel proxy: %w", err)
	}
	if expectedVersion != nil && *expectedVersion != row.Version {
		return false, ErrInstanceChannelProxyConflict
	}

	deleted, err := client.InstanceChannelProxy.Delete().
		Where(
			instancechannelproxy.IDEQ(row.ID),
			instancechannelproxy.VersionEQ(row.Version),
		).
		Exec(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to delete instance channel proxy: %w", err)
	}
	if deleted == 0 {
		return false, ErrInstanceChannelProxyConflict
	}

	svc.reloadChannelsAfterCommit(ctx)

	return true, nil
}
