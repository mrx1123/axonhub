// 职责: OAuth/SSO REST 请求按 channel_id 解析当前实例已存代理，避免前端回传掩码密码或丢失 disabled 覆盖。
// 关联文件:
//
//	internal/server/biz/channel_proxy.go
//	internal/server/api/codex.go
//	internal/server/api/claudecode.go
//	internal/server/api/xai.go
//	internal/server/api/antigravity.go
//
// 注意事项:
//
//	没有 channel_id 时保持原行为，直接使用请求里的可选 proxy（新渠道/未保存表单）。
//	显式传入 channel_id 但渠道不存在或解析失败必须报错，不能静默回退到无代理/共享代理。
package api

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/server/biz"
	"github.com/looplj/axonhub/llm/httpclient"
)

func parseChannelID(raw string) (*int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if strings.HasPrefix(trimmed, "gid://axonhub/") {
		guid, err := objects.ParseGUID(trimmed)
		if err != nil {
			return nil, fmt.Errorf("invalid channel_id: %w", err)
		}
		if guid.Type != "Channel" && guid.Type != "channel" {
			return nil, fmt.Errorf("invalid channel_id: unexpected type %q", guid.Type)
		}
		if guid.ID <= 0 {
			return nil, errors.New("invalid channel_id: must be positive")
		}

		return &guid.ID, nil
	}

	id, err := strconv.Atoi(trimmed)
	if err != nil || id <= 0 {
		return nil, fmt.Errorf("invalid channel_id %q", trimmed)
	}

	return &id, nil
}

// mergeOAuthProxy combines the stored effective proxy for an existing channel
// with the optional form proxy sent by the browser. A stored disabled override
// always wins; a stored URL proxy keeps its stored password when the form only
// repeats URL/username with a masked blank password. Unsaved form changes to a
// non-disabled type remain usable for new channels or proxy edits in progress.
func mergeOAuthProxy(stored, requested *httpclient.ProxyConfig) *httpclient.ProxyConfig {
	if stored == nil {
		return requested
	}
	if stored.Type == httpclient.ProxyTypeDisabled {
		return stored
	}
	if stored.Type == httpclient.ProxyTypeURL {
		if requested == nil || requested.Type == httpclient.ProxyTypeEnvironment {
			return stored
		}
		if requested.Type == httpclient.ProxyTypeURL && strings.TrimSpace(requested.URL) != "" {
			merged := *requested
			if merged.Password == "" &&
				strings.TrimSpace(merged.URL) == strings.TrimSpace(stored.URL) &&
				(merged.Username == "" || merged.Username == stored.Username) {
				merged.Username = stored.Username
				merged.Password = stored.Password
				if !merged.DisableConnectionReuse {
					merged.DisableConnectionReuse = stored.DisableConnectionReuse
				}
			}

			return &merged
		}

		return requested
	}
	if requested != nil {
		return requested
	}

	return stored
}

func resolveOAuthProxy(ctx context.Context, channels *biz.ChannelService, rawChannelID string, requested *httpclient.ProxyConfig) (*httpclient.ProxyConfig, error) {
	channelID, err := parseChannelID(rawChannelID)
	if err != nil {
		return nil, err
	}
	if channelID == nil {
		return requested, nil
	}
	if channels == nil {
		return nil, errors.New("channel proxy resolution is unavailable")
	}
	stored, err := channels.ResolveChannelProxyByID(ctx, *channelID)
	if err != nil {
		return nil, err
	}

	return mergeOAuthProxy(stored, requested), nil
}

func withOAuthProxy(ctx context.Context, base *httpclient.HttpClient, channels *biz.ChannelService, rawChannelID string, requested *httpclient.ProxyConfig) (*httpclient.HttpClient, error) {
	proxy, err := resolveOAuthProxy(ctx, channels, rawChannelID, requested)
	if err != nil {
		return nil, err
	}
	if proxy == nil {
		return base, nil
	}

	return base.WithProxy(proxy), nil
}
