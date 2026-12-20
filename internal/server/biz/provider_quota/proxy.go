package provider_quota

import (
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/llm/httpclient"
)

// ChannelProxyResolver resolves the effective proxy for a channel, including
// instance-local overrides configured on this node. Nil falls back to the
// channel's shared settings.
type ChannelProxyResolver func(ch *ent.Channel) *httpclient.ProxyConfig

func resolveProxy(ch *ent.Channel, resolver ChannelProxyResolver) *httpclient.ProxyConfig {
	if resolver != nil {
		return resolver(ch)
	}

	if ch.Settings != nil {
		return ch.Settings.Proxy
	}

	return nil
}

// proxyAware is implemented by quota checkers that honor the instance-local
// channel proxy override.
type proxyAware interface {
	SetChannelProxyResolver(ChannelProxyResolver)
}
