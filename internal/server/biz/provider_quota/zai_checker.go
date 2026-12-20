package provider_quota

import (
	"context"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/llm/httpclient"
)

const zaiDefaultQuotaBaseURL = "https://api.z.ai"

type ZaiQuotaChecker struct {
	httpClient    *httpclient.HttpClient
	proxyResolver ChannelProxyResolver
}

func NewZaiQuotaChecker(httpClient *httpclient.HttpClient) *ZaiQuotaChecker {
	return &ZaiQuotaChecker{httpClient: httpClient}
}

func (c *ZaiQuotaChecker) SetChannelProxyResolver(resolver ChannelProxyResolver) {
	c.proxyResolver = resolver
}

func (c *ZaiQuotaChecker) CheckQuota(ctx context.Context, ch *ent.Channel) (QuotaData, error) {
	return collectZhipuFamilyQuota(ctx, c.httpClient, c.proxyResolver, ch, "zai", zaiDefaultQuotaBaseURL+"/api/monitor/usage/quota/limit")
}

func (c *ZaiQuotaChecker) SupportsChannel(ch *ent.Channel) bool {
	return ch.Type == channel.TypeZai ||
		ch.Type == channel.TypeZaiAnthropic
}

// parseZaiQuotaResponse parses a single-account Z.ai payload.
func parseZaiQuotaResponse(body []byte) (QuotaData, error) {
	return parseZhipuFamilyQuotaResponse(body, "zai")
}
