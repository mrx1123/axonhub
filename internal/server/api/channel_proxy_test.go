package api

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/llm/httpclient"
)

func TestParseOAuthChannelID(t *testing.T) {
	raw, err := parseChannelID("")
	require.NoError(t, err)
	require.Nil(t, raw)

	raw, err = parseChannelID("73")
	require.NoError(t, err)
	require.NotNil(t, raw)
	require.Equal(t, 73, *raw)

	raw, err = parseChannelID("gid://axonhub/Channel/73")
	require.NoError(t, err)
	require.Equal(t, 73, *raw)

	for _, invalid := range []string{"0", "-1", "abc", "gid://axonhub/Other/73", "gid://axonhub/Channel/x"} {
		_, err := parseChannelID(invalid)
		require.Error(t, err, invalid)
	}
}

func TestMergeOAuthProxyStoredSemantics(t *testing.T) {
	storedURL := &httpclient.ProxyConfig{
		Type:     httpclient.ProxyTypeURL,
		URL:      "socks5h://10.20.20.1:8443",
		Username: "ma",
		Password: "stored-secret",
	}

	// Saved disabled override wins over any form proxy.
	disabled := &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled}
	require.Same(t, disabled, mergeOAuthProxy(disabled, storedURL))
	require.Same(t, disabled, mergeOAuthProxy(disabled, nil))

	// A saved URL keeps its stored password when the form repeats URL/username
	// with a masked blank password.
	formURL := &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: storedURL.URL, Username: "ma"}
	merged := mergeOAuthProxy(storedURL, formURL)
	require.Equal(t, storedURL.URL, merged.URL)
	require.Equal(t, "ma", merged.Username)
	require.Equal(t, "stored-secret", merged.Password)
	require.NotSame(t, formURL, merged, "merging must not mutate the request payload")

	// A different URL keeps the form's own password (or blank), never the old secret.
	different := mergeOAuthProxy(storedURL, &httpclient.ProxyConfig{Type: httpclient.ProxyTypeURL, URL: "socks5h://127.0.0.1:1"})
	require.Equal(t, "socks5h://127.0.0.1:1", different.URL)
	require.Empty(t, different.Password)

	// No form proxy resolves to the saved URL proxy with its password intact.
	require.Same(t, storedURL, mergeOAuthProxy(storedURL, nil))

	// A saved environment proxy yields to an explicit form proxy, otherwise
	// resolves to the saved value.
	environment := &httpclient.ProxyConfig{Type: httpclient.ProxyTypeEnvironment}
	require.Same(t, formURL, mergeOAuthProxy(environment, formURL))
	require.Same(t, environment, mergeOAuthProxy(environment, nil))

	// No saved proxy keeps the form proxy; no proxy at all stays nil (environment default).
	require.Same(t, formURL, mergeOAuthProxy(nil, formURL))
	require.Nil(t, mergeOAuthProxy(nil, nil))
}

func TestResolveOAuthProxyChannelIDErrors(t *testing.T) {
	requested := &httpclient.ProxyConfig{Type: httpclient.ProxyTypeDisabled}
	proxy, err := resolveOAuthProxy(context.Background(), nil, "", requested)
	require.NoError(t, err)
	require.Same(t, requested, proxy)

	_, err = resolveOAuthProxy(context.Background(), nil, "gid://axonhub/Channel/73", requested)
	require.ErrorContains(t, err, "unavailable")

	_, err = resolveOAuthProxy(context.Background(), nil, "not-a-channel", requested)
	require.ErrorContains(t, err, "invalid channel_id")
}
