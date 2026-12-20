import type { ProxyConfig } from '../data/schema';

export interface InstanceProxyOverrideLike {
  proxy: ProxyConfig;
  hasPassword: boolean;
}

export interface EffectiveChannelProxy {
  proxy: ProxyConfig;
  hasPassword: boolean;
  source: 'instance' | 'shared';
}

// Reads the effective channel proxy for this AxonHub instance: the instance
// override wins; without an override the shared channel proxy is used, and the
// historical default (environment) applies when the channel has none.
export function resolveEffectiveChannelProxy(
  override: InstanceProxyOverrideLike | null | undefined,
  channelProxy: ProxyConfig | null | undefined
): EffectiveChannelProxy {
  if (override) {
    return { proxy: override.proxy, hasPassword: override.hasPassword, source: 'instance' };
  }
  if (channelProxy) {
    return { proxy: channelProxy, hasPassword: Boolean(channelProxy.password), source: 'shared' };
  }
  return { proxy: { type: 'environment' }, hasPassword: false, source: 'shared' };
}

export interface ProxyFormValues {
  type: ProxyConfig['type'];
  url?: string;
  username?: string;
  password?: string;
  disableConnectionReuse?: boolean;
}

// Converts dialog values into the GraphQL ProxyConfigInput. A blank password is
// omitted so the backend keeps the already stored secret when updating.
export function buildProxyConfigInput(values: ProxyFormValues): ProxyConfig {
  if (values.type !== 'url') {
    return { type: values.type };
  }
  return {
    type: values.type,
    url: values.url,
    username: values.username || undefined,
    password: values.password || undefined,
    disableConnectionReuse: values.disableConnectionReuse,
  };
}

// New channels always start without a shared proxy. Creating an explicit
// instance override is only needed when the creator chose something other than
// the historical environment default.
export function shouldSaveInstanceOverrideOnCreate(proxy: ProxyConfig): boolean {
  return proxy.type !== 'environment';
}
