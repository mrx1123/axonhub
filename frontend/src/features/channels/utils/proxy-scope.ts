// 职责: 实例级渠道代理的读取与表单转换辅助，供代理弹窗、渠道表单与复制流程复用。
// 关联文件:
//
//	internal/server/biz/channel_proxy.go
//	frontend/src/features/channels/data/channels.ts
//	frontend/src/features/channels/components/channels-proxy-dialog.tsx
//	frontend/src/features/channels/components/channels-action-dialog.tsx
//
// 注意事项:
//
//	instance 覆盖优先于渠道共享代理；两者皆无时保持历史默认 environment。
//	URL 代理的密码读取时被掩码，空密码提交依赖后端保留已存密码。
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

// True when the dialog still carries the source channel's saved instance
// override (same type/URL/username and no replacement password). Used when
// duplicating a channel: the backend copies the source override including its
// stored password, so the frontend must not overwrite it with a masked config.
export function instanceOverrideMatchesProxy(override: InstanceProxyOverrideLike, values: ProxyFormValues): boolean {
  const saved = override.proxy;
  if (saved.type !== values.type) {
    return false;
  }
  if (saved.type !== 'url') {
    return true;
  }
  if ((saved.url || '').trim() !== (values.url || '').trim()) {
    return false;
  }
  if ((saved.username || '') !== (values.username || '')) {
    return false;
  }
  // A blank password keeps the stored secret; any typed password is a change.
  return !values.password;
}
