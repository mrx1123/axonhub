'use client';

import { useEffect, useRef, useState } from 'react';
import { z } from 'zod';
import { useForm } from 'react-hook-form';
import { zodResolver } from '@hookform/resolvers/zod';
import { IconPlayerPlay } from '@tabler/icons-react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { usePermissions } from '@/hooks/usePermissions';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Form, FormControl, FormDescription, FormField, FormItem, FormLabel, FormMessage } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import { useProxyPresets, useSaveProxyPreset } from '@/features/system/data/system';
import {
  useDeleteInstanceChannelProxy,
  useInstanceChannelProxy,
  useInstanceInfo,
  useSaveInstanceChannelProxy,
  useUpdateChannel,
  useTestChannel,
  isInstanceChannelProxyConflict,
} from '../data/channels';
import { Channel } from '../data/schema';
import { ErrorDisplay } from '../utils/error-formatter';
import { mergeChannelSettingsForUpdate } from '../utils/merge';
import { buildProxyConfigInput, resolveEffectiveChannelProxy } from '../utils/proxy-scope';

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  currentRow: Channel;
}

// Proxy type enum
export enum ProxyType {
  DISABLED = 'disabled',
  ENVIRONMENT = 'environment',
  URL = 'url',
}

// Proxy configuration schema
const proxyConfigSchema = z
  .object({
    type: z.nativeEnum(ProxyType),
    url: z.string().optional(),
    username: z.string().optional(),
    password: z.string().optional(),
    disableConnectionReuse: z.boolean().optional(),
  })
  .refine(
    (data) => {
      // If type is URL, url field is required
      if (data.type === ProxyType.URL) {
        return !!data.url && data.url.trim() !== '';
      }
      return true;
    },
    {
      message: 'Proxy URL is required when type is URL',
      path: ['url'],
    }
  );

type ProxyConfig = z.infer<typeof proxyConfigSchema>;

export function ChannelsProxyDialog({ open, onOpenChange, currentRow }: Props) {
  const { t } = useTranslation();
  const updateChannel = useUpdateChannel();
  const testChannel = useTestChannel();
  const saveInstanceProxy = useSaveInstanceChannelProxy();
  const deleteInstanceProxy = useDeleteInstanceChannelProxy();
  const {
    data: instanceInfo,
    isLoading: instanceInfoIsLoading,
    isFetching: instanceInfoFetching,
    isError: instanceInfoError,
    refetch: refetchInstanceInfo,
  } = useInstanceInfo(open);
  const instanceInfoLoading = instanceInfoIsLoading || instanceInfoFetching;
  const instanceId = instanceInfo?.instanceId || '';
  const instanceScoped = instanceId !== '';
  const instanceInfoReady = Boolean(instanceInfo) && !instanceInfoLoading && !instanceInfoError;
  const {
    data: instanceProxy,
    isLoading: instanceProxyLoading,
    isFetched: instanceProxyFetched,
  } = useInstanceChannelProxy(currentRow.id, open && instanceScoped);
  const effectiveProxy = resolveEffectiveChannelProxy(instanceScoped ? instanceProxy : null, currentRow.settings?.proxy);
  const hasSavedPassword = Boolean(instanceScoped && instanceProxy?.hasPassword);
  const [isTesting, setIsTesting] = useState(false);
  const { data: proxyPresets = [] } = useProxyPresets();
  const saveProxyPreset = useSaveProxyPreset();
  const { hasSystemScope } = usePermissions();
  const [testResult, setTestResult] = useState<{ success: boolean; message?: string | null; latency?: number } | null>(null);
  const initializedKeyRef = useRef('');

  const form = useForm<ProxyConfig>({
    resolver: zodResolver(proxyConfigSchema),
    defaultValues: {
      type: effectiveProxy.proxy.type as ProxyType,
      url: effectiveProxy.proxy.url || '',
      username: effectiveProxy.proxy.username || '',
      password: hasSavedPassword ? '' : effectiveProxy.proxy.password || '',
      disableConnectionReuse: effectiveProxy.proxy.disableConnectionReuse || false,
    },
  });

  useEffect(() => {
    if (!open) {
      initializedKeyRef.current = '';
      setTestResult(null);
      return;
    }
    if (instanceInfoLoading || instanceInfoError || (instanceScoped && (instanceProxyLoading || !instanceProxyFetched))) {
      return;
    }
    const key = [currentRow.id, instanceId, instanceScoped ? (instanceProxy ? `v${instanceProxy.version}` : 'inherit') : 'shared'].join(
      ':'
    );
    if (initializedKeyRef.current === key) {
      return;
    }
    initializedKeyRef.current = key;
    const proxy = resolveEffectiveChannelProxy(instanceScoped ? instanceProxy : null, currentRow.settings?.proxy);
    form.reset({
      type: proxy.proxy.type as ProxyType,
      url: proxy.proxy.url || '',
      username: proxy.proxy.username || '',
      password: instanceScoped && instanceProxy ? '' : proxy.proxy.password || '',
      disableConnectionReuse: proxy.proxy.disableConnectionReuse || false,
    });
    setTestResult(null);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    open,
    instanceInfoLoading,
    instanceScoped,
    instanceProxyLoading,
    instanceProxyFetched,
    instanceId,
    instanceProxy?.version,
    currentRow.id,
  ]);

  const selectedProxyType = form.watch('type');
  const loading = instanceInfoLoading || instanceInfoError || (instanceScoped && instanceProxyLoading);
  const saving = saveInstanceProxy.isPending || updateChannel.isPending;

  const handlePresetSelect = (presetUrl: string) => {
    const preset = proxyPresets.find((p) => p.url === presetUrl);
    if (preset) {
      form.setValue('type', ProxyType.URL);
      form.setValue('url', preset.url);
      form.setValue('username', preset.username || '');
      form.setValue('password', preset.password || '');
    }
  };

  const savePresetIfAllowed = (values: ProxyConfig) => {
    if (hasSystemScope('write_settings') && values.type === ProxyType.URL && values.url) {
      const existingPreset = proxyPresets.find((p) => p.url === values.url);
      saveProxyPreset.mutate({
        name: existingPreset?.name,
        url: values.url,
        username: values.username || undefined,
        password: values.password || undefined,
      });
    }
  };

  const onSubmit = async (values: ProxyConfig) => {
    // Never silently fall back to the shared channel row when the instance
    // identity could not be resolved (loading or failed).
    if (!instanceInfoReady) {
      toast.error(t('channels.dialogs.proxy.instance.infoError'));
      return;
    }
    const proxyConfig = buildProxyConfigInput(values);
    try {
      if (instanceScoped) {
        // Page edits always target this instance's override, never the shared channel row.
        await saveInstanceProxy.mutateAsync({
          channelID: currentRow.id,
          proxy: proxyConfig,
          expectedVersion: instanceProxy?.version,
        });
        toast.success(t('channels.dialogs.proxy.instance.saveSuccess'));
      } else {
        const nextSettings = mergeChannelSettingsForUpdate(currentRow.settings, {
          proxy: proxyConfig,
        });
        await updateChannel.mutateAsync({
          id: currentRow.id,
          input: {
            settings: nextSettings,
          },
        });
        toast.success(t('channels.messages.updateSuccess'));
      }
      savePresetIfAllowed(values);
      onOpenChange(false);
    } catch (error) {
      if (isInstanceChannelProxyConflict(error)) {
        toast.error(t('channels.dialogs.proxy.instance.conflict'));
        return;
      }
      const message = error instanceof Error ? error.message : '';
      toast.error(message || t('common.errors.internalServerError'));
    }
  };

  const handleRestore = async () => {
    if (!instanceScoped || !instanceProxy) {
      return;
    }
    try {
      await deleteInstanceProxy.mutateAsync({
        channelID: currentRow.id,
        expectedVersion: instanceProxy.version,
      });
      toast.success(t('channels.dialogs.proxy.instance.restoreSuccess'));
    } catch (error) {
      if (isInstanceChannelProxyConflict(error)) {
        toast.error(t('channels.dialogs.proxy.instance.conflict'));
        return;
      }
      const message = error instanceof Error ? error.message : '';
      toast.error(message || t('common.errors.internalServerError'));
    }
  };

  const handleTest = async () => {
    if (!instanceInfoReady) {
      toast.error(t('channels.dialogs.proxy.instance.infoError'));
      return;
    }
    setIsTesting(true);
    setTestResult(null);

    try {
      // The test endpoint resolves the saved effective proxy (instance override
      // first, shared channel proxy otherwise), so a stored password never has
      // to be echoed back to the browser.
      const result = await testChannel.mutateAsync({
        channelID: currentRow.id,
        modelID: currentRow.defaultTestModel,
      });

      setTestResult({
        success: result.success,
        message: result.success ? result.message : result.error || 'Unknown error',
        latency: result.latency,
      });

      if (result.success) {
        toast.success(t('channels.dialogs.proxy.testSuccess'));
      } else {
        toast.error(result.error || t('channels.dialogs.proxy.testFailed'));
      }
    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : 'Unknown error';
      setTestResult({
        success: false,
        message: errorMessage,
      });
      toast.error(errorMessage);
    } finally {
      setIsTesting(false);
    }
  };

  return (
    <Dialog
      open={open}
      onOpenChange={(state) => {
        if (!state) {
          form.reset();
          setTestResult(null);
        }
        onOpenChange(state);
      }}
    >
      <DialogContent className='sm:max-w-2xl'>
        <DialogHeader className='text-left'>
          <DialogTitle>{t('channels.dialogs.proxy.title')}</DialogTitle>
          <DialogDescription>{t('channels.dialogs.proxy.description', { name: currentRow.name })}</DialogDescription>
        </DialogHeader>

        <div className='space-y-6'>
          <Card>
            <CardHeader>
              <CardTitle className='text-lg'>{t('channels.dialogs.proxy.config.title')}</CardTitle>
              <CardDescription>{t('channels.dialogs.proxy.config.description')}</CardDescription>
            </CardHeader>
            <CardContent>
              {instanceInfoError && !instanceInfoLoading && (
                <div className='border-destructive/40 bg-destructive/5 text-destructive mb-4 flex flex-wrap items-center gap-2 rounded-md border p-3 text-xs'>
                  <span>{t('channels.dialogs.proxy.instance.infoError')}</span>
                  <Button type='button' variant='outline' size='sm' onClick={() => refetchInstanceInfo()}>
                    {t('channels.dialogs.proxy.instance.retry')}
                  </Button>
                </div>
              )}
              {instanceInfoLoading && (
                <div className='bg-muted/40 mb-4 rounded-md border p-3 text-xs'>
                  {t('channels.dialogs.proxy.instance.infoLoading')}
                </div>
              )}
              {instanceScoped && (
                <div className='bg-muted/40 mb-4 space-y-1 rounded-md border p-3 text-xs'>
                  <p className='font-medium'>{t('channels.dialogs.proxy.instance.scopedHint', { id: instanceId })}</p>
                  {instanceProxy && (
                    <p className='text-muted-foreground'>
                      {t('channels.dialogs.proxy.instance.instanceOverrideHint', { version: instanceProxy.version })}
                    </p>
                  )}
                </div>
              )}
              <Form {...form}>
                <form className='space-y-4'>
                  <FormField
                    control={form.control}
                    name='type'
                    render={({ field }) => (
                      <FormItem>
                        <FormLabel>{t('channels.dialogs.proxy.fields.type.label')}</FormLabel>
                        <Select onValueChange={field.onChange} value={field.value} disabled={loading}>
                          <FormControl>
                            <SelectTrigger>
                              <SelectValue placeholder={t('channels.dialogs.proxy.fields.type.placeholder')} />
                            </SelectTrigger>
                          </FormControl>
                          <SelectContent>
                            <SelectItem value={ProxyType.DISABLED}>{t('channels.dialogs.proxy.types.disabled')}</SelectItem>
                            <SelectItem value={ProxyType.ENVIRONMENT}>{t('channels.dialogs.proxy.types.environment')}</SelectItem>
                            <SelectItem value={ProxyType.URL}>{t('channels.dialogs.proxy.types.url')}</SelectItem>
                          </SelectContent>
                        </Select>
                        <FormMessage />
                      </FormItem>
                    )}
                  />

                  {selectedProxyType === ProxyType.URL && proxyPresets.length > 0 && (
                    <FormItem>
                      <FormLabel>{t('channels.dialogs.proxy.presets.label')}</FormLabel>
                      <Select onValueChange={handlePresetSelect}>
                        <FormControl>
                          <SelectTrigger>
                            <SelectValue placeholder={t('channels.dialogs.proxy.presets.placeholder')} />
                          </SelectTrigger>
                        </FormControl>
                        <SelectContent>
                          {proxyPresets.map((preset) => (
                            <SelectItem key={preset.url} value={preset.url}>
                              {preset.name || preset.url}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    </FormItem>
                  )}

                  {selectedProxyType === ProxyType.URL && (
                    <>
                      <FormField
                        control={form.control}
                        name='url'
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>{t('channels.dialogs.proxy.fields.url.label')}</FormLabel>
                            <FormControl>
                              <Input placeholder={t('channels.dialogs.proxy.fields.url.placeholder')} {...field} />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />

                      <FormField
                        control={form.control}
                        name='username'
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>{t('channels.dialogs.proxy.fields.username.label')}</FormLabel>
                            <FormControl>
                              <Input placeholder={t('channels.dialogs.proxy.fields.username.placeholder')} {...field} />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />

                      <FormField
                        control={form.control}
                        name='password'
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>{t('channels.dialogs.proxy.fields.password.label')}</FormLabel>
                            <FormControl>
                              <Input
                                type='password'
                                placeholder={
                                  hasSavedPassword
                                    ? t('channels.dialogs.proxy.instance.passwordSavedPlaceholder')
                                    : t('channels.dialogs.proxy.fields.password.placeholder')
                                }
                                {...field}
                              />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />

                      <FormField
                        control={form.control}
                        name='disableConnectionReuse'
                        render={({ field }) => (
                          <FormItem className='flex flex-row items-center justify-between gap-4 rounded-md border p-3'>
                            <div className='space-y-0.5'>
                              <FormLabel>{t('channels.dialogs.proxy.fields.disableConnectionReuse.label')}</FormLabel>
                              <FormDescription>{t('channels.dialogs.proxy.fields.disableConnectionReuse.description')}</FormDescription>
                            </div>
                            <FormControl>
                              <Switch checked={field.value} onCheckedChange={field.onChange} />
                            </FormControl>
                          </FormItem>
                        )}
                      />
                    </>
                  )}

                  {selectedProxyType === ProxyType.ENVIRONMENT && (
                    <div className='text-muted-foreground rounded-md border p-3 text-sm'>{t('channels.dialogs.proxy.environmentHint')}</div>
                  )}

                  {selectedProxyType === ProxyType.DISABLED && (
                    <div className='text-muted-foreground rounded-md border p-3 text-sm'>{t('channels.dialogs.proxy.disabledHint')}</div>
                  )}
                </form>
              </Form>
            </CardContent>
          </Card>

          {/* Test Result Card */}
          {testResult && (
            <Card className={testResult.success ? 'border-green-200' : 'border-red-200'}>
              <CardHeader>
                <CardTitle className={`text-lg ${testResult.success ? 'text-green-800' : 'text-red-800'}`}>
                  {testResult.success ? t('channels.dialogs.proxy.testSuccess') : t('channels.dialogs.proxy.testFailed')}
                </CardTitle>
              </CardHeader>
              <CardContent>
                {testResult.latency && (
                  <p className='text-sm'>
                    <span className='font-medium'>{t('channels.dialogs.proxy.latency')}:</span> {testResult.latency.toFixed(2)}s
                  </p>
                )}
                {testResult.message && (
                  <div className='mt-2'>
                    <ErrorDisplay error={testResult.message} />
                  </div>
                )}
              </CardContent>
            </Card>
          )}
        </div>

        <DialogFooter className='sm:justify-between'>
          <div className='flex flex-wrap items-center gap-2'>
            <Button type='button' variant='outline' onClick={handleTest} disabled={isTesting || testChannel.isPending || loading}>
              <IconPlayerPlay className='mr-2 h-4 w-4' />
              {isTesting ? t('channels.dialogs.proxy.testing') : t('channels.dialogs.proxy.test')}
            </Button>
            {instanceScoped && instanceProxy && (
              <Button type='button' variant='ghost' onClick={handleRestore} disabled={deleteInstanceProxy.isPending || loading}>
                {t('channels.dialogs.proxy.instance.restore')}
              </Button>
            )}
            <span className='text-muted-foreground text-xs'>{t('channels.dialogs.proxy.instance.testSavedHint')}</span>
          </div>
          <div className='flex gap-2'>
            <Button type='button' variant='outline' onClick={() => onOpenChange(false)}>
              {t('common.buttons.cancel')}
            </Button>
            <Button type='button' onClick={form.handleSubmit(onSubmit)} disabled={saving || loading}>
              {saving ? t('common.buttons.saving') : t('common.buttons.save')}
            </Button>
          </div>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
