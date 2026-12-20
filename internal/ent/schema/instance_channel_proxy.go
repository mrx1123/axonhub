// 职责: 定义仅当前实例生效的渠道代理覆盖行（instance_channel_proxies）的存储结构。
// 关联文件:
//
//	internal/server/biz/channel_proxy.go
//	internal/server/biz/channel.go
//
// 注意事项:
//
//	行存在即覆盖，没有行回落到渠道自身的 settings.proxy；密码与渠道代理同等落库（Sensitive）。
//	删除渠道为软删除，不会触发数据库级联，业务层负责按 channel_id 清理本表行。
package schema

import (
	"entgo.io/contrib/entgql"
	"entgo.io/ent"
	"entgo.io/ent/schema"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/index"

	"github.com/looplj/axonhub/internal/objects"
)

type InstanceChannelProxy struct {
	ent.Schema
}

func (InstanceChannelProxy) Mixin() []ent.Mixin {
	return []ent.Mixin{
		TimeMixin{},
	}
}

func (InstanceChannelProxy) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("instance_id", "channel_id").
			StorageKey("instance_channel_proxies_by_instance_channel").
			Unique(),
		index.Fields("channel_id").
			StorageKey("instance_channel_proxies_by_channel"),
	}
}

func (InstanceChannelProxy) Annotations() []schema.Annotation {
	return []schema.Annotation{entgql.Skip(entgql.SkipAll)}
}

func (InstanceChannelProxy) Fields() []ent.Field {
	return []ent.Field{
		field.String("instance_id").
			Immutable().
			NotEmpty().
			MaxLen(128),
		field.Int("channel_id").
			Immutable(),
		field.JSON("proxy", &objects.ProxyConfig{}).
			Sensitive(),
		field.Int("version").
			Default(1),
		field.String("updated_by").
			Optional().
			Default("").
			MaxLen(255),
	}
}
