// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

// 操作实现用类型标识具体业务，权限掩码由操作另行提供。
enum RGWOpType {
  // 零值表示尚未识别具体操作。
  RGW_OP_UNKNOWN = 0,
  // 读取对象内容，数据过滤器可在下行路径参与处理。
  RGW_OP_GET_OBJ,
  // 枚举可见的桶，区别于列举单桶内的对象。
  RGW_OP_LIST_BUCKETS,
  // 取得账户级统计信息。
  RGW_OP_STAT_ACCOUNT,
  // 在选定桶内按请求条件枚举对象。
  RGW_OP_LIST_BUCKET,
  // 查询桶访问日志的投递配置。
  RGW_OP_GET_BUCKET_LOGGING,
  // 获取桶所在位置，供客户端选择访问区域。
  RGW_OP_GET_BUCKET_LOCATION,
  // 读取桶当前的版本控制状态。
  RGW_OP_GET_BUCKET_VERSIONING,
  // 变更桶的版本控制设置，影响后续对象版本处理。
  RGW_OP_SET_BUCKET_VERSIONING,
  // 查询静态网站托管规则。
  RGW_OP_GET_BUCKET_WEBSITE,
  // 设置桶的网站入口和错误页面等规则。
  RGW_OP_SET_BUCKET_WEBSITE,
  // 查询单桶状态，无需枚举对象内容。
  RGW_OP_STAT_BUCKET,
  // 在目标租户下创建桶。
  RGW_OP_CREATE_BUCKET,
  // 删除桶资源，区别于清除其中的某个对象。
  RGW_OP_DELETE_BUCKET,
  // 写入对象，上传数据阶段可接入脚本过滤器。
  RGW_OP_PUT_OBJ,
  // 只查询对象状态和元数据。
  RGW_OP_STAT_OBJ,
  // 通过表单提交对象，参数来源与直接写入不同。
  RGW_OP_POST_OBJ,
  // 修改账户级元数据。
  RGW_OP_PUT_METADATA_ACCOUNT,
  // 修改指定桶的元数据。
  RGW_OP_PUT_METADATA_BUCKET,
  // 修改目标对象的元数据。
  RGW_OP_PUT_METADATA_OBJECT,
  // 标识临时访问地址相关的设置操作。
  RGW_OP_SET_TEMPURL,
  // 请求恢复归档对象的可访问副本。
  RGW_OP_RESTORE_OBJ,
  // 删除单个键或指定版本。
  RGW_OP_DELETE_OBJ,
  // 复制对象，需要区分读取来源与写入目标。
  RGW_OP_COPY_OBJ,
  // 读取目标资源的访问控制列表。
  RGW_OP_GET_ACLS,
  // 更新资源授权条目，区别于写入策略文档。
  RGW_OP_PUT_ACLS,
  // 按请求选择对象属性，例如校验和或分段信息。
  RGW_OP_GET_OBJ_ATTRS,
  // 读取桶的跨域访问配置。
  RGW_OP_GET_CORS,
  // 写入允许的来源、方法等跨域规则。
  RGW_OP_PUT_CORS,
  // 移除桶上的跨域配置。
  RGW_OP_DELETE_CORS,
  // 跨域预检在通用处理流程中有专门的初始化错误分支。
  RGW_OP_OPTIONS_CORS,
  // 查询桶的默认加密规则。
  RGW_OP_GET_BUCKET_ENCRYPTION,
  // 配置后续写入使用的桶级默认加密。
  RGW_OP_PUT_BUCKET_ENCRYPTION,
  // 删除默认加密配置，不在此重写已有对象。
  RGW_OP_DELETE_BUCKET_ENCRYPTION,
  // 查询请求费用由哪一方承担。
  RGW_OP_GET_REQUEST_PAYMENT,
  // 设置桶的请求付费模式。
  RGW_OP_SET_REQUEST_PAYMENT,
  // 创建分段上传会话，后续请求用上传标识关联。
  RGW_OP_INIT_MULTIPART,
  // 以段号和实体标签清单请求合并已上传分段。
  RGW_OP_COMPLETE_MULTIPART,
  // 终止指定上传会话，放弃未完成的分段上传。
  RGW_OP_ABORT_MULTIPART,
  // 列举一次上传会话中已经提交的分段。
  RGW_OP_LIST_MULTIPART,
  // 枚举桶内尚未完成的上传会话。
  RGW_OP_LIST_BUCKET_MULTIPARTS,
  // 同桶批量删除跳过通用请求脚本，单项路径只接入 postAuth 和 postRequest。
  RGW_OP_DELETE_MULTI_OBJ,
  // 批量路径删除可涉及不同桶，使用独立的权限检查流程。
  RGW_OP_BULK_DELETE,
  // 保留给键列表读取的操作标识。
  RGW_OP_GET_KEYS,
  // 读取扩展属性集合。
  RGW_OP_GET_ATTRS,
  // 移除指定的扩展属性。
  RGW_OP_DELETE_ATTRS,
  // 写入或更新扩展属性。
  RGW_OP_SET_ATTRS,
  // 获取跨域策略文件，区别于桶的跨域规则接口。
  RGW_OP_GET_CROSS_DOMAIN_POLICY,
  RGW_OP_GET_HEALTH_CHECK,
  // 查询网关公开的能力信息。
  RGW_OP_GET_INFO,
  // 写入桶资源策略文档。
  RGW_OP_PUT_BUCKET_POLICY,
  // 读取当前桶策略正文。
  RGW_OP_GET_BUCKET_POLICY,
  // 删除桶策略，区别于删除桶本身。
  RGW_OP_DELETE_BUCKET_POLICY,
  // 写入对象或指定版本的标签集。
  RGW_OP_PUT_OBJ_TAGGING,
  // 读取目标对象版本的标签。
  RGW_OP_GET_OBJ_TAGGING,
  // 清除对象标签，保留对象数据。
  RGW_OP_DELETE_OBJ_TAGGING,
  // 配置桶内对象的生命周期规则。
  RGW_OP_PUT_LC,
  // 查询桶上生效的生命周期配置。
  RGW_OP_GET_LC,
  // 移除桶的生命周期规则。
  RGW_OP_DELETE_LC,
  // 写入桶级对象锁配置及默认保留设置。
  RGW_OP_PUT_BUCKET_OBJ_LOCK,
  // 查询桶的对象锁配置。
  RGW_OP_GET_BUCKET_OBJ_LOCK,
  // 为目标对象版本设置保留模式和期限。
  RGW_OP_PUT_OBJ_RETENTION,
  // 读取对象版本的保留要求。
  RGW_OP_GET_OBJ_RETENTION,
  // 设置或解除对象版本的法律保留状态。
  RGW_OP_PUT_OBJ_LEGAL_HOLD,
  // 查询该版本是否处于法律保留状态。
  RGW_OP_GET_OBJ_LEGAL_HOLD,
  // 设置桶内新对象的所有权控制规则。
  RGW_OP_PUT_BUCKET_OWNERSHIP_CONTROLS,
  // 读取桶当前的所有权控制设置。
  RGW_OP_GET_BUCKET_OWNERSHIP_CONTROLS,
  // 移除桶上的所有权控制配置。
  RGW_OP_DELETE_BUCKET_OWNERSHIP_CONTROLS,
  // IAM
  // 为用户写入具名内联策略。
  RGW_OP_PUT_USER_POLICY,
  // 按名称读取用户内联策略正文。
  RGW_OP_GET_USER_POLICY,
  // 枚举用户直接持有的内联策略名称。
  RGW_OP_LIST_USER_POLICIES,
  // 删除指定用户的内联策略。
  RGW_OP_DELETE_USER_POLICY,
  // 将独立管理的策略关联到用户。
  RGW_OP_ATTACH_USER_POLICY,
  // 解除用户与托管策略的关联，策略本身仍独立存在。
  RGW_OP_DETACH_USER_POLICY,
  // 列举用户附加的托管策略。
  RGW_OP_LIST_ATTACHED_USER_POLICIES,
  // 创建可被扮演的角色并指定信任关系。
  RGW_OP_CREATE_ROLE,
  // 删除角色主体。
  RGW_OP_DELETE_ROLE,
  // 按角色名查询角色资料。
  RGW_OP_GET_ROLE,
  // 修改哪些主体可以扮演该角色的信任策略。
  RGW_OP_MODIFY_ROLE_TRUST_POLICY,
  // 枚举账户中的角色。
  RGW_OP_LIST_ROLES,
  // 为角色写入规定可执行动作的内联策略。
  RGW_OP_PUT_ROLE_POLICY,
  // 查询角色的一份具名权限策略。
  RGW_OP_GET_ROLE_POLICY,
  // 枚举角色内联策略名称。
  RGW_OP_LIST_ROLE_POLICIES,
  // 移除指定角色的内联权限策略。
  RGW_OP_DELETE_ROLE_POLICY,
  // 将托管策略附加到角色。
  RGW_OP_ATTACH_ROLE_POLICY,
  // 解除角色与托管策略的关联。
  RGW_OP_DETACH_ROLE_POLICY,
  // 枚举角色附加的托管策略。
  RGW_OP_LIST_ATTACHED_ROLE_POLICIES,
  // 为角色添加或覆盖标签。
  RGW_OP_TAG_ROLE,
  // 查询角色标签集合。
  RGW_OP_LIST_ROLE_TAGS,
  // 按键移除角色标签。
  RGW_OP_UNTAG_ROLE,
  // 更新角色属性，信任策略另有修改入口。
  RGW_OP_UPDATE_ROLE,
  // 在账户下建立用户主体。
  RGW_OP_CREATE_USER,
  // 查询用户身份资料。
  RGW_OP_GET_USER,
  // 修改已有用户的属性。
  RGW_OP_UPDATE_USER,
  // 删除用户主体，区别于撤销单个访问密钥。
  RGW_OP_DELETE_USER,
  // 枚举账户内的用户。
  RGW_OP_LIST_USERS,
  // 为用户签发新的访问密钥。
  RGW_OP_CREATE_ACCESS_KEY,
  // 变更已有访问密钥的启用状态。
  RGW_OP_UPDATE_ACCESS_KEY,
  // 撤销指定访问密钥。
  RGW_OP_DELETE_ACCESS_KEY,
  // 列举用户访问密钥的标识及状态。
  RGW_OP_LIST_ACCESS_KEYS,
  // 创建用于集中授权的用户组。
  RGW_OP_CREATE_GROUP,
  // 查询用户组及其成员。
  RGW_OP_GET_GROUP,
  // 更新用户组属性，成员关系有独立操作。
  RGW_OP_UPDATE_GROUP,
  // 删除用户组主体。
  RGW_OP_DELETE_GROUP,
  // 枚举账户中的用户组。
  RGW_OP_LIST_GROUPS,
  // 建立用户与组之间的成员关系。
  RGW_OP_ADD_USER_TO_GROUP,
  // 移除成员关系，保留用户主体。
  RGW_OP_REMOVE_USER_FROM_GROUP,
  // 从用户反查其所属各组。
  RGW_OP_LIST_GROUPS_FOR_USER,
  // 为用户组写入内联权限策略。
  RGW_OP_PUT_GROUP_POLICY,
  // 读取用户组的具名内联策略。
  RGW_OP_GET_GROUP_POLICY,
  // 枚举用户组内联策略名称。
  RGW_OP_LIST_GROUP_POLICIES,
  // 移除用户组的一份内联策略。
  RGW_OP_DELETE_GROUP_POLICY,
  // 将托管策略关联到组，供成员共享授权。
  RGW_OP_ATTACH_GROUP_POLICY,
  // 解除组与托管策略的关联。
  RGW_OP_DETACH_GROUP_POLICY,
  // 枚举用户组附加的托管策略。
  RGW_OP_LIST_ATTACHED_GROUP_POLICIES,
  // 写入源桶的访问日志投递设置。
  RGW_OP_PUT_BUCKET_LOGGING,
  // 处理桶日志提交请求，涉及目标桶的授权检查。
  RGW_OP_POST_BUCKET_LOGGING,
  // 汇总账户下的身份管理资源数量。
  RGW_OP_GET_ACCOUNT_SUMMARY,
  /* rgw specific */
  // 通过管理接口修改网关元数据记录。
  RGW_OP_ADMIN_SET_METADATA,
  // 查询对象在存储层的布局信息。
  RGW_OP_GET_OBJ_LAYOUT,
  // 一次上传多个条目，区别于把单个对象拆成多段。
  RGW_OP_BULK_UPLOAD,
  // 按元数据条件查找对象。
  RGW_OP_METADATA_SEARCH,
  // 为指定桶配置可搜索的元数据。
  RGW_OP_CONFIG_BUCKET_META_SEARCH,
  // 查询桶的元数据搜索配置。
  RGW_OP_GET_BUCKET_META_SEARCH,
  // 删除搜索配置，保留桶本身。
  RGW_OP_DEL_BUCKET_META_SEARCH,
  // 通知同步端有数据日志需要处理。
  RGW_OP_SYNC_DATALOG_NOTIFY,
  // 按分片解码带代数的变更键，唤醒来源区域对应的数据同步任务。
  RGW_OP_SYNC_DATALOG_NOTIFY2,
  // 将元数据日志变更通知同步端。
  RGW_OP_SYNC_MDLOG_NOTIFY,
  // 提交多站点配置周期信息。
  RGW_OP_PERIOD_POST,
  /* sts specific*/
  // 查询当前凭证所代表的调用者身份。
  RGW_STS_GET_CALLER_IDENTITY,
  // 通过角色信任关系取得临时会话凭证。
  RGW_STS_ASSUME_ROLE,
  // 为调用身份申请临时会话令牌。
  RGW_STS_GET_SESSION_TOKEN,
  // 使用外部身份令牌申请角色会话。
  RGW_STS_ASSUME_ROLE_WEB_IDENTITY,
  /* pubsub */
  // 创建接收事件发布的主题。
  RGW_OP_PUBSUB_TOPIC_CREATE,
  // 枚举可用的事件主题。
  RGW_OP_PUBSUB_TOPICS_LIST,
  // 查询指定主题的属性。
  RGW_OP_PUBSUB_TOPIC_GET,
  // 更新主题的投递属性。
  RGW_OP_PUBSUB_TOPIC_SET,
  // 删除事件主题。
  RGW_OP_PUBSUB_TOPIC_DELETE,
  // 在主题上建立订阅。
  RGW_OP_PUBSUB_SUB_CREATE,
  // 查询指定订阅的配置。
  RGW_OP_PUBSUB_SUB_GET,
  // 移除订阅关系。
  RGW_OP_PUBSUB_SUB_DELETE,
  // 拉取订阅中待消费的事件。
  RGW_OP_PUBSUB_SUB_PULL,
  // 确认已消费的订阅事件。
  RGW_OP_PUBSUB_SUB_ACK,
  // 建立桶事件到主题的通知规则。
  RGW_OP_PUBSUB_NOTIF_CREATE,
  // 移除指定事件通知规则。
  RGW_OP_PUBSUB_NOTIF_DELETE,
  // 枚举桶关联的通知配置。
  RGW_OP_PUBSUB_NOTIF_LIST,
  // 查询桶本身的标签，区别于对象标签。
  RGW_OP_GET_BUCKET_TAGGING,
  // 为桶写入标签集合。
  RGW_OP_PUT_BUCKET_TAGGING,
  // 清除桶级标签。
  RGW_OP_DELETE_BUCKET_TAGGING,
  // 读取桶的复制规则。
  RGW_OP_GET_BUCKET_REPLICATION,
  // 设置对象复制的目标与筛选规则。
  RGW_OP_PUT_BUCKET_REPLICATION,
  // 移除桶的复制配置。
  RGW_OP_DELETE_BUCKET_REPLICATION,
  /* public access */
  // 查询桶策略是否被判定为公开访问。
  RGW_OP_GET_BUCKET_POLICY_STATUS,
  // 设置单桶阻止公开访问的选项。
  RGW_OP_PUT_BUCKET_PUBLIC_ACCESS_BLOCK,
  // 查询指定桶的公开访问限制。
  RGW_OP_GET_BUCKET_PUBLIC_ACCESS_BLOCK,
  // 删除桶级限制配置，账户级设置另行管理。
  RGW_OP_DELETE_BUCKET_PUBLIC_ACCESS_BLOCK,
  // 设置账户范围的公开访问限制。
  RGW_OP_PUT_PUBLIC_ACCESS_BLOCK,
  // 读取账户级阻止公开访问配置。
  RGW_OP_GET_PUBLIC_ACCESS_BLOCK,
  // 移除账户级阻止公开访问配置。
  RGW_OP_DELETE_PUBLIC_ACCESS_BLOCK,
  /*OIDC provider specific*/
  // 登记可用于联合身份认证的外部提供方。
  RGW_OP_CREATE_OIDC_PROVIDER,
  // 注销指定身份提供方。
  RGW_OP_DELETE_OIDC_PROVIDER,
  // 查询单个提供方的信任配置。
  RGW_OP_GET_OIDC_PROVIDER,
  // 枚举已经登记的身份提供方。
  RGW_OP_LIST_OIDC_PROVIDERS,
  // 为提供方增加可接受的客户端标识。
  RGW_OP_ADD_CLIENTID_TO_OIDC_PROVIDER,
  // 从提供方配置移除一个客户端标识。
  RGW_OP_REMOVE_CLIENTID_FROM_OIDC_PROVIDER,
  // 更新用于校验身份提供方证书的指纹。
  RGW_OP_UPDATE_OIDC_PROVIDER_THUMBPRINT,
  /* s3Vector */
  // 在向量桶中创建检索索引。
  RGW_OP_S3VECTOR_CREATE_INDEX,
  // 创建承载向量索引的桶。
  RGW_OP_S3VECTOR_CREATE_VECTOR_BUCKET,
  // 删除指定向量索引。
  RGW_OP_S3VECTOR_DELETE_INDEX,
  // 删除向量桶资源。
  RGW_OP_S3VECTOR_DELETE_VECTOR_BUCKET,
  // 清除向量桶的访问策略。
  RGW_OP_S3VECTOR_DELETE_VECTOR_BUCKET_POLICY,
  // 从索引中按键删除向量记录。
  RGW_OP_S3VECTOR_DELETE_VECTORS,
  // 读取向量索引定义。
  RGW_OP_S3VECTOR_GET_INDEX,
  // 查询索引统计值，区别于读取索引配置。
  RGW_OP_S3VECTOR_GET_INDEX_STATS,
  // 查询向量桶属性。
  RGW_OP_S3VECTOR_GET_VECTOR_BUCKET,
  // 获取向量桶的策略文档。
  RGW_OP_S3VECTOR_GET_VECTOR_BUCKET_POLICY,
  // 按指定键读取向量记录。
  RGW_OP_S3VECTOR_GET_VECTORS,
  // 枚举向量桶内的索引。
  RGW_OP_S3VECTOR_LIST_INDEXES,
  // 列举可见的向量桶。
  RGW_OP_S3VECTOR_LIST_VECTOR_BUCKETS,
  // 在索引内枚举向量记录。
  RGW_OP_S3VECTOR_LIST_VECTORS,
  // 写入向量桶访问策略。
  RGW_OP_S3VECTOR_PUT_VECTOR_BUCKET_POLICY,
  // 在目标索引中写入向量记录。
  RGW_OP_S3VECTOR_PUT_VECTORS,
  // 按查询向量检索相似记录，区别于按键直接读取。
  RGW_OP_S3VECTOR_QUERY_VECTORS,
};

