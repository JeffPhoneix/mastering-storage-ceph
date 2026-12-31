# -*- coding: utf-8 -*-
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple, Union

from ceph_secrets_types import (
    SecretScope,
    SecretRef,
    CephSecretException,
    CephSecretDataError,
    validate_secret_namespace,
)
from .secret_backend import SecretStorageBackend


# 单条读取遇到未分类的解码异常时记录出错键。
logger = logging.getLogger(__name__)


# Secret data lives under this prefix:  secret_store/v1/<ns>/<scope>/...
# 模块内的数据键从这里开始，完整的模块前缀由 mgr 另行添加。
SECRET_STORE_PREFIX = 'secret_store/v1/'

# Storage payload schema version. Stored records are strict: unknown or missing fields are rejected
# 标识存储结构的版本，更新密钥内容不会改变它。
SECRET_STORE_FORMAT_VERSION = 1

# Per-namespace epoch keys live under a completely separate prefix so they are
# never picked up by the secret data scan in ls().
# Key form:  secret_store/meta/<namespace>/_epoch
# 将命名空间计数与数据分开，按数据前缀列举时无需跳过计数键。
SECRET_META_PREFIX = 'secret_store/meta/'


# 递归描述序列化字段可容纳的标量、列表和字符串键对象。
JsonType = Union[
    None,
    bool,
    int,
    float,
    str,
    List["JsonType"],
    Dict[str, "JsonType"],
]

# 记录、元数据和策略在解码边界都要求对象形状。
JsonDict = Dict[str, JsonType]

# Secret data is an opaque string. Callers are responsible for any structure
# within it, for example JSON-encoding a dict before storing and decoding after
# retrieval.
# 内容即使是编码后的结构化数据，存储层也只按字符串往返。
SecretData = str


# 为计数键和列表前缀校验单个命名空间段。
def _checked_namespace(namespace: str) -> str:
    try:
        # 复用引用的路径段规则，防止分隔符改变键的层级。
        validate_secret_namespace(namespace)
    # 将非法命名空间转换为后端统一的数据错误。
    except ValueError as e:
        raise CephSecretDataError(str(e)) from e
    return namespace


# 同一命名空间下的所有作用域共用一个计数键。
def _epoch_key(namespace: str) -> str:
    # 拼接固定后缀前先检查命名空间。
    namespace = _checked_namespace(namespace)
    return f'{SECRET_META_PREFIX}{namespace}/_epoch'


# 在存储边界重新校验定位字段，直接调用后端也要遵守引用规则。
def _checked_ref(
    namespace: str,
    scope: Union[SecretScope, str],
    target: str,
    name: str,
) -> SecretRef:
    try:
        # 字符串作用域先转换为枚举，已有枚举可直接用于比较。
        if not isinstance(scope, SecretScope):
            scope = SecretScope.from_str(str(scope))
        # 由引用构造器核对各作用域对空目标和多段名称的要求。
        return SecretRef(
            namespace=namespace,
            scope=scope,
            target=target or '',
            name=name,
        )
    # 把枚举转换和字段校验产生的两类异常统一为数据错误。
    except (CephSecretException, ValueError) as e:
        raise CephSecretDataError(str(e)) from e


# 生成秒精度的 UTC 时间字符串，同一秒内多次更新可有相同时间。
def _now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        # 直接丢弃微秒，末尾用 Z 表示零时区偏移。
        .replace(microsecond=0)
        .isoformat()
        .replace('+00:00', 'Z')
    )


# 先确认解码结果是对象，后续才能按字段名校验。
def _expect_object(label: str, value: Any) -> JsonDict:
    # 数组和标量虽是合法 JSON，也不能承载此处的字段集合。
    if not isinstance(value, dict):
        raise CephSecretDataError(
            f'{label} must be a JSON object (got {type(value).__name__})'
        )
    return value


# 检查存储对象是否带有当前格式无法解释的字段。
def _reject_unknown_keys(label: str, payload: JsonDict, allowed: set[str]) -> None:
    # 从实际键中减去允许的键，剩下的就是未知字段。
    unknown = set(payload) - allowed
    # 有额外字段就拒绝整条记录，防止重写时静默丢弃它们。
    if unknown:
        raise CephSecretDataError(
            f'{label} contains unknown field(s): {", ".join(sorted(unknown))}'
        )


# 检查持久化对象是否显式给齐必填字段。
def _require_keys(label: str, payload: JsonDict, required: set[str]) -> None:
    # 从必填集合中扣除已有字段，值为空的字段另做类型检查。
    missing = required - set(payload)
    # 缺项时报出字段名，不用新建记录的默认值填补。
    if missing:
        raise CephSecretDataError(
            f'{label} is missing required field(s): {", ".join(sorted(missing))}'
        )


# 策略字段只接受真正的布尔值。
def _expect_bool(label: str, value: Any) -> bool:
    # 拒绝用数字或非空字符串的真假性推断可编辑权限。
    if not isinstance(value, bool):
        raise CephSecretDataError(f'{label} must be a boolean')
    return value


# 校验时间和原文的字符串类型，非空约束由具体字段决定。
def _expect_str(label: str, value: Any) -> str:
    # 拒绝隐式转成字符串，避免掩盖存储格式错误。
    if not isinstance(value, str):
        raise CephSecretDataError(f'{label} must be a string')
    return value


# 记录版本从一开始，必须是正整数。
def _expect_positive_int(label: str, value: Any) -> int:
    # 布尔值在 Python 中也属于整数，须显式排除。
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise CephSecretDataError(f'{label} must be a positive integer')
    return value


# 将引用的四个定位字段展开给列表调用方，作用域使用枚举值。
def _ref_json(ref: SecretRef) -> JsonDict:
    return {
        'namespace': ref.namespace,
        'scope': ref.scope.value,
        'target': ref.target,
        'name': ref.name,
    }


# 将单条记录的版本和时间封装为不可变对象，更新时整体替换。
@dataclass(frozen=True)
class SecretMetadata:
    # 新建记录从一计数，删除后重建也从一开始。
    version: int = 1
    # 首次写入时间，覆盖时沿用已有非空值。
    created: str = ''
    # 最近一次设置时间，首次写入时与创建时间相同。
    updated: str = ''

    # 直接构造元数据也要遵守存储格式的类型约束。
    def __post_init__(self) -> None:
        # 版本检查数值范围，两个时间字段只检查类型，不解析日期。
        _expect_positive_int('SecretMetadata.version', self.version)
        _expect_str('SecretMetadata.created', self.created)
        _expect_str('SecretMetadata.updated', self.updated)

    # 公开响应和持久化记录使用相同的版本与时间字段。
    def to_json(self) -> JsonDict:
        return {
            'version': self.version,
            'created': self.created,
            'updated': self.updated,
        }

    # 从存储载荷恢复元数据，拒绝遗漏字段或扩展字段。
    @staticmethod
    def from_json(payload: JsonDict) -> 'SecretMetadata':
        # 先检查对象形状，再用同一字段集限定允许项和必填项。
        payload = _expect_object('SecretMetadata', payload)
        allowed = {'version', 'created', 'updated'}
        _reject_unknown_keys('SecretMetadata', payload, allowed)
        _require_keys('SecretMetadata', payload, allowed)
        # 逐项校验后构造元数据，错误信息保留字段所属层级。
        return SecretMetadata(
            version=_expect_positive_int('SecretMetadata.version', payload['version']),
            created=_expect_str('SecretMetadata.created', payload['created']),
            updated=_expect_str('SecretMetadata.updated', payload['updated']),
        )


# 记录写入来源和后续覆盖规则，策略随记录一起保存。
@dataclass(frozen=True)
class SecretPolicy:
    # 标记是否由用户创建，后端不据此决定能否覆盖。
    user_made: bool = True
    # 设为假会阻止后续设置，删除路径不检查此标志。
    editable: bool = True

    # 新写入和读回的策略都必须使用布尔字段。
    def __post_init__(self) -> None:
        # 分别检查来源与可编辑性，两个标志互不推导。
        _expect_bool('SecretPolicy.user_made', self.user_made)
        _expect_bool('SecretPolicy.editable', self.editable)

    # 将两个策略标志用于持久化或显式请求的内部信息。
    def to_json(self) -> JsonDict:
        return {
            'user_made': self.user_made,
            'editable': self.editable,
        }

    # 严格恢复旧策略，避免缺少可编辑标志时默认放行。
    @staticmethod
    def from_json(payload: JsonDict) -> 'SecretPolicy':
        # 仅接受同时具备两个已知字段的对象。
        payload = _expect_object('SecretPolicy', payload)
        allowed = {'user_made', 'editable'}
        _reject_unknown_keys('SecretPolicy', payload, allowed)
        _require_keys('SecretPolicy', payload, allowed)
        # 检查每个布尔值后再创建不可变策略。
        return SecretPolicy(
            user_made=_expect_bool('SecretPolicy.user_made', payload['user_made']),
            editable=_expect_bool('SecretPolicy.editable', payload['editable']),
        )


# 在内存中把键携带的身份与值携带的内容、版本和策略合并。
@dataclass
class SecretRecord:
    # 记录身份取自路径，存储载荷中不重复保存。
    ref: SecretRef
    # 原文只能是非空字符串，对外输出需单独开启。
    data: SecretData
    # 未传元数据时为本条记录构造初始版本。
    metadata: SecretMetadata = field(default_factory=SecretMetadata)
    # 未传策略时按用户创建且可编辑初始化。
    policy: SecretPolicy = field(default_factory=SecretPolicy)

    # 统一检查组件类型，防止未经转换的字典混入记录。
    def __post_init__(self) -> None:
        # 只有已校验的引用才能提供路径身份。
        if not isinstance(self.ref, SecretRef):
            raise CephSecretDataError('SecretRecord.ref must be a SecretRef')
        # 版本和时间必须由元数据对象承载。
        if not isinstance(self.metadata, SecretMetadata):
            raise CephSecretDataError('SecretRecord.metadata must be SecretMetadata')
        # 后续覆盖判断依赖策略对象的布尔属性。
        if not isinstance(self.policy, SecretPolicy):
            raise CephSecretDataError('SecretRecord.policy must be SecretPolicy')
        # 拒绝把结构化载荷直接当作密钥内容。
        if not isinstance(self.data, str):
            raise CephSecretDataError('SecretRecord.data must be a string')
        # 空字符串属于损坏数据，不能解释为键不存在。
        if self.data == '':
            raise CephSecretDataError('SecretRecord.data must not be empty')

    # Compatibility/readability helpers for key construction, sorting, and callers
    # that need the identity but should not mutate it directly.
    # 从引用读取所属命名空间，避免另存一份身份字段。
    @property
    def namespace(self) -> str:
        return self.ref.namespace

    # 返回作用域枚举，供调用方按类型分支。
    @property
    def scope(self) -> SecretScope:
        return self.ref.scope

    # 无目标的作用域从引用取得空串。
    @property
    def target(self) -> str:
        return self.ref.target

    # 保留自定义名称中的完整分段路径。
    @property
    def name(self) -> str:
        return self.ref.name

    # 按命名空间、作用域值、目标、名称返回可比较的身份元组。
    def ident(self) -> Tuple[str, str, str, str]:
        return self.ref.ident()

    # 按三个独立开关构造公开结果，默认仅暴露元数据。
    def to_public_json(
        self,
        include_data: bool = False,
        include_policy: bool = False,
        include_ref: bool = False,
    ) -> JsonDict:
        # 版本和时间始终可见，允许调用方在隐藏原文时检测变化。
        result: JsonDict = {
            'metadata': self.metadata.to_json(),
        }
        # 列表需要附带完整引用，单条查询可省略。
        if include_ref:
            result['ref'] = _ref_json(self.ref)
        # 只有明确要求显示内容才加入原文。
        if include_data:
            result['data'] = self.data
        # 内部策略由单独的开关控制。
        if include_policy:
            result['policy'] = self.policy.to_json()
        return result

    # 持久化时写入完整内容和格式版本，身份由外部键表示。
    def to_store_json(self) -> JsonDict:
        return {
            'format_version': SECRET_STORE_FORMAT_VERSION,
            'metadata': self.metadata.to_json(),
            'policy': self.policy.to_json(),
            'data': self.data,
        }

    # 将键解析出的引用与严格校验后的载荷组合成记录。
    @staticmethod
    def from_store_json(ref: SecretRef, payload: JsonDict) -> 'SecretRecord':
        # 先确认顶层是对象，再要求四个字段恰好齐全。
        payload = _expect_object('SecretRecord', payload)
        allowed = {'format_version', 'metadata', 'data', 'policy'}
        _reject_unknown_keys('SecretRecord', payload, allowed)
        _require_keys('SecretRecord', payload, allowed)

        # 格式号决定能否按当前结构解释记录。
        format_version = payload['format_version']
        # 仅接受受支持的整数版本，显式排除与一相等的真值。
        if (
            not isinstance(format_version, int)
            or isinstance(format_version, bool)
            or format_version != SECRET_STORE_FORMAT_VERSION
        ):
            raise CephSecretDataError(
                f'unsupported SecretRecord.format_version: {format_version!r}'
            )

        # 先检查两个子对象和原文的外层类型。
        metadata = _expect_object('SecretRecord.metadata', payload['metadata'])
        data = _expect_str('SecretRecord.data', payload['data'])
        policy = _expect_object('SecretRecord.policy', payload['policy'])
        # 分别恢复元数据和策略，再由记录构造器检查原文非空。
        return SecretRecord(
            ref=ref,
            metadata=SecretMetadata.from_json(metadata),
            data=data,
            policy=SecretPolicy.from_json(policy),
        )


# 经活动 mgr 的模块键值接口读取缓存并向 Mon 发送变更。
class SecretStoreMon(SecretStorageBackend):
    """
    Mon KV-store backed secret store.

    Secret data keys:
      secret_store/v1/<namespace>/<scope>/<target>/<secret_name>

    Stored payload shape:
      {
        "format_version": 1,
        "metadata": {"version": 1, "created": "...", "updated": "..."},
        "policy": {"user_made": true, "editable": true}
        "data": "<opaque string>",
      }

    Per-namespace epoch keys (never touched by ls()):
      secret_store/meta/<namespace>/_epoch
    """

    # 绑定创建后端的模块，由它确定完整键的模块前缀。
    def __init__(self, mgr: Any) -> None:
        # 保留模块实例，单键读写和前缀扫描都使用同一套缓存接口。
        self.mgr = mgr

    # ------------------------------------------------------------------ epoch

    # 读取命名空间变更提示，缺失与无法转换的计数都按零处理。
    def get_epoch(self, namespace: str) -> int:
        """Return the current epoch for *namespace* (0 if never set)."""
        # 只读独立的元数据键，底层从活动 mgr 的缓存取值。
        raw = self.mgr.get_store(_epoch_key(namespace))
        # 尚无计数键时从零起算。
        if raw is None:
            return 0
        try:
            # 按整数解析存储文本，这里没有校验正负范围。
            return int(str(raw))
        # 转换失败也回退到零，下一次递增将从一重新写起。
        except Exception:
            return 0

    # 在数据操作之后独立更新计数，供消费者判断是否需要复查。
    def bump_epoch(self, namespace: str) -> int:
        """Increment and persist the epoch for *namespace*; return the new value.

        Best-effort: the mon KV store has no atomic read-modify-write, so there
        is a theoretical TOCTOU window under concurrent mutations.  This is
        acceptable because the epoch is used only as a cheap change-detector,
        not as a consistency guarantee.
        """
        # 读和写分开加锁，并发写入可能读到同一旧值并算出相同结果。
        epoch = self.get_epoch(namespace) + 1
        # 以十进制字符串写回计数键，本次调用与数据键写入不构成事务。
        self.mgr.set_store(_epoch_key(namespace), str(epoch))
        # 返回本次算出的值，不再回读确认。
        return epoch

    # ------------------------------------------------------------------ helpers

    # 按作用域构造模块内的相对键，列举时按同一布局反向拆分。
    def _kv_key_from_ref(self, ref: SecretRef) -> str:
        # 自定义名称占据全部剩余路径，不为目标留空段。
        if ref.scope == SecretScope.CUSTOM:
            return f'{SECRET_STORE_PREFIX}{ref.namespace}/{ref.scope.value}/{ref.name}'

        # 全局名称只有一段，同样省略目标。
        if ref.scope == SecretScope.GLOBAL:
            return f'{SECRET_STORE_PREFIX}{ref.namespace}/{ref.scope.value}/{ref.name}'

        # 主机和服务作用域将目标放在名称之前以区分同名记录。
        return (
            f'{SECRET_STORE_PREFIX}{ref.namespace}/{ref.scope.value}/'
            f'{ref.target}/{ref.name}'
        )

    # ------------------------------------------------------------------ CRUD

    # 单键查询区分缓存未命中与存储内容损坏。
    def get(self, namespace: str, scope: SecretScope, target: str, name: str) -> Optional[SecretRecord]:
        # 验证各路径段后才允许构造存储键。
        ref = _checked_ref(namespace, scope, target, name)
        # 按作用域选择带目标或省略目标的布局。
        k = self._kv_key_from_ref(ref)
        # 底层在锁内复制当前缓存值，后续解析不占用缓存锁。
        raw = self.mgr.get_store(k)
        # 只有键不存在才按未找到返回。
        if raw is None:
            return None
        try:
            # 将存储文本解码为外层记录，原文字段不再递归解码。
            payload = json.loads(raw)
            # 即使能解码为 JSON，非对象也属于损坏。
            if not isinstance(payload, dict):
                raise CephSecretDataError(
                    f'expected a JSON object, got {type(payload).__name__}'
                )
            # 结合查询引用恢复记录并检查格式版本、字段和策略。
            return SecretRecord.from_store_json(ref, payload)
        # 已有明确字段信息的数据错误直接传给上层。
        except CephSecretDataError:
            raise
        # 其他解码异常附上存储键后统一报告为损坏。
        except Exception as e:
            msg = f"Corrupted secret entry at {k}: {e}"
            logger.warning(msg)
            raise CephSecretDataError(msg) from e

    # 先读取旧策略和版本，再写完整记录并更新命名空间计数。
    def set(self,
            namespace: str,
            scope: SecretScope,
            target: str,
            name: str,
            data: SecretData,
            user_made: bool = True,
            editable: bool = True) -> SecretRecord:

        # 直接调用后端也必须提供字符串。
        if not isinstance(data, str):
            raise CephSecretException('Secret data must be a string')
        # 写入前拒绝空串，避免产生读回时无法通过校验的记录。
        if data == '':
            raise CephSecretException('Secret data must not be empty')

        # 先确定合法身份，确保旧记录查询和新记录写入使用相同地址。
        ref = _checked_ref(namespace, scope, target, name)
        # 以新建为初始状态，只有查到有效记录才走覆盖路径。
        existing = None
        try:
            # 读取旧值的锁不会延续到写入，并发设置可能基于同一个版本。
            existing = self.get(ref.namespace, ref.scope, ref.target, ref.name)
            # 以旧策略决定能否覆盖，传入的新策略不能绕过旧限制。
            if existing and not existing.policy.editable:
                raise CephSecretException(f'Secret {ref.to_uri()} is not editable')
        # 旧记录损坏时停止写入，保留原异常以便追查原因。
        except CephSecretDataError as e:
            raise CephSecretException(f'Secret {ref.to_uri()} is corrupted.') from e

        # 本次操作只取一次时间，供创建和更新字段共享。
        now = _now_iso()
        # 已有记录即使写回相同内容也会递增版本。
        if existing:
            metadata = SecretMetadata(
                version=existing.metadata.version + 1,
                # Preserve the original creation timestamp across updates.
                # 旧创建时间为空时用本次时间补齐。
                created=existing.metadata.created or now,
                updated=now,
            )
        else:
            # 新建或删除后重建都从版本一开始，两个时间字段相同。
            metadata = SecretMetadata(version=1, created=now, updated=now)

        # 在修改缓存之前构造并校验完整的新记录。
        rec = SecretRecord(
            ref=ref,
            metadata=metadata,
            # 新策略取自本次调用，不继承旧记录的来源标志。
            policy=SecretPolicy(user_made=user_made, editable=editable),
            data=data,
        )
        # 用已检查的引用重新生成与查询相同的数据键。
        k = self._kv_key_from_ref(ref)
        # 底层先持锁更新缓存并发送命令，再解锁等待 Mon，非零返回码只记日志。
        self.mgr.set_store(k, json.dumps(rec.to_store_json(), sort_keys=True))

        # Bump epoch after a successful write so consumers can detect any change
        # in this namespace without enumerating all secrets.
        # 数据调用返回后另写计数，若此处抛错不会回滚前一次写入。
        self.bump_epoch(ref.namespace)
        # 返回内存中构造的记录，没有从 Mon 回读确认。
        return rec

    # 按键删除，无需解析旧载荷或检查可编辑策略。
    def rm(
        self,
        namespace: str,
        scope: SecretScope,
        target: str,
        name: str,
    ) -> bool:
        # 先校验删除地址，避免非法键进入缓存操作。
        ref = _checked_ref(namespace, scope, target, name)
        # 与单条查询复用相同的作用域布局。
        k = self._kv_key_from_ref(ref)
        # 只记录删除前缓存是否命中，检查和删除之间允许其他写入。
        existed = self.mgr.get_store(k) is not None
        # 即使此前未命中也发送删除，空值在模块接口中表示移除键。
        self.mgr.set_store(k, None)
        # 是否推进计数取决于此前的命中结果。
        if existed:
            self.bump_epoch(ref.namespace)
        # 返回先前观察到的状态，不能据此断言 Mon 已确认删除。
        return existed

    # 先用连续路径前缀缩小范围，再逐键还原引用并筛选记录。
    def ls(
        self,
        namespace: Optional[str] = None,
        scope: Optional[SecretScope] = None,
        target: Optional[str] = None,
    ) -> List[SecretRecord]:
        """
        List secrets matching the given filters.

        Corrupt/malformed module-owned entries are data errors, not part of the
        normal listing contract, so they are raised as CephSecretDataError.
        """
        # 显式给出的空命名空间也要校验，只有未指定才略过。
        if namespace is not None:
            _checked_namespace(namespace)
        # 兼容直接传入的字符串作用域，未知值在扫描前失败。
        if scope is not None and not isinstance(scope, SecretScope):
            scope = SecretScope.from_str(str(scope))

        # list by prefix for efficiency
        # 从数据区开始扫描，排除独立的计数键。
        prefix = SECRET_STORE_PREFIX
        # 命名空间是首段，缺少它时后续条件只能逐条检查。
        if namespace:
            prefix += f'{namespace}/'
            # 已有命名空间才可将作用域接在扫描前缀之后。
            if scope:
                prefix += f'{scope.value}/'
                # 目标仅在主机和服务布局中占独立路径段。
                if target and scope not in (SecretScope.GLOBAL, SecretScope.CUSTOM):
                    prefix += f'{target}/'
        # 底层持锁复制匹配项，返回的键仍含数据区前缀，后续解析在锁外进行。
        items = self.mgr.get_store_prefix(prefix) or {}
        # 暂存通过筛选和校验的记录，出错时不返回部分列表。
        records: List[SecretRecord] = []

        # 先检查每个候选键的结构，再判断它是否满足其余条件。
        for k, v in items.items():
            # k is full key: secret_store/v1/ns/scope/target/name
            # 只截去固定数据前缀，保留命名空间和作用域供反向解析。
            suffix = k[len(SECRET_STORE_PREFIX):]
            parts = suffix.split('/')

            # reject keys with empty segments (double slash, trailing slash, etc.)
            # 双斜杠或尾随斜杠会留下空段，不能当成省略目标。
            if '' in parts:
                raise CephSecretDataError(f'{k}: empty path component in key')

            # 最短路径也要具备命名空间、作用域和名称。
            if len(parts) < 3:
                raise CephSecretDataError(f'{k}: unexpected key structure')

            # 前两段决定其余部分如何解释。
            ns, sc = parts[0], parts[1]

            try:
                # 先恢复作用域枚举再选择键布局。
                sc_enum = SecretScope.from_str(sc)
            # 未知作用域属于存储键损坏，附上完整相对键后中止列表。
            except Exception as e:
                raise CephSecretDataError(f'{k}: invalid scope {sc!r}: {e}') from e

            # 自定义路径把所有剩余段重新拼成名称，目标保持为空。
            if sc_enum == SecretScope.CUSTOM:
                tgt = ''
                name = '/'.join(parts[2:])
            # 全局键没有目标，名称也不能再分段。
            elif sc_enum == SecretScope.GLOBAL:
                # 多出的路径段无法组成合法全局引用。
                if len(parts) != 3:
                    raise CephSecretDataError(f'{k}: unexpected global key structure')
                tgt = ''
                name = parts[2]
            else:
                # 主机和服务键必须恰好再有目标与名称两段。
                if len(parts) != 4:
                    raise CephSecretDataError(
                        f'{k}: unexpected targeted-scope key structure'
                    )
                # 按写入时的顺序取出目标和名称。
                tgt = parts[2]
                name = parts[3]

            try:
                # 通过引用构造器复查各段字符和作用域约束。
                ref = SecretRef(ns, sc_enum, tgt, name)
            # 将路径校验失败关联到出错的存储键。
            except ValueError as e:
                raise CephSecretDataError(f'{k}: invalid secret key: {e}') from e

            # apply caller filters
            # 按完整命名空间比较，排除不属于请求范围的记录。
            if namespace and ref.namespace != namespace:
                continue
            # 跨命名空间扫描时在这里补做作用域筛选。
            if scope and ref.scope != scope:
                continue
            # 非空目标要求精确匹配，也会排除全局和自定义记录。
            if target and ref.target != target:
                continue

            # parse payload
            try:
                # 通过全部筛选才解码载荷，未匹配项的值不会在此处检查。
                payload = json.loads(v)
            # 匹配项含非法 JSON 时报告具体键并终止扫描。
            except Exception as e:
                raise CephSecretDataError(f'{k}: invalid JSON payload: {e}') from e

            # 顶层必须是对象，标量和数组无法提供记录字段。
            if not isinstance(payload, dict):
                raise CephSecretDataError(
                    f'{k}: payload is not a JSON object (got {type(payload).__name__})'
                )

            try:
                # 按单键读取的同一规则恢复记录，校验通过后才加入结果。
                records.append(SecretRecord.from_store_json(ref, payload))
            # 保留具体字段错误并补上所属键。
            except CephSecretDataError as e:
                raise CephSecretDataError(f'{k}: {e}') from e
            # 其余构造异常也按记录损坏报告，避免静默漏项。
            except Exception as e:
                raise CephSecretDataError(f'{k}: corrupted secret record: {e}') from e

        # 按身份四元组排序，使返回次序不依赖缓存遍历顺序。
        records.sort(key=lambda r: (r.ref.namespace, r.ref.scope.value, r.ref.target, r.ref.name))
        return records
