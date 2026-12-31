# -*- coding: utf-8 -*-
import logging
from typing import Any, List, Optional, Set, Union, Hashable, Protocol

from .secret_store import SecretRecord, SecretData
from ceph_secrets_types import (
    CephSecretException,
    CephSecretNotFoundError,
    SecretRef,
    BadSecretURI,
    SecretScope,
    parse_secret_uri,
    SECRET_SCHEME
)


# 扫描和替换用同一协议前缀识别候选字符串，具体语法由解析器检查。
_SECRET_URI_PREFIX = f'{SECRET_SCHEME}:/'


# 扫描可继续收集其他引用，单项解析问题通过本模块日志提示。
logger = logging.getLogger(__name__)


# 合法引用和错误占位对象都能放入集合并转换成字符串。
class SecretURI(Protocol, Hashable):
    # 合法引用生成规范 URI，错误对象返回扫描时保留的文本。
    def to_uri(self) -> str:
        ...


# 兼容模块内部的枚举和远程调用传来的作用域字符串。
def _coerce_scope(scope: Union[SecretScope, str]) -> SecretScope:
    # 已有枚举直接复用，避免对枚举本身做字符串转换。
    if isinstance(scope, SecretScope):
        return scope
    # 按枚举值精确匹配，未知作用域抛出密钥异常。
    return SecretScope.from_str(str(scope))


# 在模块入口和存储之间统一校验输入，并负责嵌套对象的引用处理。
class SecretMgr:
    """
    Phase 1: Mon-store backend only.

    Secret data is an opaque string.  Callers are responsible for any
    structure within it (e.g. JSON-encoding a dict before storing and
    decoding after retrieval).  resolve_object() substitutes a secret URI
    with the stored string directly.
    """

    # 接收模块初始化时选好的后端。
    def __init__(self, store: Any) -> None:
        # 所有读写和引用解析都经由同一后端访问记录。
        self.store = store

    # 把分散的定位字段组合为经作用域规则校验的引用。
    def make_ref(
        self,
        namespace: str,
        scope: Union[SecretScope, str],
        target: str = '',
        name: str = '',
    ) -> SecretRef:
        try:
            # 构造时同时检查命名空间和目标、名称的组合。
            return SecretRef(
                namespace=namespace,
                # 先确定作用域，才能判断该引用是否需要目标。
                scope=_coerce_scope(scope),
                # 缺省目标归一为空串，主机和服务作用域仍会拒绝空目标。
                target=target or '',
                name=name,
            )
        # 将字段校验的值错误归入命令层能识别的密钥异常。
        except ValueError as e:
            raise CephSecretException(str(e)) from e

    # 把存储层的缺失标记转成带 URI 的专用异常。
    def get(self, ref: SecretRef) -> SecretRecord:
        # 按引用的四个字段查询，后端报告的损坏异常直接上传。
        rec = self.store.get(ref.namespace, ref.scope, ref.target, ref.name)
        # 只有后端明确返回空值才认定记录不存在。
        if rec is None:
            raise CephSecretNotFoundError(f"Secret not found: {ref.to_uri()}")
        return rec

    # 为引用替换读取原始字符串，缺失时沿用查询异常。
    def get_value(self, ref: SecretRef) -> str:
        """Return the opaque data string for a secret."""
        # 通过完整记录校验后才把内容交给替换方。
        rec = self.get(ref)
        return rec.data

    # 校验原文并把来源、可编辑性和定位字段一起交给后端。
    def set(
        self,
        namespace: str,
        scope: Union[SecretScope, str],
        target: str,
        name: str,
        data: SecretData,
        user_made: bool = True,
        editable: bool = True,
    ) -> SecretRecord:
        # 拒绝隐式序列化，结构化内容须由调用方先编码为字符串。
        if not isinstance(data, str):
            raise CephSecretException('Secret data must be a string')
        # 只拒绝长度为零的字符串，保留空格和行尾。
        if data == '':
            raise CephSecretException('Secret data must not be empty')

        # 在访问存储前按作用域验证目标和名称。
        ref = self.make_ref(namespace, scope, target, name)
        # 后端根据旧记录决定能否覆盖并计算新版本。
        return self.store.set(
            ref.namespace,
            ref.scope,
            ref.target,
            ref.name,
            data,
            user_made,
            editable,
        )

    # 删除也走统一的引用校验，避免以无效路径操作存储。
    def rm(
        self,
        namespace: str,
        scope: Union[SecretScope, str],
        target: str,
        name: str,
    ) -> bool:
        # 将作用域和空目标转换为后端使用的形式。
        ref = self.make_ref(namespace, scope, target, name)
        # 保留后端删除前的存在性结果，重复删除可据此区分。
        return self.store.rm(ref.namespace, ref.scope, ref.target, ref.name)

    # 允许只给部分定位条件，无需构造完整引用。
    def ls(
        self,
        namespace: Optional[str] = None,
        scope: Optional[Union[SecretScope, str]] = None,
        target: Optional[str] = None,
    ) -> List[SecretRecord]:
        # 未给出有效长度的作用域字符串时不按作用域筛选。
        sc = _coerce_scope(scope) if scope else None
        # 把筛选条件下推给后端，以便按连续路径段缩小扫描范围。
        return self.store.ls(namespace=namespace, scope=sc, target=target)

    # 合并语法无效和实际无法读取的引用。
    def scan_unresolved_refs(self, obj: Any, namespace: str) -> Set[SecretURI]:
        """
        Return secret refs found in `obj` that cannot be fetched.
        """
        # 用集合去重，同一引用在多个字段中出现也只需报告一次。
        unresolved: Set[SecretURI] = set()
        # 先收集再读取，避免对重复引用反复访问存储。
        for ref in self.scan_refs(obj, namespace):
            # 只有结构完整的引用才能用作查询地址。
            if isinstance(ref, SecretRef):
                try:
                    # 实际取值同时检查记录是否存在以及内容能否解码。
                    self.get_value(ref)
                # 缺失或损坏等密钥异常只标记当前项，其他类型异常仍向上传播。
                except CephSecretException:
                    unresolved.add(ref)
            else:
                # 解析失败或嵌入文本的占位对象直接计入失败集合。
                unresolved.add(ref)
        return unresolved

    # 只扫描对象结构，不读取密钥内容，也不按传入的命名空间过滤合法引用。
    def scan_refs(self, obj: Any, namespace: str) -> Set[SecretURI]:
        """Collect secret references from *obj*.

        A reference must be the *entire* (stripped) value of a string field —
        e.g. ``"secret:/ns/global/pw"``.  Embedded URIs inside a larger string
        (e.g. ``"Bearer secret:/..."``) are not supported and are surfaced as
        a BadSecretURI rather than silently ignored, so validation can flag
        them before deploy.
        """
        # 各层递归共享结果集合，保留正常引用和错误对象。
        refs: Set[SecretURI] = set()

        # 逐层访问支持的容器，其他非字符串值无需解析。
        def _scan(v: Any) -> None:
            # 只检查字典值，键即使看起来像引用也不会被收集。
            if isinstance(v, dict):
                for vv in v.values():
                    _scan(vv)
            # 列表和元组逐项递归，嵌套容器沿用同一规则。
            elif isinstance(v, (list, tuple)):
                for vv in v:
                    _scan(vv)
            # 只对字符串去掉两端空白后识别前缀。
            elif isinstance(v, str):
                s = v.strip()
                # 前缀在开头时将整个字段交给解析器。
                if s.startswith(_SECRET_URI_PREFIX):
                    try:
                        # 成功解析的引用使用 URI 自带的命名空间。
                        refs.add(parse_secret_uri(s))
                    # 解析异常转为可报告的错误对象，继续扫描同级字段。
                    except Exception as e:
                        logger.warning("Failed to parse secret uri %r: %s", s, e)
                        # 保留去空白后的候选串，用调用方提供的命名空间标记错误。
                        refs.add(BadSecretURI(raw=s, namespace=namespace, error=str(e)))
                # 前缀只出现在中间时不能把字段的一部分当成独立引用。
                elif _SECRET_URI_PREFIX in s:
                    # Contains a secret URI but is not a whole-value reference.
                    err = ('embedded secret URIs are not supported; the entire '
                           'field value must be the secret URI')
                    logger.warning("Rejecting embedded secret uri in %r", v)
                    # 嵌入式引用保留整个原始字段，便于定位周围的多余文本。
                    refs.add(BadSecretURI(raw=v, namespace=namespace, error=err))
                # otherwise: plain data, not a reference

        # 从根对象开始，根本身是字符串时也适用相同规则。
        _scan(obj)
        return refs

    # 解析单个候选 URI 并取值，任何失败都会中断本次替换。
    def _resolve_secret_uri(self, uri: str) -> str:
        """Resolve a single secret URI to its opaque data string."""
        try:
            # 按 URI 规则解码路径并验证作用域所需的字段。
            parsed_secret = parse_secret_uri(uri)
        # 在解析错误中附上失败的输入，保留底层原因。
        except CephSecretException as e:
            raise CephSecretException(f"Invalid secret URI {uri!r}: {e}") from e
        # 只允许有效引用进入存储查询。
        if not isinstance(parsed_secret, SecretRef):
            raise CephSecretException(f"Invalid secret URI {uri!r}")
        # 原文直接作为替换结果，即使看起来像 URI 也不会继续展开。
        return self.get_value(parsed_secret)

    # 按输入容器类型重建结果，避免在原对象中留下部分替换。
    def _resolve(self, v: Any) -> Any:
        """Recursively resolve secret URIs within a nested structure."""
        # 保留字典键，仅递归替换每个值。
        if isinstance(v, dict):
            return {k: self._resolve(vv) for k, vv in v.items()}
        # 按原顺序重建列表。
        if isinstance(v, list):
            return [self._resolve(vv) for vv in v]
        # 元组经过逐项解析后仍返回元组。
        if isinstance(v, tuple):
            return tuple(self._resolve(vv) for vv in v)
        # 去空白的副本仅用于识别候选引用。
        if isinstance(v, str):
            s = v.strip()
            # 只对以协议前缀开头的完整候选串发起解析和查询。
            if s.startswith(_SECRET_URI_PREFIX):
                return self._resolve_secret_uri(s)
            # 发现嵌入式引用立即失败，避免把未替换的字段交给下游。
            if _SECRET_URI_PREFIX in s:
                # A field that embeds a secret URI inside other text would be
                # deployed verbatim (leaking the unresolved placeholder).  Fail
                # loudly rather than silently passing it through.
                raise CephSecretException(
                    f"Invalid secret reference {v!r}: embedded secret URIs are "
                    f"not supported; the entire field value must be the secret URI"
                )
        # 普通字符串保留原有空白，其他未识别类型也原样返回。
        return v

    # 提供整对象替换入口，调用方只在全部成功后取得结果。
    def resolve_object(self, obj: Any) -> Any:
        """Resolve secret references within nested dict/list/tuple structures.

        A string whose entire (stripped) value is a secret URI is replaced by
        the stored opaque data string for that secret.  Surrounding whitespace
        around an otherwise-clean URI is tolerated; non-secret strings are
        returned unchanged, preserving their original whitespace.

        A string that embeds a secret URI inside other text (e.g.
        ``"Bearer secret:/..."``) is rejected with CephSecretException, since
        partial substitution is not supported and silently emitting the literal
        URI would leak an unresolved placeholder into deployed configuration.
        """
        # 从根节点递归，任一子项异常都交给调用方处理。
        return self._resolve(obj)
