# -*- coding: utf-8 -*-
from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum
from typing import Tuple
from urllib.parse import urlparse, quote


# Internal URI scheme for secret references.
# Canonical form has no authority: secret:/<namespace>/<scope>/...
# 引用使用内部方案名，命名空间放在路径首段。
SECRET_SCHEME = 'secret'


# 解析和存取错误共用此基类，便于扫描时收集失败项。
class CephSecretException(Exception):
    pass


# 存储内容损坏时保留独立错误类型，避免误判为记录缺失。
class CephSecretDataError(CephSecretException):
    pass


# 单条查询可将此异常单独映射为未找到。
class CephSecretNotFoundError(CephSecretException):
    pass


# ---------------------------------------------------------------------------
# Segment grammar
# ---------------------------------------------------------------------------
# Accepted characters: alphanumeric, dot, hyphen, underscore.
# Additional rule: a segment must not end with '.' (Vault API restriction).
# Applies to: namespace, global name, service/host target and name,
# and each individual segment of a custom path.

# 每段至少一个字符，斜杠由外层路径解析器处理。
_SEGMENT_RE = re.compile(r'^[A-Za-z0-9._-]+$')


# 用字段标签指出出错位置，由外层补充完整地址。
def _validate_segment(label: str, value: str) -> None:
    """Raise ValueError with a field-level message. No URI context — callers re-wrap."""
    # 先拒绝非字符串，避免把其他类型隐式拼进键名。
    if not isinstance(value, str):
        raise ValueError(f'{label} must be a string')
    # 单独报告缺失的必填段。
    if not value:
        raise ValueError(f'{label} must not be empty')
    # 整段必须匹配，不能只接受合法前缀。
    if not _SEGMENT_RE.fullmatch(value):
        raise ValueError(f'{label} contains unsupported characters')
    # 字符集允许中间的点，末尾的点仍违反后端限制。
    if value.endswith('.'):
        raise ValueError(f"{label} must not end with '.'")


# 独立查询命名空间时也沿用地址首段的约束。
def validate_secret_namespace(namespace: str) -> None:
    """Validate a secret namespace segment. Raises ValueError."""
    _validate_segment('namespace', namespace)


# 自定义名称可跨多层目录，逐段执行普通名称检查。
def _validate_custom_path(value: str) -> None:
    """Validate a slash-delimited custom path. Raises ValueError."""
    # 拆分前确认输入可按字符串路径处理。
    if not isinstance(value, str):
        raise ValueError('custom path must be a string')
    # 至少要有一个实际名称段。
    if not value:
        raise ValueError('custom path must not be empty')
    # 保留空段以识别首尾斜杠和连续分隔符。
    parts = value.split('/')
    # 拒绝空层级，避免不同路径被合并到同一个键。
    if any(p == '' for p in parts):
        raise ValueError('custom path must not contain empty segments')
    # 任一层含非法字符或以点结尾都会拒绝整个地址。
    for part in parts:
        _validate_segment('custom path segment', part)


# ---------------------------------------------------------------------------
# URI serialisation helpers
# ---------------------------------------------------------------------------
# With strict segment validation, quoting is effectively a no-op. Kept as
# defensive correctness for round-trip safety.

# 普通字段只占一个位置，编码时不保留斜杠。
def _quote_segment(v: str) -> str:
    """Percent-encode a single path segment (slashes not preserved)."""
    return quote(v, safe='')


# 自定义名称中的斜杠表示层级，序列化时必须保留。
def _quote_custom_path(v: str) -> str:
    """Percent-encode a custom path, preserving '/' as segment delimiters."""
    return quote(v, safe='/')


# ---------------------------------------------------------------------------
# Scope
# ---------------------------------------------------------------------------

# 作用域决定路径中是否有目标字段以及名称能否分层。
class SecretScope(str, Enum):
    # 全局名称只在本命名空间内定位。
    GLOBAL = 'global'
    # 服务标识占用名称之前的目标段。
    SERVICE = 'service'
    # 主机标识区分不同主机上的同名记录。
    HOST = 'host'
    # 自定义地址把余下路径整体作为名称。
    CUSTOM = 'custom'

    # 严格按枚举值解析引用中的作用域。
    @classmethod
    def from_str(cls, s: str) -> 'SecretScope':
        try:
            return SecretScope(s)
        # 查询失败时列出当前支持的值并保留原始异常。
        except Exception as e:
            allowed = ', '.join(x.value for x in SecretScope)
            raise CephSecretException(
                f'Invalid secret scope {s!r}. Expected one of: {allowed}'
            ) from e

    # 按作用域联合检查目标和名称，防止序列化时丢弃字段。
    def validate_fields(self, target: str, name: str) -> None:
        """Validate target/name for this scope. Raises ValueError."""
        # 全局引用只能在作用域后带一个名称段。
        if self == SecretScope.GLOBAL:
            # 拒绝不会出现在全局地址中的非空目标。
            if target:
                raise ValueError('target must be empty for global scope')
            # 名称中的斜杠会被单段规则拒绝。
            _validate_segment('name', name)

        # 自定义地址没有单独的目标位置。
        elif self == SecretScope.CUSTOM:
            # 禁止额外指定目标以免与路径首段混淆。
            if target:
                raise ValueError('target must be empty for custom scope')
            # 名称可包含多个非空段。
            _validate_custom_path(name)

        # 服务和主机必须同时给出目标与名称。
        elif self in (SecretScope.SERVICE, SecretScope.HOST):
            # 先核实目标非空且只占一段。
            _validate_segment('target', target)
            # 再检查目标下的单段名称。
            _validate_segment('name', name)

        else:
            # 新增作用域若未定义地址规则就拒绝构造。
            raise ValueError(f'unsupported scope {self!r}')


# ---------------------------------------------------------------------------
# SecretRef
# ---------------------------------------------------------------------------

# 冻结已校验的地址，使扫描结果可按完整引用去重。
@dataclass(frozen=True)
class SecretRef:
    # 命名空间隔离不同使用方的同名记录。
    namespace: str
    # 构造结束后统一持有枚举，便于按作用域选择路径格式。
    scope: SecretScope
    # 仅主机和服务地址使用独立的目标段。
    target: str
    # 自定义作用域在此保存含分隔符的完整相对路径。
    name: str

    # 所有构造入口最终在这里统一地址类型和字段约束。
    def __post_init__(self) -> None:
        try:
            # 已是枚举时直接沿用，其他输入按字符串值严格查找。
            scope = (
                self.scope
                if isinstance(self.scope, SecretScope)
                else SecretScope.from_str(str(self.scope))
            )
        # 将作用域错误转换为构造器统一抛出的字段校验错误。
        except CephSecretException as e:
            raise ValueError(str(e)) from e
        # 冻结对象只在初始化阶段通过底层赋值写回规范化结果。
        object.__setattr__(self, 'scope', scope)
        # 命名空间必须能作为单独的键前缀段。
        _validate_segment('namespace', self.namespace)
        # 由已规范化的枚举决定其余两项如何配对。
        scope.validate_fields(self.target, self.name)

    # 返回固定顺序的四元组，空目标也保留位置。
    def ident(self) -> Tuple[str, str, str, str]:
        return (self.namespace, self.scope.value, self.target, self.name)

    # 按作用域恢复可供扫描和批量查询的引用字符串。
    def to_uri(self) -> str:
        # 命名空间与作用域各占一个固定位置。
        ns = _quote_segment(self.namespace)
        scope = self.scope.value

        # 自定义路径保留内部层级，省略空目标。
        if self.scope == SecretScope.CUSTOM:
            return f'{SECRET_SCHEME}:/{ns}/{scope}/{_quote_custom_path(self.name)}'

        # 全局名称直接跟在作用域之后。
        if self.scope == SecretScope.GLOBAL:
            return f'{SECRET_SCHEME}:/{ns}/{scope}/{_quote_segment(self.name)}'

        # 服务和主机先写目标再写名称，两段分别编码。
        return (
            f'{SECRET_SCHEME}:/{ns}/{scope}/'
            f'{_quote_segment(self.target)}/{_quote_segment(self.name)}'
        )


# 让扫描器在同一集合中保留无法解析的输入。
@dataclass(frozen=True)
class BadSecretURI:
    # 整值解析失败时保存去掉首尾空白的文本，嵌入式引用则保留原字段全文。
    raw: str
    # 记录解析失败或不允许嵌入的原因。
    error: str
    # 无法从地址可靠取值时使用扫描上下文。
    namespace: str

    # 错误项原样返回，不能据此认定地址合法。
    def to_uri(self) -> str:
        return self.raw


# ---------------------------------------------------------------------------
# Parsers
# ---------------------------------------------------------------------------

# 将完整引用拆成四个字段，结构错误统一对外抛出密钥异常。
def parse_secret_uri(uri: str) -> SecretRef:
    """
    Parse a secret reference URI.

    Canonical forms:
      secret:/<namespace>/global/<name>
      secret:/<namespace>/service/<target>/<name>
      secret:/<namespace>/host/<target>/<name>
      secret:/<namespace>/custom/<path>

    All segments must match [A-Za-z0-9._-]+ and must not end with '.'.
    Percent-encoding, query strings, fragments, and URI authority are not supported.
    """
    try:
        # 直接调用解析器时不接受字节串等其他类型。
        if not isinstance(uri, str):
            raise CephSecretException('secret uri must be a string')

        # 外层扫描可事先去空白，直接解析要求输入已经整理好。
        if uri != uri.strip():
            raise CephSecretException(
                f'Invalid secret uri {uri!r}: leading/trailing whitespace is not allowed'
            )

        # 先拆出方案、路径和附加部分，再检查内部引用限制。
        parsed = urlparse(uri)
        # 其他方案的路径不能用于密钥查询。
        if parsed.scheme != SECRET_SCHEME:
            raise CephSecretException(f'Not a secret uri: {uri!r}')
        # 非空查询或片段会引入路径之外的信息。
        if parsed.query or parsed.fragment:
            raise CephSecretException(
                f'Invalid secret uri {uri!r}: query strings and fragments are not supported'
            )
        # 解析结果可识别非空主机，另查原文的 secret:// 前缀以拒绝 secret:/// 这类空主机写法。
        if uri.startswith(f'{SECRET_SCHEME}://') or parsed.netloc:
            raise CephSecretException(
                f'Invalid secret uri {uri!r}: authority is not supported; '
                f'use secret:/<namespace>/<scope>/<path>'
            )

        # Canonical form: secret:/<namespace>/<scope>/<path>.
        path = parsed.path or ''
        # 方案后必须从根路径开始。
        if not path.startswith('/'):
            raise CephSecretException(
                f'Invalid secret uri {uri!r}: expected secret:/<namespace>/<scope>/<path>'
            )

        # Reject percent-encoding: the strict segment grammar has a single canonical
        # spelling for every valid identifier. Accepting encoded aliases (e.g.
        # db%2Dpassword → db-password, app%2Fdb → app/db) would silently create
        # multiple URIs that resolve to the same secret.
        # 在拆段前拒绝编码别名，不对路径做百分号解码。
        if '%' in path:
            raise CephSecretException(
                f'Invalid secret uri {uri!r}: percent-encoding is not supported'
            )

        # Split on raw '/' — no unquote() needed since percent-encoding is rejected.
        # 只切开前两个分隔位置，给自定义名称留下完整层级。
        namespace_raw, sep, remainder = path.lstrip('/').partition('/')
        scope_raw, sep2, rest_raw = remainder.partition('/') if sep else ('', '', '')
        # 缺少任一分隔符就无法同时定位命名空间、作用域和名称。
        if not (sep and sep2):
            raise CephSecretException(
                f'Invalid secret uri {uri!r}: expected secret:/<namespace>/<scope>/<path>'
            )

        # 引用中的作用域只接受枚举值，不走简写路径的大小写兼容逻辑。
        scope = SecretScope.from_str(scope_raw)

        # 无目标的两种作用域都将剩余文本交给名称校验。
        if scope in (SecretScope.GLOBAL, SecretScope.CUSTOM):
            target = ''
            name = rest_raw
        else:
            # 只分出第一个目标段，缺名或多余斜杠由构造器拒绝。
            target_raw, _, name_raw = rest_raw.partition('/')
            target = target_raw
            name = name_raw

        # Single construction point: SecretRef validates all fields.
        # ValueError is re-raised with the original URI for user-facing messages.
        try:
            # 统一构造可比较的地址对象，避免各分支重复校验。
            return SecretRef(namespace=namespace_raw, scope=scope, target=target, name=name)
        # 带上原始引用，便于从一批输入中找出错误项。
        except ValueError as e:
            raise CephSecretException(f'Invalid secret uri {uri!r}: {e}') from e

    # 已经分类的错误保持原有上下文。
    except CephSecretException:
        raise
    # 将底层解析器的值错误转换为统一异常类型。
    except ValueError as e:
        raise CephSecretException(str(e)) from e
    # 其他异常额外注明触发解析的输入。
    except Exception as e:
        raise CephSecretException(f'Invalid secret uri {uri!r}: {e}') from e


# 无方案名的路径允许按枚举名称匹配作用域。
def _coerce_scope(s: str) -> 'SecretScope':
    # Accept both enum values ('global') and enum names ('GLOBAL').
    # 空白作用域无法选择后续路径结构。
    if not s.strip():
        raise CephSecretException('Scope must not be empty')
    s_norm = s.strip()
    try:
        # 优先匹配原始枚举值。
        return SecretScope(s_norm)
    except Exception:
        try:
            # 再用大写成员名查找，兼容混合大小写。
            return SecretScope[s_norm.upper()]
        except Exception:
            # 两种匹配均失败时给出可选值。
            allowed = ', '.join(x.value for x in SecretScope)
            raise CephSecretException(
                f'Unknown scope {s!r}. Expected one of: {allowed}'
            )


# 解析不带方案名的定位路径，最终复用完整引用的字段约束。
def parse_secret_path(path: str) -> SecretRef:
    """
    Parse a secret locator path (no URI scheme, no percent-encoding):
      <namespace>/global/<name>
      <namespace>/service/<target>/<name>
      <namespace>/host/<target>/<name>
      <namespace>/custom/<any-path>

    Returns a validated SecretRef. Raises CephSecretException on any
    structural or content error.
    """
    # 只允许文本路径进入分段流程。
    if not isinstance(path, str):
        raise CephSecretException('secret path must be a string')

    # 拒绝整体首尾空白，避免悄悄改变名称。
    if path != path.strip():
        raise CephSecretException(
            f'Invalid secret path {path!r}: leading/trailing whitespace is not allowed'
        )

    p = path.strip()
    # 空串没有命名空间可供定位。
    if not p:
        raise CephSecretException('Invalid secret path: empty')

    # 允许一个可选前导斜杠，多个则直接报错。
    if p.startswith('//'):
        raise CephSecretException(
            f"Invalid secret path {path!r}: multiple leading slashes are not allowed"
        )
    # 去掉允许的前导符后从命名空间开始计数。
    p = p.lstrip('/')

    # 保留每个分隔位置以便逐段检查。
    segs = p.split('/')
    # 连续斜杠和末尾斜杠都会产生空段。
    if any(s == '' for s in segs):
        raise CephSecretException(
            f"Invalid secret path {path!r}: empty segment (check for '//' or trailing '/')"
        )
    # 先检查段边界，避免宽松的作用域转换吞掉空白。
    if any(s != s.strip() for s in segs):
        raise CephSecretException(
            f"Invalid secret path {path!r}: segments must not contain leading/trailing whitespace"
        )
    # 即使没有目标也至少需要命名空间、作用域和名称。
    if len(segs) < 3:
        raise CephSecretException(
            f"Invalid secret path {path!r}. Use '<namespace>/<scope>/<path>'."
        )

    # 固定取前两段，余下段数取决于作用域。
    ns, scope_s = segs[0], segs[1]
    # 将路径中的成员名转换成统一的枚举值。
    scope = _coerce_scope(scope_s)
    rest = segs[2:]

    # 全局名称必须恰好占一段。
    if scope == SecretScope.GLOBAL:
        if len(rest) != 1:
            raise CephSecretException(
                f"Invalid secret path {path!r}: global scope expects '<namespace>/global/<name>'"
            )
        target, name = '', rest[0]

    # 自定义名称重组全部剩余段，保持原有顺序。
    elif scope == SecretScope.CUSTOM:
        target, name = '', '/'.join(rest)

    # 主机和服务路径必须恰好余下目标、名称两段。
    elif len(rest) != 2:
        raise CephSecretException(
            f"Invalid secret path {path!r}: {scope.value!r} scope expects "
            f"'<namespace>/{scope.value}/<target>/<name>'"
        )

    else:
        # 目标在前，名称在后，与序列化顺序一致。
        target, name = rest[0], rest[1]

    try:
        # 构造时再核对字符集和末尾点等内容约束。
        return SecretRef(ns, scope, target, name)
    # 将字段级错误连同输入路径交给调用者。
    except ValueError as e:
        raise CephSecretException(f'Invalid secret path {path!r}: {e}') from e
