# -*- coding: utf-8 -*-
import functools
from typing import Any, Dict, List, Optional, Callable, Tuple, TypeVar, Union
import errno

from .cli import CephSecretsCLICommand
from object_format import ObjectFormatAdapter, ErrorResponse, Responder
from mgr_module import (
    MgrModule,
    Option
)
from .secret_mgr import SecretMgr
from ceph_secrets_types import (
    CephSecretException,
    CephSecretDataError,
    CephSecretNotFoundError,
    SecretRef,
    SecretScope,
    parse_secret_path,
    parse_secret_uri,
)
from .backends import BACKENDS


# 装饰前后沿用同一成功返回类型，兼容字典和命令结果三元组。
_T = TypeVar('_T')


# 在命令边界统一转换密钥异常，远程方法不经过这一层。
def _handle_secret_errors(fn: Callable[..., _T]) -> Callable[..., _T]:
    """Decorator for CLI handlers: converts CephSecretException into
    ErrorResponse so that Responder / ErrorResponseHandler can catch it."""
    # 保留原函数签名信息，供外层命令装饰器提取参数。
    @functools.wraps(fn)
    # 将位置参数和关键字参数原样传给具体命令。
    def wrapper(*args: Any, **kwargs: Any) -> _T:
        try:
            return fn(*args, **kwargs)
        # 仅捕获密钥异常，显式抛出的命令错误保留原返回码。
        except CephSecretException as e:
            # 未指定错误码时由 ErrorResponse 默认使用负的 EINVAL，并保留原异常链。
            raise ErrorResponse(str(e)) from e
    return wrapper


# 活动 mgr 在同一模块实例上分派命令和跨模块调用。
class Module(MgrModule):
    """Standalone secrets mgr module.

    This module owns the mgr KV-store entries for secrets (namespace: mgr/secrets)
    and provides both:
      - RPC methods for other mgr modules via `remote(...)`
      - CLI commands: `ceph secret ...`

    Storage keys inside the mgr KV store:
      secret data:   secret_store/v1/<namespace>/<scope>/...
      epoch (meta):  secret_store/meta/<namespace>/_epoch

    Epoch is per-namespace: a mutation in namespace A does not affect the epoch
    of namespace B, so consumers only see changes relevant to their namespace.
    Epoch logic lives entirely in the store backend so future backends
    (e.g. Vault) can implement it natively.

    Method organisation:
      - Public methods (no leading underscore): RPC surface called via
        mgr.remote(). Accept individual kwargs for wire-format compatibility.
        Each delegates immediately to the corresponding _secret_* method.
      - Private _secret_* methods: real implementations, operate on SecretRef.
        Called directly by CLI handlers and internal code.
    """
    # 基类注册命令和按前缀查找处理函数时都使用本模块的命令表。
    CLICommand = CephSecretsCLICommand

    # 向 mgr 声明后端选择项，未配置时使用 Mon 键值存储。
    MODULE_OPTIONS = [
        Option(
            'secrets_backend',
            type='str',
            default='mon',
            desc='Secrets storage backend. Currently only "mon" (Mon KV store) is supported.',
        ),
    ]

    # 构造实例时选定后端，后续请求复用同一个管理对象。
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        # 先初始化基类提供的模块配置和存储访问接口。
        super().__init__(*args, **kwargs)
        # 只在构造时读取选项，本类没有随配置通知切换后端的路径。
        backend_name: str = str(self.get_module_option('secrets_backend'))
        try:
            # 按名称精确匹配已注册的实现。
            backend_cls = BACKENDS[backend_name]
        # 未知名称直接中止初始化，避免悄悄改用其他存储。
        except KeyError as e:
            raise RuntimeError(
                f"Unsupported secrets backend: {backend_name}"
            ) from e
        try:
            # 后端通过当前模块访问自己的键空间，命令与远程方法共享这条路径。
            self.secret_mgr = SecretMgr(backend_cls(self))
        # 把已选后端的构造异常连同后端名交给加载方。
        except Exception as e:
            raise RuntimeError(
                f"Failed to initialize secrets backend '{backend_name}': {e}"
            ) from e

    # ------------------------------------------------------------------ epoch

    # 供调用方按命名空间探测变化，计数与单条记录版本独立。
    def secret_get_epoch(self, namespace: str) -> int:
        """Return the current epoch for *namespace*.

        Consumers (e.g., cephadm) can use this as a cheap change-detector:
        if the epoch hasn't changed since the last check, no secrets in this
        namespace have been mutated.
        """
        # 直接读取后端计数，Mon 后端遇到缺失或无法转换的值会返回零。
        return self.secret_mgr.store.get_epoch(namespace)

    # ------------------------------------------------------------------ RPC surface

    # 列举匹配记录，分别控制原始数据和内部策略的可见性。
    def secret_ls(
        self,
        namespace: Optional[str] = None,
        scope: Optional[str] = None,
        target: Optional[str] = None,
        show_values: bool = False,
        show_internals: bool = False,
    ) -> Dict[str, Any]:
        # 空作用域表示不限范围，非空值必须匹配已知枚举。
        sc = SecretScope.from_str(scope) if scope else None
        # 先由后端筛选并校验记录，再决定各条记录的输出字段。
        records = self.secret_mgr.ls(namespace=namespace, scope=sc, target=target)
        out: Dict[str, Any] = {}
        # 逐条用路径作键，保留命名空间以区分跨空间的同名记录。
        for r in records:
            # 主机和服务路径需要目标段才能唯一定位。
            if r.ref.target:
                key = f'{r.ref.namespace}/{r.ref.scope.value}/{r.ref.target}/{r.ref.name}'
            else:
                # 全局和自定义路径省略目标，自定义名称本身可以有多段。
                key = f'{r.ref.namespace}/{r.ref.scope.value}/{r.ref.name}'
            # 列表始终带引用，展示策略不会自动开启原文输出。
            out[key] = r.to_public_json(
                include_data=bool(show_values),
                include_policy=show_internals,
                include_ref=True,
            )
        return out

    # 用远程参数查询单条记录，默认只返回元数据。
    def secret_get(
        self,
        namespace: str,
        scope: Union[SecretScope, str],
        target: str,
        name: str,
        reveal: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """RPC surface — called via mgr.remote(). Internal code uses _secret_get()."""
        # 先校验定位字段，再把是否显示原文的选择交给单条查询。
        return self._secret_get(
            self.secret_mgr.make_ref(namespace, scope, target, name),
            reveal=reveal,
        )

    # 为需要直接使用密钥内容的调用方提供字符串接口。
    def secret_get_value(
        self,
        namespace: str,
        scope: Union[SecretScope, str],
        target: str,
        name: str,
    ) -> Optional[str]:
        """RPC surface — return the raw secret data string, or None if not found.

        Called via mgr.remote(). Internal code uses _secret_get_value().
        """
        # 从分散字段构造引用，缺失时沿用内部查询的空值。
        return self._secret_get_value(
            self.secret_mgr.make_ref(namespace, scope, target, name)
        )

    # 按单条记录查询版本，避免向远程调用方返回内容。
    def secret_get_version(
        self,
        namespace: str,
        scope: Union[SecretScope, str],
        target: str,
        name: str,
    ) -> Optional[int]:
        """RPC surface — called via mgr.remote(). Internal code uses _secret_get_version()."""
        # 和取值接口共用引用校验，版本来自该引用的记录。
        return self._secret_get_version(
            self.secret_mgr.make_ref(namespace, scope, target, name)
        )

    # 批量版本查询用原始 URI 作键，区分非法输入和合法但缺失的记录。
    def secret_get_versions(self, uris: List[str]) -> Dict[str, Optional[int]]:
        """Batch-fetch version numbers for a list of secret URIs.

        Each entry in *uris* must be a canonical ``secret:/...`` URI, such as
        one returned by ``SecretRef.to_uri()``. URIs that cannot be parsed are
        skipped and logged at ERROR level; a missing key in the result indicates
        malformed input rather than a not-found secret.

        Note that ``scan_refs()`` may also return malformed or embedded
        secret-like strings for validation/reporting. Callers should pass only
        canonical ``secret:/...`` URIs to this method.

        Returns a dict keyed by the input URI mapping to the current version
        integer, or ``None`` if the secret does not exist.
        """
        out: Dict[str, Optional[int]] = {}
        # 空输入得到空映射，重复 URI 会再次查询并覆盖同一结果项。
        for uri in uris or []:
            try:
                # 按 URI 语法解析，不能直接传命令使用的无协议路径。
                ref = parse_secret_uri(uri)
            # 仅跳过解析失败的输入，不为它写入缺失标记。
            except CephSecretException:
                self.log.error(
                    "secret_get_versions: skipping invalid URI %r",
                    uri, exc_info=True
                )
                continue
            # 读取放在解析异常处理之外，记录损坏会中止整批查询。
            out[uri] = self._secret_get_version(ref)  # CephSecretDataError propagates
        return out

    # 远程写入允许调用方同时指定密钥来源和后续可编辑性。
    def secret_set(
        self,
        namespace: str,
        scope: Union[SecretScope, str],
        target: str,
        name: str,
        data: str,
        user_made: bool = True,
        editable: bool = True,
    ) -> Dict[str, Any]:
        """RPC surface — called via mgr.remote(). Internal code uses _secret_set()."""
        # 构造有效引用后连同两个策略标志传给共享写入路径。
        return self._secret_set(
            self.secret_mgr.make_ref(namespace, scope, target, name),
            data=data,
            user_made=user_made,
            editable=editable,
        )

    # 远程删除以布尔值表示删除前是否查到该键。
    def secret_rm(
        self,
        namespace: str,
        scope: Union[SecretScope, str],
        target: str,
        name: str,
    ) -> bool:
        """RPC surface — called via mgr.remote(). Internal code uses _secret_rm()."""
        # 校验定位字段后直接返回后端的存在性判断。
        return self._secret_rm(self.secret_mgr.make_ref(namespace, scope, target, name))

    # 把嵌套对象中的完整引用替换成原文，遇到无法解析的引用就抛错。
    def resolve_object(self, obj: Any) -> Any:
        return self.secret_mgr.resolve_object(obj)

    # 将扫描结果转换成去重、排序的字符串，错误引用保留其原始文本。
    def scan_refs(self, obj: Any, namespace: str) -> List[str]:
        return sorted({u.to_uri() for u in
                       self.secret_mgr.scan_refs(obj, namespace)})

    # 只输出格式错误或读取失败的引用，便于调用方逐项定位。
    def scan_unresolved_refs(self, obj: Any, namespace: str) -> List[str]:
        return sorted({u.to_uri() for u in
                       self.secret_mgr.scan_unresolved_refs(obj, namespace)})

    # ------------------------------------------------------------------ ref-based implementations

    # 将单条读取结果裁剪为对外字段，并把缺失转换为空值。
    def _secret_get(self, ref: SecretRef, reveal: bool = False) -> Optional[Dict[str, Any]]:
        try:
            # 先读完整记录，即使隐藏原文也会校验存储内容。
            rec = self.secret_mgr.get(ref)
        # 损坏必须向上传播，避免调用方把它当成可新建的空位。
        except CephSecretDataError:
            # Corruption is not the same as absence; let callers/CLI report a
            # data error instead of returning the same sentinel as "not found".
            raise
        # 只有查无记录才返回空值，命令层据此报告找不到。
        except CephSecretNotFoundError:
            return None
        # 单条响应省略策略和引用，只有显式请求才附带原文。
        return rec.to_public_json(include_data=reveal, include_policy=False, include_ref=False)

    # 原文接口直接取出数据字段，不套用公开记录格式。
    def _secret_get_value(self, ref: SecretRef) -> Optional[str]:
        """Return the raw data string for a secret, or None if not found."""
        try:
            # 通过管理层查找，保留损坏与缺失两类异常。
            rec = self.secret_mgr.get(ref)
        # 损坏时禁止用空值替代真实错误。
        except CephSecretDataError:
            raise
        # 合法引用找不到时允许调用方自行处理缺失。
        except CephSecretNotFoundError:
            return None
        return rec.data

    # 单查和批查都从已校验记录的元数据取得版本。
    def _secret_get_version(self, ref: SecretRef) -> Optional[int]:
        try:
            # 此处仍会读取完整记录，没有独立的版本键。
            rec = self.secret_mgr.get(ref)
        # 即使仅查询版本也要暴露记录损坏。
        except CephSecretDataError:
            raise
        # 用空值表示缺失，正常版本从一开始。
        except CephSecretNotFoundError:
            return None
        return rec.metadata.version

    # 汇合命令与远程写入，统一限制写入响应的可见字段。
    def _secret_set(
        self,
        ref: SecretRef,
        data: str,
        user_made: bool = True,
        editable: bool = True,
    ) -> Dict[str, Any]:
        # 把引用拆成后端所需的定位字段，由管理层校验数据和传递策略。
        rec = self.secret_mgr.set(
            namespace=ref.namespace,
            scope=ref.scope,
            target=ref.target,
            name=ref.name,
            data=data,
            user_made=user_made,
            editable=editable,
        )
        # 写入应答只带元数据，调用方可取得新版本而不会收到密钥回显。
        return rec.to_public_json(include_data=False, include_policy=False, include_ref=False)

    # 沿用管理层的删除结果，交给各入口决定如何表示缺失。
    def _secret_rm(self, ref: SecretRef) -> bool:
        return self.secret_mgr.rm(ref.namespace, ref.scope, ref.target, ref.name)

    # ------------------------------------------------------------------ CLI commands

    # 注册只读列表命令，由响应适配器格式化结果并接收转换后的异常。
    @CephSecretsCLICommand.Read('secret ls')
    @Responder(functools.partial(ObjectFormatAdapter, compatible=True))
    @_handle_secret_errors
    def _cli_secret_ls(
        self,
        namespace: Optional[str] = None,
        scope: Optional[str] = None,
        sec_target: Optional[str] = None,
        reveal: bool = False,
        show_internals: bool = False,
    ) -> Dict[str, Any]:
        # 将命令目标参数和原文开关映射到列表接口，内部策略由另一个开关控制。
        return self.secret_ls(
            namespace=namespace,
            scope=scope,
            target=sec_target,
            show_values=reveal,
            show_internals=show_internals,
        )

    # 注册按路径读取记录的命令，默认隐藏原文。
    @CephSecretsCLICommand.Read('secret get')
    @Responder(functools.partial(ObjectFormatAdapter, compatible=True))
    @_handle_secret_errors
    def _cli_secret_get_by_path(
        self,
        path: str,
        reveal: bool = False,
    ) -> Dict[str, Any]:
        # 命令路径不带协议头，按作用域拆分目标和名称。
        ref = parse_secret_path(path)
        # 把原文开关传入共享查询，保留记录损坏异常。
        res = self._secret_get(ref, reveal=reveal)
        # 仅在记录缺失时指定 ENOENT，由外层响应器生成命令结果。
        if res is None:
            raise ErrorResponse('secret error: not found', return_value=-errno.ENOENT)
        return res

    # 原文命令自行返回三元组，这里没有套用其他命令的 Responder。
    @CephSecretsCLICommand.Read('secret get-value')
    @_handle_secret_errors
    def _cli_secret_get_value_by_path(
        self,
        path: str,
    ) -> Tuple[int, str, str]:
        """Return the raw secret data string for the given path.

        Unlike ``secret get --reveal``, this command outputs the secret value
        directly as a plain string with no JSON envelope, making it suitable
        for use in shell scripts and pipelines.
        """
        # 先校验路径，避免把格式错误误报成记录缺失。
        ref = parse_secret_path(path)
        # 直接取字符串，成功时原文进入标准输出位置。
        value = self._secret_get_value(ref)
        # 缺失时虽指定 ENOENT，异常未经响应器转换，最终由 ActivePyModule 按负的 EINVAL 收尾。
        if value is None:
            raise ErrorResponse('secret error: not found', return_value=-errno.ENOENT)
        return 0, value, ''

    # 将设置命令注册为写操作，数据来自命令输入缓冲区。
    @CephSecretsCLICommand.Write('secret set')
    @Responder(functools.partial(ObjectFormatAdapter, compatible=True))
    @_handle_secret_errors
    def _cli_secret_set_by_path(
        self,
        path: str,
        inbuf: Optional[str] = None,
    ) -> Dict[str, Any]:
        # 命令分派只转交非空输入，空文件也会沿用默认空值并触发此提示。
        if inbuf is None:
            raise ErrorResponse('secret error: use -i to provide secret data')
        # 直接传入空串时单独报错，非空原文中的空白保持不变。
        if inbuf == '':
            raise ErrorResponse('secret error: secret data must not be empty')
        # 数据检查通过后才解析命令路径。
        ref = parse_secret_path(path)
        # 命令沿用用户创建且可编辑的默认策略。
        return self._secret_set(ref, data=inbuf)

    # 删除使用写权限，返回状态由删除前的查询结果决定。
    @CephSecretsCLICommand.Write('secret rm')
    @Responder(functools.partial(ObjectFormatAdapter, compatible=True))
    @_handle_secret_errors
    def _cli_secret_rm_by_path(
        self,
        path: str,
    ) -> Dict[str, Any]:
        # 与读取共用路径解析规则，确保两条命令定位同一个键。
        ref = parse_secret_path(path)
        # 后端返回删除前观察到的存在性。
        existed = self._secret_rm(ref)
        # 重复删除以正常响应中的缺失状态收尾。
        return {'status': 'removed' if existed else 'not_found'}
