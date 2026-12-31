# -*- coding: utf-8 -*-
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import List, Optional, TYPE_CHECKING
from ceph_secrets_types import SecretScope


# 延迟求值的类型注解允许后端接口只在静态检查时引用记录实现。
if TYPE_CHECKING:
    # Import only for type-checkers to avoid runtime import cycles
    from .secret_store import SecretRecord


# 按命名空间、作用域、目标和名称定位记录，变更计数由后端维护。
class SecretStorageBackend(ABC):
    """
    Abstract base class for ceph secrets storage backends.

    Backends store secret instances addressed by:
      (namespace, scope, target, name)

    For custom scope, target is empty and name stores the free-form path suffix.

    Epoch:
      Each namespace has an independent monotonic epoch counter that is bumped
      on every set and on rm only when an existing secret is actually removed.
      Consumers can use get_epoch(namespace) as a cheap change-detector to
      avoid re-fetching secrets when nothing changed in their namespace.

    Implementations:
      - SecretStoreMon  (Mon KV store)
      - Vault backend (future)
    """

    # 查无此键返回空值，让上层能把缺失与记录损坏分开处理。
    @abstractmethod
    def get(self, namespace: str, scope: SecretScope, target: str, name: str) -> Optional["SecretRecord"]:
        ...

    # 写入原始字符串及来源、可编辑标志，返回带本次版本的记录并推进命名空间计数。
    @abstractmethod
    def set(
        self,
        namespace: str,
        scope: SecretScope,
        target: str,
        name: str,
        data: str,
        user_made: bool = True,
        editable: bool = True,
    ) -> "SecretRecord":
        ...

    # 返回删除前是否存在记录，只有删除已有记录才推进计数。
    @abstractmethod
    def rm(self, namespace: str, scope: SecretScope, target: str, name: str) -> bool:
        ...

    # 按可选条件筛选完整记录，是否向调用方展示数据由模块决定。
    @abstractmethod
    def ls(
        self,
        namespace: Optional[str] = None,
        scope: Optional[SecretScope] = None,
        target: Optional[str] = None,
    ) -> List["SecretRecord"]:
        ...

    # 按命名空间查询变更提示，无需枚举各条记录的版本。
    @abstractmethod
    def get_epoch(self, namespace: str) -> int:
        """Return the current epoch for *namespace*."""
        ...

    # 由写入和删除路径调用，返回递增后的命名空间计数。
    @abstractmethod
    def bump_epoch(self, namespace: str) -> int:
        """Increment and persist the epoch for *namespace*; return the new value."""
        ...
