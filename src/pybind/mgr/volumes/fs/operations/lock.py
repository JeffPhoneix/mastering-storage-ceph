from contextlib import contextmanager
import logging
from threading import Lock
from typing import Dict

log = logging.getLogger(__name__)

# singleton design pattern taken from http://www.aleax.it/5ep.html

# 同一模块实例环境中的各卷共用一把进程内互斥锁。
class GlobalLock(object):
    """
    Global lock to serialize operations in mgr/volumes. This lock
    is currently held when accessing (opening) a volume to perform
    group/subvolume operations. Since this is a big lock, it's rather
    inefficient -- but right now it's ok since mgr/volumes does not
    expect concurrent operations via its APIs.

    As and when features get added (such as clone, where mgr/volumes
    would maintain subvolume states in the filesystem), there might
    be a need to allow concurrent operations. In that case it would
    be nice to implement an efficient path based locking mechanism.

    See: https://people.eecs.berkeley.edu/~kubitron/courses/cs262a-F14/projects/reports/project6_report.pdf
    """
    # 各包装对象共享同一份状态，卷名不参与划分。
    _shared_state: Dict = {
        # 普通锁不可重入，已持锁的调用链应复用卷句柄。
        'lock' : Lock(),
        # 标志只记录首次初始化，不表示当前是否持锁。
        'init' : False
    }

    # 即使已有实例，构造时也要先经过共享锁。
    def __init__(self):
        # 与正在执行的独占卷操作互斥，等待期间尚未借出新句柄。
        with self._shared_state['lock']:
            # 只有首个进入的构造者需要翻转标志。
            if not self._shared_state['init']:
                self._shared_state['init'] = True
        # share this state among all instances
        # 后续实例属性访问都指向类级共享字典。
        self.__dict__ = self._shared_state

    # 将临界区延伸到调用方使用卷句柄的整个上下文。
    @contextmanager
    def lock_op(self):
        log.debug("entering global lock")
        # 只串行化同样取锁的路径，无锁复制仍可并行进行。
        with self._shared_state['lock']:
            log.debug("acquired global lock")
            # 调用方正常退出或抛异常都会离开外层上下文并释放锁。
            yield
        log.debug("exited global lock")
