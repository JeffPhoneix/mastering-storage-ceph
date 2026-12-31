import errno

# 卷操作以该异常跨层传递命令返回码和可读原因。
class VolumeException(Exception):
    # 原样接收调用方已经转换好的错误信息。
    def __init__(self, error_code, error_message):
        # 通常为负错误号，供上层按缺失、隔离等条件分支。
        self.errno = error_code
        # 独立保留说明，避免命令错误流重复拼接错误号。
        self.error_str = error_message

    # 转为管理命令的返回码、空标准输出和错误文本。
    def to_tuple(self):
        return self.errno, "", self.error_str

    # 日志表示同时保留错误号与原因。
    def __str__(self):
        return "{0} ({1})".format(self.errno, self.error_str)

# 区分子卷元数据读写失败与普通卷访问失败。
class MetadataMgrException(Exception):
    # 保存元数据层返回的信息供外层按操作改写。
    def __init__(self, error_code, error_message):
        # 保留错误号以便隔离判断也能识别元数据访问被拒。
        self.errno = error_code
        # 记录失败的元数据操作原因。
        self.error_str = error_message

    # 提供克隆收尾记录异常时使用的文本。
    def __str__(self):
        return "{0} ({1})".format(self.errno, self.error_str)

# 索引读写异常允许扫描方单独识别尚不存在的索引。
class IndexException(Exception):
    # 接收索引操作转换后的文件系统错误。
    def __init__(self, error_code, error_message):
        # 负的路径缺失码可由取任务入口转成空结果。
        self.errno = error_code
        # 保留索引访问失败的具体说明。
        self.error_str = error_message

    # 为查找和解绑失败提供带错误号的日志文本。
    def __str__(self):
        return "{0} ({1})".format(self.errno, self.error_str)

# 状态机用此异常报告非法状态、动作或转换。
class OpSmException(Exception):
    # 保存拒绝转换的原因供克隆驱动转换成卷异常。
    def __init__(self, error_code, error_message):
        # 错误码区分参数无效和初态缺失。
        self.errno = error_code
        # 文本保留引发错误的状态机上下文。
        self.error_str = error_message

    # 直接记录异常时同时显示转换错误码和说明。
    def __str__(self):
        return "{0} ({1})".format(self.errno, self.error_str)

# 子类没有实现取任务或执行接口时让工作线程直接抛出。
class NotImplementedException(Exception):
    pass

# 独立的推迟信号穿过卷异常处理层，由工作线程登记退避。
class JobDeferred(Exception):
    """
    Raised by an async job (from execute_job()) that cannot make progress
    right now (e.g., the subvolume it operates on is quarantined). The job
    is skipped with an exponential backoff instead of being retried on every
    pass. Intentionally not a VolumeException so that the generic handlers in
    the job implementations let it through.
    """
    pass

# 据管理客户端的权限前提，用访问拒绝推断子卷隔离。
def is_quarantined_error(e):
    """
    Check if an exception (VolumeException, MetadataMgrException, ...) was
    caused by a quarantined subvolume. The MDS rejects access to inodes under
    a quarantined subvolume with EACCES for clients that lack quarantine
    access (q/Q) -- which includes the mgr, whose 'allow *' does not imply it.
    Since the mgr's caps otherwise permit everything, EACCES is only expected
    due to quarantine.
    """
    # 只匹配负错误号，缺少该字段时不推断隔离。
    return getattr(e, 'errno', None) == -errno.EACCES

# 将等待集群响应超时与收到明确失败应答区分开。
class ClusterTimeout(Exception):
    """
    Exception indicating that we timed out trying to talk to the Ceph cluster,
    either to the mons, or to any individual daemon that the mons indicate ought
    to be up but isn't responding to us.
    """
    pass

# 记录集群命令已返回但结果与预期不符的情形。
class ClusterError(Exception):
    """
    Exception indicating that the cluster returned an error to a command that
    we thought should be successful based on our last knowledge of the cluster
    state.
    """
    # 保留操作上下文，方便上层报告是哪一步失败。
    def __init__(self, action, result_code, result_str):
        # 保存发起命令时要完成的动作。
        self._action = action
        # 保存集群实际应答码。
        self._result_code = result_code
        # 保存应答返回的错误详情。
        self._result_str = result_str

    # 把应答与原动作组合成一条失败说明。
    def __str__(self):
        return "Error {0} (\"{1}\") while {2}".format(
            self._result_code, self._result_str, self._action)

# 标识驱逐客户端未能完成，供卷命令单独映射返回码。
class EvictionError(Exception):
    pass
