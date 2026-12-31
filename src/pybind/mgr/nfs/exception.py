import errno
from typing import Optional


# NFS 业务异常同时向命令响应层提供返回码和可读消息。
class NFSException(Exception):
    # 未指定错误类别时用负一作为通用失败码。
    def __init__(self, err_msg: str, errno: int = -1) -> None:
        # 保留两个位置参数，供通用异常处理代码读取。
        super(NFSException, self).__init__(errno, err_msg)
        # ErrorResponse.wrap 从该属性提取命令返回码。
        self.errno = errno
        # 消息单独保存，避免把错误码重复拼入提示。
        self.err_msg = err_msg

    # 批量导出结果可直接用异常文本记录失败原因。
    def __str__(self) -> str:
        return self.err_msg


# 参数冲突或取值非法时归入无效操作。
class NFSInvalidOperation(NFSException):
    # 统一传递负的 EINVAL，调用方只需描述约束。
    def __init__(self, err_msg: str) -> None:
        super(NFSInvalidOperation, self).__init__(err_msg, -errno.EINVAL)


# 为缺失的集群、文件系统及导出提供共同的异常类型。
class NFSObjectNotFound(NFSException):
    # 保留具体资源的提示并统一映射到负的 ENOENT。
    def __init__(self, err_msg: str) -> None:
        super(NFSObjectNotFound, self).__init__(err_msg, -errno.ENOENT)


# 将文件系统查找失败与导出目录检查失败区分开。
class FSNotFound(NFSObjectNotFound):
    # 在错误中带回请求指定的文件系统名。
    def __init__(self, fs_name: Optional[str]) -> None:
        super(FSNotFound, self).__init__(f'filesystem {fs_name} not found')


# 集群检查失败时由各命令复用同一错误。
class ClusterNotFound(NFSObjectNotFound):
    # 继承资源缺失的返回码并固定集群级提示。
    def __init__(self) -> None:
        super(ClusterNotFound, self).__init__('cluster does not exist')
