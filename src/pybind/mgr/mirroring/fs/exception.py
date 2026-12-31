# 镜像命令通过异常参数把业务错误传回管理器的命令接口。
class MirrorException(Exception):
    # 未给出说明时也保留第二个参数，供调用方按位置读取。
    def __init__(self, error_code, error_msg=''):
        # 依次保存返回码和错误文本，调用方负责传入带符号的错误码。
        super().__init__(error_code, error_msg)
