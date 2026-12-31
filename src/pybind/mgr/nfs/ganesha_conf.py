import errno
from typing import cast, List, Dict, Any, Optional, Set, TYPE_CHECKING
from os.path import isabs

from mgr_module import NFS_GANESHA_SUPPORTED_FSALS

from .exception import NFSException, NFSInvalidOperation, FSNotFound
from .utils import check_fs
from .qos_conf import QOS
from .ganesha_raw_conf import RawBlock

if TYPE_CHECKING:
    from nfs.module import Module


# 按嵌套层数计算行首空格，每层默认四个。
def _indentation(depth: int, size: int = 4) -> str:
    return " " * (depth * size)


# 按参数类型和所属块选择 Ganesha 的字面量写法。
def _format_val(block_name: str, key: str, val: str) -> str:
    # 列表逐项沿用同一字段的引号规则，元素间只加逗号和空格。
    if isinstance(val, list):
        return ', '.join([_format_val(block_name, key, v) for v in val])
    # 布尔值也属于整数类型，必须先转成小写的配置关键字。
    if isinstance(val, bool):
        return str(val).lower()
    # 数字和 CLIENT 中的地址直接写出，地址列表也逐项走此分支。
    if isinstance(val, int) or (block_name == 'CLIENT'
                                and key == 'clients'):
        return '{}'.format(val)
    # 其他值外包双引号，这里不转义内容中的引号。
    return '"{}"'.format(val)


# 导出和客户端规则共用这组身份映射策略别名。
def _validate_squash(squash: str) -> None:
    valid_squash_ls = [
        "root", "root_squash", "rootsquash", "rootid", "root_id_squash",
        "rootidsquash", "all", "all_squash", "allsquash", "all_anomnymous",
        "allanonymous", "no_root_squash", "none", "noidsquash",
    ]
    # 只在比对时忽略大小写，写回时仍保留调用方的拼写。
    if squash.lower() not in valid_squash_ls:
        raise NFSInvalidOperation(
            f"squash {squash} not in valid list {valid_squash_ls}"
        )


# 访问策略可授予读写、只读或禁止访问。
def _validate_access_type(access_type: str) -> None:
    valid_access_types = ['rw', 'ro', 'none']
    # 先排除非字符串，避免在无效类型上调用小写转换。
    if not isinstance(access_type, str) or access_type.lower() not in valid_access_types:
        raise NFSInvalidOperation(
            f'{access_type} is invalid, valid access type are'
            f'{valid_access_types}'
        )


# 核对单个 RPC 安全类型，调用方逐项检查 SecType 列表。
def _validate_sec_type(sec_type: str) -> None:
    valid_sec_types = ["none", "sys", "krb5", "krb5i", "krb5p"]
    # 这里按原值匹配，混合大小写也会被拒绝。
    if not isinstance(sec_type, str) or sec_type not in valid_sec_types:
        raise NFSInvalidOperation(
            f"SecType {sec_type} invalid, valid types are {valid_sec_types}")


# 单独校验传输层保护模式，不能用 RPC 认证类型代替。
def _validate_xprtsec_type(xprtsec: str) -> None:
    valid_xprtsec_types = ['none', 'tls', 'mtls']
    # 只有列出的三种小写字符串能作为传输安全选项。
    if not isinstance(xprtsec, str) or xprtsec not in valid_xprtsec_types:
        raise NFSInvalidOperation(
            f"XprtSec {xprtsec} invalid, valid types are {valid_xprtsec_types}")


# 将简化的 Ganesha 文本逐块读成树，后端语义由各配置类解释。
class GaneshaConfParser:
    # 预处理整份输入，让后续递归共享一个字符游标。
    def __init__(self, raw_config: str):
        # 游标从零开始，位置相对压缩后的文本。
        self.pos = 0
        # 累积待解析文本，普通块靠大括号和分号划界。
        self.text = ""
        # 逐行去掉行首空白，使缩进的指令也能被识别。
        for line in raw_config.split("\n"):
            line = line.lstrip()

            # 百分号指令按行结束，去掉引号但保留参数前的分隔空格。
            if line.startswith("%"):
                self.text += line.replace('"', "")
                # 即使输入末行没有换行也补上指令终止符。
                self.text += "\n"
            else:
                # 普通行删除全部空白，双引号内部的空格也不会保留。
                self.text += "".join(line.split())

    # 只查看尚未消费的后缀，所有查找结果都相对此处。
    def stream(self) -> str:
        return self.text[self.pos:]

    # 报错时在游标两侧各取最多三十个字符，起点不能越过文本开头。
    def last_context(self) -> str:
        return f'"...{self.text[max(0, self.pos - 30):self.pos]}<here>{self.stream()[:30]}"'

    # 以首个左花括号为界读块名，返回时游标已进入块体。
    def parse_block_name(self) -> str:
        idx = self.stream().find('{')
        # 没有起始括号时带上当前位置，便于定位残缺输入。
        if idx == -1:
            raise Exception(f"Cannot find block name at {self.last_context()}")
        block_name = self.stream()[:idx]
        # 查找结果是相对偏移，还要越过左括号本身。
        self.pos += idx + 1
        return block_name

    # 在同一入口区分单行引用和可递归嵌套的配置块。
    def parse_block_or_section(self) -> RawBlock:
        # 仅识别小写指令及其后的分隔空格。
        if self.stream().startswith("%url "):
            # section line
            # 跳过五个字符，让剩余内容从地址首字符开始。
            self.pos += 5
            idx = self.stream().find('\n')
            # 找不到行尾时把剩余文本全部作为地址消费。
            if idx == -1:
                value = self.stream()
                self.pos += len(value)
            else:
                # 正常路径只截取本行地址，并将游标移到下一行。
                value = self.stream()[:idx]
                self.pos += idx + 1
            # 引用只保存地址，解析阶段不会打开对应的 RADOS 对象。
            block_dict = RawBlock('%url', values={'value': value})
            return block_dict

        # 普通块名统一大写，便于按 FSAL、CLIENT 等名称筛选。
        block_dict = RawBlock(self.parse_block_name().upper())
        # 递归填充当前节点，块体解析会把结束括号留给本层。
        self.parse_block_body(block_dict)
        # 校验边界后只消费本层右括号，保留随后同级块。
        if self.stream()[0] != '}':
            raise Exception("No closing bracket '}' found at the end of block")
        self.pos += 1
        return block_dict

    # 把参数文本还原为列表、整数、布尔值或字符串。
    def parse_parameter_value(self, raw_value: str) -> Any:
        # 先按逗号分解再递归识别类型，引号内的逗号也会触发拆分。
        if raw_value.find(',') != -1:
            return [self.parse_parameter_value(v.strip())
                    for v in raw_value.split(',')]
        try:
            # 未加引号的数字先转整数，协议号和限流值据此参与数值检查。
            return int(raw_value)
        except ValueError:
            # 只有小写的两个布尔字面量才会转换，其余继续按字符串处理。
            if raw_value == "true":
                return True
            if raw_value == "false":
                return False
            # 只检查首字符就去掉首尾字符，此处没有配对引号校验。
            if raw_value.find('"') == 0:
                return raw_value[1:-1]
            # 无引号地址等原样保留。
            return raw_value

    # 读取一条以分号结束的赋值并写入当前块的参数表。
    def parse_stanza(self, block_dict: RawBlock) -> None:
        equal_idx = self.stream().find('=')
        # 剩余文本中没有等号时无法切分键和值。
        if equal_idx == -1:
            raise Exception("Malformed stanza: no equal symbol found.")
        # 调用方已找到分号，此处取它前面的文本作为本条赋值。
        semicolon_idx = self.stream().find(';')
        # 键名一律小写，后续取值需匹配规范化后的拼写。
        parameter_name = self.stream()[:equal_idx].lower()
        parameter_value = self.stream()[equal_idx + 1:semicolon_idx]
        # 同名参数以后一次解析结果覆盖前一次。
        block_dict.values[parameter_name] = self.parse_parameter_value(parameter_value)
        # 移过整条赋值及终止符，使下一轮从新参数或子块起步。
        self.pos += semicolon_idx + 1

    # 通过分号与左花括号的相对位置判定下一项的语法。
    def parse_block_body(self, block_dict: RawBlock) -> None:
        # 每轮消费一条赋值或一个完整子块，直到遇到当前块的结束符。
        while True:
            # 右括号位于游标处时立即交还控制权，空块也能结束。
            if self.stream().find('}') == 0:
                # block end
                return

            # 记录本轮起点，递归返回后检查是否确实消费了字符。
            last_pos = self.pos
            # 分别查找两种界符，缺失时的负一不能当成更靠前的位置。
            semicolon_idx = self.stream().find(';')
            lbracket_idx = self.stream().find('{')
            is_semicolon = (semicolon_idx != -1)
            is_lbracket = (lbracket_idx != -1)
            is_semicolon_lt_lbracket = (semicolon_idx < lbracket_idx)

            # 分号先出现或根本没有左括号时，先读当前块的参数。
            if is_semicolon and ((is_lbracket and is_semicolon_lt_lbracket) or not is_lbracket):
                self.parse_stanza(block_dict)
            # 左括号在前时，后面的分号可能属于子块内部。
            elif is_lbracket and ((is_semicolon and not is_semicolon_lt_lbracket)
                                  or (not is_semicolon)):
                # 递归返回后按出现顺序追加，保留多个同名客户端块。
                block_dict.blocks.append(self.parse_block_or_section())
            else:
                # 两种界符都找不到且尚未闭合，无法继续解析。
                raise Exception("Malformed stanza: no semicolon found.")

            # 拒绝在同一位置反复解析，防止异常输入导致死循环。
            if last_pos == self.pos:
                raise Exception("Infinite loop while parsing block content")

    # 按输入顺序返回所有顶层节点，空文本得到空列表。
    def parse(self) -> List[RawBlock]:
        blocks = []
        # 只有共享游标耗尽才结束，任一块解析失败都会中断整次调用。
        while self.stream():
            blocks.append(self.parse_block_or_section())
        return blocks


# 文件系统抽象层按后端名称选择各自的字段和凭据格式。
class FSAL(object):
    # 保存后端标识与客户端挂载根，实际导出目录另存于 Export。
    def __init__(self, name: str, cmount_path: Optional[str] = "/") -> None:
        # By default, cmount_path is set to "/", allowing the export to mount at the root level.
        # This ensures that the export path can be any complete path hierarchy within the Ceph filesystem.
        # If multiple exports share the same cmount_path and FSAL options, they will share a single CephFS client.
        # 后端名用于读取和写回时区分 CEPH 与 RGW。
        self.name = name
        # 这里的路径限定 CephFS 客户端挂载范围。
        self.cmount_path = cmount_path

    # 从接口字典分派到相应的后端构造器。
    @classmethod
    def from_dict(cls, fsal_dict: Dict[str, Any]) -> 'FSAL':
        # 支持列表首项使用 CephFS 的文件系统名和客户端身份。
        if fsal_dict.get('name') == NFS_GANESHA_SUPPORTED_FSALS[0]:
            return CephFSFSAL.from_dict(fsal_dict)
        # 第二项使用 RGW 用户及其访问凭据。
        if fsal_dict.get('name') == NFS_GANESHA_SUPPORTED_FSALS[1]:
            return RGWFSAL.from_dict(fsal_dict)
        # 缺失或未知的名称都不能推断后端。
        raise NFSInvalidOperation(f'Unknown FSAL {fsal_dict.get("name")}')

    # 读取配置块时按块内名称选择解析器，字段名与接口字典有差异。
    @classmethod
    def from_fsal_block(cls, fsal_block: RawBlock) -> 'FSAL':
        # CEPH 分支负责把 filesystem 等配置键映射为内部属性。
        if fsal_block.values.get('name') == NFS_GANESHA_SUPPORTED_FSALS[0]:
            return CephFSFSAL.from_fsal_block(fsal_block)
        # RGW 分支读取对象网关的访问密钥对。
        if fsal_block.values.get('name') == NFS_GANESHA_SUPPORTED_FSALS[1]:
            return RGWFSAL.from_fsal_block(fsal_block)
        # 不把不支持的后端静默转换为默认类型。
        raise NFSInvalidOperation(f'Unknown FSAL {fsal_block.values.get("name")}')

    # 子类必须提供写入 Ganesha 配置所需的完整后端块。
    def to_fsal_block(self) -> RawBlock:
        raise NotImplementedError

    # 接口返回哪些凭据由各后端单独决定。
    def to_dict(self) -> Dict[str, Any]:
        raise NotImplementedError


# 封装 CephFS 导出使用的文件系统、挂载范围和 CephX 身份。
class CephFSFSAL(FSAL):
    # 初始化时允许部分字段缺失，导出校验和身份准备在上层完成。
    def __init__(self,
                 name: str,
                 user_id: Optional[str] = None,
                 fs_name: Optional[str] = None,
                 sec_label_xattr: Optional[str] = None,
                 cephx_key: Optional[str] = None,
                 cmount_path: Optional[str] = "/") -> None:
        # 先初始化公共字段，再用传入的挂载根覆盖默认值。
        super().__init__(name)
        # 防止将其他后端的配置当作 CephFS 解释。
        assert name == 'CEPH'
        # 直接保留显式空值，未必采用签名中的根路径默认值。
        self.cmount_path = cmount_path
        # 文件系统名供后续查验 mgr 的文件系统映射。
        self.fs_name = fs_name
        # 用户标识与密钥配对，池模式的导出块记录首个身份。
        self.user_id = user_id
        # 指定承载安全标签的扩展属性名。
        self.sec_label_xattr = sec_label_xattr
        # 写配置时使用此密钥，接口字典省略它。
        self.cephx_key = cephx_key

    # 从 Ganesha 的 filesystem 和 secret_access_key 恢复内部字段。
    @classmethod
    def from_fsal_block(cls, fsal_block: RawBlock) -> 'CephFSFSAL':
        # 名称是必需键，其他键缺失时传入空值，包括挂载根。
        return cls(fsal_block.values['name'],
                   fsal_block.values.get('user_id'),
                   fsal_block.values.get('filesystem'),
                   fsal_block.values.get('sec_label_xattr'),
                   fsal_block.values.get('secret_access_key'),
                   cmount_path=fsal_block.values.get('cmount_path'))

    # 以 CEPH 名称创建后端块，按已配置的属性补充参数。
    def to_fsal_block(self) -> RawBlock:
        result = RawBlock('FSAL', values={'name': self.name})

        # 有身份时才写入访问 CephFS 的用户标识。
        if self.user_id:
            result.values['user_id'] = self.user_id
        # 将内部文件系统名换成 Ganesha 使用的键。
        if self.fs_name:
            result.values['filesystem'] = self.fs_name
        # 仅在指定扩展属性时覆盖安全标签存放位置。
        if self.sec_label_xattr:
            result.values['sec_label_xattr'] = self.sec_label_xattr
        # 将 CephX 密钥写到后端块的通用密钥字段。
        if self.cephx_key:
            result.values['secret_access_key'] = self.cephx_key
        # 挂载根为空时不生成该项，显式根路径则保留。
        if self.cmount_path:
            result.values['cmount_path'] = self.cmount_path
        return result

    # 接口字典使用 fs_name 和 cephx_key，缺失值交由上层补齐。
    @classmethod
    def from_dict(cls, fsal_dict: Dict[str, Any]) -> 'CephFSFSAL':
        return cls(fsal_dict['name'],
                   fsal_dict.get('user_id'),
                   fsal_dict.get('fs_name'),
                   fsal_dict.get('sec_label_xattr'),
                   fsal_dict.get('cephx_key'),
                   fsal_dict.get('cmount_path'))

    # 导出可查询的 CephFS 属性，省略 CephX 密钥。
    def to_dict(self) -> Dict[str, str]:
        r = {'name': self.name}
        # 仅返回已指定的身份与文件系统名。
        if self.user_id:
            r['user_id'] = self.user_id
        if self.fs_name:
            r['fs_name'] = self.fs_name
        # 安全标签属性和挂载根独立可选。
        if self.sec_label_xattr:
            r['sec_label_xattr'] = self.sec_label_xattr
        if self.cmount_path:
            r['cmount_path'] = self.cmount_path
        return r


# 封装对象网关导出的用户和 S3 访问凭据。
class RGWFSAL(FSAL):
    # 允许先指定用户，再由导出流程补齐凭据。
    def __init__(self,
                 name: str,
                 user_id: Optional[str] = None,
                 access_key_id: Optional[str] = None,
                 secret_access_key: Optional[str] = None
                 ) -> None:
        # 初始化公共后端名并核实分派到了 RGW。
        super().__init__(name)
        assert name == 'RGW'
        # RGW user uid
        # 这里保存网关用户标识，与访问密钥标识分开。
        self.user_id = user_id
        # S3 credentials
        # 访问密钥标识及其对应密钥用于网关认证。
        self.access_key_id = access_key_id
        self.secret_access_key = secret_access_key

    # 从已有配置恢复用户及密钥对，缺失项保持为空。
    @classmethod
    def from_fsal_block(cls, fsal_block: RawBlock) -> 'RGWFSAL':
        return cls(fsal_block.values['name'],
                   fsal_block.values.get('user_id'),
                   fsal_block.values.get('access_key_id'),
                   fsal_block.values.get('secret_access_key'))

    # 写出网关后端块，独立判断三个可选字段。
    def to_fsal_block(self) -> RawBlock:
        result = RawBlock('FSAL', values={'name': self.name})

        # 用户标识存在时保留桶所属的网关身份。
        if self.user_id:
            result.values['user_id'] = self.user_id
        # 只有已提供的密钥标识和密钥内容才分别写出。
        if self.access_key_id:
            result.values['access_key_id'] = self.access_key_id
        if self.secret_access_key:
            result.values['secret_access_key'] = self.secret_access_key
        return result

    @classmethod
    # 接口和网关块使用相同的凭据键名。
    def from_dict(cls, fsal_dict: Dict[str, str]) -> 'RGWFSAL':
        return cls(fsal_dict['name'],
                   fsal_dict.get('user_id'),
                   fsal_dict.get('access_key_id'),
                   fsal_dict.get('secret_access_key'))

    # 网关字典在有值时包含密钥，调用方不能假定所有后端都会脱敏。
    def to_dict(self) -> Dict[str, str]:
        r = {'name': self.name}
        # 不为缺失用户或凭据生成空字符串占位。
        if self.user_id:
            r['user_id'] = self.user_id
        if self.access_key_id:
            r['access_key_id'] = self.access_key_id
        # 已保存的网关密钥也会参与字典比较。
        if self.secret_access_key:
            r['secret_access_key'] = self.secret_access_key
        return r


# 统一处理客户端池中单个值与逗号列表的解析差异。
def _as_str_list(value: Any) -> List[str]:
    """Normalise a stanza value into a list of strings.

    A stanza holding a single element parses back as a scalar, so a pool of
    one user has to read the same way as a pool of many.
    """
    # 缺失项对应空列表，便于后续检查两列长度。
    if value is None:
        return []
    # 已有列表按原顺序逐项转为字符串，保留配对下标。
    if isinstance(value, list):
        return [str(v) for v in value]
    # 单值包装成一项，避免把用户标识逐字符拆分。
    return [str(value)]


# 用一条记录绑定客户端池中的身份、密钥和所属文件系统。
class CephUser:
    """One CephX identity in a CEPH_USERS client-pool mapping."""
    # 从同一 USERS 块中同下标的两列构造一条身份记录。
    def __init__(self, user_id: str, secret_access_key: str, filesystem: str) -> None:
        # 用户标识用于补齐或移除指定池成员。
        self.user_id = user_id
        # 密钥必须随身份一起移动，不能独立排序。
        self.secret_access_key = secret_access_key
        # 文件系统名决定写回时归入哪个 USERS 子块。
        self.filesystem = filesystem


# 一个集群的客户端池对象可容纳多个文件系统的身份。
class CephUsers:
    """Ganesha CEPH_USERS block storing pool-mode CephX credentials.

    Every filesystem that has a client pool contributes one USERS block, which
    carries the pool as parallel Userids and Keys lists, the key of a user
    being at the index of its id::

        CEPH_USERS {
            USERS {
                Userids = "nfs.mync.cephfs.80bb977a", "nfs.mync.cephfs.80bb977a.pool.1";
                Keys = "AQCTb...", "AQCVc...";
                filesystem = "cephfs";
            }
        }

    """
    # 内存中用平铺列表保存成员，序列化时再按文件系统分组。
    def __init__(self, users: Optional[List[CephUser]] = None) -> None:
        self.users = users or []

    # 展开单个文件系统的并行凭据列表。
    @classmethod
    def from_users_block(cls, block: RawBlock) -> List[CephUser]:
        """Expand one USERS block into the identities it holds.
        """
        # 整块成员共用文件系统名，缺失时使用空串。
        fs_name = str(block.values.get('filesystem', ''))
        # 两列分别兼容单值和列表，保持原始顺序。
        user_ids = _as_str_list(block.values.get('userids'))
        keys = _as_str_list(block.values.get('keys'))
        # 在配对前拒绝列长不等的配置，用负的输入输出错误码报告损坏。
        if len(keys) != len(user_ids):
            raise NFSException(
                f"CEPH_USERS block for filesystem {fs_name} is malformed: "
                f"{len(user_ids)} Userids but {len(keys)} Keys. Ganesha rejects "
                "a USERS block whose lists do not line up. Remove the "
                "ceph-users-nfs.<cluster_id> object from the .nfs pool and "
                f"recreate the exports of {fs_name} to rebuild its pool.",
                -errno.EIO
            )
        # 等长后才按下标配对，避免 zip 静默丢掉较长一列的尾项。
        return [CephUser(user_id, key, fs_name) for user_id, key in zip(user_ids, keys)]

    # 合并 CEPH_USERS 下所有 USERS 子块的成员。
    @classmethod
    def from_block(cls, block: RawBlock) -> 'CephUsers':
        users: List[CephUser] = []
        # 遍历直属子块，只展开已知的身份映射。
        for b in block.blocks:
            if b.block_name == 'USERS':
                # 每块按原序追加，任何一块损坏都会使整次还原失败。
                users.extend(cls.from_users_block(b))
        return cls(users)

    # 从对象正文中选取首个客户端池配置块。
    @classmethod
    def from_raw(cls, raw: str) -> 'CephUsers':
        # 空正文直接得到空池，无需启动解析。
        if not raw:
            return cls()
        # 先解析全部顶层块，语法错误不会被当作空池忽略。
        blocks = GaneshaConfParser(raw).parse()
        for block in blocks:
            # 命中即返回，不再合并之后的同名顶层块。
            if block.block_name == 'CEPH_USERS':
                return cls.from_block(block)
        # 文本合法但没有目标块时也返回空池。
        return cls()

    # 按文件系统聚合成员，保留各池内原有次序。
    def _users_by_fs(self) -> Dict[str, List[CephUser]]:
        """Group the identities per filesystem, keeping the pool order."""
        grouped: Dict[str, List[CephUser]] = {}
        # 每条身份仅追加到自己所属的文件系统列表。
        for user in self.users:
            grouped.setdefault(user.filesystem, []).append(user)
        return grouped

    # 为每个文件系统生成一个 USERS 子块，再包入集群级节点。
    def to_block(self) -> RawBlock:
        blocks = [
            RawBlock('USERS', values={
                # 两列都按同一成员列表取值，确保用户与密钥下标一致。
                'Userids': [u.user_id for u in users],
                'Keys': [u.secret_access_key for u in users],
                'filesystem': fs_name,
            })
            for fs_name, users in self._users_by_fs().items()
        ]
        # 只构造内存配置树，持久化由导出管理器负责。
        return RawBlock('CEPH_USERS', blocks=blocks)

    # 按文件系统精确筛选，返回保持池内顺序的新列表。
    def users_for_fs(self, fs_name: str) -> List[CephUser]:
        return [u for u in self.users if u.filesystem == fs_name]

    # 从内存映射移除整个文件系统的池，CephX 撤销另行执行。
    def remove_fs(self, fs_name: str) -> None:
        self.users = [u for u in self.users if u.filesystem != fs_name]

    # 缩减指定池时仅移除列出的身份。
    def remove_users(self, fs_name: str, user_ids: Set[str]) -> None:
        """Drop named identities from the pool of fs_name, keep the rest."""
        self.users = [
            u for u in self.users
            # 其他文件系统的成员即使同名也保留。
            if u.filesystem != fs_name or u.user_id not in user_ids
        ]


# 每个 CLIENT 块为一组地址指定访问权限和身份映射规则。
class Client:
    # 将地址匹配范围和该范围内的策略保存在一起。
    def __init__(self,
                 addresses: List[str],
                 access_type: str,
                 squash: str):
        # 地址列表写回时使用不带引号的 clients 语法。
        self.addresses = addresses
        # 该组的访问类型可以独立于导出级配置。
        self.access_type = access_type
        # 身份映射为空时写出器省略此项。
        self.squash = squash

    # 将配置中的 clients 字段转换成接口使用的地址列表。
    @classmethod
    def from_client_block(cls, client_block: RawBlock) -> 'Client':
        # 缺少地址时使用空列表，单个地址则会被解析成字符串。
        addresses = client_block.values.get('clients', [])
        # 单个字符串也包成列表，便于与多地址配置统一写回。
        if isinstance(addresses, str):
            addresses = [addresses]
        # 未指定的访问或身份策略保持为空，不在此复制导出默认值。
        return cls(addresses,
                   client_block.values.get('access_type', None),
                   client_block.values.get('squash', None))

    # 写回地址集合，并只附加实际给出的策略。
    def to_client_block(self) -> RawBlock:
        result = RawBlock('CLIENT', values={'clients': self.addresses})
        # 未设置组内访问权限时不生成覆盖项。
        if self.access_type:
            result.values['access_type'] = self.access_type
        # 身份映射策略可独立于访问类型省略。
        if self.squash:
            result.values['squash'] = self.squash
        return result

    # 字典输入直接索引三个键，缺键会中断构造。
    @classmethod
    def from_dict(cls, client_dict: Dict[str, Any]) -> 'Client':
        return cls(client_dict['addresses'], client_dict['access_type'],
                   client_dict['squash'])

    # 接口使用 addresses 表示地址，即使策略为空也保留对应键。
    def to_dict(self) -> Dict[str, Any]:
        return {
            'addresses': self.addresses,
            'access_type': self.access_type,
            'squash': self.squash
        }


# 连接接口字典与 Ganesha 的 EXPORT 树，保存一个集群内的导出定义。
class Export:
    # 此处仅装配导出状态，约束由调用方另行调用 validate 检查。
    def __init__(
            self,
            export_id: int,
            path: str,
            cluster_id: str,
            pseudo: str,
            access_type: str,
            squash: str,
            security_label: bool,
            protocols: List[int],
            transports: List[str],
            fsal: FSAL,
            clients: Optional[List[Client]] = None,
            sectype: Optional[List[str]] = None,
            xprtsec: Optional[str] = None,
            qos_block: Optional[QOS] = None,
            kmip_key_id: Optional[str] = None) -> None:
        # 集群内的编号决定 RADOS 导出对象名。
        self.export_id = export_id
        # 后端实际路径与客户端挂载使用的伪路径分开。
        self.path = path
        # 后端对象负责具体的凭据和挂载参数转换。
        self.fsal = fsal
        # 集群标识确定配置命名空间，由块外的调用者提供。
        self.cluster_id = cluster_id
        # 伪路径是按挂载点查询或删除导出的依据。
        self.pseudo = pseudo
        # 导出级权限可由 CLIENT 规则进一步指定。
        self.access_type = access_type
        # 身份映射策略决定请求用户如何映射。
        self.squash = squash
        # 属性过期时间固定初始化为零，下面两种输入都没有恢复该字段。
        self.attr_expiration_time = 0
        # 安全标签开关在校验时要求真实布尔值。
        self.security_label = security_label
        # 协议版本按整数列表保存，可同时指定多个版本。
        self.protocols = protocols
        # 传输方式独立于传输安全选项。
        self.transports = transports
        # 保留客户端规则顺序，无规则时使用空列表。
        self.clients: List[Client] = clients or []
        # RPC 安全类型可多选。
        self.sectype = sectype
        # 传输层保护模式为单值。
        self.xprtsec = xprtsec
        # 导出级限流块可缺省，与集群默认块分开存储。
        self.qos_block = qos_block
        # 指定密钥标识时写出器将它放在首个参数位置。
        self.kmip_key_id = kmip_key_id

    # 从已解析的 EXPORT 节点恢复导出，并补入所属集群。
    @classmethod
    def from_export_block(cls, export_block: RawBlock, cluster_id: str) -> 'Export':
        # 后续仅使用首个后端块，缺少该块会导致索引失败。
        fsal_blocks = [b for b in export_block.blocks
                       if b.block_name == "FSAL"]

        # 每个客户端块对应一组规则，全部保留。
        client_blocks = [b for b in export_block.blocks
                         if b.block_name == "CLIENT"]

        # 只解释首个导出级限流块，不读取集群默认块。
        qos_block = [b for b in export_block.blocks
                     if b.block_name == "QOS_BLOCK"]
        # 缺少限流块时保持为空，避免写回时无故生成配置。
        qos_block = QOS.from_qos_block(qos_block[0]) if qos_block else None

        # 单个协议号解析为整数，需包装成列表。
        protocols = export_block.values.get('protocols')
        # 缺失也会被包装成含空值的列表，此处不补默认版本。
        if not isinstance(protocols, list):
            protocols = [protocols]

        # 传输方式可以是单个字符串或列表。
        transports = export_block.values.get('transports')
        if isinstance(transports, str):
            transports = [transports]
        # 缺失的传输方式归为空列表。
        elif not transports:
            transports = []

        # if this module wrote the ganesha conf the param is camelcase
        # "SecType".  but for compatiblity with manually edited ganesha confs,
        # accept "sectype" too.
        # 同时兼容直接构造的混合大小写键和解析器产生的小写键。
        sectype = (export_block.values.get("SecType")
                   or export_block.values.get("sectype") or None)
        # If sectype was only a single value (e.g. "sys") we end
        # up with a string instead of a list of strings here
        # https://github.com/ceph/go-ceph/issues/1097
        # 单一安全类型也必须按列表交给后续逐项校验。
        if sectype is not None and not isinstance(sectype, list):
            sectype = [sectype]

        # 此处只读混合大小写键，文本解析生成的 xprtsec 不会命中。
        xprtsec = export_block.values.get('XprtSec')

        # 编号、路径和伪路径必须来自块内，集群名则取自调用方。
        return cls(export_block.values['export_id'],
                   export_block.values['path'],
                   cluster_id,
                   export_block.values['pseudo'],
                   # 块中未声明访问类型时默认禁止访问。
                   export_block.values.get('access_type', 'none'),
                   export_block.values.get('squash', 'no_root_squash'),
                   export_block.values.get('security_label', True),
                   protocols,
                   transports,
                   # 按首个 FSAL 的名称选择后端实现。
                   FSAL.from_fsal_block(fsal_blocks[0]),
                   # 逐块还原客户端规则，保留输入顺序。
                   [Client.from_client_block(client)
                    for client in client_blocks],
                   sectype=sectype,
                   xprtsec=xprtsec,
                   qos_block=qos_block,
                   kmip_key_id=export_block.values.get('kmip_key_id')
                   )

    # 按参数和子块的写出次序组装可持久化的导出树。
    def to_export_block(self) -> RawBlock:
        # if kmip_key_id is present, it should be first line of export block
        values: Dict[str, Any] = {}
        # 先插入密钥标识，后续字典遍历会保留这一位置。
        if self.kmip_key_id:
            values['kmip_key_id'] = self.kmip_key_id

        # 公共参数不含集群标识，所属集群由对象命名空间确定。
        values.update({
            'export_id': self.export_id,
            'path': self.path,
            'pseudo': self.pseudo,
            'access_type': self.access_type,
            'squash': self.squash,
            'attr_expiration_time': self.attr_expiration_time,
            'security_label': self.security_label,
            'protocols': self.protocols,
            'transports': self.transports,
        })
        # 可选的 RPC 安全类型按 Ganesha 的键名写回。
        if self.sectype:
            values['SecType'] = self.sectype
        # 只有非空的传输保护模式才写入配置。
        if self.xprtsec:
            values['XprtSec'] = self.xprtsec
        # 建立父块后再按后端、客户端规则、限流块的顺序添加子块。
        result = RawBlock("EXPORT", values=values)
        result.blocks = [
            # 后端写出器负责提供实际访问所需的凭据。
            self.fsal.to_fsal_block()
        ] + [
            # 每组地址生成独立的客户端块。
            client.to_client_block()
            for client in self.clients
        ]
        # 未配置导出限流时不追加空块。
        if self.qos_block:
            result.blocks.append(self.qos_block.to_qos_block())
        return result

    # 从接口参数构造导出，编号使用调用方分配或确认的值。
    @classmethod
    def from_dict(cls, export_id: int, ex_dict: Dict[str, Any]) -> 'Export':
        # 只有非空限流字典才转换成导出级控制对象。
        if ex_dict.get('qos_block'):
            qos_block = QOS.from_dict(ex_dict.get('qos_block', {}))
        else:
            qos_block = None
        # 路径默认取根目录，集群和伪路径必须明确提供。
        return cls(export_id,
                   ex_dict.get('path', '/'),
                   ex_dict['cluster_id'],
                   ex_dict['pseudo'],
                   # 字典入口缺省只读，区别于原始配置块的默认禁止访问。
                   ex_dict.get('access_type', 'RO'),
                   ex_dict.get('squash', 'no_root_squash'),
                   ex_dict.get('security_label', True),
                   # 未指定协议和传输时使用 NFSv4 与 TCP。
                   ex_dict.get('protocols', [4]),
                   ex_dict.get('transports', ['TCP']),
                   # 后端缺失时空字典会触发未知后端错误。
                   FSAL.from_dict(ex_dict.get('fsal', {})),
                   # 按输入顺序构造各地址组，不提供规则时使用空列表。
                   [Client.from_dict(client) for client in ex_dict.get('clients', [])],
                   sectype=ex_dict.get("sectype"),
                   xprtsec=ex_dict.get('XprtSec'),
                   qos_block=qos_block,
                   kmip_key_id=ex_dict.get('kmip_key_id')
                   )

    # 生成查询、配置转换和相等性比较共用的字典。
    def to_dict(self) -> Dict[str, Any]:
        values = {
            'export_id': self.export_id,
            'path': self.path,
            'cluster_id': self.cluster_id,
            'pseudo': self.pseudo,
            'access_type': self.access_type,
            'squash': self.squash,
            'security_label': self.security_label,
            # 对协议和传输列表排序，消除这两项输入顺序造成的比较差异。
            'protocols': sorted([p for p in self.protocols]),
            'transports': sorted([t for t in self.transports]),
            # 后端自行决定返回的凭据字段，客户端规则保留原有顺序。
            'fsal': self.fsal.to_dict(),
            'clients': [client.to_dict() for client in self.clients]
        }
        # 接口的安全类型使用小写键，传输保护仍用混合大小写键。
        if self.sectype:
            values['sectype'] = self.sectype
        if self.xprtsec:
            values['XprtSec'] = self.xprtsec
        # 将限流控制对象还原成接口可接受的参数字典。
        if self.qos_block:
            values['qos_block'] = self.qos_block.to_dict()
        # 未绑定密钥标识时省略此键。
        if self.kmip_key_id:
            values['kmip_key_id'] = self.kmip_key_id
        return values

    # 在导出管理器提交变更前检查路径、策略和后端约束。
    def validate(self, mgr: 'Module') -> None:
        # 伪路径必须为绝对路径且不能独占根，后端路径可取根目录。
        if not isabs(self.pseudo) or self.pseudo == "/":
            raise NFSInvalidOperation(
                f"pseudo path {self.pseudo} is invalid. It should be an absolute "
                "path and it cannot be just '/'."
            )

        # 先检查导出级身份映射，再检查默认访问权限。
        _validate_squash(self.squash)
        _validate_access_type(self.access_type)

        # 拒绝用整数或文本代替安全标签布尔开关。
        if not isinstance(self.security_label, bool):
            raise NFSInvalidOperation('security_label must be a boolean value')

        # 逐项限定协议版本，空列表不会进入循环。
        for p in self.protocols:
            if p not in [3, 4]:
                raise NFSInvalidOperation(f"Invalid protocol {p}")

        valid_transport = ["UDP", "TCP", "RDMA"]
        # 传输名称忽略大小写比对，原字符串不被改写。
        for trans in self.transports:
            if trans.upper() not in valid_transport:
                raise NFSInvalidOperation(f'{trans} is not a valid transport protocol')

        # 逐组检查客户端显式给出的策略，未设置的项跳过。
        for client in self.clients:
            # 组内身份映射沿用导出级别名集合。
            if client.squash:
                _validate_squash(client.squash)
            # 组内权限也必须属于允许的访问类型。
            if client.access_type:
                _validate_access_type(client.access_type)

        # 根据后端名决定是否需要查 mgr 的文件系统映射。
        if self.fsal.name == NFS_GANESHA_SUPPORTED_FSALS[0]:
            fs = cast(CephFSFSAL, self.fsal)
            # 文件系统名缺失或在当前映射中查不到都报文件系统不存在。
            if not fs.fs_name or not check_fs(mgr, fs.fs_name):
                raise FSNotFound(fs.fs_name)
        # 对象网关不查 CephFS 映射，本分支也不验证桶权限。
        elif self.fsal.name == NFS_GANESHA_SUPPORTED_FSALS[1]:
            rgw = cast(RGWFSAL, self.fsal)  # noqa
            pass
        else:
            # 拒绝无法识别的后端实例。
            raise NFSInvalidOperation('FSAL {self.fsal.name} not supported')

        # 安全类型为空时跳过，否则每个元素都要通过认证类型检查。
        for st in (self.sectype or []):
            _validate_sec_type(st)
        # 单独核验非空的传输保护模式。
        if self.xprtsec:
            _validate_xprtsec_type(self.xprtsec)

    # 按接口可见状态判断两个导出是否相等。
    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, Export):
            return False
        # 比较不会覆盖字典省略的 CephX 密钥或属性过期时间。
        return self.to_dict() == other.to_dict()


# 先写当前块的参数，再按列表顺序递归写子块。
def _format_block_body(block: RawBlock, depth: int = 0) -> str:
    conf_str = ""
    # 按插入顺序输出参数，保留密钥标识等字段的位置。
    for key, val in block.values.items():
        # 仅跳过 None，零和布尔假仍需显式写入。
        if val is not None:
            conf_str += _indentation(depth)
            # 传入块名和键名，让地址等特殊字段采用对应的引号规则。
            fval = _format_val(block.block_name, key, val)
            conf_str += '{} = {};\n'.format(key, fval)

    # 子块起始行和本层参数对齐，进入子块体才再增加缩进。
    for blo in block.blocks:
        conf_str += format_block(blo, depth)

    return conf_str


# 将原始节点写成可直接存入配置对象的文本。
def format_block(block: RawBlock, depth: int = 0) -> str:
    """Format a raw block object into text suitable as a ganesha configuration
    block.
    """
    # 引用指令不带花括号，末尾两个换行需与删除时的匹配串一致。
    if block.block_name == "%url":
        return '%url "{}"\n\n'.format(block.values['value'])

    conf_str = ""
    # 普通块的起止括号使用相同缩进。
    conf_str += _indentation(depth)
    conf_str += format(block.block_name)
    conf_str += " {\n"
    # 仅块内参数和子块增加一层深度。
    conf_str += _format_block_body(block, depth + 1)
    conf_str += _indentation(depth)
    conf_str += "}\n"
    return conf_str
