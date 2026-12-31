import errno
import logging
import traceback
import threading

from .cli import VolumesCLICommand

from mgr_module import MgrModule, Option
import orchestrator

from .fs.volume import VolumeClient

log = logging.getLogger(__name__)

# 创建卷、池、组和子卷时复用此字符集，只有声明了 goodchars 的参数才受这项约束。
goodchars = '[A-Za-z0-9-_.]'


# 用同一份请求描述关联命令开始、正常返回和异常退出三种日志。
class VolumesInfoWrapper():
    # 每次调用独立保存上下文，避免并发命令共用请求描述。
    def __init__(self, f, context):
        # 保留原处理函数的引用，实际调用由外层闭包负责。
        self.f = f
        # 进入和退出时复用调用前生成的文本，即使下游改写了命令字典也能对应起来。
        self.context = context

    # 进入 with 时记录开始，调用者无需从上下文取得对象。
    def __enter__(self):
        log.info("Starting {}".format(self.context))

    # 退出时只按是否抛出异常选择日志级别，不拦截异常。
    def __exit__(self, exc_type, exc_value, tb):
        # 异常离开处理函数时保留原始回溯，隐式返回 None 让异常继续向上传播。
        if exc_type is not None:
            log.error("Failed {}:\n{}".format(self.context, "".join(traceback.format_exception(exc_type, exc_value, tb))))
        # 返回负错误码的三元组也走这里，结束日志不能证明操作成功。
        else:
            log.info("Finishing {}".format(self.context))


# 给按前缀查找的处理方法统一附加日志，保留 mgr 传入的两个请求参数。
def mgr_cmd_wrap(f):
    # 闭包绑定原方法，每次请求重新收集参数。
    def wrap(self, inbuf, cmd):
        # 参数片段只用于构造日志，不参与下游参数解析。
        astr = []
        # 按字典迭代顺序记录本次实际收到的字段，缺省值由各处理方法补齐。
        for k in cmd:
            astr.append("{}:{}".format(k, cmd[k]))
        # 在执行前固定方法名、参数和输入缓冲区，保留原始请求内容。
        context = "{}({}) < \"{}\"".format(f.__name__, ", ".join(astr), inbuf)
        # 将日志范围限定在同步调用期间，后台克隆可能在退出后继续执行。
        with VolumesInfoWrapper(f, context):
            # 原样交回返回码、输出和提示文本，避免包装层丢失业务错误。
            return f(self, inbuf, cmd)
    # 类中绑定的是包装方法，日志里仍能取到原方法名。
    return wrap


# 活动 mgr 通过此类接收 CephFS 卷命令，并向卷客户端提供集群和编排接口。
class Module(orchestrator.OrchestratorClientMixin, MgrModule):
    # 基类优先查这个装饰器注册表，未命中时才进入本类的 handle_command。
    CLICommand = VolumesCLICommand
    # 静态命令表向 mgr 声明前缀、参数和所需权限，mgr_cmd_wrap 本身不注册命令。
    COMMANDS = [
        {
            # 列举卷只需读权限，过滤串必须按选项传入。
            'cmd': 'fs volume ls '
                   'name=filter,type=CephString,req=false,positional=false',
            'desc': "List volumes",
            'perm': 'r'
        },
        {
            # 新卷名用 name，两个可选池名须同时给出或同时省略。
            'cmd': 'fs volume create '
                   f'name=name,type=CephString,goodchars={goodchars} '
                   'name=placement,type=CephString,req=false '
                  f'name=meta_pool,type=CephString,goodchars={goodchars},req=false '
                  f'name=data_pool,type=CephString,goodchars={goodchars},req=false ',
            'desc': "Create a CephFS volume",
            'perm': 'rw'
        },
        {
            # 删除卷要求原样传递确认字符串，键名保留连字符。
            'cmd': 'fs volume rm '
                   'name=vol_name,type=CephString '
                   'name=yes-i-really-mean-it,type=CephString,req=false ',
            'desc': "Delete a FS volume by passing --yes-i-really-mean-it flag",
            'perm': 'rw'
        },
        {
            # 重命名同时约束新旧名称，确认参数采用下划线键和布尔值。
            'cmd': 'fs volume rename '
                   f'name=vol_name,type=CephString,goodchars={goodchars} '
                   f'name=new_vol_name,type=CephString,goodchars={goodchars} '
                   'name=yes_i_really_mean_it,type=CephBool,req=false ',
            'desc': "Rename a CephFS volume by passing --yes-i-really-mean-it flag",
            'perm': 'rw'
        },
        {
            # 容量显示格式由 human_readable 控制，不改变卷配额。
            'cmd': 'fs volume info '
                   'name=vol_name,type=CephString '
                   'name=human_readable,type=CephBool,req=false ',
            'desc': "Get the information of a CephFS volume",
            'perm': 'r'
        },
        {
            # 按卷限定组列表，名称子串过滤独立于卷名。
            'cmd': 'fs subvolumegroup ls '
            'name=vol_name,type=CephString '
            'name=filter,type=CephString,req=false,positional=false',
            'desc': "List subvolumegroups",
            'perm': 'r'
        },
        {
            # 组名在卷内定位目录，大小为字节配额，权限模式保留为八进制文本。
            'cmd': 'fs subvolumegroup create '
                   'name=vol_name,type=CephString '
                   f'name=group_name,type=CephString,goodchars={goodchars} '
                   'name=size,type=CephInt,req=false '
                   'name=pool_layout,type=CephString,req=false '
                   'name=uid,type=CephInt,req=false '
                   'name=gid,type=CephInt,req=false '
                   'name=mode,type=CephString,req=false '
                   # 文件名规范化形式只接受列出的四种取值。
                   'name=normalization,type=CephChoices,strings=nfd|nfc|nfkd|nfkc,req=false '
                   'name=casesensitive,type=CephBool,req=false '
                   # 开启隔离后可指定池内命名空间，省略时下游按组名生成。
                   'name=namespace_isolated,type=CephBool,req=false '
                   'name=pool_namespace,type=CephString,req=false ',
            'desc': "Create a CephFS subvolume group in a volume, and optionally, "
                    "with a specific data pool layout, a specific numeric mode, "
                    "and in separate RADOS namespace. The pool_namespace parameter "
                    "specifies an explicit RADOS namespace to use when "
                    "--namespace-isolated is set; if omitted, it is auto-generated",
            'perm': 'rw'
        },
        {
            # 删除组仍需明确组名，force 允许重复删除已不存在的组。
            'cmd': 'fs subvolumegroup rm '
                   'name=vol_name,type=CephString '
                   'name=group_name,type=CephString '
                   'name=force,type=CephBool,req=false ',
            'desc': "Delete a CephFS subvolume group in a volume",
            'perm': 'rw'
        },
        {
            # 组信息以卷名和组名为键，不需要指定成员子卷。
            'cmd': 'fs subvolumegroup info '
                   'name=vol_name,type=CephString '
                   'name=group_name,type=CephString ',
            'desc': "Get the metadata of a CephFS subvolume group in a volume, ",
            'perm': 'r'
        },
        {
            # 新配额以字符串传递，以便同时接受字节数和无限配额标记。
            'cmd': 'fs subvolumegroup resize '
                   'name=vol_name,type=CephString '
                   'name=group_name,type=CephString '
                   'name=new_size,type=CephString,req=true '
                   'name=no_shrink,type=CephBool,req=false ',
            'desc': "Resize a CephFS subvolume group",
            'perm': 'rw'
        },
        {
            # 这里只问卷中是否有任意用户组，因此没有 group_name 参数。
            'cmd': 'fs subvolumegroup exist '
                   'name=vol_name,type=CephString ',
            'desc': "Check a volume for the existence of subvolumegroup",
            'perm': 'r'
        },
        {
            # 省略组名时列出默认组的子卷，过滤选项不会被当成组名。
            'cmd': 'fs subvolume ls '
                   'name=vol_name,type=CephString '
                   'name=group_name,type=CephString,req=false '
                   'name=filter,type=CephString,req=false,positional=false',
            'desc': "List subvolumes",
            'perm': 'r'
        },
        {
            # 子卷大小以字节计，协议选项影响未显式指定的创建属性。
            'cmd': 'fs subvolume create '
                   'name=vol_name,type=CephString '
                   f'name=sub_name,type=CephString,goodchars={goodchars} '
                   'name=size,type=CephInt,req=false '
                   'name=group_name,type=CephString,req=false '
                   'name=pool_layout,type=CephString,req=false '
                   'name=uid,type=CephInt,req=false '
                   'name=gid,type=CephInt,req=false '
                   'name=mode,type=CephString,req=false '
                   'name=namespace_isolated,type=CephBool,req=false '
                   'name=earmark,type=CephString,req=false '
                   'name=normalization,type=CephChoices,strings=nfd|nfc|nfkd|nfkc,req=false '
                   'name=casesensitive,type=CephBool,req=false '
                   'name=protocols,type=CephChoices,strings=default|smb,req=false '
                   'name=enctag,type=CephString,req=false ',
            'desc': "Create a CephFS subvolume in a volume, and optionally, "
                    "with a specific size (in bytes), a specific data pool layout, "
                    "a specific mode, in a specific subvolume group and in separate "
                    "RADOS namespace",
            'perm': 'rw'
        },
        {
            # 强制删除与保留快照是两个独立开关。
            'cmd': 'fs subvolume rm '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false '
                   'name=force,type=CephBool,req=false '
                   'name=retain_snapshots,type=CephBool,req=false ',
            'desc': "Delete a CephFS subvolume in a volume, and optionally, "
                    "in a specific subvolume group, force deleting a cancelled or failed "
                    "clone, and retaining existing subvolume snapshots",
            'perm': 'rw'
        },
        {
            # 授权以 CephX 身份和子卷为范围，可附带租户及复用已有身份的许可。
            'cmd': 'fs subvolume authorize '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=auth_id,type=CephString '
                   'name=group_name,type=CephString,req=false '
                   'name=access_level,type=CephString,req=false '
                   'name=tenant_id,type=CephString,req=false '
                   'name=allow_existing_id,type=CephBool,req=false ',
            'desc': "Allow a cephx auth ID access to a subvolume",
            'perm': 'rw'
        },
        {
            # 撤销指定身份对该子卷的授权，身份名为必填项。
            'cmd': 'fs subvolume deauthorize '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=auth_id,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Deny a cephx auth ID access to a subvolume",
            'perm': 'rw'
        },
        {
            # 列出子卷已有授权，无需提前知道身份名。
            'cmd': 'fs subvolume authorized_list '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "List auth IDs that have access to a subvolume",
            'perm': 'r'
        },
        {
            # 驱逐按身份和挂载目标匹配当前客户端。
            'cmd': 'fs subvolume evict '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=auth_id,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Evict clients based on auth IDs and subvolume mounted",
            'perm': 'rw'
        },
        {
            # 组路径查询需要显式组名，注册为只读命令。
            'cmd': 'fs subvolumegroup getpath '
                   'name=vol_name,type=CephString '
                   'name=group_name,type=CephString ',
            'desc': "Get the mountpath of a CephFS subvolume group in a volume",
            'perm': 'r'
        },
        {
            # 子卷路径允许省略组名，此处声明的权限为读写。
            'cmd': 'fs subvolume getpath '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Get the mountpath of a CephFS subvolume in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'rw'
        },
        {
            # 同名子卷由所属组区分，省略组名时查询默认组。
            'cmd': 'fs subvolume info '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Get the information of a CephFS subvolume in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'r'
        },
        {
            # 存在性检查针对组内任意子卷，不接收具体子卷名。
            'cmd': 'fs subvolume exist '
                   'name=vol_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Check a volume for the existence of a subvolume, "
                    "optionally in a specified subvolume group",
            'perm': 'r'
        },
        {
            # 自定义元数据写入同时要求键名和字符串值。
            'cmd': 'fs subvolume metadata set '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=key_name,type=CephString '
                   'name=value,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Set custom metadata (key-value) for a CephFS subvolume in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'rw'
        },
        {
            # 单键读取仍需指定子卷，键名只在该子卷内解释。
            'cmd': 'fs subvolume metadata get '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=key_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Get custom metadata associated with the key of a CephFS subvolume in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'r'
        },
        {
            # 枚举用户元数据时无需提供键名。
            'cmd': 'fs subvolume metadata ls '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "List custom metadata (key-value pairs) of a CephFS subvolume in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'r'
        },
        {
            # 删除单键时可用 force 容忍目标不存在。
            'cmd': 'fs subvolume metadata rm '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=key_name,type=CephString '
                   'name=group_name,type=CephString,req=false '
                   'name=force,type=CephBool,req=false ',
            'desc': "Remove custom metadata (key-value) associated with the key of a CephFS subvolume in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'rw'
        },
        {
            # 用途标记是子卷专用属性，读取时无需元数据键名。
            'cmd': 'fs subvolume earmark get '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Get earmark for a subvolume",
            'perm': 'r'
        },
        {
            # 用途标记值占用位置参数，组名只能按选项指定。
            'cmd': 'fs subvolume earmark set '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=earmark,type=CephString '
                   'name=group_name,type=CephString,req=false,positional=false ',
            'desc': "Set earmark for a subvolume",
            'perm': 'rw'
        },
        {
            # 清除用途标记只需定位子卷，无需传入旧值。
            'cmd': 'fs subvolume earmark rm '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Remove earmark from a subvolume",
            'perm': 'rw'
        },
        {
            # 加密标签查询与用途标记查询使用各自的命令前缀。
            'cmd': 'fs subvolume enctag get '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Get encryption tag for a subvolume",
            'perm': 'r'
        },
        {
            # 写入标签时显式要求 enctag，组名不能占用位置参数。
            'cmd': 'fs subvolume enctag set '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=enctag,type=CephString '
                   'name=group_name,type=CephString,req=false,positional=false ',
            'desc': "Set encryption tag for a subvolume",
            'perm': 'rw'
        },
        {
            # 清除标签的目标由卷、可选组和子卷确定。
            'cmd': 'fs subvolume enctag rm '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Remove encryption tag from a subvolume",
            'perm': 'rw'
        },
        {
            # 隔离开关编码在命令前缀中，调用者只提供目标。
            'cmd': 'fs subvolume quarantine enable '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Enable quarantine on a subvolume (blocks normal client access)",
            'perm': 'rw'
        },
        {
            # 解除隔离使用相同的定位参数，也要求读写权限。
            'cmd': 'fs subvolume quarantine disable '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Disable quarantine on a subvolume (restores client access)",
            'perm': 'rw'
        },
        {
            # 可变长成员列表由分隔符与后面的集合操作选项隔开。
            'cmd': 'fs quiesce '
                   'name=vol_name,type=CephString '
                   'name=members,type=CephString,n=N,req=false '
                   '-- '
                   'name=set_id,type=CephString,req=false '
                   # 超时、过期和等待时长允许为零，负值不在声明范围内。
                   'name=timeout,type=CephFloat,range=0,req=false '
                   'name=expiration,type=CephFloat,range=0,req=false '
                   'name=await_for,type=CephFloat,range=0,req=false '
                   'name=await,type=CephBool,req=false '
                   # 条件更新可携带集合版本，具体操作由后续布尔选项指定。
                   'name=if_version,type=CephInt,range=0,req=false '
                   'name=include,type=CephBool,req=false '
                   'name=exclude,type=CephBool,req=false '
                   'name=reset,type=CephBool,req=false '
                   'name=release,type=CephBool,req=false '
                   'name=query,type=CephBool,req=false '
                   'name=all,type=CephBool,req=false '
                   'name=cancel,type=CephBool,req=false '
                   'name=group_name,type=CephString,req=false '
                   # leader 请求只返回负责人，with_leader 则直接指定要联系的 MDS 全局编号。
                   'name=leader,type=CephBool,req=false '
                   'name=with_leader,type=CephInt,range=0,req=false ',
            'desc': "Manage quiesce sets of subvolumes",
            'perm': 'rw'
        },
        {
            # 组目录的固定策略限定为三类，具体设置值留给对应策略解析。
            'cmd': 'fs subvolumegroup pin'
                   ' name=vol_name,type=CephString'
                   ' name=group_name,type=CephString,req=true'
                   ' name=pin_type,type=CephChoices,strings=export|distributed|random'
                   ' name=pin_setting,type=CephString,req=true',
            'desc': "Set MDS pinning policy for subvolumegroup",
            'perm': 'rw'
        },
        {
            # 每次只设置一个文件名映射属性，值先以字符串传递。
            'cmd': 'fs subvolumegroup charmap set'
                   ' name=vol_name,type=CephString'
                   ' name=group_name,type=CephString,req=true'
                   ' name=setting,type=CephChoices,strings=casesensitive|normalization|encoding'
                   ' name=value,type=CephString,req=true',
            'desc': "Set charmap settings for subvolumegroup",
            'perm': 'rw'
        },
        {
            # 删除作用于整组字符映射，无需选择单个属性。
            'cmd': 'fs subvolumegroup charmap rm'
                   ' name=vol_name,type=CephString'
                   ' name=group_name,type=CephString,req=true',
            'desc': "Remove charmap settings for subvolumegroup",
            'perm': 'rw'
        },
        {
            # 读取可省略属性名以查询完整映射，此命令声明为读写。
            'cmd': 'fs subvolumegroup charmap get'
                   ' name=vol_name,type=CephString'
                   ' name=group_name,type=CephString,req=true'
                   ' name=setting,type=CephChoices,strings=casesensitive|normalization|encoding,req=false',
            'desc': "Get charmap settings for subvolumegroup",
            'perm': 'rw'
        },

        {
            # 组快照列表按组目录取快照，过滤串只匹配快照名。
            'cmd': 'fs subvolumegroup snapshot ls '
                   'name=vol_name,type=CephString '
                   'name=group_name,type=CephString '
                   'name=filter,type=CephString,req=false,positional=false',
            'desc': "List subvolumegroup snapshots",
            'perm': 'r'
        },
        {
            # 组快照直接在指定组上命名，无需逐个指定子卷。
            'cmd': 'fs subvolumegroup snapshot create '
                   'name=vol_name,type=CephString '
                   'name=group_name,type=CephString '
                   'name=snap_name,type=CephString ',
            'desc': "Create a snapshot of a CephFS subvolume group in a volume",
            'perm': 'rw'
        },
        {
            # 删除时用组名确定快照范围，允许对不存在的目标强制重试。
            'cmd': 'fs subvolumegroup snapshot rm '
                   'name=vol_name,type=CephString '
                   'name=group_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=force,type=CephBool,req=false ',
                   'desc': "Delete a snapshot of a CephFS subvolume group in a volume",
            'perm': 'rw'
        },
        {
            # 子卷快照列表额外要求子卷名，组名仍可省略。
            'cmd': 'fs subvolume snapshot ls '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=group_name,type=CephString,req=false '
                   'name=filter,type=CephString,req=false,positional=false',
            'desc': "List subvolume snapshots",
            'perm': 'r'
        },
        {
            # 快照名在指定子卷下解释，同名组快照由另一条命令管理。
            'cmd': 'fs subvolume snapshot create '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Create a snapshot of a CephFS subvolume in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'rw'
        },
        {
            # 快照信息查询需要完整定位到一个快照。
            'cmd': 'fs subvolume snapshot info '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Get the information of a CephFS subvolume snapshot "
                    "and optionally, in a specific subvolume group",
            'perm': 'r'
        },
        {
            # 快照的自定义键值由快照名和子卷共同限定。
            'cmd': 'fs subvolume snapshot metadata set '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=key_name,type=CephString '
                   'name=value,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Set custom metadata (key-value) for a CephFS subvolume snapshot in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'rw'
        },
        {
            # 读取快照键时必须明确快照名，不能回退到子卷同名键。
            'cmd': 'fs subvolume snapshot metadata get '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=key_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Get custom metadata associated with the key of a CephFS subvolume snapshot in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'r'
        },
        {
            # 列举的是单个快照上的键值，省去键名参数。
            'cmd': 'fs subvolume snapshot metadata ls '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "List custom metadata (key-value pairs) of a CephFS subvolume snapshot in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'r'
        },
        {
            # 强制选项只影响删除时的错误处理，仍须提供快照名和键名。
            'cmd': 'fs subvolume snapshot metadata rm '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=key_name,type=CephString '
                   'name=group_name,type=CephString,req=false '
                   'name=force,type=CephBool,req=false ',
            'desc': "Remove custom metadata (key-value) associated with the key of a CephFS subvolume snapshot in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'rw'
        },
        {
            # 删除整个快照与删除快照上的单个键使用不同前缀。
            'cmd': 'fs subvolume snapshot rm '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=group_name,type=CephString,req=false '
                   'name=force,type=CephBool,req=false ',
            'desc': "Delete a snapshot of a CephFS subvolume in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'rw'
        },
        {
            # 查询快照路径需要快照名，注册为只读操作。
            'cmd': 'fs subvolume snapshot getpath '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': 'Get path for a snapshot of a CephFS subvolume located in '
                    'a specific volume, and optionally, in a specific '
                    'subvolume group',
            'perm': 'r'
        },
        {
            # 新大小沿用组配额的字符串表示，可附加已用空间检查。
            'cmd': 'fs subvolume resize '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=new_size,type=CephString,req=true '
                   'name=group_name,type=CephString,req=false '
                   'name=no_shrink,type=CephBool,req=false ',
            'desc': "Resize a CephFS subvolume",
            'perm': 'rw'
        },
        {
            # 子卷固定策略同时需要策略类型和对应值。
            'cmd': 'fs subvolume pin'
                   ' name=vol_name,type=CephString'
                   ' name=sub_name,type=CephString'
                   ' name=pin_type,type=CephChoices,strings=export|distributed|random'
                   ' name=pin_setting,type=CephString,req=true'
                   ' name=group_name,type=CephString,req=false',
            'desc': "Set MDS pinning policy for subvolume",
            'perm': 'rw'
        },
        {
            # 此处以 sub_name 指定子卷，即使描述文字提到了组。
            'cmd': 'fs subvolume charmap set'
                   ' name=vol_name,type=CephString'
                   ' name=sub_name,type=CephString'
                   ' name=setting,type=CephChoices,strings=casesensitive|normalization|encoding'
                   ' name=value,type=CephString,req=true'
                   ' name=group_name,type=CephString,req=false',
            'desc': "Set charmap settings for subvolumegroup",
            'perm': 'rw'
        },
        {
            # 清除子卷字符映射时只指定目标目录。
            'cmd': 'fs subvolume charmap rm'
                   ' name=vol_name,type=CephString'
                   ' name=sub_name,type=CephString'
                   ' name=group_name,type=CephString,req=false',
            'desc': "Remove charmap settings for subvolume",
            'perm': 'rw'
        },
        {
            # 属性名可选，组名用于区分同名子卷。
            'cmd': 'fs subvolume charmap get'
                   ' name=vol_name,type=CephString'
                   ' name=sub_name,type=CephString'
                   ' name=setting,type=CephChoices,strings=casesensitive|normalization|encoding,req=false'
                   ' name=group_name,type=CephString,req=false',
            'desc': "Get charmap settings for subvolumegroup",
            'perm': 'rw'
        },
        {
            # 已弃用的保护接口仍保留快照名参数以兼容旧调用。
            'cmd': 'fs subvolume snapshot protect '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "(deprecated) Protect snapshot of a CephFS subvolume in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'rw'
        },
        {
            # 旧的解除保护命令仍参与权限检查和分派。
            'cmd': 'fs subvolume snapshot unprotect '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "(deprecated) Unprotect a snapshot of a CephFS subvolume in a volume, "
                    "and optionally, in a specific subvolume group",
            'perm': 'rw'
        },
        {
            # 克隆在同一卷中指定源快照和目标子卷，两端组名可分别省略。
            'cmd': 'fs subvolume snapshot clone '
                   'name=vol_name,type=CephString '
                   'name=sub_name,type=CephString '
                   'name=snap_name,type=CephString '
                   'name=target_sub_name,type=CephString '
                   'name=pool_layout,type=CephString,req=false '
                   'name=group_name,type=CephString,req=false '
                   'name=target_group_name,type=CephString,req=false ',
            'desc': "Clone a snapshot to target subvolume",
            'perm': 'rw'
        },
        {
            # 查询以目标克隆名为键，无需再给出源快照。
            'cmd': 'fs clone status '
                   'name=vol_name,type=CephString '
                   'name=clone_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Get status on a cloned subvolume.",
            'perm': 'r'
        },
        {
            # 取消会改变任务状态，此版本命令表仍将权限声明为 r。
            'cmd': 'fs clone cancel '
                   'name=vol_name,type=CephString '
                   'name=clone_name,type=CephString '
                   'name=group_name,type=CephString,req=false ',
            'desc': "Cancel an pending or ongoing clone operation.",
            'perm': 'r'
        },
        {
            # 快照目录可见性是子卷属性，设置时无需指定某个快照。
            'cmd': 'fs subvolume snapshot_visibility set'
                   ' name=vol_name,type=CephString'
                   ' name=sub_name,type=CephString'
                   ' name=value,type=CephString,req=true'
                   ' name=group_name,type=CephString,req=false',
            'desc': "Set snapdir visibility for subvolume",
            'perm': 'rw'
        },
        {
            # 查询可见性同样按子卷定位，此处声明为读写权限。
            'cmd': 'fs subvolume snapshot_visibility get'
                   ' name=vol_name,type=CephString'
                   ' name=sub_name,type=CephString'
                   ' name=group_name,type=CephString,req=false',
            'desc': "Get snapdir visibility for subvolume",
            'perm': 'rw'
        },
        # volume ls [recursive]
        # subvolume ls <volume>
        # volume authorize/deauthorize
        # subvolume authorize/deauthorize

        # volume describe (free space, etc)
        # volume auth list (vc.get_authorized_ids)

        # snapshots?

        # FIXME: we're doing CephFSVolumeClient.recover on every
        # path where we instantiate and connect a client.  Perhaps
        # keep clients alive longer, or just pass a "don't recover"
        # flag in if it's the >1st time we connected a particular
        # volume in the lifetime of this module instance.
    ]

    # mgr 按声明提供类型和默认值，运行中的模块从同一张表逐项重读。
    MODULE_OPTIONS = [
        # 克隆工作线程默认四个，此上限也参与拒绝新克隆的判断。
        Option(
            'max_concurrent_clones',
            type='int',
            default=4,
            desc='Number of asynchronous cloner threads'),
        # 处于 pending 的克隆进入状态机后先等待指定秒数，零表示不额外延迟。
        Option(
            'snapshot_clone_delay',
            type='int',
            default=0,
            desc='Delay clone begin operation by snapshot_clone_delay seconds'),
        # 开启后克隆和清理队列都设置周期唤醒超时。
        Option(
            'periodic_async_work',
            type='bool',
            default=False,
            desc='Periodically check for async work'),
        # 默认在待处理克隆数达到并发上限时返回 EAGAIN，关闭后允许继续排队。
        Option(
            'snapshot_clone_no_wait',
            type='bool',
            default=True,
            desc='Reject subvolume clone request when cloner threads are busy'),
        # 控制回收站清理线程，暂停期间仍可提交待清理卷。
        Option(
            'pause_purging',
            type='bool',
            default=False,
            desc='Pause asynchronous subvolume purge threads'),
        # 克隆线程可独立暂停，清理队列有自己的开关。
        Option(
            'pause_cloning',
            type='bool',
            default=False,
            desc='Pause asynchronous cloner threads')
    ]

    # 先取得模块配置，再创建依赖这些配置的卷客户端及其后台队列。
    def __init__(self, *args, **kwargs):
        # 首次刷新只填写成员，禁止访问尚未创建的 vc。
        self.inited = False
        # for mypy
        # 并发上限和启动延迟在首次读配置后才有实际数值。
        self.max_concurrent_clones = None
        self.snapshot_clone_delay = None
        # 记录两类后台队列是否需要定时醒来检查工作。
        self.periodic_async_work = False
        # 卷客户端提交克隆前直接读取此开关决定是否检查积压量。
        self.snapshot_clone_no_wait = None
        # 两个暂停标志分别控制回收站清理和快照复制。
        self.pause_purging = False
        self.pause_cloning = False
        # 此锁串行化配置刷新和客户端构造，普通命令分派不持有它。
        self.lock = threading.Lock()
        # 先建立 mgr 基类提供的配置访问和集群接口。
        super(Module, self).__init__(*args, **kwargs)
        # Initialize config option members
        # 首次刷新内部也要取锁，因此在下面的临界区外调用。
        self.config_notify()
        # 在同一临界区内创建并发布客户端，避免配置通知看到半初始化的队列。
        with self.lock:
            # 客户端读取克隆参数，并按当前 fs_map 给每个文件系统排入克隆和清理检查。
            self.vc = VolumeClient(self)
            # 构造成功后才允许后续通知操作队列，首次读取时跳过的暂停和定时设置不会在此重放。
            self.inited = True

    # 模块退出时把后台任务和文件系统连接的收尾交给同一客户端。
    def shutdown(self):
        # 客户端依次关闭克隆和清理队列，最后清除连接池中的文件系统句柄。
        self.vc.shutdown()

    # 除构造时主动调用外，MON 配置通知经活动模块的 Finisher 和基类回调到达这里。
    def config_notify(self):
        """
        This method is called whenever one of our config options is changed.
        """
        # 与客户端构造共用锁，刷新中途抛出异常时也会释放锁。
        with self.lock:
            # 通知没有携带变更项列表，每次遍历全部声明，即使某项值未变也会再次应用。
            for opt in self.MODULE_OPTIONS:
                # 按选项名写回同名成员，随后立即应用这一项，普通命令可能看到分步更新的值。
                setattr(self,
                        opt['name'],  # type: ignore
                        self.get_module_option(opt['name']))  # type: ignore
                self.log.debug(' mgr option %s = %s',
                               opt['name'], getattr(self, opt['name']))  # type: ignore
                # 首轮尚无后台队列，只有客户端就绪后才执行下面的动态调整。
                if self.inited:
                    # 并发数既影响新请求的准入，也决定克隆线程池的目标大小。
                    if opt['name'] == "max_concurrent_clones":
                        # 这里只改目标值，调度线程醒来后才按差额增减工作线程。
                        self.vc.cloner.reconfigure_max_concurrent_clones(self.max_concurrent_clones)
                    # 新延迟由后续启动的克隆读取，已开始的睡眠仍沿用旧值。
                    elif opt['name'] == "snapshot_clone_delay":
                        self.vc.cloner.reconfigure_snapshot_clone_delay(self.snapshot_clone_delay)
                    # 两个队列各自等待条件变量，需要分别改变唤醒方式。
                    elif opt['name'] == "periodic_async_work":
                        # 开启时将等待超时设为五秒，并通知正在等待的线程重新检查。
                        if self.periodic_async_work:
                            self.vc.cloner.set_wakeup_timeout()
                            # 清理队列也需唤醒，避免继续沿用原先的无限等待。
                            self.vc.purge_queue.set_wakeup_timeout()
                        else:
                            # 清除克隆队列的周期超时，仍可由新任务等事件唤醒。
                            self.vc.cloner.unset_wakeup_timeout()
                            # 清理队列独立取消定时唤醒，已有任务继续保留。
                            self.vc.purge_queue.unset_wakeup_timeout()
                    # 除模块上的准入开关外，同步更新克隆器保存的拒绝策略。
                    elif opt['name'] == "snapshot_clone_no_wait":
                        self.vc.cloner.reconfigure_reject_clones(self.snapshot_clone_no_wait)
                    # 清理暂停与克隆暂停互不联动。
                    elif opt['name'] == "pause_purging":
                        if self.pause_purging:
                            # 暂停会阻止继续取任务并请求取消在途工作，同时保留卷队列。
                            self.vc.purge_queue.pause()
                        else:
                            # 恢复时清除线程取消标志并允许重新取任务，已经运行时直接返回。
                            self.vc.purge_queue.resume()
                    elif opt['name'] == "pause_cloning":
                        # 暂停克隆会通知在途工作取消，不能据此推断目标已复制完成。
                        if self.pause_cloning:
                            self.vc.cloner.pause()
                        else:
                            # 重新允许克隆线程取任务，已进入终态的克隆不会因此重新创建。
                            self.vc.cloner.resume()


    # 基类未在装饰器字典中找到前缀时，将静态表中的命令交给这里。
    def handle_command(self, inbuf, cmd):
        # 只转换前缀中的空格，例如 fs clone status 对应 _cmd_fs_clone_status。
        handler_name = "_cmd_" + cmd['prefix'].replace(" ", "_")
        try:
            # 在实例上查找绑定方法，调用时只需再传输入缓冲区和参数字典。
            handler = getattr(self, handler_name)
        # 仅将方法查找失败转换为参数错误，处理方法内部的异常不落入此分支。
        except AttributeError:
            return -errno.EINVAL, "", "Unknown command"

        # 将结果三元组传回 mgr，第二项是输出，第三项也可能是成功时的警告。
        return handler(inbuf, cmd)

    # 创建文件系统卷，并把 MDS 放置要求交给编排层。
    @mgr_cmd_wrap
    def _cmd_fs_volume_create(self, inbuf, cmd):
        # 创建命令使用 name，其他卷操作通常使用 vol_name。
        vol_id = cmd['name']
        # 未提供放置约束时传空串，保留下游默认放置行为。
        placement = cmd.get('placement', '')
        # 两个池都省略时下游创建新池，只传一个会返回 EINVAL。
        data_pool = cmd.get('data_pool', None)
        meta_pool = cmd.get('meta_pool', None)
        # 按数据池、元数据池的顺序调用，创建文件系统失败时下游只尝试清理由本次创建的池。
        return self.vc.create_fs_volume(vol_id, placement, data_pool, meta_pool)

    # 删除卷前由客户端核验明确确认和 MON 的删池开关。
    @mgr_cmd_wrap
    def _cmd_fs_volume_rm(self, inbuf, cmd):
        vol_name = cmd['vol_name']
        # 必须匹配完整的 --yes-i-really-mean-it 字符串，缺失时返回 EPERM。
        confirm = cmd.get('yes-i-really-mean-it', None)
        # 通过检查后客户端先取消该卷清理任务并等待连接释放，再拆除文件系统和池。
        return self.vc.delete_fs_volume(vol_name, confirm)

    # 按可选名称子串筛选卷，未给过滤串时返回全部卷名的 JSON 列表。
    @mgr_cmd_wrap
    def _cmd_fs_volume_ls(self, inbuf, cmd):
        return self.vc.list_fs_volumes(cmd.get('filter', None))

    # 重命名默认不确认，客户端会在修改文件系统或池名前返回 EPERM。
    @mgr_cmd_wrap
    def _cmd_fs_volume_rename(self, inbuf, cmd):
        return self.vc.rename_fs_volume(cmd['vol_name'],
                                        cmd['new_vol_name'],
                                        cmd.get('yes_i_really_mean_it', False))

    # 查询卷容量时默认以字节数返回已用空间，启用 human_readable 后才换算为带单位的文本。
    @mgr_cmd_wrap
    def _cmd_fs_volume_info(self, inbuf, cmd):
        return self.vc.volume_info(vol_name=cmd['vol_name'],
                                   human_readable=cmd.get('human_readable', False))

    # 在卷内建立组目录，已有组则尝试更新属性。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_create(self, inbuf, cmd):
        """
        :return: a 3-tuple of return code(int), empty string(str), error message (str)
        """
        # 将缺省配额和布局留给组实现，权限模式默认按八进制 755 解析。
        return self.vc.create_subvolume_group(
            vol_name=cmd['vol_name'], group_name=cmd['group_name'], size=cmd.get('size', None),
            pool_layout=cmd.get('pool_layout', None), mode=cmd.get('mode', '755'),
            # 未显式指定的属主和属组以 None 传递，保留与数字零的区别。
            uid=cmd.get('uid', None), gid=cmd.get('gid', None),
            # 规范化方式和大小写敏感性分别传入，未设置与显式关闭可以区分。
            normalization=cmd.get('normalization', None),
            casesensitive=cmd.get('casesensitive', None),
            # 只有启用隔离时才需要专用命名空间，名称可由客户端生成。
            namespace_isolated=cmd.get('namespace_isolated', False),
            pool_namespace=cmd.get('pool_namespace', None))

    # 请求删除组目录，强制标志不绕过非空目录等错误。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_rm(self, inbuf, cmd):
        """
        :return: a 3-tuple of return code(int), empty string(str), error message (str)
        """
        # 客户端只在 force 为真时把 ENOENT 视为删除已完成。
        return self.vc.remove_subvolume_group(vol_name=cmd['vol_name'],
                                              group_name=cmd['group_name'],
                                              force=cmd.get('force', False))

    # 读取组目录的元数据和配额，查询范围覆盖整组。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_info(self, inbuf, cmd):
        return self.vc.subvolumegroup_info(vol_name=cmd['vol_name'],
                                           group_name=cmd['group_name'])

    # 调整组配额，inf 或 infinite 表示解除上限。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_resize(self, inbuf, cmd):
        return self.vc.resize_subvolume_group(vol_name=cmd['vol_name'],
                                              group_name=cmd['group_name'],
                                              new_size=cmd['new_size'],
                                              # 开启检查后，低于当前已用字节数的正配额会被拒绝。
                                              no_shrink=cmd.get('no_shrink', False))

    # 排除卷内部目录后按名称子串筛选组，卷存在但组目录缺失时返回空列表。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_ls(self, inbuf, cmd):
        return self.vc.list_subvolume_groups(vol_name=cmd['vol_name'],
                                             filter=cmd.get('filter', None))

    # 检查是否存在用户组，卷本身缺失仍按错误返回。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_exist(self, inbuf, cmd):
        return self.vc.subvolume_group_exists(vol_name=cmd['vol_name'])

    # 创建子卷或更新已有子卷属性，由客户端按协议补齐缺省值。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_create(self, inbuf, cmd):
        """
        :return: a 3-tuple of return code(int), empty string(str), error message (str)
        """
        # 卷和组必须能打开，客户端仅在子卷查找返回 ENOENT 时转入新建路径。
        return self.vc.create_subvolume(vol_name=cmd['vol_name'],
                                        sub_name=cmd['sub_name'],
                                        # 缺少组名时使用默认组，大小按字节传递给配额逻辑。
                                        group_name=cmd.get('group_name', None),
                                        size=cmd.get('size', None),
                                        pool_layout=cmd.get('pool_layout', None),
                                        uid=cmd.get('uid', None),
                                        gid=cmd.get('gid', None),
                                        # 保留未指定的模式，SMB 默认用 777，通常的默认值为 755。
                                        mode=cmd.get('mode', None),
                                        # 显式启用时按子卷分隔池内命名空间。
                                        namespace_isolated=cmd.get('namespace_isolated', False),
                                        earmark=cmd.get('earmark', None),
                                        normalization=cmd.get('normalization', None),
                                        # SMB 会为缺省的大小写敏感性和用途标记补入 False 和 smb。
                                        casesensitive=cmd.get('casesensitive', None),
                                        protocols=cmd.get('protocols', None),
                                        # 未指定加密标签时客户端将其规范化为空串。
                                        enctag=cmd.get('enctag', None))

    # 删除子卷与清理回收站分阶段进行，返回成功时数据可能仍待回收。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_rm(self, inbuf, cmd):
        """
        :return: a 3-tuple of return code(int), empty string(str), error message (str)
        """
        # 移除操作返回后按卷唤醒清理队列，强制删除还允许忽略 ENOENT。
        return self.vc.remove_subvolume(vol_name=cmd['vol_name'],
                                        sub_name=cmd['sub_name'],
                                        group_name=cmd.get('group_name', None),
                                        force=cmd.get('force', False),
                                        # 是否保留已有快照独立于强制删除，默认不保留。
                                        retain_snapshots=cmd.get('retain_snapshots', False))

    # 为指定身份授予子卷访问权，成功时输出字段携带密钥。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_authorize(self, inbuf, cmd):
        """
        :return: a 3-tuple of return code(int), secret key(str), error message (str)
        """
        # 将授权范围限定到卷、组和子卷，再由子卷实现检查身份和租户。
        return self.vc.authorize_subvolume(vol_name=cmd['vol_name'],
                                           sub_name=cmd['sub_name'],
                                           auth_id=cmd['auth_id'],
                                           group_name=cmd.get('group_name', None),
                                           # 未指定访问级别时请求读写权限。
                                           access_level=cmd.get('access_level', 'rw'),
                                           tenant_id=cmd.get('tenant_id', None),
                                           # 默认不主动放宽对已有身份的复用限制。
                                           allow_existing_id=cmd.get('allow_existing_id', False))

    # 只撤销该身份对目标子卷的授权，驱逐在线客户端另有入口。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_deauthorize(self, inbuf, cmd):
        """
        :return: a 3-tuple of return code(int), empty string(str), error message (str)
        """
        # 客户端按撤权操作打开子卷，将卷异常转换成返回码和错误文本。
        return self.vc.deauthorize_subvolume(vol_name=cmd['vol_name'],
                                             sub_name=cmd['sub_name'],
                                             auth_id=cmd['auth_id'],
                                             group_name=cmd.get('group_name', None))

    # 以子卷为范围查询授权记录，客户端把结果序列化为 JSON。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_authorized_list(self, inbuf, cmd):
        """
        :return: a 3-tuple of return code(int), list of authids(json), error message (str)
        """
        # 仅用子卷定位授权列表，不对单个身份做过滤。
        return self.vc.authorized_list(vol_name=cmd['vol_name'],
                                       sub_name=cmd['sub_name'],
                                       group_name=cmd.get('group_name', None))

    # 按身份驱逐挂载目标子卷的客户端，集群通信超时会转为 ETIMEDOUT。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_evict(self, inbuf, cmd):
        """
        :return: a 3-tuple of return code(int), empyt string(str), error message (str)
        """
        # 客户端将卷名和身份交给子卷执行驱逐，驱逐错误与集群超时分开报告。
        return self.vc.evict(vol_name=cmd['vol_name'],
                             sub_name=cmd['sub_name'],
                             auth_id=cmd['auth_id'],
                             group_name=cmd.get('group_name', None))

    # 列出指定组内的子卷，即使不筛选也传入下游必读的 filter 键。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_ls(self, inbuf, cmd):
        return self.vc.list_subvolumes(vol_name=cmd['vol_name'],
                                       group_name=cmd.get('group_name', None),
                                       filter=cmd.get('filter', None))

    # 获取组目录的挂载路径，组名在这里必须显式给出。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_getpath(self, inbuf, cmd):
        return self.vc.getpath_subvolume_group(
            vol_name=cmd['vol_name'], group_name=cmd['group_name'])

    # 让客户端解析实际子卷路径，避免按子卷名猜测内部目录结构。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_getpath(self, inbuf, cmd):
        return self.vc.subvolume_getpath(vol_name=cmd['vol_name'],
                                         sub_name=cmd['sub_name'],
                                         group_name=cmd.get('group_name', None))

    # 查询子卷信息，客户端遇到 EACCES 时会以成功码返回精简的隔离信息。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_info(self, inbuf, cmd):
        return self.vc.subvolume_info(vol_name=cmd['vol_name'],
                                      sub_name=cmd['sub_name'],
                                      group_name=cmd.get('group_name', None))

    # 卷存在但组不存在也表示没有子卷，卷打不开时则保留错误。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_exist(self, inbuf, cmd):
        return self.vc.subvolume_exists(vol_name=cmd['vol_name'],
                                        group_name=cmd.get('group_name', None))

    # 把用户键值写入目标子卷的自定义元数据，组名缺省时作用于默认组。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_metadata_set(self, inbuf, cmd):
        return self.vc.set_user_metadata(vol_name=cmd['vol_name'],
                                      sub_name=cmd['sub_name'],
                                      key_name=cmd['key_name'],
                                      value=cmd['value'],
                                      group_name=cmd.get('group_name', None))

    # 按键读取用户保存的值，保留客户端报告的缺键错误。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_metadata_get(self, inbuf, cmd):
        return self.vc.get_user_metadata(vol_name=cmd['vol_name'],
                                      sub_name=cmd['sub_name'],
                                      key_name=cmd['key_name'],
                                      group_name=cmd.get('group_name', None))

    # 返回该子卷用户元数据的 JSON 表示，不混入快照的键值。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_metadata_ls(self, inbuf, cmd):
        return self.vc.list_user_metadata(vol_name=cmd['vol_name'],
                                      sub_name=cmd['sub_name'],
                                      group_name=cmd.get('group_name', None))

    # 强制移除键时客户端忽略 ENOENT，其他卷错误仍会返回。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_metadata_rm(self, inbuf, cmd):
        return self.vc.remove_user_metadata(vol_name=cmd['vol_name'],
                                      sub_name=cmd['sub_name'],
                                      key_name=cmd['key_name'],
                                      group_name=cmd.get('group_name', None),
                                      force=cmd.get('force', False))

    # 从实际子卷路径读取用途标记，标记异常由客户端转换为命令结果。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_earmark_get(self, inbuf, cmd):
        return self.vc.get_earmark(vol_name=cmd['vol_name'],
                                   sub_name=cmd['sub_name'],
                                   group_name=cmd.get('group_name', None))

    # 将请求中的 earmark 交给 CephFS 用途标记接口校验并写入。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_earmark_set(self, inbuf, cmd):
        return self.vc.set_earmark(vol_name=cmd['vol_name'],
                                      sub_name=cmd['sub_name'],
                                      earmark=cmd['earmark'],
                                      group_name=cmd.get('group_name', None))

    # 调用专门的清除接口，无需用空字符串模拟移除操作。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_earmark_rm(self, inbuf, cmd):
        return self.vc.clear_earmark(vol_name=cmd['vol_name'],
                                      sub_name=cmd['sub_name'],
                                      group_name=cmd.get('group_name', None))

    # 读取子卷路径上的加密标签，返回标签值或对应的错误三元组。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_enctag_get(self, inbuf, cmd):
        return self.vc.get_enctag(vol_name=cmd['vol_name'],
                                   sub_name=cmd['sub_name'],
                                   group_name=cmd.get('group_name', None))

    # 将标签字符串交给标签接口保存，这个调用没有启动数据加密任务。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_enctag_set(self, inbuf, cmd):
        return self.vc.set_enctag(vol_name=cmd['vol_name'],
                                      sub_name=cmd['sub_name'],
                                      enctag=cmd['enctag'],
                                      group_name=cmd.get('group_name', None))

    # 通过标签接口清除目标路径上的加密标记，保留子卷本身。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_enctag_rm(self, inbuf, cmd):
        return self.vc.clear_enctag(vol_name=cmd['vol_name'],
                                      sub_name=cmd['sub_name'],
                                      group_name=cmd.get('group_name', None))

    # 客户端直接构造子卷根路径向 MDS 请求隔离，避免依赖隔离后的普通访问权限。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_quarantine_enable(self, inbuf, cmd):
        return self.vc.quarantine_subvolume(vol_name=cmd['vol_name'],
                                            sub_name=cmd['sub_name'],
                                            group_name=cmd.get('group_name', None),
                                            enable=True)

    # 解除隔离成功后，客户端清除该卷克隆和清理任务的退避记录。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_quarantine_disable(self, inbuf, cmd):
        return self.vc.quarantine_subvolume(vol_name=cmd['vol_name'],
                                            sub_name=cmd['sub_name'],
                                            group_name=cmd.get('group_name', None),
                                            enable=False)

    # 保留完整集合操作及版本选项，交给客户端解析成员和负责协调的 MDS。
    @mgr_cmd_wrap
    def _cmd_fs_quiesce(self, inbuf, cmd):
        # 仅查负责人时可直接返回，否则客户端把成员换成真实路径并转发 quiesce db。
        return self.vc.quiesce(cmd)

    # 对组目录设置 MDS 固定策略，策略决定如何解析字符串值和选择扩展属性。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_pin(self, inbuf, cmd):
        return self.vc.pin_subvolume_group(vol_name=cmd['vol_name'],
                                           group_name=cmd['group_name'], pin_type=cmd['pin_type'],
                                           pin_setting=cmd['pin_setting'])

    # 修改组目录的一个字符映射属性后，下游回读完整映射。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_charmap_set(self, inbuf, cmd):
        return self.vc.subvolume_group_charmap_set(vol_name=cmd['vol_name'],
                                                   group_name=cmd['group_name'],
                                                   setting=cmd['setting'],
                                                   value=cmd['value'])
    # 移除组目录的 ceph.dir.charmap 属性，一次清除整套映射。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_charmap_rm(self, inbuf, cmd):
        return self.vc.subvolume_group_charmap_rm(vol_name=cmd['vol_name'],
                                                   group_name=cmd['group_name'])

    # 未指定 setting 时用 charmap 读取整套组配置，指定时只读对应属性。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_charmap_get(self, inbuf, cmd):
        return self.vc.subvolume_group_charmap_get(vol_name=cmd['vol_name'],
                                                   group_name=cmd['group_name'],
                                                   setting=cmd.get('setting', 'charmap'))

    # 在组目录上创建一个命名快照，范围由组决定。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_snapshot_create(self, inbuf, cmd):
        return self.vc.create_subvolume_group_snapshot(vol_name=cmd['vol_name'],
                                                       group_name=cmd['group_name'],
                                                       snap_name=cmd['snap_name'])

    # 删除组快照时默认报告不存在，显式强制时客户端忽略 ENOENT。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_snapshot_rm(self, inbuf, cmd):
        return self.vc.remove_subvolume_group_snapshot(vol_name=cmd['vol_name'],
                                                       group_name=cmd['group_name'],
                                                       snap_name=cmd['snap_name'],
                                                       force=cmd.get('force', False))

    # 在组快照名中做子串匹配，未传过滤串时返回完整列表。
    @mgr_cmd_wrap
    def _cmd_fs_subvolumegroup_snapshot_ls(self, inbuf, cmd):
        return self.vc.list_subvolume_group_snapshots(vol_name=cmd['vol_name'],
                                                      group_name=cmd['group_name'],
                                                      filter=cmd.get('filter', None))

    # 在目标子卷上创建快照，由子卷实现确定快照目录。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_create(self, inbuf, cmd):
        return self.vc.create_subvolume_snapshot(vol_name=cmd['vol_name'],
                                                 sub_name=cmd['sub_name'],
                                                 snap_name=cmd['snap_name'],
                                                 group_name=cmd.get('group_name', None))

    # 强制标志影响打开子卷时的操作类型，也允许忽略目标缺失。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_rm(self, inbuf, cmd):
        # 删除触发内部移除并返回 ESTALE 时，客户端会唤醒清理队列继续回收。
        return self.vc.remove_subvolume_snapshot(vol_name=cmd['vol_name'],
                                                 sub_name=cmd['sub_name'],
                                                 snap_name=cmd['snap_name'],
                                                 group_name=cmd.get('group_name', None),
                                                 force=cmd.get('force', False))

    # 由子卷实现取得指定快照的信息，客户端再编码为 JSON。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_info(self, inbuf, cmd):
        return self.vc.subvolume_snapshot_info(vol_name=cmd['vol_name'],
                                               sub_name=cmd['sub_name'],
                                               snap_name=cmd['snap_name'],
                                               group_name=cmd.get('group_name', None))

    # 客户端先核实快照仍在列表中，再把键值写入该快照的元数据。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_metadata_set(self, inbuf, cmd):
        return self.vc.set_subvolume_snapshot_metadata(vol_name=cmd['vol_name'],
                                               sub_name=cmd['sub_name'],
                                               snap_name=cmd['snap_name'],
                                               key_name=cmd['key_name'],
                                               value=cmd['value'],
                                               group_name=cmd.get('group_name', None))

    # 快照缺失时返回 ENOENT，存在时只取指定键的值。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_metadata_get(self, inbuf, cmd):
        return self.vc.get_subvolume_snapshot_metadata(vol_name=cmd['vol_name'],
                                               sub_name=cmd['sub_name'],
                                               snap_name=cmd['snap_name'],
                                               key_name=cmd['key_name'],
                                               group_name=cmd.get('group_name', None))

    # 查询一个快照的全部自定义元数据，由客户端序列化为 JSON 字典。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_metadata_ls(self, inbuf, cmd):
        return self.vc.list_subvolume_snapshot_metadata(vol_name=cmd['vol_name'],
                                               sub_name=cmd['sub_name'],
                                               snap_name=cmd['snap_name'],
                                               group_name=cmd.get('group_name', None))

    # 强制删除快照键时也会忽略快照本身不存在导致的 ENOENT。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_metadata_rm(self, inbuf, cmd):
        return self.vc.remove_subvolume_snapshot_metadata(vol_name=cmd['vol_name'],
                                               sub_name=cmd['sub_name'],
                                               snap_name=cmd['snap_name'],
                                               key_name=cmd['key_name'],
                                               group_name=cmd.get('group_name', None),
                                               force=cmd.get('force', False))

    # 先列举目标子卷的快照，再按解码后的名称子串过滤。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_ls(self, inbuf, cmd):
        return self.vc.list_subvolume_snapshots(vol_name=cmd['vol_name'],
                                                sub_name=cmd['sub_name'],
                                                group_name=cmd.get('group_name', None),
                                                filter=cmd.get('filter', None))

    # 由子卷解析快照的数据路径，客户端将路径字节解码为 UTF-8 文本。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_getpath(self, inbuf, cmd):
        return self.vc.subvolume_snapshot_getpath(vol_name=cmd['vol_name'],
                                                  sub_name=cmd['sub_name'],
                                                  snap_name=cmd['snap_name'],
                                                  group_name=cmd.get('group_name', None))

    # 调整子卷字节配额，启用 no_shrink 时不能将正配额降到已用量以下。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_resize(self, inbuf, cmd):
        # 客户端返回用量和新配额，无限配额按零表示且使用率未定义。
        return self.vc.resize_subvolume(vol_name=cmd['vol_name'], sub_name=cmd['sub_name'],
                                        new_size=cmd['new_size'], group_name=cmd.get('group_name', None),
                                        no_shrink=cmd.get('no_shrink', False))

    # 在子卷目录设置 MDS 策略，export、distributed 和 random 分别按整数、布尔和浮点数解析。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_pin(self, inbuf, cmd):
        return self.vc.subvolume_pin(vol_name=cmd['vol_name'],
                                     sub_name=cmd['sub_name'], pin_type=cmd['pin_type'],
                                     pin_setting=cmd['pin_setting'],
                                     group_name=cmd.get('group_name', None))

    # 写入单个字符映射设置，大小写敏感性需要先转换成布尔值。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_charmap_set(self, inbuf, cmd):
        return self.vc.subvolume_charmap_set(vol_name=cmd['vol_name'],
                                             sub_name=cmd['sub_name'],
                                             setting=cmd['setting'],
                                             value=cmd['value'],
                                             group_name=cmd.get('group_name', None))

    # 只移除所选子卷目录的字符映射属性，组目录有独立接口。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_charmap_rm(self, inbuf, cmd):
        return self.vc.subvolume_charmap_rm(vol_name=cmd['vol_name'],
                                             sub_name=cmd['sub_name'],
                                             group_name=cmd.get('group_name', None))

    # 省略属性名时读取 ceph.dir.charmap，显式属性名则选择对应的扩展属性。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_charmap_get(self, inbuf, cmd):
        return self.vc.subvolume_charmap_get(vol_name=cmd['vol_name'],
                                             sub_name=cmd['sub_name'],
                                             setting=cmd.get('setting', 'charmap'),
                                             group_name=cmd.get('group_name', None))

    # 旧保护命令仅检查子卷能否按该操作打开，成功时返回弃用警告，不设置快照保护位。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_protect(self, inbuf, cmd):
        return self.vc.protect_subvolume_snapshot(vol_name=cmd['vol_name'], sub_name=cmd['sub_name'],
                                                  snap_name=cmd['snap_name'], group_name=cmd.get('group_name', None))

    # 解除保护也只走兼容检查，客户端没有使用传入的快照名修改状态。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_unprotect(self, inbuf, cmd):
        return self.vc.unprotect_subvolume_snapshot(vol_name=cmd['vol_name'], sub_name=cmd['sub_name'],
                                                    snap_name=cmd['snap_name'], group_name=cmd.get('group_name', None))

    # 提交源快照到目标子卷的克隆请求，成功返回时复制仍可能在排队。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_clone(self, inbuf, cmd):
        # 默认汇总所有卷的克隆索引项，达到并发上限时在创建目标前返回 EAGAIN，调用方可稍后重试。
        # 关联快照或排队期间抛出卷异常时，客户端尝试移除目标并提交清理，随后返回原错误。
        return self.vc.clone_subvolume_snapshot(
            # 客户端检查源快照存在且目标不存在，再建立目标与源快照的关联并按卷排队。
            vol_name=cmd['vol_name'], sub_name=cmd['sub_name'], snap_name=cmd['snap_name'],
            # group_name 定位源子卷，pool_layout 选择目标数据池布局。
            group_name=cmd.get('group_name', None), pool_layout=cmd.get('pool_layout', None),
            # 目标组单独解析，省略时使用默认组，不自动沿用源组。
            target_sub_name=cmd['target_sub_name'], target_group_name=cmd.get('target_group_name', None))

    # 按目标子卷查询克隆状态，复制进行中且能取得统计时才附带进度报告。
    @mgr_cmd_wrap
    def _cmd_fs_clone_status(self, inbuf, cmd):
        # 后台状态机先写入完成状态再解除源快照关联，读到完成时关联清理仍可能在进行。
        return self.vc.clone_status(
            vol_name=cmd['vol_name'], clone_name=cmd['clone_name'], group_name=cmd.get('group_name', None))

    # 请求取消目标克隆，已结束或找不到跟踪索引时克隆器返回 EINVAL。
    @mgr_cmd_wrap
    def _cmd_fs_clone_cancel(self, inbuf, cmd):
        # 尚未被领取的任务可直接取消，在途任务由克隆线程处理取消信号并记录状态。
        return self.vc.clone_cancel(
            vol_name=cmd['vol_name'], clone_name=cmd['clone_name'], group_name=cmd.get('group_name', None))

    # remote method
    # 快照调度模块通过 remote 直接取得挂载路径，绕过 CLI 前缀分派。
    def subvolume_getpath(self, vol_name, subvol, group_name):
        # 将远程接口的 subvol 映射为客户端要求的 sub_name，原样返回结果三元组。
        return self.vc.subvolume_getpath(vol_name=vol_name,
                                         sub_name=subvol,
                                         group_name=group_name)

    # remote method
    # 快照调度模块可按卷和组调用此入口列举子卷。
    def subvolume_ls(self, vol_name, group_name):
        # 此处未传 filter，而 list_subvolumes 直接索引该键，因而会在打开卷前触发 KeyError。
        return self.vc.list_subvolumes(vol_name=vol_name, group_name=group_name)

    # remote method
    # 为远程调用方复用子卷信息查询，包括隔离时返回的精简结果。
    def subvolume_info(self, vol_name, subvol, group_name):
        # 保留客户端的 JSON 文本和错误码，交由快照调度模块判断并解析。
        return self.vc.subvolume_info(vol_name=vol_name,
                                      sub_name=subvol,
                                      group_name=group_name)

    # 设置子卷快照目录的可见性，下游只接受小写字符串 true 或 false。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_visibility_set(self, inbuf, cmd):
        # 下游写入根目录属性，有正配额时还写入数据目录，成功后回读根目录值。
        return self.vc.subvolume_snapshot_visibility_set(vol_name=cmd['vol_name'],
                                                        sub_name=cmd['sub_name'],
                                                        value=cmd['value'],
                                                        group_name=cmd.get('group_name', None))

    # 从子卷根目录读取快照可见性属性，无需枚举现有快照。
    @mgr_cmd_wrap
    def _cmd_fs_subvolume_snapshot_visibility_get(self, inbuf, cmd):
        return self.vc.subvolume_snapshot_visibility_get(vol_name=cmd['vol_name'],
                                                        sub_name=cmd['sub_name'],
                                                        group_name=cmd.get('group_name', None))
