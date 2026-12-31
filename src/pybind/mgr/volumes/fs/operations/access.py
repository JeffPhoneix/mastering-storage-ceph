import errno
import json
from typing import List


# 为整体替换权限的 auth caps 组装交替排列的服务名和权限串。
def prepare_updated_caps_list(existing_caps, mds_cap_str, osd_cap_str, authorize=True):
    # 从空列表重建，避免把旧的路径权限和更新后的权限同时提交。
    caps_list: List[str]  = []
    # 遍历单个客户端在所有服务上的授权。
    for k, v in existing_caps['caps'].items():
        # 跳过旧的 MDS 和 OSD 项，稍后只加入更新后非空的权限串。
        if k == 'mds' or k == 'osd':
            continue
        # MON 权限可能由其他用途共享，撤权时只识别精确匹配的默认值。
        elif k == 'mon':
            # 撤掉最后一对权限时省去默认只读项，其他 MON 规则仍保留。
            if not authorize and v == 'allow r':
                continue
        # 原样保留本次操作未接管的服务及其完整规则。
        caps_list.extend((k, v))

    # 空串表示不再提交该服务的任何路径权限。
    if mds_cap_str:
        caps_list.extend(('mds', mds_cap_str))
    # 独立检查数据池权限，允许仅剩其中一种服务的规则。
    if osd_cap_str:
        caps_list.extend(('osd', osd_cap_str))

    # 仍需访问且没有 MON 项时补上读取集群信息所需的权限。
    if authorize and 'mon' not in caps_list:
        caps_list.extend(('mon', 'allow r'))

    # 返回空列表时，撤权方可删除整个认证实体。
    return caps_list


# 按已有认证记录选择创建或改写路径和数据池权限，最后取回客户端密钥。
def allow_access(mgr, client_entity, want_mds_cap, want_osd_cap,
                 unwanted_mds_cap, unwanted_osd_cap, existing_caps):
    # 调用方以 None 表示未查到该实体。
    if existing_caps is None:
        # 一次请求携带目标权限和默认 MON 读取权限并要求返回认证记录。
        ret, out, err = mgr.mon_command({
            "prefix": "auth get-or-create",
            "entity": client_entity,
            "caps": ['mds', want_mds_cap, 'osd', want_osd_cap, 'mon', 'allow r'],
            "format": "json"})
    else:
        # 按单实体查询的返回格式取第一条记录作为修改基准。
        cap = existing_caps[0]

        # 用路径规则判断是否需要把同一子卷的只读与读写权限互换。
        def cap_update(
                orig_mds_caps, orig_osd_caps, want_mds_cap,
                want_osd_cap, unwanted_mds_cap, unwanted_osd_cap):

            # 原先没有 MDS 规则时直接用新的一对，原有 OSD 串也会被替换。
            if not orig_mds_caps:
                return want_mds_cap, want_osd_cap

            # 按逗号切分并去掉首尾空白，以完整规则为单位匹配。
            mds_cap_tokens = [x.strip() for x in orig_mds_caps.split(",")]
            osd_cap_tokens = [x.strip() for x in orig_osd_caps.split(",")]

            # 路径权限已匹配就沿用两串原值，不额外修补缺失的 OSD 项。
            if want_mds_cap in mds_cap_tokens:
                return orig_mds_caps, orig_osd_caps

            # 仅当路径命中相反的访问级别时才删除冲突项。
            if unwanted_mds_cap in mds_cap_tokens:
                mds_cap_tokens.remove(unwanted_mds_cap)
                # 假定对应池和命名空间的规则也存在，缺项会触发 ValueError。
                osd_cap_tokens.remove(unwanted_osd_cap)

            # 把新路径和池权限追加到其余规则之后。
            mds_cap_tokens.append(want_mds_cap)
            osd_cap_tokens.append(want_osd_cap)

            # 各服务仍以一个逗号分隔的字符串交给 MON。
            return ",".join(mds_cap_tokens), ",".join(osd_cap_tokens)

        # 缺少服务项时以空串参与本次更新。
        orig_mds_caps = cap['caps'].get('mds', "")
        orig_osd_caps = cap['caps'].get('osd', "")

        # 同时传入期望级别和相反级别，避免按路径前缀误删其他子卷。
        mds_cap_str, osd_cap_str = cap_update(
            orig_mds_caps, orig_osd_caps, want_mds_cap, want_osd_cap,
            unwanted_mds_cap, unwanted_osd_cap)

        # 合并其他服务的权限，供整组替换使用。
        caps_list = prepare_updated_caps_list(cap, mds_cap_str, osd_cap_str)
        # 此处没有检查写命令的返回码，后续查询成功也不能证明改写成功。
        mgr.mon_command(
            {
                "prefix": "auth caps",
                'entity': client_entity,
                'caps': caps_list
            })
        # 重新读取认证记录以取得密钥，不从写命令的输出中解析。
        ret, out, err = mgr.mon_command(
            {
                'prefix': 'auth get',
                'entity': client_entity,
                'format': 'json'
            })

    # Result expected like this:
    # [
    #     {
    #         "entity": "client.foobar",
    #         "key": "AQBY0\/pViX\/wBBAAUpPs9swy7rey1qPhzmDVGQ==",
    #         "caps": {
    #             "mds": "allow *",
    #             "mon": "allow *"
    #         }
    #     }
    # ]

    # 两条路径都直接解析 JSON，未先按返回码区分命令失败。
    caps = json.loads(out)
    # 要求唯一记录的实体名与请求一致后才返回密钥。
    assert len(caps) == 1
    assert caps[0]['entity'] == client_entity
    return caps[0]['key']


# 按子卷路径撤销一对权限，并根据剩余服务规则决定是否保留实体。
def deny_access(mgr, client_entity, want_mds_caps, want_osd_caps):
    # 重新查询 MON，避免仅凭本地子卷记录丢弃共享密钥的其他授权。
    ret, out, err = mgr.mon_command({
        "prefix": "auth get",
        "entity": client_entity,
        "format": "json",
    })

    # 实体已消失时重复撤权直接成功。
    if ret == -errno.ENOENT:
        # Already gone, great.
        return

    # 从当前权限串中移除首个匹配的访问级别。
    def cap_remove(orig_mds_caps, orig_osd_caps, want_mds_caps, want_osd_caps):
        # 将各服务规则拆开，以便只删除一次匹配项。
        mds_cap_tokens = [x.strip() for x in orig_mds_caps.split(",")]
        osd_cap_tokens = [x.strip() for x in orig_osd_caps.split(",")]

        # 调用方按只读、读写的顺序配对传入路径与池规则。
        for want_mds_cap, want_osd_cap in zip(want_mds_caps, want_osd_caps):
            # 用 MDS 路径区分可能共用同一数据池的子卷。
            if want_mds_cap in mds_cap_tokens:
                mds_cap_tokens.remove(want_mds_cap)
                # 按配对约定删除一条 OSD 规则，缺失时不会继续尝试下一级别。
                osd_cap_tokens.remove(want_osd_cap)
                # 即使两个级别同时存在，本次也只撤销第一对。
                break

        # 重新拼接剩余规则，空串供外层判断服务是否仍需保留。
        return ",".join(mds_cap_tokens), ",".join(osd_cap_tokens)

    # 除实体不存在外，这里直接按单实体 JSON 结果读取。
    cap = json.loads(out)[0]
    orig_mds_caps = cap['caps'].get('mds', "")
    orig_osd_caps = cap['caps'].get('osd', "")
    # 用实际查到的权限计算撤除后的两组规则。
    mds_cap_str, osd_cap_str = cap_remove(orig_mds_caps, orig_osd_caps,
                                          want_mds_caps, want_osd_caps)

    # The same auth key may be used for multiple subvolumes
    # If upon cap_remove the key still has mds or osd caps, it must also keep
    # mon caps so that the client is allowed to check in with the mons.
    # 任一服务仍有权限时都保留或补齐 MON 访问能力。
    auth = True if mds_cap_str or osd_cap_str else False

    # 还要合并其他服务以及非默认的 MON 规则才能判断实体是否为空。
    caps_list = prepare_updated_caps_list(cap, mds_cap_str, osd_cap_str, authorize=auth)
    # 没有任何保留项才请求 MON 删除实体。
    if not caps_list:
        mgr.mon_command(
            {
                'prefix': 'auth rm',
                'entity': client_entity
            })
    else:
        # 仍有共享权限时整体写回，和删除分支一样未检查命令返回码。
        mgr.mon_command(
            {
                "prefix": "auth caps",
                'entity': client_entity,
                'caps': caps_list
            })
