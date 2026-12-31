import logging

log = logging.getLogger(__name__)

# 实例失联后按最后上报的地址请求隔离，目录重新分配由调用方另行推进。
def blocklist(mgr, addr):
    # 监视器接收地址字符串，实例编号只用于镜像模块内部查找。
    cmd = {'prefix': 'osd blocklist', 'blocklistop': 'add', 'addr': str(addr)}
    # 等待监视器返回命令结果，未在此等待各客户端看到新 OSDMap。
    r, outs, err = mgr.mon_command(cmd)
    # 非零结果会留下错误记录，调用方目前仍继续更新实例表。
    if r != 0:
        log.error(f'blocklist error: {err}')
    return r
