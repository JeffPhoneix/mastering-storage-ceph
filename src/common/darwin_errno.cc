// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <errno.h>
#include "include/types.h"
#include "include/compat.h"


// converts from linux errno values to host values
// 在解码返回值时将协议负错误码换为本机负错误码。
__s32 ceph_to_hostos_errno(__s32 r)
{
  // 只有小于负三十四的结果进入映射，正数和零也会直接返回。
  if (r < -34) {
    switch (r) {
      // 左侧固定为协议编号，右侧采用本机头文件中的错误常量。
      case -35:
        return -EDEADLK;
      case -36:
        return -ENAMETOOLONG;
      case -37:
        return -ENOLCK;
      case -38:
        return -ENOSYS;
      case -39:
        return -ENOTEMPTY;
      case -40:
        return -ELOOP;
      // 消息队列无消息与标识被删除分别转换。
      case -42:
        return -ENOMSG;
      case -43:
        return -EIDRM;
      // 从通道错误到字体错误的这些已列编号共用权限错误占位。
      case -44:
        return -EPERM; //TODO ECHRNG
      case -45:
        return -EPERM; //TODO EL2NSYNC
      case -46:
        return -EPERM; //TODO EL3HLT
      case -47:
        return -EPERM; //TODO EL3RST
      case -48:
        return -EPERM; //TODO ELNRNG
      case -49:
        return -EPERM; //TODO EUNATCH
      case -51:
        return -EPERM; //TODO EL2HLT;
      case -52:
        return -EPERM; //TODO EBADE
      case -53:
        return -EPERM; //TODO EBADR
      case -54:
        return -EPERM; //TODO EXFULL
      case -55:
        return -EPERM; //TODO ENOANO
      case -56:
        return -EPERM; //TODO EBADRQC
      case -57:
        return -EPERM; //TODO EBADSLT
      case -59:
        return -EPERM; //TODO EBFONT
      // 流资源、无数据和计时到期恢复为可单独识别的错误。
      case -60:
        return -ENOSTR;
      case -61:
        return -ENODATA;
      case -62:
        return -ETIME;
      case -63:
        return -ENOSR;
      // 无网络和缺少软件包在这里都会丢失具体原因。
      case -64:
        return -EPERM; //TODO ENONET
      case -65:
        return -EPERM; //TODO ENOPKG
      // 远端对象和断链分别保留本机错误语义。
      case -66:
        return -EREMOTE;
      case -67:
        return -ENOLINK;
      // 接下来三种通信失败没有单独的本机映射结果。
      case -68:
        return -EPERM; //TODO EADV
      case -69:
        return -EPERM; //TODO ESRMNT
      case -70:
        return -EPERM; //TODO ECOMM
      // 协议和多跳错误分别保留，随后一项仍采用占位值。
      case -71:
        return -EPROTO;
      case -72:
        return -EMULTIHOP;
      case -73:
        return -EPERM; //TODO EDOTDOT
      // 消息错误与数值溢出使用不同的返回值。
      case -74:
        return -EBADMSG;
      case -75:
        return -EOVERFLOW;
      // 从非唯一名称到库执行错误的已列项目均降为权限错误。
      case -76:
        return -EPERM; //TODO ENOTUNIQ
      case -77:
        return -EPERM; //TODO EBADFD
      case -78:
        return -EPERM; //TODO EREMCHG
      case -79:
        return -EPERM; //TODO ELIBACC
      case -80:
        return -EPERM; //TODO ELIBBAD
      case -81:
        return -EPERM; //TODO ELIBSCN
      case -82:
        return -EPERM; //TODO ELIBMAX
      case -83:
	return -EPERM; // TODO ELIBEXEC
      case -84:
        return -EILSEQ;
      // 协议重启请求在此转成中断，是否重试由调用方决定。
      case -85:
        return -EINTR;
      case -86:
        return -EPERM; //ESTRPIPE;
      case -87:
        return -EUSERS;
      // 套接字错误须按本机常量比较，协议数值本身不能作为判断依据。
      case -88:
        return -ENOTSOCK;
      case -89:
        return -EDESTADDRREQ;
      case -90:
        return -EMSGSIZE;
      case -91:
        return -EPROTOTYPE;
      case -92:
        return -ENOPROTOOPT;
      case -93:
        return -EPROTONOSUPPORT;
      case -94:
        return -ESOCKTNOSUPPORT;
      // 操作不支持与协议族、地址族不支持分别保留。
      case -95:
        return -EOPNOTSUPP;
      case -96:
        return -EPFNOSUPPORT;
      case -97:
        return -EAFNOSUPPORT;
      // 本地地址冲突与无法分配请求地址分开报告。
      case -98:
        return -EADDRINUSE;
      case -99:
        return -EADDRNOTAVAIL;
      // 网络关闭、不可达和网络重置仍可分别识别。
      case -100:
        return -ENETDOWN;
      case -101:
        return -ENETUNREACH;
      case -102:
        return -ENETRESET;
      // 连接中止与对端重置使用各自的错误码。
      case -103:
        return -ECONNABORTED;
      case -104:
        return -ECONNRESET;
      case -105:
        return -ENOBUFS;
      case -106:
        return -EISCONN;
      case -107:
        return -ENOTCONN;
      case -108:
        return -ESHUTDOWN;
      case -109:
        return -ETOOMANYREFS;
      // 保留超时和连接拒绝的区别，便于上层区分失败阶段。
      case -110:
        return -ETIMEDOUT;
      case -111:
        return -ECONNREFUSED;
      case -112:
        return -EHOSTDOWN;
      case -113:
        return -EHOSTUNREACH;
      // 区分重复发起和操作仍在进行这两种异步状态。
      case -114:
        return -EALREADY;
      case -115:
        return -EINPROGRESS;
      // 过期句柄保留独立含义，后面四项则统一降为权限错误。
      case -116:
        return -ESTALE;
      case -117:
        return -EPERM; //TODO EUCLEAN
      case -118:
        return -EPERM; //TODO ENOTNAM
      case -119:
        return -EPERM; //TODO ENAVAIL
      case -120:
        return -EPERM; //TODO EISNAM
      // 远端输入输出失败保留对应常量，与权限拒绝可区分。
      case -121:
        return -EREMOTEIO;
      // 配额错误单独保留，缺少介质和介质类型错误则共用占位。
      case -122:
        return -EDQUOT;
      case -123:
        return -EPERM; //TODO ENOMEDIUM
      case -124:
        return -EPERM; //TODO EMEDIUMTYPE - not used
      // 取消可直接识别，随后四种密钥状态无法从返回值区分。
      case -125:
        return -ECANCELED;
      case -126:
        return -EPERM; //TODO ENOKEY
      case -127:
        return -EPERM; //TODO EKEYEXPIRED
      case -128:
        return -EPERM; //TODO EKEYREVOKED
      case -129:
        return -EPERM; //TODO EKEYREJECTED
      // 分开报告锁拥有者死亡和状态已不可恢复。
      case -130:
        return -EOWNERDEAD;
      case -131:
        return -ENOTRECOVERABLE;
      // 射频禁用和硬件内存错误也映射为权限错误。
      case -132:
        return -EPERM; //TODO ERFKILL
      case -133:
        return -EPERM; //TODO EHWPOISON

      // 未命中任何分支时保留协议原值，例如负四十一。
      default: {
        break;
      }
    }
  }
  return r; // otherwise return original value
}

// converts Host OS errno values to linux/Ceph values
// XXX Currently not worked out
// 发送方向原样返回本机编号，接收时折叠的错误信息不会恢复。
__s32 hostos_to_ceph_errno(__s32 r)
{
  return r;
}


