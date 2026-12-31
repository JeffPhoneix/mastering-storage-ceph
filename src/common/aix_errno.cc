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


// converts from linux errno values to host values
// 将协议中的负错误码转换为调用方可按本机常量比较的结果。
__s32 ceph_to_hostos_errno(__s32 r) 
{
  // 只查小于负三十四的值，成功值、正数和其余负数原样返回。
  if (r < -34) {
    switch (r) {
      // 按协议固定编号匹配，返回值仍保持负号。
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
      // 消息队列为空和标识已删除分别保留各自错误。
      case -42:
        return -ENOMSG;
      case -43:
        return -EIDRM;
      // 本平台为通道和链路层错误保留对应的本机常量。
      case -44:
        return -ECHRNG;
      case -45:
        return -EL2NSYNC;
      case -46:
        return -EL3HLT;
      case -47:
        return -EL3RST;
      case -48:
        return -ELNRNG;
      case -49:
        return -EUNATCH;
      case -51:
        return -EL2HLT;
      // 从这里到字体错误的已列项目统一折为权限错误，原始原因无法反推。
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
      // 流、数据和超时类错误恢复为各自的本机编号。
      case -60:
        return -ENOSTR;
      case -61:
        return -ENODATA;
      case -62:
        return -ETIME;
      case -63:
        return -ENOSR;
      // 网络或软件包缺失在这里共用权限错误占位。
      case -64:
        return -EPERM; //TODO ENONET
      case -65:
        return -EPERM; //TODO ENOPKG
      // 远端对象与链路断开仍可通过不同错误值区分。
      case -66:
        return -EREMOTE;
      case -67:
        return -ENOLINK;
      // 以下三种远端通信错误没有独立的转换结果。
      case -68:
        return -EPERM; //TODO EADV 
      case -69:
        return -EPERM; //TODO ESRMNT 
      case -70:
        return -EPERM; //TODO ECOMM
      // 协议错误与多跳错误分别映射，下一项则使用占位值。
      case -71:
        return -EPROTO;
      case -72:
        return -EMULTIHOP;
      case -73:
        return -EPERM; //TODO EDOTDOT 
      // 消息损坏和数值溢出保留各自语义。
      case -74:
        return -EBADMSG;
      case -75:
        return -EOVERFLOW;
      // 非唯一名称、描述符状态及后续库加载错误都折为同一占位值。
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
      // 协议重启请求在此保留为本机重启错误。
      case -85:
        return -ERESTART;
      case -86:
        return -EPERM; //ESTRPIPE; 
      case -87:
        return -EUSERS;
      // 套接字类错误按语义转换，不能直接套用协议数字。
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
      // 不支持该操作与不支持协议族、地址族分别返回。
      case -95:
        return -EOPNOTSUPP;
      case -96:
        return -EPFNOSUPPORT;
      case -97:
        return -EAFNOSUPPORT;
      // 本地地址占用和地址不可用是两种不同的绑定失败。
      case -98:
        return -EADDRINUSE;
      case -99:
        return -EADDRNOTAVAIL;
      // 区分网络关闭、不可达和重置，后续连接错误另行映射。
      case -100:
        return -ENETDOWN;
      case -101:
        return -ENETUNREACH;
      case -102:
        return -ENETRESET;
      // 区分连接被中止与对端重置，供上层判断失败原因。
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
      // 超时和主动拒绝分别保留，调用方可据此选择恢复策略。
      case -110:
        return -ETIMEDOUT;
      case -111:
        return -ECONNREFUSED;
      case -112:
        return -EHOSTDOWN;
      case -113:
        return -EHOSTUNREACH;
      // 正在进行与已经在进行保留不同的异步状态码。
      case -114:
        return -EALREADY;
      case -115:
        return -EINPROGRESS;
      // 过期句柄单独映射，后面的清理和命名错误使用占位值。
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
      // 远端输入输出错误也退化为权限错误，不能据此认定发生鉴权拒绝。
      case -121:
        return -EPERM; //TODO EREMOTEIO
      // 配额超限保留本机错误，介质相关两项则失去原始分类。
      case -122:
        return -EDQUOT;
      case -123:
        return -EPERM; //TODO ENOMEDIUM
      case -124:
        return -EPERM; //TODO EMEDIUMTYPE - not used
      // 取消仍可被上层识别，随后几类密钥错误共用占位值。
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
      // 锁拥有者死亡和状态不可恢复分别交给调用方判断。
      case -130:
        return -EOWNERDEAD;
      case -131:
        return -ENOTRECOVERABLE;
      // 最后两种设备和硬件错误仍使用权限错误占位。
      case -132:
        return -EPERM; //TODO ERFKILL
      case -133:
        return -EPERM; //TODO EHWPOISON

      // 未列出的编号直接穿过，包括表中跳过的负五十。
      default: { 
        break;
      }
    }
  } 
  return r; // otherwise return original value
}

// converts Host OS errno values to linux/Ceph values
// XXX Currently not worked out
// 反向编码目前直通本机值，不能假定与接收转换互逆。
__s32 hostos_to_ceph_errno(__s32 r)
{
  return r;
}

