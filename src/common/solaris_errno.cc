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

#include "include/types.h"


// converts from linux errno values to host values
// Solaris 接收回复时，按 Linux 负错误码查找本机同义常量，保留失败结果的负号。
__s32 ceph_to_hostos_errno(__s32 r) 
{
  // 只有小于 -34 的值进入查表，零、正的操作结果和 -1 到 -34 都原样返回。
  if (r < -34) {
    // 按协议中的数字匹配，不能用可能取值不同的本机宏作分支标签。
    switch (r) {
      // 首个映射把协议中的 -35 解释为死锁，返回本机的负错误码。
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
      // 表中跳过 -41，未列出的编号由末尾的默认分支保留。
      case -42:
        return -ENOMSG;
      case -43:
        return -EIDRM;
      // 通道和链路层错误也按各自名称转换，保留出错层次。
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
      case -50:
        return -ENOCSI;
      case -51:
        return -EL2HLT;
      // 交换和请求描述符错误各有对应项，不能统一折成非法参数。
      case -52:
        return -EBADE;
      case -53:
        return -EBADR;
      case -54:
        return -EXFULL;
      case -55:
        return -ENOANO;
      case -56:
        return -EBADRQC;
      case -57:
        return -EBADSLT;
      case -59:
        return -EBFONT;
      // 区分流设备、数据缺失、定时器到期和流资源不足。
      case -60:
        return -ENOSTR;
      case -61:
        return -ENODATA;
      case -62:
        return -ETIME;
      case -63:
        return -ENOSR;
      // 下列 -64 至 -70 的分支均已注释，实际会穿过查表逻辑返回原值。
      //case -64:
      //  return -EPERM; //TODO ENONET
      //case -65:
      //  return -EPERM; //TODO ENOPKG
      //case -66:
      //  return -EREMOTE;
      //case -67:
      //  return -ENOLINK;
      //case -68:
      //  return -EPERM; //TODO EADV 
      //case -69:
      //  return -EPERM; //TODO ESRMNT 
      //case -70:
      //  return -EPERM; //TODO ECOMM
      case -71:
        return -EPROTO;
      case -72:
        return -EMULTIHOP;
      // 这里把 EDOTDOT 折成权限错误，接收方无法再从返回值辨别原始原因。
      case -73:
        return -EPERM; //TODO EDOTDOT 
      // 坏消息和结果溢出分别映射，调用方可区分消息内容错误与数值范围错误。
      case -74:
        return -EBADMSG;
      case -75:
        return -EOVERFLOW;
      case -76:
        return -ENOTUNIQ;
      case -77:
        return -EBADFD;
      case -78:
        return -EREMCHG;
      // 共享库错误保留访问失败、格式不符以及装载数量超限等不同原因。
      case -79:
        return -ELIBACC;
      case -80:
        return -ELIBBAD;
      case -81:
        return -ELIBSCN;
      case -82:
        return -ELIBMAX;
      case -83:
	return -ELIBEXEC;
      case -84:
        return -EILSEQ;
      // 返回本机重启错误码，转换函数本身不会重发请求。
      case -85:
        return -ERESTART;
      case -86:
        return -ESTRPIPE; 
      case -87:
        return -EUSERS;
      // 套接字相关编号按操作语义转换，供上层继续与本机负错误常量比较。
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
      // 协议中的 -95 表示操作不受支持，接收者应比较本机的 -EOPNOTSUPP。
      case -95:
        return -EOPNOTSUPP;
      case -96:
        return -EPFNOSUPPORT;
      case -97:
        return -EAFNOSUPPORT;
      // 地址已占用与地址不可用分别返回，避免把绑定冲突误判成网络中断。
      case -98:
        return -EADDRINUSE;
      case -99:
        return -EADDRNOTAVAIL;
      case -100:
        return -ENETDOWN;
      case -101:
        return -ENETUNREACH;
      case -102:
        return -ENETRESET;
      // 区分连接中止和对端重置，后续是否重连由使用返回值的一方决定。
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
      // 超时和拒绝连接使用不同常量，不能仅凭相邻编号推断可否重试。
      case -110:
        return -ETIMEDOUT;
      case -111:
        return -ECONNREFUSED;
      case -112:
        return -EHOSTDOWN;
      case -113:
        return -EHOSTUNREACH;
      // 已有操作尚未结束与本次操作正在进行保留各自的错误码。
      case -114:
        return -EALREADY;
      case -115:
        return -EINPROGRESS;
      case -116:
        return -ESTALE;
      // 从 -117 到 -121 都折成 -EPERM，包括远端输入输出错误，不能据此断定是权限问题。
      case -117:
        return -EPERM; //TODO EUCLEAN 
      case -118:
        return -EPERM; //TODO ENOTNAM
      case -119:
        return -EPERM; //TODO ENAVAIL
      case -120:
        return -EPERM; //TODO EISNAM
      case -121:
        return -EPERM; //TODO EREMOTEIO
      // 配额耗尽有独立映射，不随前后的占位分支折成权限错误。
      case -122:
        return -EDQUOT;
      // 无介质和介质类型错误在此丢失区别。
      case -123:
        return -EPERM; //TODO ENOMEDIUM
      case -124:
        return -EPERM; //TODO EMEDIUMTYPE - not used
      // 取消结果仍能被本机调用方识别为 -ECANCELED。
      case -125:
        return -ECANCELED;
      // 四种密钥错误共用 -EPERM，返回值不再区分缺失、过期、撤销或拒绝。
      case -126:
        return -EPERM; //TODO ENOKEY
      case -127:
        return -EPERM; //TODO EKEYEXPIRED
      case -128:
        return -EPERM; //TODO EKEYREVOKED
      case -129:
        return -EPERM; //TODO EKEYREJECTED
      // 保留锁持有者死亡与状态不可恢复的区别，供本机按各自语义处理。
      case -130:
        return -EOWNERDEAD;
      case -131:
        return -ENOTRECOVERABLE;
      // 最后两项也显式降为权限错误，与未列出的编号处理不同。
      case -132:
        return -EPERM; //TODO ERFKILL
      case -133:
        return -EPERM; //TODO EHWPOISON

      // 未匹配的负值退出选择结构，不擅自替换成某个本机错误。
      default: { 
        break;
      }
    }
  } 
  // 小编号和未知编号共用此出口，返回值可能仍是协议中的原始数字。
  return r; // otherwise return original value
}

// converts Host OS errno values to linux/Ceph values
// XXX Currently not worked out
// Solaris 发送端尚未实现反向映射，写入回复的本机编号不保证能经接收表还原。
__s32 hostos_to_ceph_errno(__s32 r)
{
  return r;
}


