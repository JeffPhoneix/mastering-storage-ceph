// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 FUJITSU LIMITED
 * Copyright (C) 2014 CERN (Switzerland)
 *
 * Author: Takanori Nakao <nakao.takanori@jp.fujitsu.com>
 * Author: Takeshi Miyamae <miyamae.takeshi@jp.fujitsu.com>
 * Author: Andreas-Joachim Peters <Andreas.Joachim.Peters@cern.ch>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#ifndef CEPH_ERASURE_CODE_SHEC_TABLE_CACHE_H
#define CEPH_ERASURE_CODE_SHEC_TABLE_CACHE_H

// -----------------------------------------------------------------------------
#include "common/ceph_mutex.h"
#include "erasure-code/ErasureCodeInterface.h"
// -----------------------------------------------------------------------------
#include <list>
// -----------------------------------------------------------------------------

// 插件内各实例共享编码表，解码结果则按分组方式分别限制缓存条数。
class ErasureCodeShecTableCache {
  // ---------------------------------------------------------------------------
  // This class implements a table cache for encoding and decoding matrices.
  // Encoding matrices are shared for the same (k,m,c,w) combination.
  // It supplies a decoding matrix lru cache which is shared for identical
  // matrix types e.g. there is one cache (lru-list + lru-map)
  // ---------------------------------------------------------------------------

  // 每个解码条目独占一套数组副本，调用者无需保留建表时的工作区。
  class DecodingCacheParameter {
   public:
    // 容量按最高阶预留，实际逆矩阵紧排在数组前部。
    int* decoding_matrix;  // size: k*k
    // 点积的局部输入编号，负一标明有效来源结束。
    int* dm_row;  // size: k
    // 从紧凑列号映射回条带内的数据片号。
    int* dm_column;  // size: k
    // 按全局分片号记录是否需要读取该片。
    int* minimum;  // size: k+m
    // 初建条目尚未分配数组，空指针也允许临时对象直接析构。
    DecodingCacheParameter() {
      decoding_matrix = nullptr;
      dm_row = nullptr;
      dm_column = nullptr;
      minimum = nullptr;
    }
    // 淘汰条目或销毁整张表时释放各自持有的数组。
    ~DecodingCacheParameter() {
      // 已分配的系数副本按数组方式回收。
      if (decoding_matrix) {
        delete[] decoding_matrix;
      }
      // 来源映射独立分配，不随系数数组一起释放。
      if (dm_row) {
        delete[] dm_row;
      }
      // 单独释放指向原始数据列的映射。
      if (dm_column) {
        delete[] dm_column;
      }
      // 最后回收包含校验区在内的读取标记。
      if (minimum) {
        delete[] minimum;
      }
    }
  };

 public:

  // 每种分组方式最多缓存一万种解码签名，按条目而非字节计。
  static const int decoding_tables_lru_length = 10000;
  // 索引项同时保存链表位置和计算结果，命中时可直接移动对应节点。
  typedef std::pair<std::list<uint64_t>::iterator,
                    DecodingCacheParameter> lru_entry_t;
  // 最内层按字宽定位存放矩阵地址的指针槽。
  typedef std::map< int, int** > codec_table_t;
  // 按覆盖参数区分同样行列数下的稀疏布局。
  typedef std::map< int, codec_table_t > codec_tables_t__;
  // 按校验行数区分编码表。
  typedef std::map< int, codec_tables_t__ > codec_tables_t_;
  // 按数据列数区分编码表。
  typedef std::map< int, codec_tables_t_ > codec_tables_t;
  // 最外层隔离单组与多组算法，随后才查布局参数。
  typedef std::map< int, codec_tables_t > codec_technique_tables_t;
  // int** matrix = codec_technique_tables_t[technique][k][m][c][w]
  
  // 从解码签名查得结果及对应的链表迭代器。
  typedef std::map< uint64_t, lru_entry_t > lru_map_t;
  // 队首最久未用，队尾最近使用，链表只保存签名。
  typedef std::list< uint64_t > lru_list_t;

  // 空缓存按需创建各层表和链表。
  ErasureCodeShecTableCache()  = default;
  // 插件销毁时统一释放共享矩阵及各分组的解码缓存。
  virtual ~ErasureCodeShecTableCache();
  // mutex used to protect modifications in encoding/decoding table maps
  // 编码槽的创建和发布、解码索引与链表的变更共用这把互斥锁。
  ceph::mutex codec_tables_guard = ceph::make_mutex("shec-lru-cache");
  
  // 命中时复制四组结果并更新使用顺序，未命中返回假。
  bool getDecodingTableFromCache(int* matrix,
                                 int* dm_row, int* dm_column,
                                 int* minimum,
                                 int technique,
                                 int k, int m, int c, int w,
                                 int* want, int* avails);

  // 保存调用者数组的副本，同签名已存在时只刷新使用顺序。
  void putDecodingTableToCache(int* matrix,
                               int* dm_row, int* dm_column,
                               int* minimum,
                               int technique,
                               int k, int m, int c, int w,
                               int* want, int* avails);

  // 在锁内取得槽地址，槽中的矩阵指针允许为空。
  int** getEncodingTable(int technique, int k, int m, int c, int w);
  // 供已持锁的查表和发布路径共用，内部不重复加锁。
  int** getEncodingTableNoLock(int technique, int k, int m, int c, int w);
  // 接管候选表，重复时释放候选并返回先发布的矩阵。
  int* setEncodingTable(int technique, int k, int m, int c, int w, int*);
  
 private:
  // encoding table accessed via table[matrix][k][m][c][w]
  // decoding table cache accessed via map[matrixtype]
  // decoding table lru list accessed via list[matrixtype]
  // 各配置的编码表槽保留到缓存析构，实例可借用其中的矩阵。
  codec_technique_tables_t encoding_table;
  // 每种分组方式拥有一张签名索引表，表项持有解码数组。
  std::map<int, lru_map_t*> decoding_tables;
  // 与索引表按相同分组方式配对，维护淘汰顺序。
  std::map<int, lru_list_t*> decoding_tables_lru;

  // 调用者持锁时按需创建签名索引。
  lru_map_t* getDecodingTables(int technique);
  // 调用者持锁时按需创建对应的使用顺序链表。
  lru_list_t* getDecodingTablesLru(int technique);
  // 将布局参数、可用集合和扩展目标打包为六十四位键。
  uint64_t getDecodingCacheSignature(int k, int m, int c, int w,
                                     int *want, int *avails);

  // 返回缓存内部互斥锁的地址，取得地址本身不会加锁。
  ceph::mutex* getLock();
};

#endif
