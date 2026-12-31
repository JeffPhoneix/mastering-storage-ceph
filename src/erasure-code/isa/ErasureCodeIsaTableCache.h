/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 CERN (Switzerland)
 *
 * Author: Andreas-Joachim Peters <Andreas.Joachim.Peters@cern.ch>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

/**
 * @file   ErasureCodeIsaTableCache.h
 *
 * @brief  Erasure Code Isa CODEC Table Cache
 *
 * The INTEL ISA-L library supports two pre-defined encoding matrices (cauchy = default, reed_sol_van = default)
 * The default CODEC implementation using these two matrices is implemented in class ErasureCodeIsaDefault.
 * ISA-L allows to use custom matrices which might be added later as implementations deriving from the base class ErasoreCodeIsa.
 */

#ifndef CEPH_ERASURE_CODE_ISA_TABLE_CACHE_H
#define CEPH_ERASURE_CODE_ISA_TABLE_CACHE_H

// -----------------------------------------------------------------------------
#include "common/ceph_mutex.h"
#include "erasure-code/ErasureCodeInterface.h"
// -----------------------------------------------------------------------------
#include <list>
// -----------------------------------------------------------------------------

// 插件集中持有编码资源，解码表则按矩阵类型分别限制常驻数量。
class ErasureCodeIsaTableCache {
  // ---------------------------------------------------------------------------
  // This class implements a table cache for encoding and decoding matrices.
  // Encoding matrices are shared for the same (k,m) combination. It supplies
  // a decoding matrix lru cache which is shared for identical
  // matrix types e.g. there is one cache (lru-list + lru-map) for Cauchy and
  // one for Vandermonde matrices!
  // ---------------------------------------------------------------------------

public:

  // the cache size is sufficient up to (12,4) decodings

  // 每种矩阵的最近使用链表最多保留这么多节点，容量按条目计。
  static const int decoding_tables_lru_length = 2516;

  // 索引值同时保存链表位置和表缓冲区，命中时可直接移动节点。
  typedef std::pair<std::list<std::string>::iterator, ceph::buffer::ptr> lru_entry_t;
  // 最内层按校验片数定位指针槽，槽已分配时表本身仍可能为空。
  typedef std::map< int, unsigned char** > codec_table_t;
  // 中间层按数据片数区分行宽不同的表。
  typedef std::map< int, codec_table_t > codec_tables_t;
  // 最外层隔离不同矩阵生成算法，避免相同分片数共用错误系数。
  typedef std::map< int, codec_tables_t > codec_technique_tables_t;

  // 以包含分片数、源片和缺片序列的签名索引恢复表。
  typedef std::map< std::string, lru_entry_t > lru_map_t;
  // 表头为最近访问的签名，表尾为容量耗尽时的淘汰对象。
  typedef std::list< std::string > lru_list_t;

  // 初始容器为空，首次查询具体矩阵时才分配相应资源。
  ErasureCodeIsaTableCache() = default;

  // 缓存销毁前，编解码器须已停止使用借出的数组。
  virtual ~ErasureCodeIsaTableCache();

  // mutex used to protect modifications in encoding/decoding table maps
  // 同一把锁串行化编码槽的建立和发布，以及解码索引、链表和表内容的更新。
  ceph::mutex codec_tables_guard = ceph::make_mutex("isa-lru-cache");

  // 命中时复制到调用方预留的表空间，未命中时返回假并由调用方计算。
  bool getDecodingTableFromCache(std::string &signature,
                                 unsigned char* &table,
                                 int matrixtype,
                                 int k,
                                 int m);

  // 复制计算结果到缓存，调用方仍持有自己的原始缓冲区。
  void putDecodingTableToCache(std::string&,
                               unsigned char*&,
                               int matrixtype,
                               int k,
                               int m);

  // 返回共享编码表的指针槽，返回后不再持锁。
  unsigned char** getEncodingTable(int matrix, int k, int m);
  // 返回完整生成矩阵的指针槽，空槽表示尚未发布系数。
  unsigned char** getEncodingCoefficient(int matrix, int k, int m);

  // 已持锁时查询或新建编码表槽，避免再次获取同一把锁。
  unsigned char** getEncodingTableNoLock(int matrix, int k, int m);
  // 已持锁时取得系数槽，供查询和发布路径共用。
  unsigned char** getEncodingCoefficientNoLock(int matrix, int k, int m);

  // 接管候选表并返回最终共享地址，重复构造的数组会被释放。
  unsigned char* setEncodingTable(int matrix, int k, int m, unsigned char*);
  // 接管候选系数，调用方应改用返回值以免继续使用已释放的副本。
  unsigned char* setEncodingCoefficient(int matrix, int k, int m, unsigned char*);

  // 返回指定矩阵的索引条目数，尚未创建索引时返回负一。
  int getDecodingTableCacheSize(int matrixtype = 0);

private:
  // 每组矩阵类型和分片数量对应一份未展开的生成矩阵。
  codec_technique_tables_t encoding_coefficient; // encoding coefficients accessed via table[matrix][k][m]
  // 按相同的三层键独立保存供编码使用的展开表。
  codec_technique_tables_t encoding_table; // encoding coefficients accessed via table[matrix][k][m]

  // 各矩阵类型独享签名索引，同类型的不同分片配置共用容量。
  std::map<int, lru_map_t*> decoding_tables; // decoding table cache accessed via map[matrixtype]
  // 链表节点由索引内的迭代器引用，淘汰时需同步更新两者。
  std::map<int, lru_list_t*> decoding_tables_lru; // decoding table lru list accessed via list[matrixtype]

  // 调用方持锁期间取得该矩阵的签名索引。
  lru_map_t* getDecodingTables(int matrix_type);

  // 调用方持锁期间取得与签名索引配套的访问顺序链表。
  lru_list_t* getDecodingTablesLru(int matrix_type);

  // 仅返回缓存锁地址，调用本身不会取得锁。
  ceph::mutex* getLock();

};

#endif
