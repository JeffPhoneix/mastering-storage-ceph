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
 * @file   ErasureCodeIsaTableCache.cc
 *
 * @brief  Erasure Code Isa CODEC Table Cache
 *
 * The INTEL ISA-L library supports two pre-defined encoding matrices (cauchy = default, reed_sol_van = default)
 * The default CODEC implementation using these two matrices is implemented in class ErasureCodeIsaDefault.
 * ISA-L allows to use custom matrices which might be added later as implementations deriving from the base class ErasoreCodeIsa.
 */

// -----------------------------------------------------------------------------
#include "ErasureCodeIsaTableCache.h"
#include "common/debug.h"
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _tc_prefix(_dout)
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------

static std::ostream&
_tc_prefix(std::ostream* _dout)
{
  return *_dout << "ErasureCodeIsaTableCache: ";
}

// -----------------------------------------------------------------------------

// 插件退出时统一回收共享数组、指针槽和各矩阵的解码缓存。
ErasureCodeIsaTableCache::~ErasureCodeIsaTableCache()
{
  // 锁住容器直至清理结束，外部借用裸指针的编解码操作须已结束。
  std::lock_guard lock{codec_tables_guard};

  codec_technique_tables_t::const_iterator ttables_it;
  codec_tables_t::const_iterator tables_it;
  codec_table_t::const_iterator table_it;

  std::map<int, lru_map_t*>::const_iterator lru_map_it;
  std::map<int, lru_list_t*>::const_iterator lru_list_it;

  // clean-up all allocated tables
  // 逐种矩阵遍历完整系数表。
  for (ttables_it = encoding_coefficient.begin(); ttables_it != encoding_coefficient.end(); ++ttables_it) {
    // 同一矩阵下按数据片数逐组清理。
    for (tables_it = ttables_it->second.begin(); tables_it != ttables_it->second.end(); ++tables_it) {
      // 每种校验片数都有独立的系数槽。
      for (table_it = tables_it->second.begin(); table_it != tables_it->second.end(); ++table_it) {
        // 先确认槽已分配，才可检查槽内的数组地址。
        if (table_it->second) {
          // 仅查询过的槽可能还没有安装系数数组。
          if (*(table_it->second)) {
            delete[] *(table_it->second);
          }
          // 即使未生成系数，也要单独释放保存地址的槽。
          delete table_it->second;
        }
      }
    }
  }

  // 展开表与系数数组分别分配，需再按矩阵类型遍历一次。
  for (ttables_it = encoding_table.begin(); ttables_it != encoding_table.end(); ++ttables_it) {
    // 数据片数决定展开表的行宽。
    for (tables_it = ttables_it->second.begin(); tables_it != ttables_it->second.end(); ++tables_it) {
      // 逐一释放各校验片数对应的表和槽。
      for (table_it = tables_it->second.begin(); table_it != tables_it->second.end(); ++table_it) {
        // 跳过没有分配指针槽的条目。
        if (table_it->second) {
          // 已发布的展开表由缓存负责按数组释放。
          if (*(table_it->second)) {
            delete[] *(table_it->second);
          }
          // 槽本身由单对象分配，与槽内数组分开销毁。
          delete table_it->second;
        }
      }
    }
  }

  // 先销毁各矩阵的签名索引，随条目释放对表缓冲区的引用。
  for (lru_map_it = decoding_tables.begin(); lru_map_it != decoding_tables.end(); ++lru_map_it) {
    // 仅查询过容量的矩阵可能只有空指针。
    if (lru_map_it->second) {
      delete lru_map_it->second;
    }
  }

  // 索引中的迭代器销毁后，再回收对应的访问顺序链表。
  for (lru_list_it = decoding_tables_lru.begin(); lru_list_it != decoding_tables_lru.end(); ++lru_list_it) {
    // 只删除已经按需创建的链表。
    if (lru_list_it->second) {
      delete lru_list_it->second;
    }
  }
}

// -----------------------------------------------------------------------------

// 查询指定矩阵下已索引的解码表数。
int
ErasureCodeIsaTableCache::getDecodingTableCacheSize(int matrixtype)
{
  // 下标访问可能插入空指针，需与首次建表及淘汰互斥。
  std::lock_guard lock{codec_tables_guard};
  // 已分配索引即使没有条目也能返回零。
  if (decoding_tables[matrixtype])
    return decoding_tables[matrixtype]->size();
  else
    // 用负一区别尚未分配的索引与空索引。
    return -1;
}

// -----------------------------------------------------------------------------

// 在调用者的临界区内取得签名索引。
ErasureCodeIsaTableCache::lru_map_t*
ErasureCodeIsaTableCache::getDecodingTables(int matrix_type)
{
  // the caller must hold the guard mutex:
  // => std::lock_guard lock{codec_tables_guard};

  // create an lru_map if not yet allocated
  // 首次查找也会建立空索引，后续插入复用同一容器。
  if (!decoding_tables[matrix_type]) {
    decoding_tables[matrix_type] = new lru_map_t;
  }
  return decoding_tables[matrix_type];
}

// -----------------------------------------------------------------------------

// 在调用者的临界区内取得该类矩阵的访问顺序。
ErasureCodeIsaTableCache::lru_list_t*
ErasureCodeIsaTableCache::getDecodingTablesLru(int matrix_type)
{
  // the caller must hold the guard mutex:
  // => std::lock_guard lock{codec_tables_guard};

  // create an lru_list if not yet allocated
  // 首次访问才为这个矩阵类型分配链表。
  if (!decoding_tables_lru[matrix_type]) {
    decoding_tables_lru[matrix_type] = new lru_list_t;
  }
  return decoding_tables_lru[matrix_type];
}

// -----------------------------------------------------------------------------

// 取得共享编码表的槽地址，锁的作用域止于本次查询。
unsigned char**
ErasureCodeIsaTableCache::getEncodingTable(int matrix, int k, int m)
{
  // 创建槽与其他查询或发布互斥，返回后调用者在锁外检查槽值。
  std::lock_guard lock{codec_tables_guard};
  // 复用持锁版本以免嵌套加锁。
  return getEncodingTableNoLock(matrix,k,m);
}

// -----------------------------------------------------------------------------

// 以矩阵类型和两种分片数定位展开表的存放位置。
unsigned char**
ErasureCodeIsaTableCache::getEncodingTableNoLock(int matrix, int k, int m)
{
  // create a pointer to store an encoding table address
  // 首次查询只分配一个指针，实际数组由编解码器在锁外计算。
  if (!encoding_table[matrix][k][m]) {
    encoding_table[matrix][k][m] = new (unsigned char*);
    // 空值告诉准备阶段仍需生成展开表。
    *encoding_table[matrix][k][m] = 0;
  }
  return encoding_table[matrix][k][m];
}

// -----------------------------------------------------------------------------

// 查询生成矩阵的槽，独立于展开表的创建进度。
unsigned char**
ErasureCodeIsaTableCache::getEncodingCoefficient(int matrix, int k, int m)
{
  // 在锁内完成多层映射的查找及缺失槽的创建。
  std::lock_guard lock{codec_tables_guard};
  // 与发布系数时使用相同的键和查找逻辑。
  return getEncodingCoefficientNoLock(matrix,k,m);
}

// -----------------------------------------------------------------------------

// 在已有锁保护下建立可供多个实例引用的系数槽。
unsigned char**
ErasureCodeIsaTableCache::getEncodingCoefficientNoLock(int matrix, int k, int m)
{
  // create a pointer to store an encoding coefficients address
  // 同一配置只分配一个保存系数地址的槽。
  if (!encoding_coefficient[matrix][k][m]) {
    encoding_coefficient[matrix][k][m] = new (unsigned char*);
    // 留空直到某个实例发布完整生成矩阵。
    *encoding_coefficient[matrix][k][m] = 0;
  }
  return encoding_coefficient[matrix][k][m];
}

// -----------------------------------------------------------------------------

// 在锁内复查并安装候选展开表，返回缓存保留的地址。
unsigned char*
ErasureCodeIsaTableCache::setEncodingTable(int matrix, int k, int m, unsigned char* ec_in_table)
{
  // 将复查和写入放在同一临界区，避免后到者覆盖已借出的数组。
  std::lock_guard lock{codec_tables_guard};
  // 复查时已持锁，直接取出该配置的槽。
  unsigned char** ec_out_table = getEncodingTableNoLock(matrix, k, m);
  // 锁外生成表期间可能已有其他实例完成发布。
  if (*ec_out_table) {
    // somebody might have deposited this table in the meanwhile, so clean
    // the input table and return the stored one
    // 丢弃未被采用的候选数组，调用方只能使用下方返回的共享地址。
    delete[] ec_in_table;
    return *ec_out_table;
  } else {
    // we store the provided input table and return this one
    // 首个发布者把数组所有权交给缓存，后续查询复用此地址。
    *encoding_table[matrix][k][m] = ec_in_table;
    return ec_in_table;
  }
}

// -----------------------------------------------------------------------------

// 为同一配置保留最先发布的系数矩阵。
unsigned char*
ErasureCodeIsaTableCache::setEncodingCoefficient(int matrix, int k, int m, unsigned char* ec_in_coeff)
{
  // 持锁复查槽值，避免多个准备过程分别替换共享矩阵。
  std::lock_guard lock{codec_tables_guard};
  // 在当前临界区内定位待发布的系数槽。
  unsigned char** ec_out_coeff = getEncodingCoefficientNoLock(matrix, k, m);
  // 已有矩阵时保留先前实例持有的地址。
  if (*ec_out_coeff) {
    // somebody might have deposited these coefficients in the meanwhile, so clean
    // the input coefficients and return the stored ones
    // 释放本次重复计算的数组，返回先前发布的系数。
    delete[] ec_in_coeff;
    return *ec_out_coeff;
  } else {
    // we store the provided input coefficients and return these
    // 空槽接管传入数组，直到插件缓存析构才释放。
    *encoding_coefficient[matrix][k][m] = ec_in_coeff;
    return ec_in_coeff;
  }
}

// -----------------------------------------------------------------------------

// 返回保护编码和解码容器的同一把锁的地址。
ceph::mutex*
ErasureCodeIsaTableCache::getLock()
{
  return &codec_tables_guard;
}

// -----------------------------------------------------------------------------

// 查找特定恢复组合，命中后将表复制到本次解码的私有空间。
bool
ErasureCodeIsaTableCache::getDecodingTableFromCache(std::string &signature,
                                                    unsigned char* &table,
                                                    int matrixtype,
                                                    int k,
                                                    int m)
{
  // --------------------------------------------------------------------------
  // LRU decoding matrix cache
  //
  // IMPORTANT: The signature parameter MUST include k and m values to ensure
  // cache key uniqueness. Different (k,m) configurations with similar erasure
  // patterns would otherwise collide, causing buffer size mismatches that lead
  // to heap-buffer-overflow or data corruption. The table size is k*(m+k)*32
  // bytes and depends on both k and m.
  // --------------------------------------------------------------------------

  dout(12) << "[ get table    ] = " << signature << dendl;

  // we try to fetch a decoding table from an LRU cache
  // 从查找一直锁到复制和移动节点结束，防止淘汰路径复用正在读取的缓冲区。
  std::lock_guard lock{codec_tables_guard};

  // 先按矩阵类型选索引，再在其中匹配分片组合。
  lru_map_t* decode_tbls_map =
    getDecodingTables(matrixtype);

  // 移动节点必须使用与索引迭代器所属矩阵相同的链表。
  lru_list_t* decode_tbls_lru =
    getDecodingTablesLru(matrixtype);

  // 签名同时区分源片顺序和待重建的目标行。
  auto lru_map_it = decode_tbls_map->find(signature);
  // 未命中即释放锁返回，求逆和展开均在缓存锁外进行。
  if (lru_map_it == decode_tbls_map->end()) {
    return false;
  }
  // 同一条目给出表内容和可直接移动的链表位置。
  const auto& [lru_list_it, cached_table] = lru_map_it->second;
  dout(12) << "[ cached table ] = " << signature << dendl;
  // copy the table out of the cache
  // 按整块预留空间的字节数复制，调用方提供的维度必须与签名一致。
  memcpy(table, cached_table.c_str(), k * (m + k)*32);
  // find item in LRU queue and push back
  dout(12) << "[ cache size   ] = " << decode_tbls_lru->size() << dendl;
  // 插到起始位置使本次命中的节点成为最新项，原迭代器仍有效。
  decode_tbls_lru->splice( (decode_tbls_lru->begin()), *decode_tbls_lru, lru_list_it);
  return true;
}

// -----------------------------------------------------------------------------

// 保存调用方算出的解码表，达到容量时回收最久未用的节点。
void
ErasureCodeIsaTableCache::putDecodingTableToCache(std::string &signature,
                                                  unsigned char* &table,
                                                  int matrixtype,
                                                  int k,
                                                  int m)
{
  // --------------------------------------------------------------------------
  // LRU decoding matrix cache
  //
  // IMPORTANT: The signature parameter MUST include k and m values to ensure
  // cache key uniqueness. See getDecodingTableFromCache() for details.
  // --------------------------------------------------------------------------

  dout(12) << "[ put table    ] = " << signature << dendl;

  // we store a new table to the cache

  // 用局部引用保留缓冲区，使删除旧索引后仍可写入复用的存储。
  ceph::buffer::ptr cachetable;

  // 锁覆盖淘汰、建索引和内容复制，读者不会在写完之前取到新表。
  std::lock_guard lock{codec_tables_guard};

  // 按矩阵类型取得签名到缓冲区的映射。
  lru_map_t* decode_tbls_map =
    getDecodingTables(matrixtype);

  // 同类型的所有分片数组合共同参与淘汰。
  lru_list_t* decode_tbls_lru =
    getDecodingTablesLru(matrixtype);

  // evt. shrink the LRU queue/map
  // 容量以链表节点数计，达到上限就先选取尾项。
  if ((int) decode_tbls_lru->size() >= ErasureCodeIsaTableCache::decoding_tables_lru_length) {
    dout(12) << "[ shrink lru   ] = " << signature << dendl;
    // reuse old buffer
    // 先取得尾项缓冲区的引用，再从索引中移除该签名。
    cachetable = (*decode_tbls_map)[decode_tbls_lru->back()].second;

    // 旧项可能来自不同分片配置，只有字节数相同才能直接复用。
    if ((int) cachetable.length() != (k * (m + k)*32)) {
      // we need to replace this with a different size buffer
      // 按当前维度重新分配，避免按新长度写入较小的旧表。
      cachetable = ceph::buffer::create(k * (m + k)*32);
    }

    // remove from map
    // 旧签名仍在链尾，先用它清除映射再删除节点。
    decode_tbls_map->erase(decode_tbls_lru->back());
    // remove from lru
    decode_tbls_lru->pop_back();
    // add to the head of lru
    // 新签名放在最近使用端，索引保存它的新位置。
    decode_tbls_lru->push_front(signature);
    // add the new to the map
    // 此处直接覆盖同名索引，未再次检查锁外计算期间是否已有同名插入。
    (*decode_tbls_map)[signature] = std::make_pair(decode_tbls_lru->begin(), cachetable);
  } else {
    dout(12) << "[ store table  ] = " << signature << dendl;
    // allocate a new buffer
    // 尚有容量时按完整工作区大小分配，每个系数预留三十二字节。
    cachetable = ceph::buffer::create(k * (m + k)*32);
    // 先创建表头节点，再把其迭代器连同缓冲区登记到索引。
    decode_tbls_lru->push_front(signature);
    (*decode_tbls_map)[signature] = std::make_pair(decode_tbls_lru->begin(), cachetable);
    dout(12) << "[ cache size   ] = " << decode_tbls_lru->size() << dendl;
  }

  // copy-in the new table
  // 在解锁前复制整个工作区，调用方返回后缓存不依赖其栈上数组。
  memcpy(cachetable.c_str(), table, k * (m + k)*32);
}
