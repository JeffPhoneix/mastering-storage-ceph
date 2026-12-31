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

// -----------------------------------------------------------------------------
#include "ErasureCodeShecTableCache.h"
#include "common/debug.h"
// -----------------------------------------------------------------------------
using namespace std;

// -----------------------------------------------------------------------------
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _tc_prefix(_dout)
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------

static ostream&
_tc_prefix(std::ostream* _dout) {
  return *_dout << "ErasureCodeShecTableCache: ";
}

// -----------------------------------------------------------------------------

// 插件退出时回收两类缓存，外部实例须已停止使用借出的编码矩阵。
ErasureCodeShecTableCache::~ErasureCodeShecTableCache()
{
  // 清理期间排除其他查表和发布操作，锁的保护不延伸到实例的矩阵运算。
  std::lock_guard lock{codec_tables_guard};

  // clean-up all allocated tables
  {
    codec_technique_tables_t::const_iterator ttables_it;
    codec_tables_t::const_iterator tables_it;
    codec_tables_t_::const_iterator tables_it_;
    codec_tables_t__::const_iterator tables_it__;
    codec_table_t::const_iterator table_it;

    // 依次按分组方式、数据片数、校验片数、覆盖量和字宽遍历所有槽。
    for (ttables_it = encoding_table.begin(); ttables_it != encoding_table.end(); ++ttables_it) {
      for (tables_it = ttables_it->second.begin(); tables_it != ttables_it->second.end(); ++tables_it) {
        for (tables_it_ = tables_it->second.begin(); tables_it_ != tables_it->second.end(); ++tables_it_) {
          for (tables_it__ = tables_it_->second.begin(); tables_it__ != tables_it_->second.end(); ++tables_it__) {
            for (table_it = tables_it__->second.begin(); table_it != tables_it__->second.end(); ++table_it) {
              // 先确认槽已分配，槽本身和其中的矩阵分两次回收。
              if (table_it->second) {
                // 只查过但尚未发布的槽可能为空，有矩阵才按库的分配方式释放。
                if (*(table_it->second)) {
                  free(*(table_it->second));
                }
                // 槽由单对象分配创建，即使从未填入矩阵也要删除。
                delete table_it->second;
              }
            }
          }
        }
      }
    }
  }

  {
    std::map<int, lru_map_t*>::const_iterator lru_map_it;
    std::map<int, lru_list_t*>::const_iterator lru_list_it;

    // 逐组销毁解码索引，表项析构时同时释放四个数组副本。
    for (lru_map_it = decoding_tables.begin();
         lru_map_it != decoding_tables.end();
         ++lru_map_it) {
      if (lru_map_it->second) {
        delete lru_map_it->second;
      }
    }

    // 索引中的迭代器已不再使用，再释放各组的签名链表。
    for (lru_list_it = decoding_tables_lru.begin();
         lru_list_it != decoding_tables_lru.end();
         ++lru_list_it) {
      if (lru_list_it->second) {
        delete lru_list_it->second;
      }
    }
  }
}

// 在调用者持锁期间取得指定分组方式的解码索引。
ErasureCodeShecTableCache::lru_map_t*
ErasureCodeShecTableCache::getDecodingTables(int technique) {
  // the caller must hold the guard mutex:
  // => std::lock_guard lock{codec_tables_guard};

  // create an lru_map if not yet allocated
  // 首次查询也会创建空索引，需与并发插入共用同一把锁。
  if (!decoding_tables[technique]) {
    decoding_tables[technique] = new lru_map_t;
  }
  return decoding_tables[technique];
}

// 在同一临界区取得与解码索引配套的使用顺序链表。
ErasureCodeShecTableCache::lru_list_t*
ErasureCodeShecTableCache::getDecodingTablesLru(int technique) {
  // the caller must hold the guard mutex:
  // => std::lock_guard lock{codec_tables_guard};

  // create an lru_list if not yet allocated
  // 首次访问该分组时才分配链表，后续查询沿用原节点。
  if (!decoding_tables_lru[technique]) {
    decoding_tables_lru[technique] = new lru_list_t;
  }
  return decoding_tables_lru[technique];
}

// 为准备编码矩阵的实例查找一个可持续引用的指针槽。
int**
ErasureCodeShecTableCache::getEncodingTable(int technique, int k, int m, int c, int w)
{
  // 在锁内完成多层映射查找和缺槽创建，返回后不再持锁。
  std::lock_guard lock{codec_tables_guard};
  // 复用不加锁的内部入口，避免重复获取同一互斥锁。
  return getEncodingTableNoLock(technique,k,m,c,w);
}

// -----------------------------------------------------------------------------

// 调用方已持有表锁，逐层索引时可以插入尚不存在的配置。
int**
ErasureCodeShecTableCache::getEncodingTableNoLock(int technique, int k, int m, int c, int w)
{
  // create a pointer to store an encoding table address
  // 新配置先创建稳定的槽地址，实际系数表稍后才在锁外计算。
  if (!encoding_table[technique][k][m][c][w]) {
    encoding_table[technique][k][m][c][w] = new (int*);
    // 用空指针区分已建槽和已发布矩阵。
    *encoding_table[technique][k][m][c][w] = nullptr;
  }
  // 返回的是槽地址，矩阵发布后无需替换槽本身。
  return encoding_table[technique][k][m][c][w];
}

// 接收锁外算出的新矩阵，确保同一配置最终只保留一份。
int*
ErasureCodeShecTableCache::setEncodingTable(int technique, int k, int m, int c, int w, int* ec_in_table)
{
  // 将复查与写入放在同一临界区，避免两个发布者相互覆盖。
  std::lock_guard lock{codec_tables_guard};
  // 建表期间其他实例可能已完成发布，必须重新读取当前槽。
  int** ec_out_table = getEncodingTableNoLock(technique, k, m, c, w);
  // 已有矩阵时保留先发布的地址，避免使其他实例借用的指针失效。
  if (*ec_out_table) {
    // somebody might have deposited this table in the meanwhile, so clean
    // the input table and return the stored one
    // 仅释放本次重复计算的系数表，返回缓存中的旧表。
    free (ec_in_table);
    return *ec_out_table;
  } else {
    // we store the provided input table and return this one
    // 空槽首次接管候选表，此后由缓存析构路径释放它。
    *encoding_table[technique][k][m][c][w] = ec_in_table;
    return ec_in_table;
  }
}

// 提供共享表锁的地址，调用者取得指针时尚未进入临界区。
ceph::mutex*
ErasureCodeShecTableCache::getLock()
{
  return &codec_tables_guard;
}

// 在同一种分组方式内，以矩阵布局和两组分片标记共同区分恢复方案。
uint64_t
ErasureCodeShecTableCache::getDecodingCacheSignature(int k, int m, int c, int w,
                                                     int *erased, int *avails) {
  uint64_t signature = 0;
  // 低二十四位按每项六位依次容纳数据片数、校验片数、覆盖量和字宽。
  signature = (uint64_t)k;
  signature |= ((uint64_t)m << 6);
  signature |= ((uint64_t)c << 12);
  signature |= ((uint64_t)w << 18);

  // 从第 24 位起记录可用来源，布局检查保证最多占二十位。
  for (int i=0; i < k+m; i++) {
    signature |= ((uint64_t)(avails[i] ? 1 : 0) << (24+i));
  }
  // 从第 44 位起记录扩展后的目标，同一组来源可对应不同恢复请求。
  for (int i=0; i < k+m; i++) {
    signature |= ((uint64_t)(erased[i] ? 1 : 0) << (44+i));
  }
  return signature;
}

// 根据当前请求查找恢复方案，命中时把内容复制到调用方工作区。
bool
ErasureCodeShecTableCache::getDecodingTableFromCache(int* decoding_matrix,
                                                     int* dm_row,
                                                     int* dm_column,
                                                     int* minimum,
                                                     int technique,
                                                     int k,
                                                     int m,
                                                     int c,
                                                     int w,
                                                     int* erased,
                                                     int* avails) {
  // --------------------------------------------------------------------------
  // LRU decoding matrix cache
  // --------------------------------------------------------------------------

  // 签名只依赖本次参数和标记，读取缓存之前即可计算。
  uint64_t signature = getDecodingCacheSignature(k, m, c, w, erased, avails);
  // 查找、复制和移动链表节点全程互斥，防止淘汰路径释放正在复制的数组。
  std::lock_guard lock{codec_tables_guard};

  dout(20) << "[ get table    ] = " << signature << dendl;

  // we try to fetch a decoding table from an LRU cache
  // 先选定分组方式，避免相同签名误用另一种算法的矩阵。
  lru_map_t* decode_tbls_map =
    getDecodingTables(technique);

  // 取得同组链表，索引项保存的迭代器属于这条链表。
  lru_list_t* decode_tbls_lru =
    getDecodingTablesLru(technique);

  // 按完整签名查找，缺项时不插入占位结果。
  lru_map_t::iterator decode_tbls_map_it = decode_tbls_map->find(signature);
  // 未命中直接解锁返回，由调用方在锁外搜索校验组合。
  if (decode_tbls_map_it == decode_tbls_map->end()) {
    return false;
  }

  dout(20) << "[ cached table ] = " << signature << dendl;
  // copy parameters out of the cache

  // 复制整个预留系数区，调用方通过行映射确定实际阶数。
  memcpy(decoding_matrix,
         decode_tbls_map_it->second.second.decoding_matrix,
         k * k * sizeof(int));
  // 恢复点积所需的局部来源顺序。
  memcpy(dm_row,
         decode_tbls_map_it->second.second.dm_row,
         k * sizeof(int));
  // 恢复紧凑列到原始数据缓冲区的对应关系。
  memcpy(dm_column,
         decode_tbls_map_it->second.second.dm_column,
         k * sizeof(int));
  // 规划路径也能直接复用此条目记录的全局待读集合。
  memcpy(minimum,
         decode_tbls_map_it->second.second.minimum,
         (k+m) * sizeof(int));

  // find item in LRU queue and push back
  // 将命中节点移至队尾，原迭代器仍然有效，无需重建索引。
  decode_tbls_lru->splice(decode_tbls_lru->end(),
                          *decode_tbls_lru,
                          decode_tbls_map_it->second.first);
  // 调用者拿到独立副本，解锁后即使条目被淘汰也可继续计算。
  return true;
}

// 将一次解码的系数和选片结果作为同一条目保存。
void
ErasureCodeShecTableCache::putDecodingTableToCache(int* decoding_matrix,
                                                   int* dm_row,
                                                   int* dm_column,
                                                   int* minimum,
                                                   int technique,
                                                   int k,
                                                   int m,
                                                   int c,
                                                   int w,
                                                   int* erased,
                                                   int* avails) {
  // --------------------------------------------------------------------------
  // LRU decoding matrix cache
  // --------------------------------------------------------------------------

  // 从重复检查到复制完成持续持锁，读取者不会观察到只填了一部分的条目。
  std::lock_guard lock{codec_tables_guard};

  // 用与查询路径相同的布局和位图排列生成签名。
  uint64_t signature = getDecodingCacheSignature(k, m, c, w, erased, avails);
  dout(20) << "[ put table    ] = " << signature << dendl;

  // we store a new table to the cache

  //  bufferptr cachetable;

  // 索引和淘汰顺序都只在当前分组方式内生效。
  lru_map_t* decode_tbls_map =
    getDecodingTables(technique);

  lru_list_t* decode_tbls_lru =
    getDecodingTablesLru(technique);

  // 锁外求逆期间可能已有其他实例填入同一签名。
  if (decode_tbls_map->count(signature)) {
    dout(20) << "[ already on table ] = " << signature << dendl;

    // find item in LRU queue and push back
    // 已有条目只移到最近使用端，不替换数组，也不消耗新名额。
    decode_tbls_lru->splice(decode_tbls_lru->end(),
                            *decode_tbls_lru,
                            (*decode_tbls_map)[signature].first);
    return;
  }

  // evt. shrink the LRU queue/map
  // 只有新增签名且本组已达上限时才需淘汰队首。
  if ((int)decode_tbls_lru->size() >=
      ErasureCodeShecTableCache::decoding_tables_lru_length) {
    dout(20) << "[ shrink lru   ] = " << signature << dendl;
    // remove from map
    // 先用队首签名删除索引项，触发解码数组析构。
    decode_tbls_map->erase(decode_tbls_lru->front());
    // remove from lru
    // 再移除对应链表节点，使两种容器重新一一对应。
    decode_tbls_lru->pop_front();
  }

  {
    dout(20) << "[ store table  ] = " << signature << dendl;

    // 新条目是最近使用项，先在队尾建立可供索引引用的节点。
    decode_tbls_lru->push_back(signature);

    // allocate a new buffer
    // 尾后迭代器回退一步才指向刚插入的签名。
    lru_list_t::iterator it_end = decode_tbls_lru->end();
    --it_end;

    // 将节点位置与空的结果对象配对，随后在表项中分配存储。
    lru_entry_t &map_value =
      (*decode_tbls_map)[signature] =
      std::make_pair(it_end, DecodingCacheParameter());
    // 系数按最大方阵分配，两张映射各容纳 k 项，读取标记还要覆盖校验片。
    map_value.second.decoding_matrix = new int[k*k];
    map_value.second.dm_row = new int[k];
    map_value.second.dm_column = new int[k];
    map_value.second.minimum = new int[k+m];

    // 深拷贝求逆工作区，函数返回后调用方的栈数组可立即失效。
    memcpy(map_value.second.decoding_matrix,
           decoding_matrix,
           k * k * sizeof(int));
    // 保存局部来源编号，供后续点积选择输入。
    memcpy(map_value.second.dm_row,
           dm_row,
           k * sizeof(int));
    // 保留原数据列编号，命中者据此重排自己的缓冲区地址。
    memcpy(map_value.second.dm_column,
           dm_column,
           k * sizeof(int));
    // 复制全部数据和校验槽的读取标记，供后续规划复用。
    memcpy(map_value.second.minimum,
           minimum,
           (k+m) * sizeof(int));

    dout(20) << "[ cache size   ] = " << decode_tbls_lru->size() << dendl;
  }
}
