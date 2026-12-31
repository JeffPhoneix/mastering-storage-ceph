// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OSD_BLUESTORE_BLUESTORE_INLINES_H
#define CEPH_OSD_BLUESTORE_BLUESTORE_INLINES_H

#include "BlueStore_objects.h"
#include "bluestore_types.h"
#include <string>
#include "os/kv.h"

// 按共享编号查找已打开记录，命中时在索引锁内取得强引用。
inline bluestore::SharedBlobRef bluestore::SharedBlobSet::lookup(uint64_t sbid) {
  // 与插入和末次释放的摘除步骤互斥，防止取引用前裸指针已失效。
  std::lock_guard l(lock);
  // 索引只保存裸指针，表中有键还不能说明对象仍可引用。
  auto p = sb_map.find(sbid);
  // 引用已归零的记录可能正在等待移除，和未命中一样交由调用方处理。
  if (p == sb_map.end() || p->second->nref == 0) {
    return nullptr;
  }
  // 返回值构造时增加引用，之后才释放索引锁。
  return p->second;
}

// 将共享记录登记到目标集合，集合拆分迁移时也会更新此归属。
inline void bluestore::SharedBlobSet::add(Collection* coll, SharedBlob *sb) {
  // 把发布指针和设置所属集合放在同一临界区，查找不能看到中间状态。
  std::lock_guard l(lock);
  // 同一编号可以重新登记，旧对象稍后摘除时必须核对指针。
  sb_map[sb->get_sbid()] = sb;
  // 末次释放会据此找到需要加锁的缓存和父索引。
  sb->collection = coll;
}

// 从父索引撤下记录，末次释放需复查引用，迁移或解除共享时可跳过。
inline bool bluestore::SharedBlobSet::remove(SharedBlob *sb, bool verify_nref_is_zero) {
  // 与查找取得引用的步骤互斥，让下面的引用复核和摘除连续完成。
  std::lock_guard l(lock);
  // 要求调用方已选中记录当前所属集合的索引。
  ceph_assert(sb->get_parent() == this);
  // 释放路径等待锁期间若有查找取得引用，返回假让调用方放弃销毁。
  if (verify_nref_is_zero && sb->nref != 0) {
    return false;
  }
  // only remove if it still points to us
  // 重新按编号定位，避免旧记录的清理误删同编号的新实例。
  auto p = sb_map.find(sb->get_sbid());
  if (p != sb_map.end() &&
       p->second == sb) {
    // 只有仍指向传入对象才擦除，索引本身没有需要释放的强引用。
    sb_map.erase(p);
  }
  // 返回真也可能是键已消失或改指其他实例，只表示无需因引用竞争中止。
  return true;
}

// 为集合创建内存 Blob 并登记缓存数量，设备空间由写分配路径另行申请。
inline bluestore::BlobRef bluestore::Collection::new_blob() {
  // 立即用强引用接管新对象，后续映射可以共享该引用。
  BlobRef b = new Blob(this);
  // 按所属缓存分片计入一个 Blob，与析构时的扣减配对。
  b->get_cache()->add_blob();
  return b;
}

// 销毁逻辑映射时撤销分片计数，随后成员析构再释放 Blob 引用。
inline bluestore::Extent::~Extent() {
  // 尚未绑定 Blob 的映射没有对应的缓存计数可扣。
  if (blob) {
    blob->get_cache()->rm_extent();
  }
}

// 返回完整 Blob 在对象逻辑空间的排他末端，可能超出当前映射片段。
inline uint32_t bluestore::Extent::blob_end() const {
  // 压缩后设备长度会变化，此处仍按未压缩逻辑长度定位。
  return blob_start() + blob->get_blob().get_logical_length();
}

// 首次绑定时同时建立强引用和映射计数。
inline void bluestore::Extent::assign_blob(const BlueStore::BlobRef& b) {
  // 禁止直接覆盖已有绑定，否则原分片的映射计数无法配平。
  ceph_assert(!blob);
  blob = b;
  // 通过刚绑定的 Blob 定位分片，每个映射单独计数。
  blob->get_cache()->add_extent();
}

// 调用方交出缓冲时，将其移入对象的写中缓存。
inline void BlueStore::_buffer_cache_write(
  TransContext *txc,
  OnodeRef onode,
  uint32_t offset,
  ceph::buffer::list&& bl,
  unsigned flags) {
  // 缓存层持分片锁替换重叠区间并向事务登记，设备提交走独立路径。
  onode->bc.write(onode->c->cache,
                  txc, offset, std::move(bl), flags);
}

// 调用方还需使用原缓冲时，通过左值重载保留其内容。
inline void BlueStore::_buffer_cache_write(
  TransContext *txc,
  OnodeRef onode,
  uint32_t offset,
  ceph::buffer::list& bl,
  unsigned flags) {
  // 按对象逻辑偏移登记写入，免缓存标志决定写完后是否丢弃该段。
  onode->bc.write(onode->c->cache,
                  txc, offset, bl, flags);
}

// volatile_statfs
// 把内存统计中的五项字节数写入调用方结构，保留其余统计字段。
inline void volatile_statfs::publish(store_statfs_t* buf) const
{
  // 分配量按占用空间统计，逻辑存储量按对象映射统计。
  buf->allocated = allocated();
  buf->data_stored = stored();
  // 压缩有效长度不含末尾对齐填充。
  buf->data_compressed = compressed();
  // 同时给出压缩前字节数和压缩数据实际分配的空间。
  buf->data_compressed_original = compressed_original();
  buf->data_compressed_allocated = compressed_allocated();
}

// 从外部统计恢复内部计数，按各自槽位覆盖原值。
inline volatile_statfs& volatile_statfs::operator=(const store_statfs_t& st) {
  // 分别还原分配空间和逻辑数据量，两者可因压缩等因素不同。
  values[STATFS_ALLOCATED] = st.allocated;
  values[STATFS_STORED] = st.data_stored;
  // 按含义映射压缩前、压缩后有效长度和分配量，避免混用不同口径。
  values[STATFS_COMPRESSED_ORIGINAL] = st.data_compressed_original;
  values[STATFS_COMPRESSED] = st.data_compressed;
  values[STATFS_COMPRESSED_ALLOCATED] = st.data_compressed_allocated;
  return *this;
}

inline std::ostream& operator<<(std::ostream& out, const volatile_statfs& s)
{
  return out
    << " allocated:"
    << s.values[volatile_statfs::STATFS_ALLOCATED]
    << " stored:"
    << s.values[volatile_statfs::STATFS_STORED]
    << " compressed:"
    << s.values[volatile_statfs::STATFS_COMPRESSED]
    << " compressed_orig:"
    << s.values[volatile_statfs::STATFS_COMPRESSED_ORIGINAL]
    << " compressed_alloc:"
    << s.values[volatile_statfs::STATFS_COMPRESSED_ALLOCATED];
}

namespace bluestore {
  // 构造共享记录的 KV 键，命名空间前缀由数据库调用方另传。
  static inline void get_shared_blob_key(uint64_t sbid, std::string *key)
  {
    // 编码器会追加字节，复用输出字符串时先清除旧键。
    key->clear();
    // 固定八字节大端编码使键的字节序与编号顺序一致。
    _key_encode_u64(sbid, key);
  }

  // 从共享记录键的开头解析编号，返回零表示已写入输出参数。
  static inline int get_key_shared_blob(const std::string& key, uint64_t *sbid)
  {
    const char *p = key.c_str();
    // 不足八字节直接返回负值，输出编号保持原值。
    if (key.length() < sizeof(uint64_t))
      return -1;
    // 只解码首个整数，额外尾随字节不会触发错误。
    _key_decode_u64(p, sbid);
    return 0;
  }

  // 从已识别的映射分片键中拆出对象键和分片逻辑起点。
  static inline int get_key_extent_shard(const std::string& key, std::string *onode_key, uint32_t *offset)
  {
    // 固定尾部之外还须有非空对象键，格式不符触发断言。
    ceph_assert(key.size() > sizeof(uint32_t) + 1);
    // 末字节必须是分片标记，不能将普通对象键当作分片解码。
    ceph_assert(*key.rbegin() == EXTENT_SHARD_KEY_SUFFIX);
    // 扣除四字节偏移和单字节后缀，剩余前缀完整保留为对象键。
    int okey_len = key.size() - sizeof(uint32_t) - 1;
    *onode_key = key.substr(0, okey_len);
    // 从对象键之后读取大端偏移，跳过末尾标记。
    const char *p = key.data() + okey_len;
    _key_decode_u32(p, offset);
    return 0;
  }

  // 有序遍历时按末字节快速识别分片键，调用方须保证键非空。
  static inline bool is_extent_shard_key(const std::string& key)
  {
    return *key.rbegin() == EXTENT_SHARD_KEY_SUFFIX;
  }
}
#endif
