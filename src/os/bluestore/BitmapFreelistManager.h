// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OS_BLUESTORE_BITMAPFREELISTMANAGER_H
#define CEPH_OS_BLUESTORE_BITMAPFREELISTMANAGER_H

#include "FreelistManager.h"

#include <string>
#include <mutex>

#include "common/ceph_mutex.h"
#include "include/buffer.h"
#include "kv/KeyValueDB.h"

// 以键值位图记录块的持久占用状态，挂载时可据此重建内存空闲索引。
class BitmapFreelistManager : public FreelistManager {
  // 工厂用大写 B 保存布局参数，小写 b 保存按设备偏移排序的位图。
  std::string meta_prefix, bitmap_prefix;
  // 此成员没有承接注册对象，静态注册函数另建共享指针交给数据库。
  std::shared_ptr<KeyValueDB::MergeOperator> merge_op;
  // 保护枚举器、键基址、缓冲和位号的一致推进，不参与事务合并。
  ceph::mutex lock = ceph::make_mutex("BitmapFreelistManager::lock");

  // 按完整块截断后的设备字节边界，不包括末键填充。
  uint64_t size;            ///< size of device (bytes)
  // 位图一位代表的字节数，创建时由 BlueStore 传入分配粒度。
  uint64_t bytes_per_block; ///< bytes per block (bdev_block_size)
  // 每个值包含的位数，决定每次合并的固定缓冲长度。
  uint64_t blocks_per_key;  ///< blocks (bits) per key/value pair
  // 每键覆盖的设备字节跨度，远大于位图值本身的字节数。
  uint64_t bytes_per_key;   ///< bytes per key/value pair
  // 按整键补齐后的总位数，末尾可能包含设备外的占用位。
  uint64_t blocks;          ///< size of device (blocks, size rounded up)

  // 清除块内低位，用于验证起点和长度都是整块。
  uint64_t block_mask;  ///< mask to convert byte offset to block offset
  // 清除键内偏移后得到该键覆盖区的设备起点。
  uint64_t key_mask;    ///< mask to convert offset to key offset

  // 跨键翻转时复用全一掩码，省去为每个完整中间键逐位构造。
  ceph::buffer::list all_set_bl;

  // 当前枚举会话共用的位图前缀迭代器，重置时释放。
  KeyValueDB::Iterator enumerate_p;
  // 当前键的设备字节基址，扫描尾部时也用设备大小标记结束。
  uint64_t enumerate_offset; ///< logical offset; position
  // 暂存当前键值以便跨调用继续寻找下一段空闲位。
  ceph::buffer::list enumerate_bl;   ///< current key at enumerate_offset
  // 当前值内的位下标，搜索返回负数表示本键再无目标位。
  int enumerate_bl_pos;      ///< bit position in enumerate_bl

  // 将键内位号换算成设备绝对字节位置。
  uint64_t _get_offset(uint64_t key_off, int bit) {
    return key_off + bit * bytes_per_block;
  }

  // 由块粒度与每键块数生成掩码、跨度和全一操作数。
  void _init_misc();

  // 将非空整块区间的翻转操作追加到传入事务，不在此提交。
  void _xor(
    uint64_t offset, uint64_t length,
    KeyValueDB::Transaction txn);

  // 通过上层回调读取四个布局参数，失败时由初始化路径回退到数据库。
  int _read_cfg(
    std::function<int(const std::string&, std::string*)> cfg_reader);

  // 实现接收的是旧容量，目标容量已写入成员，依两者调整尾部填充。
  int _expand(uint64_t new_size, KeyValueDB* db);

  // 先按块计数，再补齐到能容纳这些块的完整键数对应的位数。
  uint64_t size_2_block_count(uint64_t target_size) const;

  // 单独读取数据库中的容量，用于判断两套元数据是否已同步。
  int read_size_meta_from_db(KeyValueDB* kvdb, uint64_t* res);
  // 仅在可写且数据库容量较小时尝试补做扩容。
  void _sync(KeyValueDB* kvdb, bool read_only);

  // 读取旧版数据库前缀中二进制编码的布局字段。
  void _load_from_db(KeyValueDB* kvdb);

public:
  // 分别接收布局键和位图键的前缀，只有后者注册异或合并。
  BitmapFreelistManager(CephContext* cct, std::string meta_prefix,
			std::string bitmap_prefix);

  // 数据库打开前绑定合并算子，让不存在的键按全零值参与计算。
  static void setup_merge_operator(KeyValueDB *db, std::string prefix);

  // 将布局和设备外占用位写入建库事务，由创建方提交。
  int create(uint64_t size, uint64_t granularity,
	     KeyValueDB::Transaction txn) override;

  // 优先使用外部元数据，按数据库打开模式决定能否补写扩容。
  int init(KeyValueDB *kvdb, bool db_in_read_only,
    std::function<int(const std::string&, std::string*)> cfg_reader) override;

  // 关闭入口没有另行提交位图的职责。
  void shutdown() override;
  // 按只读方式核对容量，可从较大的数据库记录刷新内存参数。
  void sync(KeyValueDB* kvdb) override;

  void dump(KeyValueDB *kvdb) override;

  // 丢弃当前扫描进度，下次从首键重新开始。
  void enumerate_reset() override;
  // 返回下一段连续空闲字节范围，假值表示本轮没有更多区间。
  bool enumerate_next(KeyValueDB *kvdb, uint64_t *offset, uint64_t *length) override;

  // 正常模式下将原空闲位翻为占用，调用者负责确保原状态正确。
  void allocate(
    uint64_t offset, uint64_t length,
    KeyValueDB::Transaction txn) override;
  // 将已占用位翻回空闲，实际复用还需上层通知内存分配器。
  void release(
    uint64_t offset, uint64_t length,
    KeyValueDB::Transaction txn) override;

  // 取得可用地址上界，包含已被预留的设备范围。
  inline uint64_t get_size() const override {
    return size;
  }
  // 仅计算设备内完整块数，不能直接返回补齐后的位数。
  inline uint64_t get_alloc_units() const override {
    return size / bytes_per_block;
  }
  // 暴露每位字节数，供上层核对最小分配单位。
  inline uint64_t get_alloc_size() const override {
    return bytes_per_block;
  }
  // 追加供外部保存的文本元数据，目标为零表示沿用现有容量。
  void get_meta(uint64_t target_size,
    std::vector<std::pair<std::string, std::string>>*) const override;

  // 启用持久位图时要求一次最小分配能覆盖整数个位图块。
  bool validate(uint64_t min_alloc_size) const override;
  // 按新字节容量扩展持久位图，内存分配器另行扩展。
  int expand(uint64_t new_size, KeyValueDB* db) override;
};

#endif
