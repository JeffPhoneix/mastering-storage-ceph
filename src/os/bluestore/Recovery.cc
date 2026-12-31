// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 The Ceph Foundation
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <random>
#include <memory>
#include <unistd.h>
#include <stdlib.h>
#include <algorithm>

#include <boost/endian/conversion.hpp>
#include <boost/random/mersenne_twister.hpp>
#include <boost/random/uniform_real.hpp>

#include "common/dout.h"
#include "include/ceph_assert.h"
#include "BlueStore.h"
#include "BlueStore_objects.h"
#include "BlueStore_inlines.h"
#include "bluestore_common.h"
#include "simple_bitmap.h"
#include "include/intarith.h"
#include "common/debug.h"
#include "Allocator.h"
#include "FreelistManager.h"
#include "BlueFS.h"
#include "BlueRocksEnv.h"

using std::byte;
using std::make_unique;
using std::map;
using std::ostream;
using std::ostringstream;
using std::string;
using std::stringstream;
using std::unique_ptr;

using namespace bluestore;

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore

//================================================================================================================
// BlueStore is committing all allocation information (alloc/release) into RocksDB before the client Write is performed.
// This cause a delay in write path and add significant load to the CPU/Memory/Disk.
// The reason for the RocksDB updates is that it allows Ceph to survive any failure without losing the allocation state.
//
// We changed the code skiping RocksDB updates on allocation time and instead performing a full desatge of the allocator object
// with all the OSD allocation state in a single step during umount().
// This change leads to a 25% increase in IOPS and reduced latency in small random-write workload, but exposes the system
// to losing allocation info in failure cases where we don't call umount.
// We add code to perform a full allocation-map rebuild from information stored inside the ONode which is used in failure cases.
// When we perform a graceful shutdown there is no need for recovery and we simply read the allocation-map from a flat file
// where we store the allocation-map during umount().
//================================================================================================================

#undef dout_prefix
#define dout_prefix *_dout << "bluestore::NCB::" << __func__ << "::"

// 空闲段镜像放在 BlueFS 专用目录中，独立于 RocksDB 的对象键。
static const std::string allocator_dir    = "ALLOCATOR_NCB_DIR";
// 启动读取和关闭重写使用同一文件名，零长度表示旧镜像已失效。
static const std::string allocator_file   = "ALLOCATOR_NCB_FILE";
// 写入时把同一格式版本放入首尾，恢复时检查两者是否一致。
static uint32_t    s_format_version = 0x01; // support future changes to allocator-map file
// 读过有效文件头后取其序号加一，供下次写回使用。
static uint32_t    s_serial         = 0x01;

// 48 Bytes header for on-disk alloator image
// 首尾各有一份固定签名，内容完整性另由分段校验码检查。
const uint64_t ALLOCATOR_IMAGE_VALID_SIGNATURE = 0x1FACE0FF;
// 文件头标识本次写回，恢复时还需与文件尾交叉核对。
struct allocator_image_header {
  // 编码布局版本在文件尾重复记录。
  uint32_t format_version;	// 0x00
  // 固定签名用于识别分配器镜像。
  uint32_t valid_signature;	// 0x04
  // 同一次写回的首尾共用一个时间戳。
  utime_t  timestamp;		// 0x08
  // 镜像序号用于识别首尾来自不同轮次的情况。
  uint32_t serial;		// 0x10
  // 七个保留字也参与编码，读取时要求全零。
  uint32_t pad[0x7];		// 0x14

  // 先清空解码目标，未填充的签名无法通过验证。
  allocator_image_header() {
    memset((char*)this, 0, sizeof(allocator_image_header));
  }

  // create header in CEPH format
  // 用本次写回的身份信息构造文件头。
  allocator_image_header(utime_t timestamp, uint32_t format_version, uint32_t serial) {
    this->format_version  = format_version;
    this->timestamp       = timestamp;
    this->valid_signature = ALLOCATOR_IMAGE_VALID_SIGNATURE;
    this->serial          = serial;
    // 显式清零预留空间，使写出的字节符合读取端约束。
    memset(this->pad, 0, sizeof(this->pad));
  }

  friend std::ostream& operator<<(std::ostream& out, const allocator_image_header& header) {
    out << "format_version  = " << header.format_version << std::endl;
    out << "valid_signature = " << header.valid_signature << "/" << ALLOCATOR_IMAGE_VALID_SIGNATURE << std::endl;
    out << "timestamp       = " << header.timestamp << std::endl;
    out << "serial          = " << header.serial << std::endl;
    for (unsigned i = 0; i < sizeof(header.pad)/sizeof(uint32_t); i++) {
      if (header.pad[i]) {
	out << "header.pad[" << i << "] = " << header.pad[i] << std::endl;
      }
    }
    return out;
  }

  // 按固定顺序编码时间的秒和纳秒以及所有保留字，避免依赖结构体内存布局。
  DENC(allocator_image_header, v, p) {
    denc(v.format_version, p);
    denc(v.valid_signature, p);
    denc(v.timestamp.tv.tv_sec, p);
    denc(v.timestamp.tv.tv_nsec, p);
    denc(v.serial, p);
    for (auto& pad: v.pad) {
      denc(pad, p);
    }
  }


  // 先筛查文件头的签名和保留字，版本仅在后续首尾比对时使用。
  int verify(CephContext* cct, const std::string &path) {
    // 签名不匹配直接拒绝，不能把后续字节解释为空闲段。
    if (valid_signature == ALLOCATOR_IMAGE_VALID_SIGNATURE) {
      // 任一保留字非零都使整个镜像失效。
      for (unsigned i = 0; i < (sizeof(pad) / sizeof(uint32_t)); i++) {
	if (this->pad[i]) {
	  derr << "Illegal Header - pad[" << i << "]="<< pad[i] << dendl;
	  return -1;
	}
      }
      return 0;
    }
    else {
      derr << "Illegal Header - signature="<< valid_signature << "(" << ALLOCATOR_IMAGE_VALID_SIGNATURE << ")" << dendl;
      return -1;
    }
  }
};
WRITE_CLASS_DENC(allocator_image_header)

// 56 Bytes trailer for on-disk alloator image
// 文件尾重复头部信息并记录空闲段总量，用来发现截断或混入旧尾部。
struct allocator_image_trailer {
  // 尾部起始的偏移和长度必须同时为零。
  extent_t null_extent;         // 0x00

  // 与头部比对的编码版本。
  uint32_t format_version;	// 0x10
  // 独立检查尾部签名，防止误把普通数据当作尾部。
  uint32_t valid_signature;	// 0x14

  // 与头部时间戳逐项核对本轮写回身份。
  utime_t  timestamp;		// 0x18

  // 对应文件头的镜像序号。
  uint32_t serial;		// 0x20
  // 保留字非零时拒绝恢复。
  uint32_t pad;		// 0x24
  // 正文中空闲段的条数，不含每批附带的校验码。
  uint64_t entries_count;	// 0x28
  // 空闲段长度的字节总和，与镜像文件大小不同。
  uint64_t allocation_size;	// 0x30

  // trailer is created in CEPH format
  // 写完正文后用实际遍历到的段数和长度构造尾部。
  allocator_image_trailer(utime_t timestamp, uint32_t format_version, uint32_t serial, uint64_t entries_count, uint64_t allocation_size) {
    // 零段只出现在尾部，正文禁止零长度记录。
    memset((char*)&(this->null_extent), 0, sizeof(this->null_extent));
    this->format_version  = format_version;
    this->valid_signature = ALLOCATOR_IMAGE_VALID_SIGNATURE;
    this->timestamp       = timestamp;
    this->serial          = serial;
    this->pad             = 0;
    this->entries_count   = entries_count;
    this->allocation_size = allocation_size;
  }

  // 为按字段解码准备全零的尾部对象。
  allocator_image_trailer() {
    memset((char*)this, 0, sizeof(allocator_image_trailer));
  }

  friend std::ostream& operator<<(std::ostream& out, const allocator_image_trailer& trailer) {
    if (trailer.null_extent.offset || trailer.null_extent.length) {
      out << "trailer.null_extent.offset = " << trailer.null_extent.offset << std::endl;
      out << "trailer.null_extent.length = " << trailer.null_extent.length << std::endl;
    }
    out << "format_version  = " << trailer.format_version << std::endl;
    out << "valid_signature = " << trailer.valid_signature << "/" << ALLOCATOR_IMAGE_VALID_SIGNATURE << std::endl;
    out << "timestamp       = " << trailer.timestamp << std::endl;
    out << "serial          = " << trailer.serial << std::endl;
    if (trailer.pad) {
      out << "trailer.pad= " << trailer.pad << std::endl;
    }
    out << "entries_count   = " << trailer.entries_count   << std::endl;
    out << "allocation_size = " << trailer.allocation_size << std::endl;
    return out;
  }

  // 用头部和读取正文时独立累计的结果核验尾部，任一不符都返回失败。
  int verify(CephContext* cct, const std::string &path, const allocator_image_header *p_header, uint64_t entries_count, uint64_t allocation_size) {
    // 只有签名正确才继续解释尾部各字段。
    if (valid_signature == ALLOCATOR_IMAGE_VALID_SIGNATURE) {

      // trailer must starts with null extents (both fields set to zero) [no need to convert formats for zero)
      // 非零起始段说明当前位置不符合尾部布局。
      if (null_extent.offset || null_extent.length) {
	derr << "illegal trailer - null_extent = [" << null_extent.offset << "," << null_extent.length << "]"<< dendl;
	return -1;
      }

      // 排除首尾来自不同序号的镜像。
      if (serial != p_header->serial) {
	derr << "Illegal trailer: header->serial(" << p_header->serial << ") != trailer->serial(" << serial << ")" << dendl;
	return -1;
      }

      // 先后两端声明的编码格式必须相同。
      if (format_version != p_header->format_version) {
	derr << "Illegal trailer: header->format_version(" << p_header->format_version
	     << ") != trailer->format_version(" << format_version << ")" << dendl;
	return -1;
      }

      // 即使序号重用，也要求写入时间吻合。
      if (timestamp != p_header->timestamp) {
	derr << "Illegal trailer: header->timestamp(" << p_header->timestamp
	     << ") != trailer->timestamp(" << timestamp << ")" << dendl;
	return -1;
      }

      // 对照读出的记录数，检查正文是否缺段或多段。
      if (this->entries_count != entries_count) {
	derr << "Illegal trailer: entries_count(" << entries_count << ") != trailer->entries_count("
	     << this->entries_count << ")" << dendl;
	return -1;
      }

      // 段数相同仍须核对空闲字节总数。
      if (this->allocation_size != allocation_size) {
	derr << "Illegal trailer: allocation_size(" << allocation_size << ") != trailer->allocation_size("
	     << this->allocation_size << ")" << dendl;
	return -1;
      }

      // 当前格式不接受保留字携带额外数据。
      if (pad) {
	derr << "Illegal Trailer - pad="<< pad << dendl;
	return -1;
      }

      // if arrived here -> trailer is valid !!
      return 0;
    } else {
      derr << "Illegal Trailer - signature="<< valid_signature << "(" << ALLOCATOR_IMAGE_VALID_SIGNATURE << ")" << dendl;
      return -1;
    }
  }

  // 按磁盘顺序编码零段、镜像身份和统计量，校验码由外层另行追加。
  DENC(allocator_image_trailer, v, p) {
    denc(v.null_extent.offset, p);
    denc(v.null_extent.length, p);
    denc(v.format_version, p);
    denc(v.valid_signature, p);
    denc(v.timestamp.tv.tv_sec, p);
    denc(v.timestamp.tv.tv_nsec, p);
    denc(v.serial, p);
    denc(v.pad, p);
    denc(v.entries_count, p);
    denc(v.allocation_size, p);
  }
};
WRITE_CLASS_DENC(allocator_image_trailer)


//-------------------------------------------------------------------------------------
// invalidate old allocation file if exists so will go directly to recovery after failure
// we can safely ignore non-existing file
// 可写启动后让旧空闲表失效，以免异常退出后重复分配本轮已用的块。
int BlueStore::invalidate_allocation_file_on_bluefs()
{
  // mark that allocation-file was invalidated and we should destage a new copy whne closing db
  // 先登记关闭时需要重写，即使首次启动没有旧文件也要生成镜像。
  need_to_destage_allocation_file = true;
  dout(10) << __func__ << " need_to_destage_allocation_file was set" << dendl;

  BlueFS::FileWriter *p_handle = nullptr;
  // 目录不存在时没有可被误用的旧镜像。
  if (!bluefs->dir_exists(allocator_dir)) {
    dout(5) << "allocator_dir(" << allocator_dir << ") doesn't exist" << dendl;
    // nothing to do -> return
    return 0;
  }

  // 只查询文件是否存在，不要求返回大小和修改时间。
  int ret = bluefs->stat(allocator_dir, allocator_file, nullptr, nullptr);
  // 这里把所有非零查询结果都当作无文件处理。
  if (ret != 0) {
    dout(5) << __func__ << " allocator_file(" << allocator_file << ") doesn't exist" << dendl;
    // nothing to do -> return
    return 0;
  }


  // 以原位覆盖模式打开已有文件，交给显式截断步骤作废。
  ret = bluefs->open_for_write(allocator_dir, allocator_file, &p_handle, true);
  // 打开失败时旧内容可能仍有效，向启动路径报告失败。
  if (ret != 0) {
    derr << __func__ << "::NCB:: Failed open_for_write with error-code "
         << ret << dendl;
    return -1;
  }

  dout(5) << "invalidate using bluefs->truncate(p_handle, 0)" << dendl;
  // 截到零字节，让下次恢复在解析头部前就转入对象扫描。
  ret = bluefs->truncate(p_handle, 0);
  // 截断失败仍须关闭已经取得的写句柄。
  if (ret != 0) {
    derr << __func__ << "::NCB:: Failed truncaste with error-code "
         << ret << dendl;
    bluefs->close_writer(p_handle);
    return -1;
  }

  // 请求同步截断产生的元数据，此处没有检查同步返回值。
  bluefs->fsync(p_handle);
  // 释放写句柄，保留目录项供后续重写。
  bluefs->close_writer(p_handle);

  return 0;
}

//-----------------------------------------------------------------------------------
// 先收集源分配器的空闲字节区间，再逐段初始化目标分配器。
int BlueStore::copy_allocator(Allocator* src_alloc, Allocator* dest_alloc, uint64_t* p_num_entries)
{
  // 第一遍只估算数组容量，避免在源分配器遍历回调里修改目标。
  *p_num_entries = 0;
  auto count_entries = [&](uint64_t extent_offset, uint64_t extent_length) {
    (*p_num_entries)++;
  };
  // 遍历的是可分配区间，条数取决于碎片程度。
  src_alloc->foreach(count_entries);

  dout(5) << "count num_entries=" << *p_num_entries << dendl;

  // add 16K extra entries in case new allocation happened
  // 两次遍历间空闲段可能增多，额外预留的是条目数。
  (*p_num_entries) += 16*1024;
  unique_ptr<extent_t[]> arr;
  try {
    // 按预估上限一次分配暂存数组，退出作用域时自动释放。
    arr = make_unique<extent_t[]>(*p_num_entries);
  // 内存不足在填充目标前返回失败。
  } catch (std::bad_alloc&) {
    derr << "****Failed dynamic allocation, num_entries=" << *p_num_entries << dendl;
    return -1;
  }

  uint64_t idx         = 0;
  // 第二遍记录偏移和长度，索引同时统计实际非空段数。
  auto copy_entries = [&](uint64_t extent_offset, uint64_t extent_length) {
    // 零长度只记错误，不进入目标空闲表。
    if (extent_length > 0) {
      // 超出容量后继续计数但停止写数组，避免越界。
      if (idx < *p_num_entries) {
	arr[idx] = {extent_offset, extent_length};
      }
      idx++;
    }
    else {
      derr << "zero length extent!!! offset=" << extent_offset << ", index=" << idx << dendl;
    }
  };
  // 完成源遍历后才有本次应复制的实际条数。
  src_alloc->foreach(copy_entries);

  dout(5) << "copy num_entries=" << idx << dendl;
  // 超出预留量会触发断言，不能把截短的数组当作完整快照。
  if (idx > *p_num_entries) {
    derr << "****spillover, num_entries=" << *p_num_entries << ", spillover=" << (idx - *p_num_entries) << dendl;
    ceph_assert(idx <= *p_num_entries);
  }

  // 输出实际复制条数，去掉预留容量。
  *p_num_entries = idx;

  // 按暂存顺序将每个字节区间登记为空闲。
  for (idx = 0; idx < *p_num_entries; idx++) {
    const extent_t *p_extent = &arr[idx];
    // 目标自行维护空闲区间结构，不要求与源分配器类型一致。
    dest_alloc->init_add_free(p_extent->offset, p_extent->length);
  }

  return 0;
}

//-----------------------------------------------------------------------------------
// 将本批空闲段及累计校验码追加到 BlueFS 写缓冲区。
static uint32_t flush_extent_buffer_with_crc(BlueFS::FileWriter *p_handle, const char* buffer, const char *p_curr, uint32_t crc)
{
  // 末批可能未满，只取游标之前已编码的字节。
  std::ptrdiff_t length = p_curr - buffer;
  // 追加数据只交给写句柄，最终同步由写回流程负责。
  p_handle->append(buffer, length);

  // 延续上一批校验值，校验范围不包含各批间的校验码字段。
  crc = ceph_crc32c(crc, (const uint8_t*)buffer, length);
  // 磁盘上的校验码统一为小端，返回给下一批的种子仍用主机字节序。
  uint32_t encoded_crc = boost::endian::native_to_little(crc);
  p_handle->append((byte*)&encoded_crc, sizeof(encoded_crc));

  return crc;
}

// 每批最多四千零九十六个偏移和长度对，校验码另占四字节。
const unsigned MAX_EXTENTS_IN_BUFFER = 4 * 1024; // 4K extents = 64KB of data
// write the allocator to a flat bluefs file - 4K extents at a time
//-----------------------------------------------------------------------------------
// 正常关闭时把可恢复的空闲区间快照直接写入 BlueFS。
int BlueStore::store_allocator(Allocator* src_allocator)
{
  // when storing allocations to file we must be sure there is no background compactions
  // the easiest way to achieve it is to make sure db is closed
  // RocksDB 必须已关闭，防止后台压实在取快照时改变共享设备的分配状态。
  ceph_assert(db == nullptr);
  utime_t  start_time = ceph_clock_now();
  int ret = 0;

  // create dir if doesn't exist already
  // 首次写回需要先在 BlueFS 建立目录。
  if (!bluefs->dir_exists(allocator_dir) ) {
    ret = bluefs->mkdir(allocator_dir);
    // 建目录失败时没有可写目标，保留待写回标记。
    if (ret != 0) {
      derr << "Failed mkdir with error-code " << ret << dendl;
      return -1;
    }
  }
  // 在取得空闲快照前先请求压实 BlueFS 自身的日志。
  bluefs->compact_log();
  // reuse previous file-allocation if exists
  // 查询旧文件以选择原位覆盖或新建。
  ret = bluefs->stat(allocator_dir, allocator_file, nullptr, nullptr);
  bool overwrite_file = (ret == 0);
  BlueFS::FileWriter *p_handle = nullptr;
  // 存在时允许沿用已有物理段，最终长度由写完后的截断确定。
  ret = bluefs->open_for_write(allocator_dir, allocator_file, &p_handle, overwrite_file);
  // 无法取得写句柄时直接报告镜像写回失败。
  if (ret != 0) {
    derr <<  __func__ << "Failed open_for_write with error-code " << ret << dendl;
    return -1;
  }

  // 逻辑文件长度与设备上已分配的字节数可因对齐而不同。
  uint64_t file_size = p_handle->file->fnode.size;
  uint64_t allocated = p_handle->file->fnode.get_allocated();
  dout(10) << "file_size=" << file_size << ", allocated=" << allocated << dendl;

  // 先同步 BlueFS 元数据，再取共享分配器的副本。
  bluefs->sync_metadata(false);
  // 在副本中把共享设备上的 BlueFS 段加回空闲表，重挂载时由 BlueFS 自行扣除。
  unique_ptr<Allocator> allocator(clone_allocator_without_bluefs(src_allocator));
  // 无法建立副本时关闭写句柄，不能直接持实时分配器继续写。
  if (!allocator) {
    bluefs->close_writer(p_handle);
    return -1;
  }
  // remove allocations that are used by bdev label copies
  // 多标签设备在副本中还要加回非首位置的有效标签区，启动时另行预留。
  if (bdev_label_multi == true) {
    _main_bdev_label_remove(allocator.get());
  }

  // store all extents (except for the bluefs extents we removed) in a single flat file
  // 一次取时供首尾复用，防止旧尾部与新头部拼接通过验证。
  utime_t                 timestamp = ceph_clock_now();
  uint32_t                crc       = -1;
  {
    // 头部单独编码并校验，正文校验链从下一段重新开始。
    allocator_image_header  header(timestamp, s_format_version, s_serial);
    bufferlist              header_bl;
    encode(header, header_bl);
    // 先计算已编码头部的校验值，再附在头部之后。
    crc = header_bl.crc32c(crc);
    encode(crc, header_bl);
    // 按头部、正文、尾部的顺序追加到同一写句柄。
    p_handle->append(header_bl);
  }

  // 正文第一批用全一初值，之后各批沿用上一批的结果。
  crc = -1;					 // reset crc
  extent_t        buffer[MAX_EXTENTS_IN_BUFFER]; // 64KB
  // 写游标指向下一个空槽，尾后指针用于判断是否满批。
  extent_t       *p_curr          = buffer;
  const extent_t *p_end           = buffer + MAX_EXTENTS_IN_BUFFER;
  // 分别累计条数与空闲字节数，写入尾部供恢复核对。
  uint64_t        extent_count    = 0;
  uint64_t        allocation_size = 0;
  // 每次回调接收一个空闲字节区间。
  auto iterated_allocation = [&](uint64_t extent_offset, uint64_t extent_length) {
    // 零长度无法作为正文记录，留下失败标记供遍历结束后统一处理。
    if (extent_length == 0) {
      derr <<  __func__ << "" << extent_count << "::[" << extent_offset << "," << extent_length << "]" << dendl;
      ret = -1;
      return;
    }
    // 在计算校验码前将两个字段都转成小端磁盘表示。
    p_curr->offset = boost::endian::native_to_little(extent_offset);
    p_curr->length = boost::endian::native_to_little(extent_length);
    // 用主机序的长度累加，避免把编码后的数值用于统计。
    extent_count++;
    allocation_size += extent_length;
    p_curr++;

    // 满批后追加正文和校验码，复用缓冲区但保留累计校验值。
    if (p_curr == p_end) {
      crc = flush_extent_buffer_with_crc(p_handle, (const char*)buffer, (const char*)p_curr, crc);
      p_curr = buffer; // recycle the buffer
    }
  };
  // 枚举副本的空闲区间，写镜像自身引发的分配不会改变遍历集合。
  allocator->foreach(iterated_allocation);
  // if got null extent -> fail the operation
  // 回调返回只结束当前条目，遍历完成后统一拒绝含非法段的镜像。
  if (ret != 0) {
    derr << "Illegal extent, fail store operation" << dendl;
    derr << "invalidate using bluefs->truncate(p_handle, 0)" << dendl;
    // 尝试清空已经写出的部分并关闭句柄，返回失败且不清除待写回标记。
    bluefs->truncate(p_handle, 0);
    bluefs->close_writer(p_handle);
    return -1;
  }

  // if we got any leftovers -> add crc and append to file
  // 恰好满批时不再附加空批校验码。
  if (p_curr > buffer) {
    crc = flush_extent_buffer_with_crc(p_handle, (const char*)buffer, (const char*)p_curr, crc);
  }

  {
    // 用实写条数和空闲字节数封尾，复用头部的时间、版本和序号。
    allocator_image_trailer trailer(timestamp, s_format_version, s_serial, extent_count, allocation_size);
    bufferlist trailer_bl;
    encode(trailer, trailer_bl);
    // 尾部校验独立起算，不延续正文最后一批的校验值。
    uint32_t crc = -1;
    crc = trailer_bl.crc32c(crc);
    encode(crc, trailer_bl);
    p_handle->append(trailer_bl);
  }

  // 先让 BlueFS 刷出缓冲数据并同步设备，再按写入位置确定新文件长度。
  bluefs->fsync(p_handle);
  // 原位覆盖可能留下更长的旧文件，截去尾部才能按文件大小定位新尾部。
  bluefs->truncate(p_handle, p_handle->get_pos());
  // 再同步截断结果，这三次操作的返回值均未参与本函数的成功判断。
  bluefs->fsync(p_handle);

  utime_t duration = ceph_clock_now() - start_time;
  dout(5) <<"WRITE-extent_count=" << extent_count << ", allocation_size=" << allocation_size << ", serial=" << s_serial << dendl;
  dout(5) <<"p_handle->pos=" << p_handle->get_pos() << " WRITE-duration=" << duration << " seconds" << dendl;

  // 关闭写句柄后撤销本轮待写回标记。
  bluefs->close_writer(p_handle);
  need_to_destage_allocation_file = false;
  return 0;
}

//-----------------------------------------------------------------------------------
// 用设备容量和最小分配粒度建立恢复专用的临时位图分配器。
Allocator* BlueStore::create_bitmap_allocator(uint64_t bdev_size) {
  // create allocator
  uint64_t alloc_size = min_alloc_size;
  // 两个大小参数均以字节计，位图初始的空闲区间由后续导入填充。
  Allocator* alloc = Allocator::create(cct, "bitmap", bdev_size, alloc_size,
				       "recovery");
  if (alloc) {
    return alloc;
  } else {
    derr << "Failed Allocator Creation" << dendl;
    // 创建失败以空指针告知调用方。
    return nullptr;
  }
}

//-----------------------------------------------------------------------------------
// 实际编码一份头部连同校验码，取得读取时应请求的字节数。
size_t calc_allocator_image_header_size()
{
  utime_t                 timestamp = ceph_clock_now();
  allocator_image_header  header(timestamp, s_format_version, s_serial);
  bufferlist              header_bl;
  // 与写回路径保持相同的字段编码和校验码宽度。
  encode(header, header_bl);
  uint32_t crc = -1;
  crc = header_bl.crc32c(crc);
  encode(crc, header_bl);

  return header_bl.length();
}

//-----------------------------------------------------------------------------------
// 按写入格式测量尾部及其校验码，供正文长度计算使用。
int calc_allocator_image_trailer_size()
{
  utime_t                 timestamp       = ceph_clock_now();
  // 两个统计字段都是定宽值，占位数字不会改变编码长度。
  uint64_t                extent_count    = -1;
  uint64_t                allocation_size = -1;
  uint32_t                crc             = -1;
  bufferlist              trailer_bl;
  allocator_image_trailer trailer(timestamp, s_format_version, s_serial, extent_count, allocation_size);

  encode(trailer, trailer_bl);
  crc = trailer_bl.crc32c(crc);
  // 校验码也属于读取端一次取回的尾部。
  encode(crc, trailer_bl);
  return trailer_bl.length();
}

//-----------------------------------------------------------------------------------
// 分批读入临时分配器，首尾与正文全部通过检查后才交出统计量。
int BlueStore::__restore_allocator(Allocator* allocator, uint64_t *num, uint64_t *bytes)
{
  if (cct->_conf->bluestore_debug_inject_allocation_from_file_failure > 0) {
     boost::mt11213b rng(time(NULL));
    boost::uniform_real<> ur(0, 1);
    if (ur(rng) < cct->_conf->bluestore_debug_inject_allocation_from_file_failure) {
      derr << __func__ << " failure injected." << dendl;
      return -1;
    }
  }
  utime_t start_time = ceph_clock_now();
  BlueFS::FileReader *p_temp_handle = nullptr;
  // 直接打开 BlueFS 镜像，缺失或无法打开时交由上层选择全量恢复。
  int ret = bluefs->open_for_read(allocator_dir, allocator_file, &p_temp_handle, false);
  if (ret != 0) {
    dout(1) << "Failed open_for_read with error-code " << ret << dendl;
    return -1;
  }
  // 接管读句柄，后续任何校验失败返回时都会释放。
  unique_ptr<BlueFS::FileReader> p_handle(p_temp_handle);
  // 累加空闲字节数，文件本身的长度另从文件节点获取。
  uint64_t read_alloc_size = 0;
  uint64_t file_size = p_handle->file->fnode.size;
  dout(5) << "file_size=" << file_size << ",sizeof(extent_t)=" << sizeof(extent_t) << dendl;

  // make sure we were able to store a valid copy
  // 零长度是启动时主动失效的结果之一，不能把它解释成设备已满。
  if (file_size == 0) {
    dout(1) << "No Valid allocation info on disk (empty file)" << dendl;
    return -1;
  }

  // first read the header
  // 文件内的字节游标从头部开始，与各空闲段的设备偏移分开。
  size_t                 offset = 0;
  allocator_image_header header;
  // 读取长度包含紧随头部的校验码。
  int                    header_size = calc_allocator_image_header_size();
  {
    bufferlist header_bl,temp_bl;
    // 一次请求完整头部，短读和读取错误都使快速恢复失败。
    int        read_bytes = bluefs->read(p_handle.get(), offset, header_size, &temp_bl, nullptr);
    if (read_bytes != header_size) {
      derr << "Failed bluefs->read() for header::read_bytes=" << read_bytes << ", req_bytes=" << header_size << dendl;
      return -1;
    }

    // 文件游标跨过整个头部及校验码，下一次从正文开始读。
    offset += read_bytes;

    // 接管读取缓冲区并用独立迭代器定位校验字段。
    header_bl.claim_append(temp_bl);
    auto p = header_bl.cbegin();
    decode(header, p);
    // 签名或保留字不符时停止，不导入任何空闲段。
    if (header.verify(cct, path) != 0 ) {
      derr << "header = \n" << header << dendl;
      return -1;
    }

    uint32_t crc_calc = -1, crc;
    // 只校验已解码字段的原始字节，排除存放校验值本身的四字节。
    crc_calc = header_bl.cbegin().crc32c(p.get_off(), crc_calc); //crc from begin to current pos
    decode(crc, p);
    // 头部校验失败时不能采信其序号。
    if (crc != crc_calc) {
      derr << "crc mismatch!!! crc=" << crc << ", crc_calc=" << crc_calc << dendl;
      derr << "header = \n" << header << dendl;
      return -1;
    }

    // increment version for next store
    // 此时就更新下一次写回的序号，正文或尾部失败不会撤销该更新。
    s_serial = header.serial + 1;
  }

  // then read the payload (extents list) using a recycled buffer
  extent_t        buffer[MAX_EXTENTS_IN_BUFFER]; // 64KB
  // 正文校验链重新从全一开始。
  uint32_t        crc                = -1;
  int             trailer_size       = calc_allocator_image_trailer_size();
  uint64_t        extent_count       = 0;
  // 先扣除含校验码的首尾和最后一批校验码，中间各批校验码随读取扣除。
  uint64_t        extents_bytes_left = file_size - (header_size + trailer_size + sizeof(crc));
  // 逐批读取直到正文预算耗尽，最后一批可小于整个缓冲区。
  while (extents_bytes_left) {
    int req_bytes  = std::min(extents_bytes_left, static_cast<uint64_t>(sizeof(buffer)));
    // 直接读入复用数组，保留小端原始字节供稍后的校验。
    int read_bytes = bluefs->read(p_handle.get(), offset, req_bytes, nullptr, (char*)buffer);
    // 短读时不能依靠缓冲区中上一轮的残余内容补足。
    if (read_bytes != req_bytes) {
      derr << "Failed bluefs->read()::read_bytes=" << read_bytes << ", req_bytes=" << req_bytes << dendl;
      return -1;
    }

    // 文件游标与剩余预算同步推进，暂未跨过本批校验码。
    offset             += read_bytes;
    extents_bytes_left -= read_bytes;

    // 按完整的偏移和长度对遍历本批记录。
    const unsigned  num_extent_in_buffer = read_bytes/sizeof(extent_t);
    const extent_t *p_end                = buffer + num_extent_in_buffer;
    for (const extent_t *p_ext = buffer; p_ext < p_end; p_ext++) {
      // 局部偏移指向设备字节地址，转换后的数值不会改写原始缓冲区。
      uint64_t offset = boost::endian::little_to_native(p_ext->offset);
      uint64_t length = boost::endian::little_to_native(p_ext->length);
      // 按记录长度累加空闲字节，稍后与尾部核对。
      read_alloc_size += length;

      // 这里只允许非空段，零段属于文件尾。
      if (length > 0) {
	// 批次校验前就导入临时分配器，失败时由外层丢弃整份临时状态。
	allocator->init_add_free(offset, length);
	extent_count ++;
      } else {
	derr << "extent with zero length at idx=" << extent_count << dendl;
	return -1;
      }
    }

    // 以上一批已核验的值为种子，覆盖本次读取的全部原始字节。
    uint32_t calc_crc = ceph_crc32c(crc, (const uint8_t*)buffer, read_bytes);
    // 紧接正文另读四字节，校验字段本身不进入下一批的校验范围。
    read_bytes        = bluefs->read(p_handle.get(), offset, sizeof(crc), nullptr, (char*)&crc);
    if (read_bytes == sizeof(crc) ) {
      // 转回主机字节序后既用于本批比对，也作为下一批种子。
      crc     = boost::endian::little_to_native(crc);
      // 即使已经登记了本批区间，校验不符也要拒绝整份镜像。
      if (crc != calc_crc) {
	derr << "data crc mismatch!!! crc=" << crc << ", calc_crc=" << calc_crc << dendl;
	derr << "extents_bytes_left=" << extents_bytes_left << ", offset=" << offset << ", extent_count=" << extent_count << dendl;
	return -1;
      }

      // 文件位置始终跳过校验码，剩余预算只需再扣中间批次的校验码。
      offset += read_bytes;
      if (extents_bytes_left) {
	extents_bytes_left -= read_bytes;
      }
    } else {
      // 校验码没有读全也视为镜像不可用。
      derr << "Failed bluefs->read() for crc::read_bytes=" << read_bytes << ", req_bytes=" << sizeof(crc) << dendl;
      return -1;
    }

  }

  // finally, read the trailer and verify it is in good shape and that we got all the extents
  {
    bufferlist trailer_bl,temp_bl;
    // 正文结束位置应恰好指向完整尾部及其校验码。
    int        read_bytes = bluefs->read(p_handle.get(), offset, trailer_size, &temp_bl, nullptr);
    // 尾部短读无法证明本次写回完整，放弃临时结果。
    if (read_bytes != trailer_size) {
      derr << "Failed bluefs->read() for trailer::read_bytes=" << read_bytes << ", req_bytes=" << trailer_size << dendl;
      return -1;
    }
    offset += read_bytes;

    trailer_bl.claim_append(temp_bl);
    uint32_t crc_calc = -1;
    uint32_t crc;
    allocator_image_trailer trailer;
    auto p = trailer_bl.cbegin();
    // 解码后迭代器停在尾部校验字段之前。
    decode(trailer, p);
    // 同时核对镜像身份和实际导入量，不能只依赖逐批校验。
    if (trailer.verify(cct, path, &header, extent_count, read_alloc_size) != 0 ) {
      derr << "trailer=\n" << trailer << dendl;
      return -1;
    }

    // 用独立初值对尾部字段计算校验码。
    crc_calc = trailer_bl.cbegin().crc32c(p.get_off(), crc_calc); //crc from begin to current pos
    decode(crc, p);
    // 最后一道校验失败时也不输出条数或字节数。
    if (crc != crc_calc) {
      derr << "trailer crc mismatch!::crc=" << crc << ", crc_calc=" << crc_calc << dendl;
      derr << "trailer=\n" << trailer << dendl;
      return -1;
    }
  }

  utime_t duration = ceph_clock_now() - start_time;
  dout(5) << "READ--extent_count=" << extent_count << ", read_alloc_size=  "
	    << read_alloc_size << ", file_size=" << file_size << dendl;
  dout(5) << "READ duration=" << duration << " seconds, s_serial=" << header.serial << dendl;
  // 输出镜像中的空闲记录数和空闲字节数，临时分配器可能已合并相邻段。
  *num   = extent_count;
  *bytes = read_alloc_size;
  return 0;
}

//-----------------------------------------------------------------------------------
// 用临时分配器隔离尚未验证的区间，避免失败后污染对象扫描的起点。
int BlueStore::restore_allocator(Allocator* dest_allocator, uint64_t *num, uint64_t *bytes)
{
  utime_t    start = ceph_clock_now();
  // 临时位图覆盖当前主设备，生命周期由本次恢复调用管理。
  auto temp_allocator = unique_ptr<Allocator>(create_bitmap_allocator(bdev->get_size()));
  // 此处直接使用创建结果，未另行检查空指针。
  int ret = __restore_allocator(temp_allocator.get(), num, bytes);
  // 读取或校验失败就销毁临时状态，调用方可从对象元数据重建。
  if (ret != 0) {
    return ret;
  }

  uint64_t num_entries = 0;
  dout(5) << " calling copy_allocator(bitmap_allocator -> shared_alloc.a)" << dendl;
  // 验证通过后才复制空闲段，此处未接收复制阶段的错误码。
  copy_allocator(temp_allocator.get(), dest_allocator, &num_entries);
  utime_t duration = ceph_clock_now() - start;
  dout(5) << "restored in " << duration << " seconds, num_entries=" << num_entries << dendl;
  // 返回的是镜像读取结果，不能据此判断暂存数组分配是否成功。
  return ret;
}

//-----------------------------------------------------------------------------------
// 把设备上的已用字节区间转换成恢复位图中的连续置位范围。
void BlueStore::set_allocation_in_simple_bmap(SimpleBitmap* sbmap, uint64_t offset, uint64_t length)
{
  dout(30) << __func__ << " 0x" << std::hex
           << offset << "~" << length
           << " " << min_alloc_size_mask
           << dendl;
  // 起点和长度都必须按最小分配单元对齐，否则右移会丢失部分占用。
  ceph_assert((offset & min_alloc_size_mask) == 0);
  ceph_assert((length & min_alloc_size_mask) == 0);
  // 串行路径直接置位，每一位代表一个最小分配单元。
  sbmap->set(offset >> min_alloc_size_order, length >> min_alloc_size_order);
}

// 串行解码器保留编号对应的 Blob，并利用预扫的共享记录归集物理用量。
class ExtentDecoderPartial : public bluestore::ExtentMap::ExtentDecoder {
  using Extent = bluestore::Extent;
  using Blob = bluestore::Blob;
  using BlobRef = bluestore::BlobRef;
  using Collection = bluestore::Collection;

  // 借用存储实例提供的对齐检查和位图写入逻辑。
  BlueStore& store;
  // 同一轮共享记录预扫和对象扫描共用的计数与池统计。
  read_alloc_stats_t& stats;
  // 标出所有已知占用，供扫描结束后反向提取空闲段。
  SimpleBitmap& sbmap;
  // 按共享编号查找预扫得到的块数和首次归属的池。
  sb_info_space_efficient_map_t& sb_info;
  // 将共享记录中的分配单元数还原成字节所需的移位量。
  uint8_t min_alloc_size_order;
  // 反复用作当前逻辑映射的解码目标。
  Extent extent;
  // 用主键中的对象身份核对后续分片。
  ghobject_t oid;
  // 指向当前对象所属逻辑池的累计统计，首次重置前不可用。
  volatile_statfs* per_pool_statfs = nullptr;
  // 局部定义按映射序号存放，后续定义可覆盖相同序号。
  bluestore::blob_map_t blobs;
  // 跨分片定义按对象头给出的编号保存，供多个分片引用。
  bluestore::blob_map_t spanning_blobs;
  // 创建可由编号表持有的独立 Blob 实例。
  virtual BlobRef decode_create_blob(
    bptr_c_it_t& p,
    __u8 struct_v,
    uint64_t* sbid,
    bool include_ref_map,
    Collection* c) override;
  // 按定义类型登记编号，并按是否共享选择物理记账来源。
  void _consume_new_blob(bool spanning,
                          uint64_t extent_no,
                          uint64_t sbid,
                          BlobRef b);
protected:
  // 编号引用只补记当前逻辑映射的长度。
  void consume_blobid(Extent*, bool spanning, uint64_t blobid) override;
  // 首个局部引用同时携带需要登记的 Blob 定义。
  void consume_blob(Extent* le,
                    uint64_t extent_no,
                    uint64_t sbid,
                    BlobRef b) override;
  // 对象头的跨分片定义没有对应的逻辑长度。
  void consume_spanning_blob(uint64_t sbid, BlobRef b) override;
  // 在解码每条映射前计数并清空暂存对象。
  Extent* get_next_extent() override {
    ++stats.extent_count;
    extent = Extent();
    return &extent;
  }
  // 已从回调取得统计，不将暂存映射插入对象的映射树。
  void add_extent(Extent*) override {
  }
public:
  // 把预扫共享表和本轮占用位图交给同一个解码器使用。
  ExtentDecoderPartial(BlueStore& _store,
                        read_alloc_stats_t& _stats,
                        SimpleBitmap& _sbmap,
                        sb_info_space_efficient_map_t& _sb_info,
                        uint8_t _min_alloc_size_order)
    : store(_store), stats(_stats), sbmap(_sbmap), sb_info(_sb_info),
      min_alloc_size_order(_min_alloc_size_order)
  {}
  // 供外层在分片解码前确认当前主记录的身份。
  const ghobject_t& get_oid() const {
    return oid;
  }
  // 进入新对象时切换池统计并释放上一对象的编号引用。
  void reset(const ghobject_t _oid,
    volatile_statfs* _per_pool_statfs);
};

// 每次完整定义都单独解码，保留后续按编号查询所需的属性。
BlueStore::BlobRef ExtentDecoderPartial::decode_create_blob(
  bptr_c_it_t& p,
  __u8 struct_v,
  uint64_t* sbid,
  bool include_ref_map,
  Collection* c) {
  // 临时扫描对象没有集合时，直接创建不挂接集合的 Blob。
  BlobRef b = c ? c->new_blob() : new Blob(nullptr);
  // 按版本解码校验和信息，共享定义另读编号，跨分片定义还带引用表。
  b->decode<true>(p, struct_v, sbid, include_ref_map, c);
  return b;
}
// 先保存引用关系，再区分本地物理段与共享表已覆盖的物理段。
void ExtentDecoderPartial::_consume_new_blob(bool spanning,
                                                        uint64_t extent_no,
                                                        uint64_t sbid,
                                                        BlobRef b)
{
  [[maybe_unused]] auto cct = store.cct;
  // 主键必须已确定对象和池，否则不能给物理用量归属。
  ceph_assert(per_pool_statfs);
  ceph_assert(oid != ghobject_t());

  auto &blob = b->get_blob();
  // 跨分片定义和局部定义采用不同的编号空间。
  if(spanning) {
    dout(20) << __func__ << " " << spanning << " " << b->id << dendl;
    // 跨分片定义必须携带有效编号，容错解码可将此检查失败转成异常。
    ceph_assert_decode(b->id >= 0);
    // 保留对象头的定义，供之后所有分片按编号查找。
    spanning_blobs[b->id] = b;
    ++stats.spanning_blob_count;
  } else {
    dout(20) << __func__ << " " << spanning << " " << extent_no << dendl;
    // 局部编号取当前映射序号，供本分片后续引用回查。
    blobs[extent_no] = b;
  }
  bool compressed = blob.is_compressed();
  // 非共享定义没有预扫记录，必须从自身物理段恢复占用。
  if (!blob.is_shared()) {
    // 分别处理每一段，空洞不能作为设备地址置位。
    for (auto& pe : blob.get_extents()) {
      if (pe.offset == bluestore_pextent_t::INVALID_OFFSET) {
        // 统计跳过的无效地址，不把空洞长度加入池分配量。
        ++stats.skipped_illegal_extent;
        continue;
      }
      // 先按设备地址标记占用，再按该段的字节长度记账。
      store.set_allocation_in_simple_bmap(&sbmap, pe.offset, pe.length);

      per_pool_statfs->allocated() += pe.length;
      // 压缩分配量包含物理段中的对齐余量。
      if (compressed) {
        per_pool_statfs->compressed_allocated() += pe.length;
      }
    }
    // 有效载荷按整个定义累计一次，不能按物理段数重复累加。
    if (compressed) {
      per_pool_statfs->compressed() +=
        blob.get_compressed_payload_length();
      ++stats.compressed_blob_count;
    }
  } else {
    // 共享定义优先使用预扫引用表得到的块数。
    auto it = sb_info.find(sbid);
    // 命中意味着物理区间已经置位，只需决定是否首次归池。
    if (it != sb_info.end()) {
      auto &sbi = *it;
      auto pool_id = oid.hobj.get_logical_pool();
      // 仅首个认领该共享编号的对象把物理用量计入自己的逻辑池。
      if (sbi.pool_id == sb_info_t::INVALID_POOL_ID) {
        // 写回池号作为已记账标记，后续引用跳过这笔分配量。
        sbi.pool_id = pool_id;
        // 预扫表保存的是块数，池统计按字节累计。
        size_t alloc_delta = sbi.allocated_chunks << min_alloc_size_order;
        per_pool_statfs->allocated() += alloc_delta;
        // 共享压缩块的物理用量与定义计数也只在首次归池时增加。
        if (compressed) {
          per_pool_statfs->compressed_allocated() += alloc_delta;
          ++stats.compressed_blob_count;
        }
      }
    } else {
      derr << __func__ << " shared blob not found:" << sbid << dendl;
      /*
       * When the shared_blob key is missing or fails to decode, it is necessary to
       * scan the blob's pextents directly as the sole authoritative source to
       * verify allocated blocks and prevent double-allocation.
       */
      // 缺少共享记录时逐段补标占用，以免扫描结束后把这些块交给分配器。
      for (auto& pe : blob.get_extents()) {
        // 没有实际设备地址的段不能用于补标。
        if (pe.offset == bluestore_pextent_t::INVALID_OFFSET) {
          continue;
        }
        // 兜底分支只补位图，没有在这里补算池的物理分配量。
        store.set_allocation_in_simple_bmap(&sbmap, pe.offset, pe.length);
      }
    }
    // 共享压缩载荷按遇到的定义累计，位置在首次归池判断之外。
    if (compressed) {
      per_pool_statfs->compressed() +=
        blob.get_compressed_payload_length();
    }
  }
}

// 解析已有编号的引用，从原定义取得压缩属性并统计本次逻辑长度。
void ExtentDecoderPartial::consume_blobid(Extent* le,
                                                     bool spanning,
                                                     uint64_t blobid)
{
  [[maybe_unused]] auto cct = store.cct;
  dout(20) << __func__ << " " << spanning << " " << blobid << dendl;
  // 先按跨分片标志选表，两个表中的相同编号可以表示不同定义。
  auto &map = spanning ? spanning_blobs : blobs;
  auto it = map.find(blobid);
  // 找不到先前定义时触发解码检查，不能推断压缩属性。
  ceph_assert_decode(it != map.end());
  // 每条引用都贡献逻辑字节数，即使物理块已经统计过。
  per_pool_statfs->stored() += le->length;
  // 压缩前的逻辑长度取本次映射长度。
  if (it->second->get_blob().is_compressed()) {
    per_pool_statfs->compressed_original() += le->length;
  }
}

// 同时处理局部 Blob 的首次定义与首次逻辑引用。
void ExtentDecoderPartial::consume_blob(Extent* le,
                                                   uint64_t extent_no,
                                                   uint64_t sbid,
                                                   BlobRef b)
{
  // 先保存定义并计算占用，再累计本次引用的逻辑字节。
  _consume_new_blob(false, extent_no, sbid, b);
  per_pool_statfs->stored() += le->length;
  // 压缩定义的第一条映射也要计入压缩前长度。
  if (b->get_blob().is_compressed()) {
    per_pool_statfs->compressed_original() += le->length;
  }
}

// 跨分片定义先登记物理用量，逻辑用量等读到具体引用再累加。
void ExtentDecoderPartial::consume_spanning_blob(uint64_t sbid,
                                                            BlobRef b)
{
  // 此分支按对象头编号索引，局部映射序号传零即可。
  _consume_new_blob(true, 0/*doesn't matter*/, sbid, b);
}

// 切换对象时同时清除两类编号，避免新对象误用旧定义。
void ExtentDecoderPartial::reset(const ghobject_t _oid,
                                            volatile_statfs* _per_pool_statfs)
{
  // 后续回调按新对象的身份和池统计地址记账。
  oid = _oid;
  per_pool_statfs = _per_pool_statfs;
  bluestore::blob_map_t empty;
  bluestore::blob_map_t empty2;
  // 把旧表交换给局部变量，退出时一起释放持有的 Blob 引用。
  std::swap(blobs, empty);
  std::swap(spanning_blobs, empty2);
}

// 串行恢复先扫描共享引用表，再按对象及分片补齐占用和池统计。
int BlueStore::read_allocation_from_onodes(SimpleBitmap *sbmap, read_alloc_stats_t& stats)
{
  // 只有获准的只读检查才可跳过解码损坏的对象值。
  const bool tolerate = _alloc_recovery_tolerates_corruption();

  // 跨两轮扫描保留共享块数，直到对象提供池归属。
  sb_info_space_efficient_map_t sb_info;
  // iterate over all shared blobs
  // 全量读取共享前缀时请求不填充缓存。
  auto it = db->get_iterator(PREFIX_SHARED_BLOB, KeyValueDB::ITERATOR_NOCACHE);
  // 不能建立共享迭代器时直接报错，不能假定所有共享段都不存在。
  if (!it) {
    derr << "failed getting shared blob's iterator" << dendl;
    return -ENOENT;
  }
  if (it) {
    // 从前缀内首键开始，每条共享记录仅扫描一次。
    for (it->lower_bound(string()); it->valid(); it->next()) {
      const auto& key = it->key();
      dout(20) << __func__ << " decode sb " << pretty_binary_string(key) << dendl;
      uint64_t sbid = 0;
      // 键解析失败只记录错误，此处仍会尝试解码记录值。
      if (get_key_shared_blob(key, &sbid) != 0) {
	derr << __func__ << " bad shared blob key '" << pretty_binary_string(key)
	     << "'" << dendl;
      }
      // 用键中的共享编号关联值内的物理引用区间。
      bluestore_shared_blob_t shared_blob(sbid);
      bufferlist bl = it->value();
      auto blp = bl.cbegin();
      try {
        // 从值中还原引用表，后续只用有效记录建立共享索引。
        decode(shared_blob, blp);
      }
      // 值损坏时跳过整条记录，后续对象遇到缺项会改查自身物理段。
      catch (ceph::buffer::error& e) {
	derr << __func__ << " failed to decode Shared Blob"
	     << pretty_binary_string(key) << dendl;
	continue;
      }
      dout(20) << __func__ << "  " << shared_blob << dendl;
      uint64_t allocated = 0;
      // 按引用表的物理区间遍历，同一区间的长度不乘引用次数。
      for (auto& r : shared_blob.ref_map.ref_map) {
        // 共享表中的起点必须是实际设备地址。
        ceph_assert(r.first != bluestore_pextent_t::INVALID_OFFSET);
        // 在还不知道所属池时就先排除这些已用块。
        set_allocation_in_simple_bmap(sbmap, r.first, r.second.length);
        allocated += r.second.length;
      }
      // 保存共享编号对应的累计分配量，暂不指定池。
      auto &sbi = sb_info.add_or_adopt(sbid);
      // 确认总字节数可整除分配单元后再压缩为块数。
      ceph_assert(p2phase(allocated, min_alloc_size) == 0);
      sbi.allocated_chunks += (allocated >> min_alloc_size_order);
      ++stats.shared_blob_count;
    }
  }

  // 释放上一轮迭代器，改按对象前缀顺序读取主记录和分片。
  it = db->get_iterator(PREFIX_OBJ, KeyValueDB::ITERATOR_NOCACHE);
  // 缺少对象迭代器时预扫结果不完整，不能用来推导空闲段。
  if (!it) {
    derr << "failed getting onode's iterator" << dendl;
    return -ENOENT;
  }

  uint64_t            kv_count       = 0;
  uint64_t            count_interval = 1'000'000;
  // 解码器跨键保留当前对象的定义，跨对象共享预扫索引。
  ExtentDecoderPartial edecoder(*this,
                                stats,
                                *sbmap,
                                sb_info,
                                min_alloc_size_order);

  // Tolerate undecodable onodes only when the caller opted in; only read-only
  // fsck does, since its recovered allocation is never destaged. Every other
  // caller aborts as before.
  // 在首个有效对象头出现前不能独立解释分片。
  bool current_onode_valid = false;

  // iterate over all ONodes stored in RocksDB
  // 每次前进一条键值记录，计数包含对象主键和外部分片键。
  for (it->lower_bound(string()); it->valid(); it->next(), kv_count++) {
    // trace an even after every million processed objects (typically every 5-10 seconds)
    if (kv_count && (kv_count % count_interval == 0) ) {
      dout(5) << __func__ << " processed objects count = " << kv_count << dendl;
    }

    auto key = it->key();
    auto okey = key;
    dout(20) << __func__ << " decode onode " << pretty_binary_string(key) << dendl;
    ghobject_t oid;
    // 主键开启新的对象上下文，后续分片必须属于它。
    if (!is_extent_shard_key(it->key())) {
      // 提取对象身份，键格式错误直接返回输入输出错误。
      int r = get_key_object(okey, &oid);
      if (r != 0) {
        derr << __func__ << " failed to decode onode key = "
             << pretty_binary_string(okey) << dendl;
        return -EIO;
      }
      // 按逻辑池选择统计项，同时清空旧对象留下的定义。
      edecoder.reset(oid,
        &stats.actual_pool_vstatfs[oid.hobj.get_logical_pool()]);
      // 暂停接收分片，直到本次主记录完整解码。
      current_onode_valid = false;
      try {
        // 仅在容错时把当前线程的解码检查失败改为可捕获异常。
        bluestore_decode::throwing_guard g(tolerate);
        Onode dummy_on(cct);
        // 用临时对象解码跨分片定义，没有外部分片时一并解码内联映射。
        Onode::decode_raw(&dummy_on,
          it->value(),
          edecoder,
          // segment_size 非零时按启用对象分段的格式读取。
          segment_size != 0);
        // 主记录解码完成才允许接收分片并增加成功计数。
        current_onode_valid = true;
        ++stats.onode_count;
      } catch (const ceph::buffer::error& e) {
        // 严格模式继续抛出，容错跳过时不会回滚先前回调已标记的范围。
        if (!tolerate) { throw; }
        // 记录跳过的主记录，保持无效标志以拒绝其后续分片。
        ++alloc_recovery_skipped_onodes;
        derr << __func__ << " skipping undecodable onode "
             << pretty_binary_string(key) << ": " << e.what() << dendl;
        continue;
      }
    } else {
      uint32_t offset;
      // 从分片键分离主键和偏移，后续只用主键确认归属。
      int r = get_key_extent_shard(key, &okey, &offset);
      // 键格式错误不能靠跳过坏值的策略恢复，串行扫描在此报错。
      if (r != 0) {
        derr << __func__ << " failed to decode onode extent key = "
             << pretty_binary_string(key) << dendl;
        return -EIO;
      }
      // 从取出的主键重建对象身份，解析失败同样结束扫描。
      r = get_key_object(okey, &oid);
      if (r != 0) {
        derr << __func__
             << " failed to decode onode key= " << pretty_binary_string(okey)
             << " from extent key= " << pretty_binary_string(key)
             << dendl;
        return -EIO;
      }
      // 主记录无效或身份不符时跳过分片，避免错误沿用其他对象的定义。
      if (!current_onode_valid || oid != edecoder.get_oid()) {
        derr << __func__ << " shard " << pretty_binary_string(okey)
             << " oid: " << oid
             << " without a valid current onode" << dendl;
        continue;
      }
      try {
        // 每个分片独立设置并恢复当前线程的解码异常策略。
        bluestore_decode::throwing_guard g(tolerate);
        // 无需集合缓存，直接把分片值解码为统计回调。
        edecoder.decode_some(it->value(), nullptr);
        // 完整解码后才增加成功分片数。
        ++stats.shard_count;
      } catch (const ceph::buffer::error& e) {
        // 容错时只跳过坏分片，仍允许下一分片使用当前对象头。
        if (!tolerate) { throw; }
        derr << __func__ << " skipping undecodable extent shard "
             << pretty_binary_string(key) << ": " << e.what() << dendl;
        continue;
      }
    }
  }
  return 0;
}

//---------------------------------------------------------
// 先重建对象占用，再补上设备保留区并更新内存空间统计。
int BlueStore::reconstruct_allocations(SimpleBitmap *sbmap, read_alloc_stats_t &stats)
{
  int ret;
  double chance = cct->_conf.get_val<double>("bluestore_debug_fast_recovery_compare_chance");
  if (cct->_conf.get_val<uint64_t>("bluestore_allocation_recovery_threads") == 0) {
    // do not compare if multithread is disabled
    chance = 0;
  }
  double roll = 0;
  if (chance > 0) {
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_real_distribution<> dis(0.0, 1.0);
    roll = dis(gen);
  }

  // first set all space taken by Objects
  if (chance > 0 && chance > roll) {
    ret = allocation_recover_and_compare(sbmap, stats);
    ceph_assert((ret == 0) && "comparing allocator recovery failed");
  } else {
    // 正常恢复按配置分流，零线程选择预扫共享表的串行实现。
    if (cct->_conf.get_val<uint64_t>("bluestore_allocation_recovery_threads") == 0) {
      // 串行扫描返回的负错误码会阻止后续空闲段导入。
      ret = read_allocation_from_onodes(sbmap, stats);
    } else {
      // 并行扫描等待工作线程结束后返回各池的合并结果。
      ret = read_allocation_from_onodes_mt(sbmap, stats);
    }
  }

  // 扫描报告失败时不发布部分统计，也不继续生成空闲表。
  if (ret < 0) {
    derr << "failed read_allocation_from_onodes()" << dendl;
    return ret;
  }
  // then set space used by superblock
  // 设备头至少留出一个分配单元，同时覆盖超级块要求的保留区。
  auto super_length = std::max<uint64_t>(min_alloc_size, SUPER_RESERVED);
  // 从设备偏移零开始置位，防止保留区被当成可用空间。
  set_allocation_in_simple_bmap(sbmap, 0, super_length);
  stats.extent_count++;

  // 与空间查询及关库取数共用此锁，避免读到正在替换的池表和全局统计。
  std::lock_guard l(vstatfs_lock);
  store_statfs_t s;
  // 清除旧池记录，防止已消失的池继续占用统计项。
  osd_pools.clear();
  // 遍历本轮扫描得到的所有逻辑池，重算整个存储的用量。
  for (auto& p : stats.actual_pool_vstatfs) {
    // 只有启用分池统计时才保留各池明细。
    if (per_pool_stat_collection) {
      osd_pools[p.first] = p.second;
    }
    // 即使不保存池明细，也要将每个池累加到全局结果。
    stats.actual_store_vstatfs += p.second;
    // 转换为供日志读取的统计结构，此调用不写入键值库。
    p.second.publish(&s);
    dout(5) << __func__ << " recovered pool "
            << std::hex
            << p.first << "->" << s
            << std::dec
            << " per-pool:" << per_pool_stat_collection
            << dendl;
  }
  // 在同一锁内替换全局统计，离开作用域后查询方才能看到整组结果。
  vstatfs = stats.actual_store_vstatfs;
  vstatfs.publish(&s);
  dout(5) << __func__ << " recovered " << s
          << dendl;

  return 0;
}

//-----------------------------------------------------------------------------------
// 从占用位图取连续零位区间，按字节交给目标分配器。
static void copy_simple_bitmap_to_allocator(SimpleBitmap* sbmap, Allocator* dest_alloc, uint64_t alloc_size)
{
  // 分配粒度为二的幂，末尾零位数就是块号换算成字节偏移的移位量。
  int alloc_size_shift = std::countr_zero(alloc_size);
  uint64_t offset = 0;
  // 从设备起点寻找第一段连续未标记空间。
  extent_t ext    = sbmap->get_next_clr_extent(offset);
  // 零长度表示没有可继续导入的空闲区间。
  while (ext.length != 0) {
    // 起点和长度都从分配单元换回字节，登记为初始空闲区。
    dest_alloc->init_add_free(ext.offset << alloc_size_shift, ext.length << alloc_size_shift);
    // 从本段末端继续查找，避免重复导入同一段。
    offset = ext.offset + ext.length;
    ext = sbmap->get_next_clr_extent(offset);
  }
}

//---------------------------------------------------------
// 快速恢复失败后，从键值库的对象元数据重建启动所需的空闲表。
int BlueStore::read_allocation_from_drive_on_startup()
{
  int ret = 0;

  // 先打开集合，失败时把错误直接交回分配器初始化路径。
  ret = _open_collections();
  if (ret < 0) {
    return ret;
  }
  // 集合打开后安排作用域清理，正常返回和重建失败都会关闭缓存。
  auto shutdown_cache = make_scope_guard([&] {
    _shutdown_cache();
  });

  utime_t            start = ceph_clock_now();
  // 每次重建从零统计开始，位图只覆盖设备中完整的最小分配单元。
  read_alloc_stats_t stats = {};
  SimpleBitmap sbmap(cct, (bdev->get_size()/ min_alloc_size));
  // 标出对象和超级块占用，成功后才可解释剩下的零位。
  ret = reconstruct_allocations(&sbmap, stats);
  // 失败时丢弃局部位图，不把尚未扫描的空间登记为空闲。
  if (ret != 0) {
    return ret;
  }

  // 导入候选空闲段，后续启动步骤还要预留标签并扣除 BlueFS 使用的区间。
  copy_simple_bitmap_to_allocator(&sbmap, alloc, min_alloc_size);

  utime_t duration = ceph_clock_now() - start;
  dout(1) << "::Allocation Recovery was completed in " << duration << " seconds, extent_count=" << stats.extent_count << dendl;
  return ret;
}




// Only used for debugging purposes - we build a secondary allocator from the Onodes and compare it to the existing one
// Not meant to be run by customers
#ifdef CEPH_BLUESTORE_TOOL_RESTORE_ALLOCATION

//---------------------------------------------------------
int cmpfunc (const void * a, const void * b)
{
  if ( ((extent_t*)a)->offset > ((extent_t*)b)->offset ) {
    return 1;
  }
  else if( ((extent_t*)a)->offset < ((extent_t*)b)->offset ) {
    return -1;
  }
  else {
    return 0;
  }
}

// compare the allocator built from Onodes with the system allocator (CF-B)
//---------------------------------------------------------
int BlueStore::compare_allocators(Allocator* alloc1, Allocator* alloc2, uint64_t req_extent_count, uint64_t memory_target)
{
  uint64_t allocation_size = std::min((req_extent_count) * sizeof(extent_t), memory_target / 3);
  uint64_t extent_count    = allocation_size/sizeof(extent_t);
  dout(5) << "req_extent_count=" << req_extent_count << ", granted extent_count="<< extent_count << dendl;

  unique_ptr<extent_t[]> arr1;
  unique_ptr<extent_t[]> arr2;
  try {
    arr1 = make_unique<extent_t[]>(extent_count);
    arr2 = make_unique<extent_t[]>(extent_count);
  } catch (std::bad_alloc&) {
    derr << "****Failed dynamic allocation, extent_count=" << extent_count << dendl;
    return -1;
  }

  // copy the extents from the allocators into simple array and then compare them
  uint64_t size1 = 0, size2 = 0;
  uint64_t idx1  = 0, idx2  = 0;
  auto iterated_mapper1 = [&](uint64_t offset, uint64_t length) {
    size1 += length;
    if (idx1 < extent_count) {
      arr1[idx1++] = {offset, length};
    }
    else if (idx1 == extent_count) {
      derr << "(2)compare_allocators:: spillover"  << dendl;
      idx1 ++;
    }

  };

  auto iterated_mapper2 = [&](uint64_t offset, uint64_t length) {
    size2 += length;
    if (idx2 < extent_count) {
      arr2[idx2++] = {offset, length};
    }
    else if (idx2 == extent_count) {
      derr << "(2)compare_allocators:: spillover"  << dendl;
      idx2 ++;
    }
  };

  alloc1->foreach(iterated_mapper1);
  alloc2->foreach(iterated_mapper2);

  qsort(arr1.get(), std::min(idx1, extent_count), sizeof(extent_t), cmpfunc);
  qsort(arr2.get(), std::min(idx2, extent_count), sizeof(extent_t), cmpfunc);

  if (idx1 == idx2) {
    idx1 = idx2 = std::min(idx1, extent_count);
    if (memcmp(arr1.get(), arr2.get(), sizeof(extent_t) * idx2) == 0) {
      return 0;
    }
    derr << "Failed memcmp(arr1, arr2, sizeof(extent_t)*idx2)"  << dendl;
    for (uint64_t i = 0; i < idx1; i++) {
      if (memcmp(arr1.get()+i, arr2.get()+i, sizeof(extent_t)) != 0) {
	derr << "!!!![" << i << "] arr1::<" << arr1[i].offset << "," << arr1[i].length << ">" << dendl;
	derr << "!!!![" << i << "] arr2::<" << arr2[i].offset << "," << arr2[i].length << ">" << dendl;
	return -1;
      }
    }
    return 0;
  } else {
    derr << "mismatch:: idx1=" << idx1 << " idx2=" << idx2 << dendl;
    return -1;
  }
}

//---------------------------------------------------------
int BlueStore::add_existing_bluefs_allocation(Allocator* allocator, read_alloc_stats_t &stats)
{
  // then add space used by bluefs to store rocksdb
  unsigned extent_count = 0;
  if (bluefs) {
    bluefs->foreach_block_extents(
      bluefs_layout.shared_bdev,
      [&](uint64_t start, uint32_t len) {
        allocator->init_rm_free(start, len);
        stats.extent_count++;
      }
    );
  }

  dout(5) << "bluefs extent_count=" << extent_count << dendl;
  return 0;
}

//---------------------------------------------------------
int BlueStore::read_allocation_from_drive_for_bluestore_tool()
{
  dout(5) << __func__ << dendl;
  int ret = 0;
  uint64_t memory_target = cct->_conf.get_val<Option::size_t>("osd_memory_target");
  ret = _open_db_and_around(true, false);
  if (ret < 0) {
    return ret;
  }

  ret = _open_collections();
  if (ret < 0) {
    _close_db_and_around();
    return ret;
  }

  utime_t            duration;
  read_alloc_stats_t stats = {};
  utime_t            start = ceph_clock_now();

  auto shutdown_cache = make_scope_guard([&] {
    dout(1) << "Allocation Recovery was completed in " << duration
	    << " seconds; insert_count=" << stats.insert_count
	    << "; extent_count=" << stats.extent_count << dendl;
    _shutdown_cache();
    _close_db_and_around();
  });

  {
    auto allocator = unique_ptr<Allocator>(create_bitmap_allocator(bdev->get_size()));
    //reconstruct allocations into a temp simple-bitmap and copy into allocator
    {
      SimpleBitmap sbmap(cct, (bdev->get_size()/ min_alloc_size));
      ret = reconstruct_allocations(&sbmap, stats);
      if (ret != 0) {
	return ret;
      }
      copy_simple_bitmap_to_allocator(&sbmap, allocator.get(), min_alloc_size);
    }

    // add allocation space used by the bluefs itself
    ret = add_existing_bluefs_allocation(allocator.get(), stats);
    if (ret < 0) {
      return ret;
    }
    if (bdev_label_multi) {
      uint64_t lsize = std::max(BDEV_LABEL_BLOCK_SIZE, min_alloc_size);
      for (uint64_t p : bdev_label_valid_locations) {
	if (p != BDEV_FIRST_LABEL_POSITION) {
	  allocator->init_rm_free(p, lsize);
	}
      }
    }

    duration = ceph_clock_now() - start;
    stats.insert_count = 0;
    auto count_entries = [&](uint64_t extent_offset, uint64_t extent_length) {
      stats.insert_count++;
    };
    allocator->foreach(count_entries);
    ret = compare_allocators(allocator.get(), alloc, stats.insert_count, memory_target);
    if (ret == 0) {
      dout(5) << "Allocator drive - file integrity check OK" << dendl;
    } else {
      derr << "FAILURE. Allocator from file and allocator from metadata differ::ret=" << ret << dendl;
    }
  }

  dout(1) << stats << dendl;
  return ret;
}

int BlueStore::compare_allocation_recovery_for_bluestore_tool(ostream& out)
{
  dout(5) << __func__ << dendl;
  int ret = 0;
  ret = _open_db_and_around(true, false);
  if (ret < 0) {
    return ret;
  }

  ret = _open_collections();
  if (ret < 0) {
    _close_db_and_around();
    return ret;
  }
  auto shutdown_cache = make_scope_guard([&] {
    _shutdown_cache();
    _close_db_and_around();
  });

  SimpleBitmap old_bitmap(cct, (bdev->get_size()/ min_alloc_size));
  read_alloc_stats_t old_stats = {};
  ret = allocation_recover_and_compare(&old_bitmap, old_stats, &out);
  return ret;
}

int BlueStore::allocation_recover_and_compare(
  SimpleBitmap *sbmap,
  read_alloc_stats_t &stats,
  ostream* extra_out)
{
  int ret = 0;
  SimpleBitmap& old_bitmap = *sbmap;
  read_alloc_stats_t& old_stats = stats;
  SimpleBitmap mt_bitmap(cct, (bdev->get_size()/ min_alloc_size));
  read_alloc_stats_t mt_stats = {};
  utime_t start;
  utime_t duration;
  ostringstream out;
  auto flushl = [&]() {
    dout(0) << out.str() << dendl;
    if (extra_out) {
      (*extra_out) << out.str() << std::endl;
      std::flush(*extra_out);
    }
    out.str("");
  };

  if (cct->_conf.get_val<uint64_t>("bluestore_allocation_recovery_threads") != 0) {
    out << "New recovery start"; flushl();
    start = ceph_clock_now();
    ret = read_allocation_from_onodes_mt(&mt_bitmap, mt_stats);
    duration = ceph_clock_now() - start;
    out << "New recovery result=" << ret << " took " << duration << " seconds"; flushl();
    out << "New recovery stats=" << std::endl << mt_stats; flushl();
  }

  out << "Legacy recovery start"; flushl();
  start = ceph_clock_now();
  ret = read_allocation_from_onodes(&old_bitmap, old_stats);
  duration = ceph_clock_now() - start;
  out << "Legacy recovery result=" << ret << " took " << duration << " seconds"; flushl();
  out << "Legacy recovery stats=" << std::endl << old_stats; flushl();

  if (cct->_conf.get_val<uint64_t>("bluestore_allocation_recovery_threads") == 0) {
    out << "bluestore_allocation_recovery_threads = 0"; flushl();
    out << "No multithread recovery to compare."; flushl();
    return 0;
  }
  if (old_stats.actual_pool_vstatfs == mt_stats.actual_pool_vstatfs) {
    out << "FSstats the same."; flushl();
  } else {
    out << "FSTATS DIFFERENT !"; flushl();
    ret = -1;
  }

  extent_t ext_a;
  extent_t ext_b;
  uint64_t offset = 0;
  do {
    ext_a = mt_bitmap.get_next_set_extent(offset);
    ext_b = old_bitmap.get_next_set_extent(offset);
    if (ext_a != ext_b) {
      out << "ALLOCATOR DIFFERENT !, first:"; flushl();
      out << ext_a.offset << "~" << ext_a.length; flushl();
      out << ext_b.offset << "~" << ext_b.length; flushl();
      offset = 1;
      ret = -1;
      break;
    }
    offset = ext_a.offset + ext_a.length;
  } while (offset != 0);
  if (offset == 0) {
    out << "Allocators the same."; flushl();
  }
  return ret;
}

//---------------------------------------------------------
Allocator* BlueStore::clone_allocator_without_bluefs(Allocator *src_allocator)
{
  uint64_t   bdev_size = bdev->get_size();
  Allocator* allocator = create_bitmap_allocator(bdev_size);
  if (allocator) {
    dout(5) << "bitmap-allocator=" << allocator << dendl;
  } else {
    derr << "****failed create_bitmap_allocator()" << dendl;
    return nullptr;
  }

  uint64_t num_entries = 0;
  copy_allocator(src_allocator, allocator, &num_entries);

  // BlueFS stores its internal allocation outside RocksDB (FM) so we should not destage them to the allcoator-file
  // we are going to hide bluefs allocation during allocator-destage as they are stored elsewhere
  {
    bluefs->foreach_block_extents(
      bluefs_layout.shared_bdev,
      [&] (uint64_t start, uint32_t len) {
        allocator->init_add_free(start, len);
      }
    );
  }

  return allocator;
}

//---------------------------------------------------------
static void clear_allocation_objects_from_rocksdb(KeyValueDB *db, CephContext *cct, const std::string &path)
{
  dout(5) << "t->rmkeys_by_prefix(PREFIX_ALLOC_BITMAP)" << dendl;
  KeyValueDB::Transaction t = db->get_transaction();
  t->rmkeys_by_prefix(PREFIX_ALLOC_BITMAP);
  db->submit_transaction_sync(t);
}

//---------------------------------------------------------
void BlueStore::copy_allocator_content_to_fm(Allocator *allocator, FreelistManager *real_fm)
{
  unsigned max_txn = 1024;
  dout(5) << "max_transaction_submit=" << max_txn << dendl;
  uint64_t size = 0, idx = 0;
  KeyValueDB::Transaction txn = db->get_transaction();
  auto iterated_insert = [&](uint64_t offset, uint64_t length) {
    size += length;
    real_fm->release(offset, length, txn);
    if ((++idx % max_txn) == 0) {
      db->submit_transaction_sync(txn);
      txn = db->get_transaction();
    }
  };
  allocator->foreach(iterated_insert);
  if (idx % max_txn != 0) {
    db->submit_transaction_sync(txn);
  }
  dout(5) << "size=" << size << ", num extents=" << idx  << dendl;
}

//---------------------------------------------------------
Allocator* BlueStore::initialize_allocator_from_freelist(FreelistManager *real_fm)
{
  dout(5) << "real_fm->enumerate_next" << dendl;
  Allocator* allocator2 = create_bitmap_allocator(bdev->get_size());
  if (allocator2) {
    dout(5) << "bitmap-allocator=" << allocator2 << dendl;
  } else {
    return nullptr;
  }

  uint64_t size2 = 0, idx2 = 0;
  real_fm->enumerate_reset();
  uint64_t offset, length;
  while (real_fm->enumerate_next(db, &offset, &length)) {
    allocator2->init_add_free(offset, length);
    ++idx2;
    size2 += length;
  }
  real_fm->enumerate_reset();

  dout(5) << "size2=" << size2 << ", num2=" << idx2 << dendl;
  return allocator2;
}

//---------------------------------------------------------
// close the active fm and open it in a new mode like makefs()
// but make sure to mark the full device space as allocated
// later we will mark all exetents from the allocator as free
int BlueStore::reset_fm_for_restore()
{
  dout(5) << "<<==>> fm->clear_null_manager()" << dendl;
  fm->shutdown();
  delete fm;
  fm = nullptr;
  freelist_type = "bitmap";
  KeyValueDB::Transaction t = db->get_transaction();
  // call _open_fm() with fm_restore set to TRUE
  // this will mark the full device space as allocated (and not just the reserved space)
  _open_fm(t, true, true, true);
  if (fm == nullptr) {
    derr << "Failed _open_fm()" << dendl;
    return -1;
  }
  db->submit_transaction_sync(t);
  ceph_assert(!fm->is_null_manager());
  dout(5) << "fm was reactivated in full mode" << dendl;
  return 0;
}


//---------------------------------------------------------
// create a temp allocator filled with allocation state from the fm
// and compare it to the base allocator passed in
int BlueStore::verify_rocksdb_allocations(Allocator *allocator)
{
  dout(5) << "verify that alloc content is identical to FM" << dendl;
  // initialize from freelist
  Allocator* temp_allocator = initialize_allocator_from_freelist(fm);
  if (temp_allocator == nullptr) {
    return -1;
  }

  uint64_t insert_count = 0;
  auto count_entries = [&](uint64_t extent_offset, uint64_t extent_length) {
    insert_count++;
  };
  temp_allocator->foreach(count_entries);
  uint64_t memory_target = cct->_conf.get_val<Option::size_t>("osd_memory_target");
  int ret = compare_allocators(allocator, temp_allocator, insert_count, memory_target);

  delete temp_allocator;

  if (ret == 0) {
    dout(5) << "SUCCESS!!! compare(allocator, temp_allocator)" << dendl;
    return 0;
  } else {
    derr << "**** FAILURE compare(allocator, temp_allocator)::ret=" << ret << dendl;
    return -1;
  }
}

//---------------------------------------------------------
int BlueStore::db_cleanup(int ret)
{
  _shutdown_cache();
  _close_db_and_around();
  return ret;
}

//---------------------------------------------------------
// convert back the system from null-allocator to using rocksdb to store allocation
int BlueStore::push_allocation_to_rocksdb()
{
  if (cct->_conf->bluestore_allocation_from_file) {
    derr << "cct->_conf->bluestore_allocation_from_file must be cleared first" << dendl;
    derr << "please change default to false in ceph.conf file>" << dendl;
    return -1;
  }

  dout(5) << "calling open_db_and_around() in read/write mode" << dendl;
  int ret = _open_db_and_around(false);
  if (ret < 0) {
    return ret;
  }

  if (!fm->is_null_manager()) {
    derr << "This is not a NULL-MANAGER -> nothing to do..." << dendl;
    return db_cleanup(0);
  }

  // start by creating a clone copy of the shared-allocator
  unique_ptr<Allocator> allocator(clone_allocator_without_bluefs(alloc));
  if (!allocator) {
    return db_cleanup(-1);
  }

  // remove all objects of PREFIX_ALLOC_BITMAP from RocksDB to guarantee a clean start
  clear_allocation_objects_from_rocksdb(db, cct, path);

  // then open fm in new mode with the full devie marked as alloctaed
  if (reset_fm_for_restore() != 0) {
    return db_cleanup(-1);
  }

  // push the free-space from the allocator (shared-alloc without bfs) to rocksdb
  copy_allocator_content_to_fm(allocator.get(), fm);

  // compare the allocator info with the info stored in the fm/rocksdb
  if (verify_rocksdb_allocations(allocator.get()) == 0) {
    // all is good -> we can commit to rocksdb allocator
    commit_to_real_manager();
  } else {
    return db_cleanup(-1);
  }

  // can't be too paranoid :-)
  dout(5) << "Running full scale verification..." << dendl;
  // close db/fm/allocator and start fresh
  db_cleanup(0);
  dout(5) << "calling open_db_and_around() in read-only mode" << dendl;
  ret = _open_db_and_around(true);
  if (ret < 0) {
    return db_cleanup(ret);
  }
  ceph_assert(!fm->is_null_manager());
  ceph_assert(verify_rocksdb_allocations(allocator.get()) == 0);

  return db_cleanup(ret);
}

#endif // CEPH_BLUESTORE_TOOL_RESTORE_ALLOCATION

//-------------------------------------------------------------------------------------
// 把启动时选择空闲空间来源的类型字符串写入超级块键。
int BlueStore::commit_freelist_type()
{
  // When freelist_type to "bitmap" we will store allocation in RocksDB
  // When allocation-info is stored in a single file we set freelist_type to "null"
  // This will direct the startup code to read allocation from file and not RocksDB
  // 单独创建类型切换事务，该事务不包含 BlueFS 镜像内容。
  KeyValueDB::Transaction t = db->get_transaction();
  // 无法创建事务时没有可提交的类型变更。
  if (t == nullptr) {
    derr << "db->get_transaction() failed!!!" << dendl;
    return -1;
  }

  bufferlist bl;
  // 按原始字符串保存类型，供下次打开空闲空间管理器时读取。
  bl.append(freelist_type);
  t->set(PREFIX_SUPER, "freelist_type", bl);

  // 交给键值库同步提交，RocksDB 适配层在启用预写日志时设置同步写选项。
  int ret = db->submit_transaction_sync(t);
  // 提交失败保留后端返回码，内存中的类型不会在这里回滚。
  if (ret != 0) {
    derr << "Failed db->submit_transaction_sync(t)" << dendl;
  }
  return ret;
}

//-------------------------------------------------------------------------------------
// 切换到文件恢复模式，让下次启动优先读取 BlueFS 空闲段镜像。
int BlueStore::commit_to_null_manager()
{
  dout(5) << __func__ << " Set FreelistManager to NULL FM..." << dendl;
  // 先改变当前管理器的内存状态，再提交供下次启动读取的类型。
  fm->set_null_manager();
  // 当前启用的分支只提交类型，原有位图键仍留在数据库中。
  freelist_type = "null";
#if 1
  return commit_freelist_type();
#else
  // should check how long this step take on a big configuration as deletes are expensive
  if (commit_freelist_type() == 0) {
    // remove all objects of PREFIX_ALLOC_BITMAP from RocksDB to guarantee a clean start
    clear_allocation_objects_from_rocksdb(db, cct, path);
  }
#endif
}


//-------------------------------------------------------------------------------------
// 从文件模式切回持久位图时，先提交类型再清理旧镜像。
int BlueStore::commit_to_real_manager()
{
  dout(5) << "Set FreelistManager to Real FM..." << dendl;
  // 调用方必须已经启用实际维护空闲位图的管理器。
  ceph_assert(!fm->is_null_manager());
  freelist_type = "bitmap";
  // 先让下次启动选择数据库位图，提交失败时保留原镜像。
  int ret = commit_freelist_type();
  // 只有类型提交成功才可以开始移除文件恢复入口。
  if (ret == 0) {
    //remove the allocation_file
    // 先尝试截断，未检查截断结果就继续删除目录项。
    invalidate_allocation_file_on_bluefs();
    // 删除结果覆盖成功的提交码，删除失败不代表类型切换已回滚。
    ret = bluefs->unlink(allocator_dir, allocator_file);
    // 请求同步 BlueFS 的目录变更，再按删除结果记录清理状态。
    bluefs->sync_metadata(false);
    if (ret == 0) {
      dout(5) << "Remove Allocation File successfully" << dendl;
    }
    else {
      derr << "Remove Allocation File ret_code=" << ret << dendl;
    }
  }

  return ret;
}

//================================================================================================================
//================================================================================================================
