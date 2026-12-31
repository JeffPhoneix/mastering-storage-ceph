// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_STRIPER_H
#define CEPH_STRIPER_H

#include "include/common_fwd.h"
#include "include/fs_types.h" // for inodeno_t
#include "include/types.h"
#include "osd/osd_types.h"
#include "osdc/StriperTypes.h"

#include <cstdint>
#include <cstdio> // for snprintf()
#include <map>
#include <vector>

// 布局提供条带单元大小、每组对象数、对象大小以及池和命名空间。
struct file_layout_t;

//namespace ceph {

  // 在文件、对象和请求缓冲区三种字节坐标之间换算，实际读写由调用方发起。
  class Striper {
  public:
    // 从 buffer_offset 起映射非空文件区间，按对象号并入有序结果，合并时沿用原段的截断边界。
    static void file_to_extents(
        CephContext *cct, const file_layout_t *layout, uint64_t offset,
        uint64_t len, uint64_t trunc_size, uint64_t buffer_offset,
        striper::LightweightObjectExtents* object_extents);

    /*
     * std::map (ino, layout, offset, len) to a (list of) ObjectExtents (byte
     * ranges in objects on (primary) osds)
     */
    // 按格式串生成对象名，向每个对象名对应的列表追加本次映射出的区间。
    static void file_to_extents(CephContext *cct, const char *object_format,
				const file_layout_t *layout,
				uint64_t offset, uint64_t len,
				uint64_t trunc_size,
				std::map<object_t, std::vector<ObjectExtent> >& extents,
				uint64_t buffer_offset=0);

    // 向向量追加带对象名和池定位信息的区间，默认把请求首字节映射到缓冲区零偏移。
    static void file_to_extents(CephContext *cct, const char *object_format,
				const file_layout_t *layout,
				uint64_t offset, uint64_t len,
				uint64_t trunc_size,
				std::vector<ObjectExtent>& extents,
				uint64_t buffer_offset=0);

    // CephFS 用 inode 号构造对象名前缀，缓存和直读路径共用这一命名规则。
    static void file_to_extents(CephContext *cct, inodeno_t ino,
				const file_layout_t *layout,
				uint64_t offset, uint64_t len,
				uint64_t trunc_size,
				std::vector<ObjectExtent>& extents) {
      // generate prefix/format
      char buf[32];
      // 本次只展开十六进制 inode 号，保留带最小八位宽度的对象号占位符。
      snprintf(buf, sizeof(buf), "%llx.%%08llx", (long long unsigned)ino);

      // 交给格式串重载补齐各对象号，缓冲区从本次请求的首字节算起。
      file_to_extents(cct, buf, layout, offset, len, trunc_size, extents);
    }

    /**
     * reverse std::map an object extent to file extents
     */
    // 将单个对象内的连续字节区间逐条带拆开，追加对应的文件偏移和长度。
    static void extent_to_file(CephContext *cct, file_layout_t *layout,
			       uint64_t objectno, uint64_t off, uint64_t len,
			       std::vector<std::pair<uint64_t, uint64_t> >& extents);

    // 返回该对象在文件截断点前保留的字节数，零和无符号全一值直接透传。
    static uint64_t object_truncate_size(
      CephContext *cct, const file_layout_t *layout,
      uint64_t objectno, uint64_t trunc_size);

    // 按文件逻辑长度计算布局覆盖的对象数，不查询稀疏文件实际创建了多少对象。
    static uint64_t get_num_objects(const file_layout_t& layout,
				    uint64_t size);

    // 将对象内一个字节的位置反算成文件偏移，跨条带的区间需分段换算。
    static uint64_t get_file_offset(CephContext *cct,
            const file_layout_t *layout, uint64_t objectno, uint64_t off);
    /*
     * helper to assemble a striped result
     */
    // 每次读请求独用一个结果，由调用方串行登记互不重叠的目标片段，收齐后组装一次。
    class StripedReadResult {
      // offset -> (data, intended length)
      // 以目标缓冲区偏移排序，每项分别保存实收数据和应占字节数，空洞也要占位。
      std::map<uint64_t, std::pair<ceph::buffer::list, uint64_t> > partial;
      // 累计所有片段的逻辑长度，组装清空片段后该计数仍保留。
      uint64_t total_intended_len = 0; //sum of partial.second.second

    public:
      // 按映射顺序从输入链表头部取走实收数据，短读仍登记每段的完整长度。
      void add_partial_result(
	CephContext *cct, ceph::buffer::list& bl,
	const std::vector<std::pair<uint64_t,uint64_t> >& buffer_extents);
      // 接收轻量映射对应的数据，只有一段时可接管整条输入链表。
      void add_partial_result(
	  CephContext *cct, ceph::buffer::list&& bl,
	  const striper::LightweightBufferExtents& buffer_extents);

      /**
       * add sparse read into results
       *
       * @param bl buffer
       * @param bl_map std::map of which logical source extents this covers
       * @param bl_off logical buffer offset (e.g., first bl_map key
       *               if the buffer is not sparse)
       * @param buffer_extents output buffer extents the data maps to
       */
      // 从源逻辑偏移 bl_off 开始，按有序数据区间消耗紧排的输入字节并登记空洞。
      void add_partial_sparse_result(
	CephContext *cct, ceph::buffer::list& bl,
	const std::map<uint64_t, uint64_t>& bl_map, uint64_t bl_off,
	const std::vector<std::pair<uint64_t,uint64_t> >& buffer_extents);
      // 源区间须按偏移排列且不重叠，输入链表只含各数据段的字节，空表按普通读拆分。
      void add_partial_sparse_result(
	  CephContext *cct, ceph::buffer::list&& bl,
	  const std::vector<std::pair<uint64_t, uint64_t>>& bl_map,
          uint64_t bl_off,
          const striper::LightweightBufferExtents& buffer_extents);

      // 向输出链表追加重排结果，中间缺口补零，zero_tail 决定是否补齐末尾。
      void assemble_result(CephContext *cct, ceph::buffer::list& bl,
                           bool zero_tail);

      /**
       * @buffer copy read data into buffer
       * @len the length of buffer
       */
      // 将连续映射写入长度恰等于总逻辑长度的缓冲区，所有短缺部分都填零。
      void assemble_result(CephContext *cct, char *buffer, size_t len);

      // 向数据链表仅追加实收字节并记录其目标偏移和长度，返回包含空洞的逻辑总长度。
      uint64_t assemble_result(CephContext *cct,
                               std::map<uint64_t, uint64_t> *extent_map,
                               ceph::buffer::list *bl);
    };

  };

//};

#endif
