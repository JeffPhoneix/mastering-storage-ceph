// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_compression.h"
#include "rgw_range_projection.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 解析单个压缩属性，成功时告知调用方是否需要安装解压过滤器。
int rgw_compression_info_from_attr(const bufferlist& attr,
                                   bool& need_decompress,
                                   RGWCompressionInfo& cs_info)
{
  auto bliter = attr.cbegin();
  try {
    // 读取算法、逻辑长度、可选插件参数和块表。
    decode(cs_info, bliter);
  // 编码损坏时返回输入输出错误，不能把压缩数据当原文发送。
  } catch (buffer::error& err) {
    return -EIO;
  }
  // 范围投影要直接访问首尾块，即使算法名为无压缩也先拒绝空表。
  if (cs_info.blocks.size() == 0) {
    return -EIO;
  }
  // 这里只判断是否需要解压，插件能否加载要到构造过滤器时才知道。
  if (cs_info.compression_type != "none")
    need_decompress = true;
  else
    need_decompress = false;
  return 0;
}

// 从对象属性集合中识别压缩格式，允许普通对象不携带此属性。
int rgw_compression_info_from_attrset(const map<string, bufferlist>& attrs,
                                      bool& need_decompress,
                                      RGWCompressionInfo& cs_info)
{
  auto value = attrs.find(RGW_ATTR_COMPRESSION);
  // 缺少属性时按未压缩处理，调用方无需访问块表。
  if (value == attrs.end()) {
    need_decompress = false;
    return 0;
  }
  // 属性存在却无法解析时将错误原样传回。
  return rgw_compression_info_from_attr(value->second, need_decompress, cs_info);
}

//------------RGWPutObj_Compress---------------

// 按输入块生成压缩布局，把转换后的字节位置交给下游写入管线。
int RGWPutObj_Compress::process(bufferlist&& in, uint64_t logical_offset)
{
  bufferlist out;
  // 未启用压缩或首块回退时沿用原始逻辑偏移。
  compressed_ofs = logical_offset;

  // 非空输入代表数据块，空输入另走冲刷路径。
  if (in.length() > 0) {
    // compression stuff
    // 首块试压决定本次数据流的格式，后续块仅在此前成功压缩时继续。
    if ((logical_offset > 0 && compressed) || // if previous part was compressed
        (logical_offset == 0)) {              // or it's the first part
      ldout(cct, 10) << "Compression for rgw is enabled, compress part " << in.length() << dendl;
      // 让插件产生压缩字节和解压时可能需要的附加参数。
      int cr = compressor->compress(in, out, compressor_message);
      // 插件报错后能否回退取决于之前是否已经输出压缩块。
      if (cr < 0) {
        // 非首块失败时前面的压缩数据已交给下游，不能中途改写成原文。
        if (logical_offset > 0) {
          lderr(cct) << "Compression failed with exit code " << cr
              << " for next part, compression process failed" << dendl;
          return -EIO;
        }
        // 首块失败尚可整体回退，调用方据此跳过压缩属性。
        compressed = false;
        ldout(cct, 5) << "Compression failed with exit code " << cr
            << " for first part, storing uncompressed" << dendl;
        // 将输入原样交给下游，舍弃插件可能留下的部分输出。
        out = std::move(in);
      } else {
        // 成功后固定后续块的压缩路径，并开始记录范围映射。
        compressed = true;
    
        compression_block newbl;
        size_t bs = blocks.size();
        // 原偏移供读端查找逻辑范围，新偏移按已输出的压缩字节累加。
        newbl.old_ofs = logical_offset;
        newbl.new_ofs = bs > 0 ? blocks[bs-1].len + blocks[bs-1].new_ofs : 0;
        // 记录输出长度，解压时必须收齐这么多字节才可调用插件。
        newbl.len = out.length();
        // 依次追加映射，使相邻块在压缩流中连续。
        blocks.push_back(newbl);

	// 向下一层报告压缩流位置，保留原偏移只供块表使用。
	compressed_ofs = newbl.new_ofs;
      }
    } else {
      // 首块已经回退，后续块全部原样转发。
      compressed = false;
      out = std::move(in);
    }
    // end of compression stuff
  } else {
    // 空输入不新增块，以最后一个压缩块的尾后位置冲刷下游。
    size_t bs = blocks.size();
    compressed_ofs = bs > 0 ? blocks[bs-1].len + blocks[bs-1].new_ofs : logical_offset;
  }

  // 返回下一层的处理结果，最终对象提交由外层写入器另行完成。
  return Pipe::process(std::move(out), compressed_ofs);
}

//----------------RGWGetObj_Decompress---------------------
// 借用请求持有的压缩信息并准备插件，首尾块由范围修正阶段确定。
RGWGetObj_Decompress::RGWGetObj_Decompress(CephContext* cct_, 
                                           RGWCompressionInfo* cs_info_, 
                                           bool partial_content_,
                                           RGWGetObj_Filter* next): RGWGetObj_Filter(next),
                                                                cct(cct_),
                                                                cs_info(cs_info_),
                                                                partial_content(partial_content_),
                                                                q_ofs(0),
                                                                q_len(0),
                                                                cur_ofs(0)
{
  // 必须使用对象记录的算法，当前写入策略可能已改变。
  compressor = Compressor::create(cct, cs_info->compression_type);
  // 构造阶段只记录加载失败，实际处理数据时再返回错误。
  if (!compressor.get())
    lderr(cct) << "Cannot load compressor of type " << cs_info->compression_type << dendl;
}

// 将本次缓冲区切片与上次残块拼接，逐块解压并只交付请求范围。
int RGWGetObj_Decompress::handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len)
{
  ldout(cct, 10) << "Compression for rgw is enabled, decompress part "
      << "bl_ofs=" << bl_ofs << ", bl_len=" << bl_len << dendl;

  // 缺少插件时停止读取，避免把压缩字节泄露为响应正文。
  if (!compressor.get()) {
    // if compressor isn't available - error, because cannot return decompressed data?
    lderr(cct) << "Cannot load compressor of type " << cs_info->compression_type << dendl;
    return -EIO;
  }
  bufferlist out_bl, in_bl, temp_in_bl;
  // 只取本次回调指定的字节区间，后续以局部缓冲区起点为零。
  bl.begin(bl_ofs).copy(bl_len, temp_in_bl);
  bl_ofs = 0;
  int r = 0;
  // 上轮残留的是当前块前缀，必须排在本次新数据之前。
  if (waiting.length() != 0) {
    in_bl.append(waiting);
    in_bl.append(temp_in_bl);        
    // 已把前缀并入输入，清空暂存区供下一处截断使用。
    waiting.clear();
  } else {
    // 无残块时直接移交切片，避免再拼接一次。
    in_bl = std::move(temp_in_bl);
  }
  // 下面的边界判断使用合并后的总字节数。
  bl_len = in_bl.length();
  
  auto iter_in_bl = in_bl.cbegin();
  // 从尚未解压的首块推进到请求覆盖的末块，末块也需处理。
  while (first_block <= last_block) {
    bufferlist tmp;
    // 用块在压缩流中的绝对偏移减去缓冲区起始偏移，得到块在缓冲区内的位置。
    off_t ofs_in_bl = first_block->new_ofs - cur_ofs;
    // 本轮没收齐整个压缩块时，先保存已有部分等待下次回调。
    if (ofs_in_bl + (off_t)first_block->len > bl_len) {
      // not complete block, put it to waiting
      unsigned tail = bl_len - ofs_in_bl;
      // 若前面有无需解压的字节，先移到该块起点。
      if (iter_in_bl.get_off() != ofs_in_bl) {
        iter_in_bl.seek(ofs_in_bl);
      }
      // 仅暂存当前块的前缀，首块迭代器留在原处。
      iter_in_bl.copy(tail, waiting);
      // 抵消末尾统一推进中的暂存长度，使下次基址仍指向该块开头。
      cur_ofs -= tail;
      break;
    }
    // 完整块也要按映射定位，不能假定输入游标始终恰好对齐。
    if (iter_in_bl.get_off() != ofs_in_bl) {
      iter_in_bl.seek(ofs_in_bl);
    }
    // 只截取一个完整压缩块，后面的块留待下一轮。
    iter_in_bl.copy(first_block->len, tmp);
    // 将解压结果追加到本轮输出，沿用写入时保存的插件参数。
    int cr = compressor->decompress(tmp, out_bl, cs_info->compressor_message);
    // 解压失败直接传播插件错误，当前块不再推进。
    if (cr < 0) {
      lderr(cct) << "Decompression failed with exit code " << cr << dendl;
      return cr;
    }
    // 当前块成功后才切换到下一块。
    ++first_block;
    // 扣除首块中请求前的字节后，按网关配置的最大块长分批发送。
    while (out_bl.length() - q_ofs >=
	   static_cast<off_t>(cct->_conf->rgw_max_chunk_size)) {
      // 每次交付还受请求剩余字节数限制，不能把末块多解出的部分发出。
      off_t ch_len = std::min<off_t>(cct->_conf->rgw_max_chunk_size, q_len);
      q_len -= ch_len;
      // 向后续过滤器传入原文缓冲区、跳过的前缀及本次长度。
      r = next->handle_data(out_bl, q_ofs, ch_len);
      // 下游失败立即终止，先前已交付的片段不会在此撤回。
      if (r < 0) {
        lsubdout(cct, rgw, 0) << "handle_data failed with exit code " << r << dendl;
        return r;
      }
      // 删除已跳过及已交付的字节，后续片段无需再跳过首块前缀。
      out_bl.splice(0, q_ofs + ch_len);
      q_ofs = 0;
    }
  }

  // 按合并输入长度推进压缩流位置，残块长度已在上方抵消。
  cur_ofs += bl_len;
  // 本次剩余输出即使不足一整批也可交付，仍以请求余量为上限。
  off_t ch_len = std::min<off_t>(out_bl.length() - q_ofs, q_len);
  // 尚无可用原文时保留跳过量，等待下一次凑齐压缩块。
  if (ch_len > 0) {
    r = next->handle_data(out_bl, q_ofs, ch_len);
    // 尾段发送失败也要向读路径返回下游错误。
    if (r < 0) {
      lsubdout(cct, rgw, 0) << "handle_data failed with exit code " << r << dendl;
      return r;
    }
    // 成功交付后扣减剩余请求量，清除只对首段有效的偏移。
    out_bl.splice(0, q_ofs + ch_len);
    q_len -= ch_len;
    q_ofs = 0;
  }
  return r;
}

// 将原文闭区间投影到覆盖它的完整压缩块，并初始化跨回调状态。
int RGWGetObj_Decompress::fixup_range(off_t& ofs, off_t& end)
{
  // 局部读取按原文偏移选块，整对象读取覆盖整张块表。
  auto result = project_compress_range(ofs, end, *cs_info, partial_content);

  // 保存包含末块的迭代范围，处理数据时逐块推进首迭代器。
  first_block = cs_info->blocks.begin() + result.first_block_idx;
  last_block = cs_info->blocks.begin() + result.last_block_idx;
  // 记录解压后应略过的前缀和应交付的原文字节数。
  q_ofs = result.q_ofs;
  q_len = result.q_len;
  // 输入基址从首个待读压缩块开始，重新定位时丢弃旧残块。
  cur_ofs = result.ofs;
  waiting.clear();

  // 将调用方的范围改为压缩流中的首字节和末字节。
  ofs = result.ofs;
  end = result.end;

  // 继续让下一层修正范围并返回其结果。
  return next->fixup_range(ofs, end);
}

void compression_block::dump(Formatter *f) const
{
  f->dump_unsigned("old_ofs", old_ofs);
  f->dump_unsigned("new_ofs", new_ofs);
  f->dump_unsigned("len", len);
}

void RGWCompressionInfo::dump(Formatter *f) const
{
  f->dump_string("compression_type", compression_type);
  f->dump_unsigned("orig_size", orig_size);
  if (compressor_message) {
    f->dump_int("compressor_message", *compressor_message);
  }
  ::encode_json("blocks", blocks, f);
}

list<RGWCompressionInfo> RGWCompressionInfo::generate_test_instances()
{
  list<RGWCompressionInfo> o;
  RGWCompressionInfo i;
  i.compression_type = "type";
  i.orig_size = 1024;
  i.blocks.push_back(compression_block());
  i.blocks.back().old_ofs = 0;
  i.blocks.back().new_ofs = 0;
  i.blocks.back().len = 1024;
  o.push_back(std::move(i));
  return o;
}
