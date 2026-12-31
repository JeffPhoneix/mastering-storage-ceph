// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/crypto/CryptoObjectDispatch.h"
#include "include/ceph_assert.h"
#include "include/neorados/RADOS.hpp"
#include "common/dout.h"
#include "osdc/Striper.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/crypto/CryptoInterface.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::CryptoObjectDispatch: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace crypto {

using librbd::util::create_context_callback;
using librbd::util::data_object_name;

// 将对象坐标反向映射为加密所需的数据区相对字节偏移。
template <typename I>
uint64_t get_file_offset(I* image_ctx, uint64_t object_no,
                         uint64_t object_off) {
  // 先按条带布局还原原始镜像位置，再扣除格式头占用的空间。
  auto off = io::util::raw_to_area_offset(
      *image_ctx, Striper::get_file_offset(image_ctx->cct, &image_ctx->layout,
                                           object_no, object_off));
  // 调用者应已排除头部对象，头部偏移不能用于计算数据块位置。
  ceph_assert(off.second == io::ImageArea::DATA);
  return off.first;
}

// 对齐读先获取本对象密文，缺失时才按原请求策略尝试父镜像。
template <typename I>
struct C_AlignedObjectReadRequest : public Context {
    // 用当前镜像反算条带位置并查询父链。
    I* image_ctx;
    // 借用本镜像的接口，仅用于解密本层返回的密文。
    CryptoInterface* crypto;
    // 同一批区间所属的对象编号。
    uint64_t object_no;
    // 借用上层区间列表，下层填入密文后在原条目中替换为明文。
    io::ReadExtents* extents;
    // 保留读取快照，回退时据此计算父镜像重叠范围。
    IOContext io_context;
    // 将原请求的跟踪关系延续到父镜像读。
    const ZTracer::Trace parent_trace;
    // 可选的对象版本输出，供读改写校验。
    uint64_t* version;
    // 保存外层分派回调，直到本地解密或父读结束。
    Context* on_finish;
    // 指向待发送的下层读规格，其完成路径负责释放它。
    io::ObjectDispatchSpec* req;
    // 记录原调用方是否禁止回退，区别于强制传给下层的标志。
    bool disable_read_from_parent;

    // 构造只读当前对象的子请求，使父层数据不会用子层密钥解密。
    C_AlignedObjectReadRequest(
            I* image_ctx, CryptoInterface* crypto,
            uint64_t object_no, io::ReadExtents* extents, IOContext io_context,
            int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
            uint64_t* version, int* object_dispatch_flags,
            Context* on_dispatched
            ) : image_ctx(image_ctx), crypto(crypto), object_no(object_no),
                extents(extents), io_context(io_context),
                parent_trace(parent_trace), version(version),
                on_finish(on_dispatched) {
      // 先保存调用者传入的限制，读改写依赖真实的对象缺失结果。
      disable_read_from_parent =
              ((read_flags & io::READ_FLAG_DISABLE_READ_FROM_PARENT) != 0);
      // 禁止下层自动读父镜像，缺失时由本层选择后续路径。
      read_flags |= io::READ_FLAG_DISABLE_READ_FROM_PARENT;

      // 本地读先回到解密步骤，不能直接完成外层请求。
      auto ctx = create_context_callback<
              C_AlignedObjectReadRequest<I>,
              &C_AlignedObjectReadRequest<I>::handle_read>(this);

      // 分派器从给定层之后查找，指定加密层可避免重复进入自身。
      req = io::ObjectDispatchSpec::create_read(
              image_ctx, io::OBJECT_DISPATCH_LAYER_CRYPTO, object_no,
              extents, io_context, op_flags, read_flags, parent_trace,
              version, ctx);
    }

    // 提交已绑定解密回调的密文读。
    void send() {
      req->send();
    }

    // 将本次读取的字节数或错误交回原对象分派流程。
    void finish(int r) override {
      ldout(image_ctx->cct, 20) << "aligned read r=" << r << dendl;
      on_finish->complete(r);
    }

    // 解密成功的本地读，或把缺失对象转交父镜像路径。
    void handle_read(int r) {
      auto cct = image_ctx->cct;
      ldout(cct, 20) << "aligned read r=" << r << dendl;
      // 只有下层读成功时才可消费返回的缓冲链。
      if (r >= 0) {
        // 重新按逻辑区间长度统计，稀疏缓冲链可能更短。
        r = 0;
        // 每段起点独立映射到数据区，不能沿用前一段的末尾。
        for (auto& extent: *extents) {
          // 解密并同步更新该段的稀疏区间表。
          auto crypto_ret = crypto->decrypt_aligned_extent(
              extent, get_file_offset(image_ctx, object_no, extent.offset));
          // 任一段失败就用负错误覆盖此前累计长度并停止。
          if (crypto_ret != 0) {
            ceph_assert(crypto_ret < 0);
            r = crypto_ret;
            break;
          }
          // 空洞也占用请求范围，按逻辑字节数计入结果。
          r += extent.length;
        }
      }

      // 仅缺失且原调用方允许回退时才尝试父读。
      if (r == -ENOENT && !disable_read_from_parent) {
        // 按快照重叠范围发起父镜像读，结果直接完成本上下文，无需再用子层解密。
        io::util::read_parent<I>(
                image_ctx, object_no, extents,
                io_context->get_read_snap(),
                parent_trace, this);
      } else {
        // 无需回退时直接传递本地字节数或错误。
        complete(r);
      }
    }
};

// 先扩大读取范围取得整块明文，再恢复上层请求的精确边界。
template <typename I>
struct C_UnalignedObjectReadRequest : public Context {
    // 保留完成阶段使用的日志环境。
    CephContext* cct;
    // 原始区间提供裁剪边界并接收最终明文。
    io::ReadExtents* extents;
    // 在所有区间裁剪完成后通知原对象请求。
    Context* on_finish;
    // 扩展后的临时列表与原列表按下标一一对应。
    io::ReadExtents aligned_extents;
    // 发送后由子请求的分派完成路径释放规格。
    io::ObjectDispatchSpec* req;

    // 让扩展后的请求重新经过加密层，复用对齐读及父读逻辑。
    C_UnalignedObjectReadRequest(
            I* image_ctx, CryptoInterface* crypto,
            uint64_t object_no, io::ReadExtents* extents, IOContext io_context,
            int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
            uint64_t* version, int* object_dispatch_flags,
            Context* on_dispatched) : cct(image_ctx->cct), extents(extents),
                                      on_finish(on_dispatched) {
      // 每段单独扩展，保持顺序供完成时取回。
      crypto->align_extents(*extents, &aligned_extents);

      // send the aligned read back to get decrypted
      // 从加密层前一层之后开始分派，整批对齐后会进入对齐读分支。
      req = io::ObjectDispatchSpec::create_read(
              image_ctx,
              io::util::get_previous_layer(io::OBJECT_DISPATCH_LAYER_CRYPTO),
              object_no, &aligned_extents, io_context, op_flags, read_flags,
              parent_trace, version, this);
    }

    // 发送扩展读，本上下文在子请求结束时接收结果。
    void send() {
      req->send();
    }

    // 去除为解密多读的首尾字节，同时保留稀疏结果的位置关系。
    void remove_alignment_data() {
      // 逐对处理原请求与其扩展结果，重叠区间也分别裁剪。
      for (uint64_t i = 0; i < extents->size(); ++i) {
        auto& extent = (*extents)[i];
        auto& aligned_extent = aligned_extents[i];
        // 没有稀疏表时可直接按连续缓冲区的相对偏移截取。
        if (aligned_extent.extent_map.empty()) {
          // 扩展起点到原起点之间的字节只用于对齐。
          uint64_t cut_offset = extent.offset - aligned_extent.offset;
          // 只需补足到原请求末尾，扩展尾部无需返回。
          int64_t padding_count =
                  cut_offset + extent.length - aligned_extent.bl.length();
          // 连续结果过短时以明文零填补缺口。
          if (padding_count > 0) {
            aligned_extent.bl.append_zero(padding_count);
          }
          // 将原范围内的字节移入对应结果。
          aligned_extent.bl.splice(cut_offset, extent.length, &extent.bl);
        } else {
          // 稀疏表使用对象偏移，缓冲链却只紧凑存放有数据的片段。
          for (auto [off, len]: aligned_extent.extent_map) {
            ceph::bufferlist tmp;
            // 先消耗完整片段，即使随后跳过也不会错位读取下一段。
            aligned_extent.bl.splice(0, len, &tmp);

            uint64_t bytes_to_skip = 0;
            // 片段从原请求之前开始时，计算应丢弃的前缀。
            if (off < extent.offset) {
              bytes_to_skip = extent.offset - off;
              // 整段落在左边界之前就不产生结果条目。
              if (len <= bytes_to_skip) {
                continue;
              }
              // 将起点推进到原请求内，同时缩短可用长度。
              off += bytes_to_skip;
              len -= bytes_to_skip;
            }

            // 将保留长度限制到请求的右开端点。
            len = std::min(len, extent.offset + extent.length - off);
            // 恰好止于边界的空交集无需登记。
            if (len == 0) {
              continue;
            }

            // 只输出有内容的交集，缓冲链与位置表必须同步追加。
            if (len > 0) {
              // 临时链仍含前缀，从跳过位置开始取明文。
              tmp.splice(bytes_to_skip, len, &extent.bl);
              // 记录裁剪后的对象偏移，供上层重排稀疏数据。
              extent.extent_map.emplace_back(off, len);
            }
          }
        }
      }
    }

    // 将扩展读结果折算回原始请求的完成长度。
    void finish(int r) override {
      ldout(cct, 20) << "unaligned read r=" << r << dendl;
      // 子请求失败时不裁剪可能只填了一部分的缓冲区。
      if (r >= 0) {
        // 成功后先恢复调用者的区间内容。
        remove_alignment_data();

        r = 0;
        // 只汇总原始长度，避免把额外读取的对齐字节上报。
        for (auto& extent: *extents) {
          r += extent.length;
        }
      }
      // 将裁剪后的逻辑长度或原错误送回外层。
      on_finish->complete(r);
    }
};

// 用带条件的整块写提交明文读改写，比较写也共用这条路径。
template <typename I>
struct C_UnalignedObjectWriteRequest : public Context {
    // 借用目标镜像，缺失时通过它判断是否需要从父层复制。
    I* image_ctx;
    // 用同一加密块大小计算读边界与最终写起点。
    CryptoInterface* crypto;
    // 读取旧值和条件写入必须针对同一对象。
    uint64_t object_no;
    // 原写入起点，以对象内字节计，重试时仍沿用。
    uint64_t object_off;
    // 保存本次要覆盖的明文，重试时重新拼接两端。
    ceph::bufferlist data;
    // 非空时保存调用方期望的旧明文。
    ceph::bufferlist cmp_data;
    // 可选输出，记录首个失配字节相对比较起点的位置。
    uint64_t* mismatch_offset;
    // 读旧值、触发复制及写回时沿用同一输入输出上下文。
    IOContext io_context;
    // 原操作提示随最终写下传，补读时另用零值。
    int op_flags;
    // 保存调用方的写标志，用于区分显式独占创建与内部防冲突条件。
    int write_flags;
    // 调用方指定的版本约束，缺省时才可对版本落后自动重试。
    std::optional<uint64_t> assert_version;
    // 将补读和写回关联到同一上层跟踪记录。
    const ZTracer::Trace parent_trace;
    // 借用外层分派标志指针，重建请求时继续传递。
    int* object_dispatch_flags;
    // 可选日志事务号指针，构造写规格时为空则传零。
    uint64_t* journal_tid;
    // 指向原分派回调，重试时也可能指向前一轮请求。
    Context* on_finish;
    // 允许缺失时尝试复制父数据，复制成功后的下一轮关闭此选项。
    bool may_copyup;
    // 暂存旧前缀、新数据和旧后缀拼成的整块明文。
    ceph::bufferlist aligned_data;
    // 依次存放需要的前缀、后缀和可选比较区间。
    io::ReadExtents extents;
    // 补读返回的对象版本，用作现有对象的写入断言。
    uint64_t version;
    // 补读子请求在完成时将控制权交给本轮读改写。
    C_UnalignedObjectReadRequest<I>* read_req;
    // 记录本轮是否读到子对象，决定写回使用版本还是独占创建。
    bool object_exists;

    // 从原始写范围推导要保留或比较的旧明文字节。
    C_UnalignedObjectWriteRequest(
            I* image_ctx, CryptoInterface* crypto,
            uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
            ceph::bufferlist&& cmp_data, uint64_t* mismatch_offset,
            IOContext io_context, int op_flags, int write_flags,
            std::optional<uint64_t> assert_version,
            const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
            uint64_t* journal_tid, Context* on_dispatched, bool may_copyup
            ) : image_ctx(image_ctx), crypto(crypto), object_no(object_no),
                object_off(object_off), data(data), cmp_data(cmp_data),
                mismatch_offset(mismatch_offset), io_context(io_context),
                op_flags(op_flags), write_flags(write_flags),
                assert_version(assert_version), parent_trace(parent_trace),
                object_dispatch_flags(object_dispatch_flags),
                journal_tid(journal_tid), on_finish(on_dispatched),
                may_copyup(may_copyup) {
      // build read extents
      // 只请求新数据未覆盖的两端，对齐读会自行扩展到整块。
      auto [pre_align, post_align] = crypto->get_pre_and_post_align(
              object_off, data.length());
      // 起点位于块内时保留块首至写入起点的前缀。
      if (pre_align != 0) {
        extents.emplace_back(object_off - pre_align, pre_align);
      }
      // 写入未到块尾时保留右开端点之后的后缀。
      if (post_align != 0) {
        extents.emplace_back(object_off + data.length(), post_align);
      }
      // 比较区间始终放在末项，校验后移除以免干扰后缀定位。
      if (cmp_data.length() != 0) {
        extents.emplace_back(object_off, cmp_data.length());
      }

      // 补读结束后先检查对象状态，再决定是否能组装写入。
      auto ctx = create_context_callback<
              C_UnalignedObjectWriteRequest<I>,
              &C_UnalignedObjectWriteRequest<I>::handle_read>(this);

      // 禁止直接回退父读，同时取回子对象版本，以便区分缺失和已存在。
      read_req = new C_UnalignedObjectReadRequest<I>(
              image_ctx, crypto, object_no, &extents, io_context,
              0, io::READ_FLAG_DISABLE_READ_FROM_PARENT, parent_trace,
              &version, 0, ctx);
    }

    // 先读旧明文，写回须等本轮所有前置条件通过。
    void send() {
      read_req->send();
    }

    // 检查比较写要求，返回假表示已完成失败通知。
    bool check_cmp_data() {
      // 普通写没有期望旧值，可直接通过。
      if (cmp_data.length() == 0) {
        return true;
      }

      // 最后一段专供比较，不属于待保留的首尾数据。
      auto& cmp_extent = extents.back();
      // 将稀疏空洞补成明文零，才能逐字节比对整个区间。
      io::util::unsparsify(image_ctx->cct, &cmp_extent.bl,
                           cmp_extent.extent_map, cmp_extent.offset,
                           cmp_extent.length);

      // 用可选值区分完全匹配和第零字节就失配。
      std::optional<uint64_t> found_mismatch = std::nullopt;

      // 两个迭代器分别遍历期望值与本轮读出的明文。
      auto it1 = cmp_data.cbegin();
      auto it2 = cmp_extent.bl.cbegin();
      // 同步推进，遇到首个不同字节即停。
      for (uint64_t idx = 0; idx < cmp_data.length(); ++idx) {
        // 记录相对下标，不能加上对象内的写偏移。
        if (*it1 != *it2) {
          found_mismatch = std::make_optional(idx);
          break;
        }
        ++it1;
        ++it2;
      }

      // 移除比较项，让后续拼接看到的末项恢复为可选后缀。
      extents.pop_back();

      // 有失配时不得继续提交写入。
      if (found_mismatch.has_value()) {
        // 仅在调用方提供输出位置时回填下标。
        if (mismatch_offset != nullptr) {
          *mismatch_offset = found_mismatch.value();
        }
        // 先完成比较失败通知，调用方据返回假立即停止。
        complete(-EILSEQ);
        return false;
      }

      return true;
    }

    // 在合并内部写标志前检查调用方是否只允许新建对象。
    bool check_create_exclusive() {
      bool exclusive =
              ((write_flags & io::OBJECT_WRITE_FLAG_CREATE_EXCLUSIVE) != 0);
      // 已读到对象时显式独占创建必然失败，直接返回已存在。
      if (exclusive && object_exists) {
        complete(-EEXIST);
        return false;
      }
      return true;
    }

    // 校验调用方指定的版本，写回时还要防止读后发生并发修改。
    bool check_version() {
      int r = 0;
      // 未指定版本时不限制本轮读到的版本。
      if (assert_version.has_value()) {
        // 对象不存在就无法满足显式版本断言。
        if (!object_exists) {
          r = -ENOENT;
        // 期望版本小于实测版本，报告请求版本已落后。
        } else if (assert_version.value() < version) {
          r = -ERANGE;
        // 期望版本大于实测版本，报告尚未达到指定版本。
        } else if (assert_version.value() > version) {
          r = -EOVERFLOW;
        }
      }

      // 断言失败已完成原请求，外层不得继续拼接或提交。
      if (r != 0) {
        complete(r);
        return false;
      }
      return true;
    }

    // 将未覆盖的旧明文和新数据按对象内顺序拼成整块。
    void build_aligned_data() {
      // 根据原始写范围重新求两端长度，确定哪些补读条目存在。
      auto [pre_align, post_align] = crypto->get_pre_and_post_align(
              object_off, data.length());
      // 需要前缀时第一项一定对应块首。
      if (pre_align != 0) {
        auto &extent = extents.front();
        // 先将前缀空洞还原为零，缺失对象同样按零补齐。
        io::util::unsparsify(image_ctx->cct, &extent.bl, extent.extent_map,
                             extent.offset, extent.length);
        // 将前缀移到输出开头，保留其块内位置。
        extent.bl.splice(0, pre_align, &aligned_data);
      }
      // 追加原始明文，保留原缓冲链供冲突后重新组装。
      aligned_data.append(data);
      // 需要后缀时比较项已移除，可直接取末项。
      if (post_align != 0) {
        auto &extent = extents.back();
        // 展开末段的稀疏布局，保证拼接后恰到块尾。
        io::util::unsparsify(image_ctx->cct, &extent.bl, extent.extent_map,
                             extent.offset, extent.length);
        // 只接回写入范围之外的尾部字节。
        extent.bl.splice(0, post_align, &aligned_data);
      }
    }

    // 父数据复制完成后须重新获取子对象内容和版本。
    void handle_copyup(int r) {
      ldout(image_ctx->cct, 20) << "r=" << r << dendl;
      // 复制失败时不能假定旧数据全为零，直接结束。
      if (r < 0) {
        complete(r);
      } else {
        // 新一轮禁用再次复制，防止持续缺失时反复触发。
        restart_request(false);
      }
    }

    // 根据本轮补读结果选择复制、报错或受条件保护的写回。
    void handle_read(int r) {
      ldout(image_ctx->cct, 20) << "unaligned write r=" << r << dendl;

      // 禁止父读后，缺失表示未读到本层对象。
      if (r == -ENOENT) {
        // 只有允许复制的轮次才为父数据准备回调。
        if (may_copyup) {
          // 若复制请求接管回调，后续将从复制完成处重新开始。
          auto ctx = create_context_callback<
                  C_UnalignedObjectWriteRequest<I>,
                  &C_UnalignedObjectWriteRequest<I>::handle_copyup>(this);
          // 借助空写检查父层重叠，返回真表示已发起请求。
          if (io::util::trigger_copyup(
                  image_ctx, object_no, io_context, ctx)) {
            // 异步复制接管后，本轮不能用缺失结果直接写回。
            return;
          }
          // 未触发复制时回调无人接管，由本轮释放。
          delete ctx;
        }
        // 记录对象缺失，随后以独占创建防止覆盖并发创建的对象。
        object_exists = false;
      // 其他读错误不允许按空洞补零，原样结束请求。
      } else if (r < 0) {
        complete(r);
        return;
      } else {
        // 读成功时以后端返回的版本保护旧数据。
        object_exists = true;
      }

      // 依次检查显式创建、版本和明文比较，首个失败已完成通知。
      if (!check_create_exclusive() || !check_version() || !check_cmp_data()) {
        return;
      }

      // 所有约束通过后才拼接本轮读到的首尾数据。
      build_aligned_data();

      // 写回起点回退至首块边界，与拼出的长度配套。
      auto aligned_off = crypto->align(object_off, data.length()).first;
      // 保留原标志副本，内部增加的条件不能改变重试语义。
      auto new_write_flags = write_flags;
      // 对已有对象要求写入时版本仍等于本次读取值。
      // 缺失路径也先读取此字段再清空断言，不能据此推断缺失时下层一定回填了版本。
      auto new_assert_version = std::make_optional(version);
      // 缺失对象改用独占创建，并清除不适用的版本断言。
      if (!object_exists) {
        new_write_flags |=  io::OBJECT_WRITE_FLAG_CREATE_EXCLUSIVE;
        new_assert_version = std::nullopt;
      }

      // 由写回结果判断是否需要丢弃本轮合并结果重新读取。
      auto ctx = create_context_callback<
              C_UnalignedObjectWriteRequest<I>,
              &C_UnalignedObjectWriteRequest<I>::handle_write>(this);

      // send back aligned write back to get encrypted and committed
      // 从加密层前一层重新分派整块明文，沿用原事务号或以零表示未提供。
      auto write_req = io::ObjectDispatchSpec::create_write(
              image_ctx,
              io::util::get_previous_layer(io::OBJECT_DISPATCH_LAYER_CRYPTO),
              object_no, aligned_off, std::move(aligned_data), io_context,
              op_flags, new_write_flags, new_assert_version,
              journal_tid == nullptr ? 0 : *journal_tid, parent_trace, ctx);
      // 等条件写返回后才决定本轮是否完成。
      write_req->send();
    }

    // 建立全新一轮读改写，重新获取旧字节、比较结果和版本。
    void restart_request(bool may_copyup) {
      // 传入原始写数据及调用者约束，以当前请求作为新一轮完成回调。
      auto req = new C_UnalignedObjectWriteRequest<I>(
              image_ctx, crypto, object_no, object_off,
              std::move(data), std::move(cmp_data),
              mismatch_offset, io_context, op_flags, write_flags,
              assert_version, parent_trace,
              object_dispatch_flags, journal_tid, this, may_copyup);
      // 后续结果沿回调链返回，本轮不提前通知外层。
      req->send();
    }

    // 仅对内部附加条件引起的特定冲突重新补读。
    void handle_write(int r) {
      ldout(image_ctx->cct, 20) << "r=" << r << dendl;
      // 检查原始标志，避免把内部独占创建误当成用户要求。
      bool exclusive = write_flags & io::OBJECT_WRITE_FLAG_CREATE_EXCLUSIVE;
      bool restart = false;
      // 版本已落后且调用方未固定版本时，可读取新值再合并。
      if (r == -ERANGE && !assert_version.has_value()) {
        restart = true;
      // 对象被抢先创建且原请求允许覆盖时，可转为读取已有对象。
      } else if (r == -EEXIST && !exclusive) {
        restart = true;
      }

      // 重试保留本轮的复制许可，不能重新开启已关闭的复制路径。
      if (restart) {
        restart_request(may_copyup);
      } else {
        // 成功、显式约束冲突和其他错误均直接结束。
        complete(r);
      }
    }

    // 把最终状态逐轮传回，最外层再完成对象分派。
    void finish(int r) override {
      ldout(image_ctx->cct, 20) << "unaligned write r=" << r << dendl;
      on_finish->complete(r);
    }
};

// 构造时按布局一次算出格式头与数据对象的分界。
template <typename I>
CryptoObjectDispatch<I>::CryptoObjectDispatch(
    I* image_ctx, CryptoInterface* crypto)
  : m_image_ctx(image_ctx), m_crypto(crypto) {
  // 将头部的字节长度换成占用对象数，后续按对象编号判断。
  m_data_offset_object_no = Striper::get_num_objects(image_ctx->layout,
                                                     crypto->get_data_offset());
}

// 本层没有单独的关闭队列，立即向分派器报告成功。
template <typename I>
void CryptoObjectDispatch<I>::shut_down(Context* on_finish) {
  on_finish->complete(0);
}

// 接管数据对象读取，按整批区间的对齐情况选择子请求。
template <typename I>
bool CryptoObjectDispatch<I>::read(
    uint64_t object_no, io::ReadExtents* extents, IOContext io_context,
    int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
    uint64_t* version, int* object_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  // 头部对象保留原始内容，返回假让后续层直接读取。
  if (object_no < m_data_offset_object_no) {
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << *extents << dendl;
  // 进入数据路径时必须已有可用的加密实现。
  ceph_assert(m_crypto != nullptr);

  // 原读请求由子请求回调结束，不能再向下重复发送原读。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  // 每段均覆盖完整块时直接发起下层密文读。
  if (m_crypto->is_aligned(*extents)) {
    auto req = new C_AlignedObjectReadRequest<I>(
            m_image_ctx, m_crypto, object_no, extents, io_context,
            op_flags, read_flags, parent_trace, version, object_dispatch_flags,
            on_dispatched);
    // 由对齐读完成解密及必要的父读回退。
    req->send();
  } else {
    // 任一段未对齐就为整批准备临时区间。
    auto req = new C_UnalignedObjectReadRequest<I>(
            m_image_ctx, m_crypto, object_no, extents, io_context,
            op_flags, read_flags, parent_trace, version, object_dispatch_flags,
            on_dispatched);
    // 提交扩展读，明文裁剪完成后再通知调用者。
    req->send();
  }

  // 返回真表示已接管分派，实际结果由回调给出。
  return true;
}

// 整块写沿原请求继续，部分块写则由新请求保留未覆盖的旧字节。
template <typename I>
bool CryptoObjectDispatch<I>::write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
    IOContext io_context, int op_flags, int write_flags,
    std::optional<uint64_t> assert_version,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 格式头必须按原始字节写入，跳过数据区变换。
  if (object_no < m_data_offset_object_no) {
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << data.length() << dendl;
  // 数据对象的两条写路径都依赖已加载的加密接口。
  ceph_assert(m_crypto != nullptr);

  // 起点与长度均满足块要求时无需补读。
  if (m_crypto->is_aligned(object_off, data.length())) {
    // 使用数据区位置加密原请求的缓冲链，使后续层接收密文。
    auto r = m_crypto->encrypt(
        &data, get_file_offset(m_image_ctx, object_no, object_off));
    // 只有成功才允许继续向下分派，失败则结束当前请求。
    *dispatch_result = r == 0 ? io::DISPATCH_RESULT_CONTINUE
                              : io::DISPATCH_RESULT_COMPLETE;
    // 这里通知的是加密步骤结果，成功时后端写入仍在后面。
    on_dispatched->complete(r);
  } else {
    // 原请求等待读改写的最终回调，不直接提交部分块。
    *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
    // 普通写没有比较数据，保留原版本约束并允许首次缺失时复制父数据。
    auto req = new C_UnalignedObjectWriteRequest<I>(
            m_image_ctx, m_crypto, object_no, object_off, std::move(data), {},
            nullptr, io_context, op_flags, write_flags, assert_version,
            parent_trace, object_dispatch_flags, journal_tid, on_dispatched,
            true);
    // 先发起补读，最终整块写将重新进入本层。
    req->send();
  }

  // 两条数据写路径都已负责推进原分派回调。
  return true;
}

// 将重复明文展开为普通写，避免在不同块位置复用同一段密文。
template <typename I>
bool CryptoObjectDispatch<I>::write_same(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    io::LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
    IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 头部对象交由后续层执行原有重复写。
  if (object_no < m_data_offset_object_no) {
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << object_len << dendl;
  // 展开后的普通写仍依赖当前加密层。
  ceph_assert(m_crypto != nullptr);

  // convert to regular write
  // 用对象内范围和原缓冲片段映射恢复重复模式的起始位置。
  io::LightweightObjectExtent extent(object_no, object_off, object_len, 0);
  // 移入各片段的源偏移与长度，供跨片段展开使用。
  extent.buffer_extents = std::move(buffer_extents);

  bufferlist ws_data;
  // 强制逐段展开，即使片段恰好按模式长度对齐也生成完整明文。
  io::util::assemble_write_same_extent(extent, data, &ws_data, true);

  // 普通写结束时将结果转交原重复写的分派回调。
  auto ctx = new LambdaContext(
      [on_finish_ctx=on_dispatched](int r) {
          on_finish_ctx->complete(r);
      });

  // 原重复写到此由替代请求接管。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  // 重新经过加密层的普通写分支，不附加版本断言或日志事务号。
  auto req = io::ObjectDispatchSpec::create_write(
          m_image_ctx,
          io::util::get_previous_layer(io::OBJECT_DISPATCH_LAYER_CRYPTO),
          object_no, object_off, std::move(ws_data), io_context, op_flags, 0,
          std::nullopt, 0, parent_trace, ctx);
  // 由普通写按实际范围选择整块或读改写路径。
  req->send();
  return true;
}

// 比较必须在明文上完成，即便范围对齐也需要先读旧值。
template <typename I>
bool CryptoObjectDispatch<I>::compare_and_write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
    ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
    int* object_dispatch_flags, uint64_t* journal_tid,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  // 头部对象不使用数据密钥，保留原比较写操作。
  if (object_no < m_data_offset_object_no) {
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << write_data.length()
                 << dendl;
  // 比较前需要用当前接口还原旧明文。
  ceph_assert(m_crypto != nullptr);

  // 原比较写等待读改写完成，不能再向下提交一次比较。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  // 同时传入期望值和新值，失配位置由补读后的比较步骤填写。
  auto req = new C_UnalignedObjectWriteRequest<I>(
          m_image_ctx, m_crypto, object_no, object_off, std::move(write_data),
          std::move(cmp_data), mismatch_offset, io_context, op_flags, 0,
          std::nullopt, parent_trace, object_dispatch_flags, journal_tid,
          on_dispatched, true);
  // 启动补读，写回时用版本或独占创建保护比较结果。
  req->send();

  return true;
}

// 将数据区丢弃转成逻辑写零，让后续读取解密得到零。
template <typename I>
bool CryptoObjectDispatch<I>::discard(
        uint64_t object_no, uint64_t object_off, uint64_t object_len,
        IOContext io_context, int discard_flags,
        const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
        uint64_t* journal_tid, io::DispatchResult* dispatch_result,
        Context** on_finish, Context* on_dispatched) {
  // 对格式头保留后续层原有的丢弃语义。
  if (object_no < m_data_offset_object_no) {
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << object_len << dendl;
  // 数据区写零也需要按实际块位置加密。
  ceph_assert(m_crypto != nullptr);

  // convert to write-same
  // 用替代写的结果完成原丢弃请求。
  auto ctx = new LambdaContext(
      [on_finish_ctx=on_dispatched](int r) {
          on_finish_ctx->complete(r);
      });

  bufferlist bl;
  // 四千零九十六字节只是重复零模式的长度，实际覆盖长度由对象区间决定。
  const int buffer_size = 4096;
  // 先构造明文零模式，密文由后续普通写生成。
  bl.append_zero(buffer_size);

  // 接管原丢弃请求，不再向下发出物理丢弃。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  // 从加密层之前提交重复写，单个缓冲区映射覆盖整个目标范围。
  // 此处将对象分派标志传入操作标志参数，日志事务号传零，未沿用丢弃标志。
  auto req = io::ObjectDispatchSpec::create_write_same(
          m_image_ctx,
          io::util::get_previous_layer(io::OBJECT_DISPATCH_LAYER_CRYPTO),
          object_no, object_off, object_len, {{0, object_len}}, std::move(bl),
          io_context, *object_dispatch_flags, 0, parent_trace, ctx);
  // 由重复写展开明文后再进入普通写流程。
  req->send();
  return true;
}

// 在复制到子对象前，按快照顺序将稀疏变化改写成目标镜像的密文。
template <typename I>
int CryptoObjectDispatch<I>::prepare_copyup(
        uint64_t object_no,
        io::SnapshotSparseBufferlist* snapshot_sparse_bufferlist) {
  // 头部对象无需转换，原样保留输入并返回成功。
  if (object_no < m_data_offset_object_no) {
    return 0;
  }

  // 跨快照保留整对象明文，为局部变化补足同一块内的旧字节。
  ceph::bufferlist current_bl;
  // 从全零对象开始，后续每轮只覆盖该快照给出的变化。
  current_bl.append_zero(m_image_ctx->get_object_size());

  // 沿容器顺序累积各快照状态，未变化的范围沿用上一轮明文。
  for (auto& [key, extent_map]: *snapshot_sparse_bufferlist) {
    // update current_bl with data from extent_map
    // 先应用本轮全部变化，避免同一加密块遗漏另一片段的更新。
    for (auto& extent : extent_map) {
      auto &sbe = extent.get_val();
      // 数据段按对象内偏移覆盖原有明文。
      if (sbe.state == io::SPARSE_EXTENT_STATE_DATA) {
        current_bl.begin(extent.get_off()).copy_in(extent.get_len(), sbe.bl);
      // 显式置零必须擦除前一轮留下的内容。
      } else if (sbe.state == io::SPARSE_EXTENT_STATE_ZEROED) {
        ceph::bufferlist zeros;
        // 按变化区间长度准备零字节。
        zeros.append_zero(extent.get_len());
        // 只覆盖该区间，其余明文继续保留。
        current_bl.begin(extent.get_off()).copy_in(extent.get_len(), zeros);
      }
    }

    // encrypt
    // 本轮密文另建稀疏表，避免改写正在遍历的源表。
    io::SparseBufferlist encrypted_sparse_bufferlist;
    // 再遍历变化范围，从更新后的整对象明文提取对应加密块。
    for (auto& extent : extent_map) {
      // 向两端扩展到块边界，额外字节取自累计的明文状态。
      auto [aligned_off, aligned_len] = m_crypto->align(
              extent.get_off(), extent.get_len());

      // 按条带布局拆回镜像区间，连续对象字节可能对应不连续的镜像位置。
      auto [image_extents, _] = io::util::object_to_area_extents(
          m_image_ctx, object_no, {{aligned_off, aligned_len}});

      // 按对象顺序拼接本范围各镜像片段的密文。
      ceph::bufferlist encrypted_bl;
      // 记录已从对齐对象范围取走的字节数。
      uint64_t position = 0;
      // 每个镜像片段使用自己的数据区偏移确定加密起点。
      for (auto [image_offset, image_length]: image_extents) {
        ceph::bufferlist aligned_bl;
        // 从对象坐标取明文，不能把镜像偏移用作对象缓冲链下标。
        aligned_bl.substr_of(current_bl, aligned_off + position, image_length);
        // 分离片段存储，保留后续快照还要使用的明文基底。
        aligned_bl.rebuild(); // to deep copy aligned_bl from current_bl
        // 下一段在对象缓冲链中紧接当前片段。
        position += image_length;

        // 按该条带在镜像中的真实位置加密。
        auto r = m_crypto->encrypt(&aligned_bl, image_offset);
        // 出错即停止，本轮源表尚未替换，先前快照已完成的替换不会撤销。
        if (r != 0) {
          return r;
        }

        // 按原对象内顺序汇集各条带的密文。
        encrypted_bl.append(aligned_bl);
      }

      // 即使原变化是置零，也要把加密后的整块作为实际数据登记。
      encrypted_sparse_bufferlist.insert(
        aligned_off, aligned_len, {io::SPARSE_EXTENT_STATE_DATA, aligned_len,
                                   std::move(encrypted_bl)});
    }

    // replace original plaintext sparse bufferlist with encrypted one
    // 本轮所有片段成功后才移除原明文区间。
    extent_map.clear();
    // 将新密文表交回调用方，下一轮仍从累计明文继续。
    extent_map.insert(std::move(encrypted_sparse_bufferlist));
  }

  // 全部快照转换成功后才允许调用方继续复制。
  return 0;
}

} // namespace crypto
} // namespace librbd

template class librbd::crypto::CryptoObjectDispatch<librbd::ImageCtx>;
