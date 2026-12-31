// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_QCOW_FORMAT_H
#define CEPH_LIBRBD_MIGRATION_QCOW_FORMAT_H

#include "include/int_types.h"
#include "librbd/Types.h"
#include "librbd/migration/FormatInterface.h"
#include "librbd/migration/QCOW.h"
#include "acconfig.h"
#include "json_spirit/json_spirit.h"
#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>
#include <boost/iostreams/filter/zlib.hpp>
#include <deque>
#include <vector>
#include <memory>

struct Context;

namespace librbd {

struct AsioEngine;
struct ImageCtx;

namespace migration {

template <typename> struct SourceSpecBuilder;
struct StreamInterface;

namespace qcow_format {

// 一级和二级映射共用同一表结构，支持整表转换和按项读取。
struct LookupTable {
  // 头部尚未解析时先保留空表。
  LookupTable() {}
  // 缓存装入二级表前按簇布局确定表项数。
  LookupTable(uint32_t size) : size(size) {}

  // 拥有从流读回的表字节，转换字节序时原地修改。
  bufferlist bl;
  // 指向连续缓冲中的首项，尚未初始化时为空。
  uint64_t* cluster_offsets = nullptr;
  // 记录八字节表项的个数，读流时才换算为字节。
  uint32_t size = 0;
  // 为真表示整张表已转为主机字节序。
  bool decoded = false;

  // 取得可按下标访问的连续表存储，不转换字节序。
  void init();
  // 将大端表项原地转换一次，后续整表请求可复用。
  void decode();
};

} // namespace qcow_format

// 从单个 QCOW 流为当前镜像和内部快照提供只读映射。
template <typename ImageCtxT>
class QCOWFormat : public FormatInterface {
public:
  // 创建格式对象，文件探测留给打开阶段。
  static QCOWFormat* create(
      ImageCtxT* image_ctx, const json_spirit::mObject& json_object,
      const SourceSpecBuilder<ImageCtxT>* source_spec_builder) {
    return new QCOWFormat(image_ctx, json_object, source_spec_builder);
  }

  // 保存描述并为并发快照差异回调建立串行执行环境。
  QCOWFormat(ImageCtxT* image_ctx, const json_spirit::mObject& json_object,
             const SourceSpecBuilder<ImageCtxT>* source_spec_builder);
  // 禁止复制引用本实例的缓存状态。
  QCOWFormat(const QCOWFormat&) = delete;
  // 禁止覆盖正在接收异步回调的实例。
  QCOWFormat& operator=(const QCOWFormat&) = delete;

  // 准备流、探测版本并装入后续寻址所需的一级表。
  void open(Context* on_finish) override;
  // 把关闭完成通知交给已创建的源流。
  void close(Context* on_finish) override;

  // 按迁移编号导出内部快照的名称、容量和时间。
  void get_snapshots(SnapInfos* snap_infos, Context* on_finish) override;
  // 特殊编号 CEPH_NOSNAP 查询活动容量，其他编号查历史记录。
  void get_image_size(uint64_t snap_id, uint64_t* size,
                      Context* on_finish) override;

  // 按选定版本的映射读取逻辑区间，结果由异步完成对象汇总。
  void read(io::AioCompletion* aio_comp, uint64_t snap_id,
            io::Extents&& image_extents, io::ReadResult&& read_result,
            int op_flags, int read_flags,
            const ZTracer::Trace &parent_trace) override;

  // 比较同一逻辑范围在各版的映射，输出请求版本之间的稀疏变化。
  void list_snaps(io::Extents&& image_extents, io::SnapIds&& snap_ids,
                  int list_snaps_flags, io::SnapshotDelta* snapshot_delta,
                  const ZTracer::Trace &parent_trace,
                  Context* on_finish) override;

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   *  OPEN
   *    |
   *    v
   *  PROBE
   *    |
   *    |\---> READ V1 HEADER ----------\
   *    |                               |
   *    \----> READ V2 HEADER           |
   *              |                     |
   *              |     /----------\    |
   *              |     |          |    |
   *              v     v          |    |
   *           READ SNAPSHOT       |    |
   *              |                |    |
   *              v                |    |
   *           READ SNAPSHOT EXTRA |    |
   *              |                |    |
   *              v                |    |
   *           READ SNAPSHOT L1 TABLE   |
   *              |                     |
   *              \--------------------\|
   *                                    |
   *                                    v
   *                              READ L1 TABLE
   *                                    |
   *                                    v
   *                              READ BACKING FILE
   *                                    |
   *    /-------------------------------/
   *    |
   *    v
   * <opened>
   *
   * @endverbatim
   */

  // 一次整簇读取所持有的地址和数据。
  struct Cluster;
  // 合并同一数据簇的在途读取，并保留最近成功读入的簇。
  struct ClusterCache;
  // 按二级表的文件偏移缓存表，供单项查询和跨版本比较共用。
  struct L2TableCache;
  // 先解析全部片段的地址，再将结果交给分片读回调。
  struct ReadRequest;
  // 负责一个一级索引覆盖范围内的逐版本比较。
  struct ListSnapsRequest;

  // 一条内部快照记录，表键另存迁移使用的数字编号。
  struct Snapshot {
    // 文件内的标识字符串，不用它选择 RBD 读版本。
    std::string id;
    // 导出给上层的快照名，缺名时可由读取器生成。
    std::string name;

    // 由目录记录的秒和纳秒组成的创建时间。
    utime_t timestamp;
    // 快照时的虚拟字节数，初始化为零。
    uint64_t size = 0;

    // 当前快照一级表在源流内的字节位置。
    uint64_t l1_table_offset = 0;
    // 独立保留本版本的映射根，避免读到活动版本的数据。
    qcow_format::LookupTable l1_table;

    // 跳过这些扩展字节后才是标识和名称。
    uint32_t extra_data_size = 0;
  };

  // 借用源镜像的上下文和异步引擎。
  ImageCtxT* m_image_ctx;
  // 打开时从这份源描述提取 stream 子对象。
  json_spirit::mObject m_json_object;
  // 在 open 发起异步流操作前同步使用的借用指针。
  const SourceSpecBuilder<ImageCtxT>* m_source_spec_builder;

  // 串行化各一级索引对同一差异结果的修改，两个缓存另有自己的执行序列。
  boost::asio::strand<boost::asio::io_context::executor_type> m_strand;
  // 所有快照的元数据和数据簇都从同一物理流读取。
  std::shared_ptr<StreamInterface> m_stream;

  // 仅供串行打开阶段复用的头部及快照记录缓冲。
  bufferlist m_bl;

  // 活动镜像虚拟容量，单位为字节。
  uint64_t m_size = 0;

  // 后备文件名在源内的字节起点。
  uint64_t m_backing_file_offset = 0;
  // 后备文件名字节数，两字段均非零时拒绝打开。
  uint32_t m_backing_file_size = 0;

  // 簇内偏移所占的低位数。
  uint32_t m_cluster_bits = 0;
  // 单簇字节数，用于拆分逻辑读和装入整簇。
  uint32_t m_cluster_size = 0;
  // 取描述符低位，供压缩偏移提取和快照差异比较使用。
  uint64_t m_cluster_offset_mask = 0;
  // 普通查表时去掉高位标记，保留低位的显式零标志。
  uint64_t m_cluster_mask = 0;

  // 逻辑字节地址右移此位数得到一级索引。
  uint32_t m_l1_shift = 0;
  // 活动一级表在源流中的起始字节。
  uint64_t m_l1_table_offset = 0;
  // HEAD 读取使用的常驻一级表。
  qcow_format::LookupTable m_l1_table;

  // 簇号中用于索引二级表的低位数。
  uint32_t m_l2_bits = 0;
  // 每张二级表所含的地址项数。
  uint32_t m_l2_size = 0;

  // 头部声明的历史记录总数。
  uint32_t m_snapshot_count = 0;
  // 读取目录的字节游标，每轮开始时向上对齐到八字节。
  uint64_t m_snapshots_offset = 0;
  // 按读取顺序从一编号，活动版本另存。
  std::map<uint64_t, Snapshot> m_snapshots;

  // 负责二级表装入、复用和请求排队。
  std::unique_ptr<L2TableCache> m_l2_table_cache;
  // 按物理位置复用整簇数据，向读请求交付其中的片段。
  std::unique_ptr<ClusterCache> m_cluster_cache;

  // 只有底层流打开成功才进入格式探测。
  void handle_open(int r, Context* on_finish);

  // 从起始八字节取得版本无关的公共前缀。
  void probe(Context* on_finish);
  // 校验魔数并按版本决定完整头的读取布局。
  void handle_probe(int r, Context* on_finish);

// 可选的第一版分支读取紧凑头，独立验证簇和二级索引位宽后直接装入活动一级表。
#ifdef WITH_RBD_MIGRATION_FORMAT_QCOW_V1
  void read_v1_header(Context* on_finish);
  void handle_read_v1_header(int r, Context* on_finish);
#endif // WITH_RBD_MIGRATION_FORMAT_QCOW_V1

  // 按第二、三版共用的结构长度读取文件开头。
  void read_v2_header(Context* on_finish);
  // 按有效头长校验特性和寻址参数，建立缓存后扫描目录。
  void handle_read_v2_header(int r, Context* on_finish);

  // 没有下一条记录时转到活动一级表。
  void read_snapshot(Context* on_finish);
  // 从固定头取得快照映射入口和后续各段长度。
  void handle_read_snapshot(int r, Context* on_finish);

  // 合并读取扩展字段、原始标识和名称。
  void read_snapshot_extra(Context* on_finish);
  // 解析历史容量及名字后加载该版本映射。
  void handle_read_snapshot_extra(int r, Context* on_finish);

  // 将本条记录的一级表读入独立缓冲。
  void read_snapshot_l1_table(Context* on_finish);
  // 整表解码完成后继续下一条目录记录。
  void handle_read_snapshot_l1_table(int r, Context* on_finish);

  // 按活动容量需要的项数读取 HEAD 映射。
  void read_l1_table(Context* on_finish);
  // 解码活动表后检查是否依赖其他文件。
  void handle_read_l1_table(int r, Context* on_finish);

  // 根据路径偏移和长度判断单流能否提供完整镜像。
  void read_backing_file(Context* on_finish);

  // 汇合各索引的差异后补上缩容范围，并折叠未请求的版本。
  void handle_list_snaps(int r, io::Extents&& image_extents,
                         io::SnapIds&& snap_ids,
                         io::SnapshotDelta* snapshot_delta, Context* on_finish);
};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::QCOWFormat<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_QCOW_FORMAT_H
