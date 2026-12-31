// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/QCOWFormat.h"
#include "common/Clock.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/intarith.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ReadResult.h"
#include "librbd/migration/SnapshotInterface.h"
#include "librbd/migration/SourceSpecBuilder.h"
#include "librbd/migration/StreamInterface.h"
#include "librbd/migration/Utils.h"
#include <boost/asio/dispatch.hpp>
#include <boost/asio/post.hpp>
#include <boost/endian/conversion.hpp>
#include <deque>
#include <tuple>
#include <unordered_map>
#include <vector>

#define dout_subsys ceph_subsys_rbd

namespace librbd {
namespace migration {

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::QCOWFormat: " \
                           << __func__ << ": "

// 源文件以大端保存多字节字段，参与寻址前要转为主机字节序。
using boost::endian::big_to_native;

namespace qcow_format {

// 用同一条记录关联片段在源文件、虚拟镜像和结果缓冲中的位置。
struct ClusterExtent {
  // 查表后写入的簇描述值，初始零也用于表示未分配。
  uint64_t cluster_offset;
  // 本片实际请求的字节数，不一定覆盖整簇。
  uint64_t cluster_length;
  // 首字节相对簇起点的位置，供整簇缓存切片。
  uint64_t intra_cluster_offset;
  // 虚拟镜像中的字节位置，用于选择两级索引。
  uint64_t image_offset;
  // 在所有请求段顺序拼接后的结果中的字节位置。
  uint64_t buffer_offset;

  // 同时保存三种坐标，异步完成次序无需与请求次序一致。
  ClusterExtent(uint64_t cluster_offset, uint64_t cluster_length,
                uint64_t intra_cluster_offset, uint64_t image_offset,
                uint64_t buffer_offset)
    : cluster_offset(cluster_offset), cluster_length(cluster_length),
      intra_cluster_offset(intra_cluster_offset), image_offset(image_offset),
      buffer_offset(buffer_offset) {
  }
};

// 拆分完成后保持片段位置稳定，供逐项查表回调引用。
typedef std::vector<ClusterExtent> ClusterExtents;

// 在表数据读回后建立连续的八字节项视图。
void LookupTable::init() {
  // 只在首次使用时取缓冲地址，避免重复取得表指针。
  if (cluster_offsets == nullptr) {
    cluster_offsets = reinterpret_cast<uint64_t*>(bl.c_str());
  }
}

// 为需要遍历整张表的调用者统一转换字节序。
void LookupTable::decode() {
  // 一级表可直接走解码入口，先确保已经取得表指针。
  init();

  // L2 tables are selectively byte-swapped on demand if only requesting a
  // single cluster offset
  // 已整表转换时直接复用，否则重复交换会破坏偏移。
  if (decoded) {
    return;
  }

  // translate the lookup table (big-endian -> CPU endianness)
  // 逐项修改缓冲中的大端整数，单项查询只会转换局部副本。
  for (auto idx = 0UL; idx < size; ++idx) {
    cluster_offsets[idx] = big_to_native(cluster_offsets[idx]);
  }

  // 全部项就绪后再标记，后续查询可直接取值。
  decoded = true;
}

// 将不连续的逻辑区间拆成不跨簇的片段，同时计算紧凑的输出位置。
void populate_cluster_extents(CephContext* cct, uint64_t cluster_size,
                              const io::Extents& image_extents,
                              ClusterExtents* cluster_extents) {
  // 所有输入段共享一个输出游标，段间空隙不占结果空间。
  uint64_t buffer_offset = 0;
  // 每段按原请求顺序拆分，空段不会产生子请求。
  for (auto [image_offset, image_length] : image_extents) {
    // 每轮消费当前簇内的一段，直到本区间没有剩余字节。
    while (image_length > 0) {
      // 簇大小为二的幂，低位直接给出簇内偏移。
      auto intra_cluster_offset = image_offset & (cluster_size - 1);
      // 当前簇剩余空间限制本次能读取的最大长度。
      auto intra_cluster_length = cluster_size - intra_cluster_offset;
      // 最后一片还要受本段剩余长度限制。
      // 例如簇长 4096 字节时，从 4094 开始读四字节会拆成两个两字节片段。
      auto cluster_length = std::min(image_length, intra_cluster_length);

      ldout(cct, 20) << "image_offset=" << image_offset << ", "
                     << "image_length=" << image_length << ", "
                     << "cluster_length=" << cluster_length << dendl;


      // 物理地址留待查表填写，另外两个位置现在即可固定。
      cluster_extents->emplace_back(0, cluster_length, intra_cluster_offset,
                                   image_offset, buffer_offset);

      // 消费本片后同步推进逻辑地址和剩余计数。
      image_offset += cluster_length;
      image_length -= cluster_length;
      // 输出游标只按实际请求的字节数前进。
      buffer_offset += cluster_length;
    }
  }
}

} // namespace qcow_format

using namespace qcow_format;

// 整簇数据随共享引用跨越流回调和异步分发。
template <typename I>
struct QCOWFormat<I>::Cluster {
  // 固定本次读取的描述值，用它找回同簇等待者。
  const uint64_t cluster_offset;
  // 从流装入的整簇内容，成功后可供多个片段共享。
  bufferlist cluster_data_bl;

  // 先绑定缓存键，再发起读取填充数据。
  Cluster(uint64_t cluster_offset) : cluster_offset(cluster_offset) {
  }
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::QCOWFormat::ClusterCache: " \
                           << this << " " << __func__ << ": "

// 用一个最近簇和按地址组织的等待队列减少重复读取。
template <typename I>
class QCOWFormat<I>::ClusterCache {
public:
  // 为数据缓存建立独立的串行执行序列，与二级表缓存分开调度。
  ClusterCache(QCOWFormat* qcow_format)
    : qcow_format(qcow_format),
      m_strand(boost::asio::make_strand(
        *qcow_format->m_image_ctx->asio_engine)) {
  }

  // 请求整簇中的一段，调用方保留输出缓冲直至通知。
  void get_cluster(uint64_t cluster_offset, uint64_t cluster_length,
                   uint64_t intra_cluster_offset, bufferlist* bl,
                   Context* on_finish) {
    auto cct = qcow_format->m_image_ctx->cct;
    ldout(cct, 20) << "cluster_offset=" << cluster_offset << dendl;

    // cache state machine runs in a single strand thread
    // 将命中检查和登记等待者放在同一执行序列，避免同簇并发发起两次读取。
    boost::asio::dispatch(
      m_strand,
      [this, cluster_offset, cluster_length, intra_cluster_offset, bl,
       on_finish]() {
        // 在缓存序列内才访问最近簇和在途表。
        execute_get_cluster(cluster_offset, cluster_length,
                            intra_cluster_offset, bl, on_finish);
      });
  }

private:
  // 依次保存簇内起点、字节数、输出缓冲和该片完成通知。
  typedef std::tuple<uint64_t, uint64_t, bufferlist*, Context*> Completion;
  // 多个片段可共用同一簇读取，各自保留切片参数。
  typedef std::list<Completion> Completions;

  // 借用所属格式对象访问源流、簇大小和异步引擎。
  QCOWFormat* qcow_format;
  // 串行修改最近簇和等待表，不要求所有回调固定在一个线程。
  boost::asio::strand<boost::asio::io_context::executor_type> m_strand;

  // 只保留最近成功装入的普通数据簇。
  std::shared_ptr<Cluster> cluster;
  // 以簇描述值为键，条目存在表示已有人负责该次装入。
  std::unordered_map<uint64_t, Completions> cluster_completions;

  // 命中时直接切片，未命中时只让首个等待者发起整簇读取。
  void execute_get_cluster(uint64_t cluster_offset, uint64_t cluster_length,
                           uint64_t intra_cluster_offset, bufferlist* bl,
                           Context* on_finish) {
    auto cct = qcow_format->m_image_ctx->cct;
    ldout(cct, 20) << "cluster_offset=" << cluster_offset << dendl;

    // 只有地址相同才能复用上次装入的内容。
    if (cluster && cluster->cluster_offset == cluster_offset) {
      // most-recent cluster matches
      // 按调用者请求截取子范围，避免交付整簇。
      bl->substr_of(cluster->cluster_data_bl, intra_cluster_offset,
                    cluster_length);
      // 即使命中也把完成通知投递到引擎，离开缓存状态更新过程。
      boost::asio::post(*qcow_format->m_image_ctx->asio_engine,
                        [on_finish]() { on_finish->complete(0); });
      return;
    }

    // record callback for cluster
    // 先检查键是否存在，因为下一行按键访问会创建队列。
    bool new_request = (cluster_completions.count(cluster_offset) == 0);
    // 发起读取前登记本片，确保首次请求也能收到完成通知。
    cluster_completions[cluster_offset].emplace_back(
      intra_cluster_offset, cluster_length, bl, on_finish);
    // 已有读取在途时只等待，首个请求则为本次装入分配独立缓冲。
    if (new_request) {
      // start the new read request
      read_cluster(std::make_shared<Cluster>(cluster_offset));
    }
  }

  // 将簇描述值换算成源流读范围，读回后再决定能否缓存。
  void read_cluster(std::shared_ptr<Cluster> cluster) {
    auto cct = qcow_format->m_image_ctx->cct;

    // 普通簇直接从查得的文件位置读取一个簇。
    uint64_t stream_offset = cluster->cluster_offset;
    uint64_t stream_length = qcow_format->m_cluster_size;
    // 只有传入值仍携带压缩位时才进入特殊长度解析。
    if ((cluster->cluster_offset & QCOW_OFLAG_COMPRESSED) != 0) {
      // compressed clusters encode the compressed length in the lower bits
      // 掩去长度所在的高位，取出流内起点。
      stream_offset = cluster->cluster_offset &
                      qcow_format->m_cluster_offset_mask;
      // 依据簇位宽移位并截取长度字段，后续仍无解压实现。
      stream_length = (cluster->cluster_offset >>
                        (63 - qcow_format->m_cluster_bits)) &
                      (qcow_format->m_cluster_size - 1);
    }

    ldout(cct, 20) << "cluster_offset=" << cluster->cluster_offset << ", "
                   << "stream_offset=" << stream_offset << ", "
                   << "stream_length=" << stream_length << dendl;

    // read the cluster into the cache entry
    // 捕获共享指针使接收缓冲在异步读取期间存活。
    auto ctx = new LambdaContext([this, cluster](int r) {
      // 流回调可能来自其他线程，回到缓存序列才能撤下等待项。
      boost::asio::post(m_strand, [this, cluster, r]() {
        handle_read_cluster(r, cluster); }); });
    // 把数据直接写入本次装入对象，尚未替换最近成功的簇。
    qcow_format->m_stream->read({{stream_offset, stream_length}},
                                &cluster->cluster_data_bl, ctx);
  }

  // 从在途表摘下本批请求，按同一次装入的结果分别完成。
  void handle_read_cluster(int r, std::shared_ptr<Cluster> cluster) {
    auto cct = qcow_format->m_image_ctx->cct;
    ldout(cct, 20) << "r=" << r << ", "
                   << "cluster_offset=" << cluster->cluster_offset << dendl;

    // 先移走全部等待者，再允许下一批请求重新登记该地址。
    auto completions = std::move(cluster_completions[cluster->cluster_offset]);
    cluster_completions.erase(cluster->cluster_offset);

    // 失败时保留此前缓存的簇，并把错误交给本批所有等待者。
    if (r < 0) {
      lderr(cct) << "failed to read cluster offset " << cluster->cluster_offset
                 << ": " << cpp_strerror(r) << dendl;
    } else {
      // 带压缩标记的内容不能直接作为逻辑字节交付。
      if ((cluster->cluster_offset & QCOW_OFLAG_COMPRESSED) != 0) {
        // 移出压缩数据并清空接收缓冲，避免将其用于切片。
        bufferlist compressed_bl{std::move(cluster->cluster_data_bl)};
        cluster->cluster_data_bl.clear();

        // TODO
        lderr(cct) << "support for compressed clusters is not available"
                   << dendl;
        // 未实现解压，即使流读取成功也向本批返回参数错误。
        r = -EINVAL;
      } else {
        // cache the MRU cluster in case of sequential IO
        // 仅成功的普通簇替换缓存，旧簇仍可由已投递的回调持有。
        this->cluster = cluster;
      }
    }

    // complete the IO back to caller
    // 将整批等待者连同数据转交异步引擎，分发时无需再访问缓存。
    boost::asio::post(*qcow_format->m_image_ctx->asio_engine,
                      [r, cluster, completions=std::move(completions)]() {
      // 每个等待者可能请求同簇的不同子区间。
      for (auto completion : completions) {
        // 失败时不触碰输出缓冲，成功才按保存的偏移和长度切片。
        if (r >= 0) {
          std::get<2>(completion)->substr_of(
            cluster->cluster_data_bl,
            std::get<0>(completion),
            std::get<1>(completion));
        }
        // 每片都要完成自己的通知，释放上层对应的在途计数。
        std::get<3>(completion)->complete(r);
      }
    });
  }
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::QCOWFormat::L2TableCache: " \
                           << this << " " << __func__ << ": "

// 将单项地址查询与整表请求排在同一队列，统一控制装入和字节序转换。
template <typename I>
class QCOWFormat<I>::L2TableCache {
public:
  // 建立独立执行序列并按固定槽数分配二级表缓存。
  L2TableCache(QCOWFormat* qcow_format)
    : qcow_format(qcow_format),
      m_strand(boost::asio::make_strand(
        *qcow_format->m_image_ctx->asio_engine)),
      l2_cache_entries(QCOW_L2_CACHE_SIZE) {
  }

  // 为快照比较取得整张主机字节序的表，返回共享只读引用。
  void get_l2_table(const LookupTable* l1_table, uint64_t l2_table_offset,
                    std::shared_ptr<const LookupTable>* l2_table,
                    Context* on_finish) {
    auto cct = qcow_format->m_image_ctx->cct;
    ldout(cct, 20) << "l2_table_offset=" << l2_table_offset << dendl;

    // cache state machine runs in a single strand thread
    // 整表请求只登记表输出位置，不指定某个簇。
    Request request{l1_table, l2_table_offset, l2_table, on_finish};
    // 先串行入队，避免并发查询同时改动双端队列。
    boost::asio::dispatch(
      m_strand, [this, request=std::move(request)]() {
        requests.push_back(std::move(request));
      });
    // 触发队首处理，当前请求可能要等先前装入完成。
    dispatch_request();
  }

  // 从所选版本的一级表定位二级表，再异步查询其中一个簇。
  void get_cluster_offset(const LookupTable* l1_table,
                          uint64_t image_offset, uint64_t* cluster_offset,
                          Context* on_finish) {
    auto cct = qcow_format->m_image_ctx->cct;
    // 去掉簇内偏移和二级索引位，得到一级表下标。
    uint32_t l1_table_index = image_offset >> qcow_format->m_l1_shift;
    // 非空表先用末项限制预取下标，下面仍按原始下标判断越界。
    // 这次取值发生在越界检查之前，要求一级表至少有一项且已建立连续视图。
    uint64_t l2_table_offset = l1_table->cluster_offsets[std::min<uint32_t>(
                                 l1_table_index, l1_table->size - 1)] &
                               qcow_format->m_cluster_mask;
    // 去掉簇内偏移后只保留二级表可寻址的低位。
    uint32_t l2_table_index = (image_offset >> qcow_format->m_cluster_bits) &
                              (qcow_format->m_l2_size - 1);
    ldout(cct, 20) << "image_offset=" << image_offset << ", "
                   << "l1_table_index=" << l1_table_index << ", "
                   << "l2_table_offset=" << l2_table_offset << ", "
                   << "l2_table_index=" << l2_table_index << dendl;

    // 超出一级表覆盖范围属于地址错误，不能使用预取的末项。
    if (l1_table_index >= l1_table->size) {
      lderr(cct) << "L1 index " << l1_table_index << " out-of-bounds" << dendl;
      on_finish->complete(-ERANGE);
      return;
    } else if (l2_table_offset == 0) {
      // L2 table has not been allocated for specified offset
      ldout(cct, 20) << "image_offset=" << image_offset << ", "
                     << "cluster_offset=DNE" << dendl;
      // 缺少整张二级表时将簇值置零，并用缺失状态通知上层。
      *cluster_offset = 0;
      on_finish->complete(-ENOENT);
      return;
    }

    // cache state machine runs in a single strand thread
    // 表已分配，登记项号和调用方用于接收簇地址的指针。
    Request request{l1_table, l2_table_offset, l2_table_index, cluster_offset,
                    on_finish};
    // 入队与流回调重启队列共用同一执行序列。
    boost::asio::dispatch(
      m_strand, [this, request=std::move(request)]() {
        requests.push_back(std::move(request));
      });
    // 即使表已缓存，也由统一的队首逻辑交付结果。
    dispatch_request();
  }

private:
  // 所属格式提供表大小、掩码和源流。
  QCOWFormat* qcow_format;

  // 队列、缓存槽和整表解码均在此序列内修改。
  boost::asio::strand<boost::asio::io_context::executor_type> m_strand;

  // 两类请求共用物理表位置，通过簇输出指针区分查询方式。
  struct Request {
    // 借用所选版本的一级映射根。
    const LookupTable* l1_table;

    // 物理字节偏移也是不同版本共享同一二级表的缓存键。
    uint64_t l2_table_offset;

    // get_cluster_offset request
    // 单项请求要访问的表内下标。
    uint32_t l2_table_index;
    // 非空时写回单个簇描述值，空时走整表路径。
    uint64_t* cluster_offset = nullptr;

    // get_l2_table request
    // 整表请求接收共享引用，缓存换槽后仍可比较旧表。
    std::shared_ptr<const LookupTable>* l2_table;

    // 队首取得结果或错误后由引擎投递的通知。
    Context* on_finish;

    // 单项构造保存下标，执行时优先检查簇输出指针。
    Request(const LookupTable* l1_table, uint64_t l2_table_offset,
            uint32_t l2_table_index, uint64_t* cluster_offset,
            Context* on_finish)
      : l1_table(l1_table), l2_table_offset(l2_table_offset),
        l2_table_index(l2_table_index), cluster_offset(cluster_offset),
        on_finish(on_finish) {
    }
    // 整表构造保留默认的空簇输出指针。
    Request(const LookupTable* l1_table, uint64_t l2_table_offset,
            std::shared_ptr<const LookupTable>* l2_table, Context* on_finish)
      : l1_table(l1_table), l2_table_offset(l2_table_offset),
        l2_table(l2_table), on_finish(on_finish) {
    }
  };

  // 装入等待期间保留队首，后续请求从队尾加入。
  typedef std::deque<Request> Requests;

  // 一个槽从装入开始记录表位置、使用情况与异步完成状态。
  struct L2Cache {
    // 当前槽对应的文件偏移，初始为零。
    uint64_t l2_offset = 0;
    // 装入时持有目标缓冲，交付后可与比较请求共享。
    std::shared_ptr<LookupTable> l2_table;

    // 记录装入时间，替换时结合计数选择更早的槽。
    utime_t timestamp;
    // 命中时递增，寻找替换槽时衰减。
    uint32_t count = 0;
    // 为真时流仍在写此槽，任何请求都不能复用它的存储。
    bool in_flight = false;

    // 保存读取错误，队首再次查找时取走并清空该槽。
    int ret_val = 0;
  };
  // 固定槽数组保证读取期间可以按原下标找到目标。
  std::vector<L2Cache> l2_cache_entries;

  // 两种请求按入队次序共用队首。
  Requests requests;

  // 首次入队和装入回调都从同一个串行入口推进。
  void dispatch_request() {
    boost::asio::dispatch(m_strand, [this]() { execute_request(); });
  }

  // 尝试完成一个队首请求，等待装入时保持其位置不变。
  void execute_request() {
    auto cct = qcow_format->m_image_ctx->cct;
    // 其他调度已经耗尽队列时无需再次通知。
    if (requests.empty()) {
      return;
    }

    // 先复制队首参数，只有确定结果后才弹出原请求。
    auto request = requests.front();
    ldout(cct, 20) << "l2_table_offset=" << request.l2_table_offset << dendl;

    std::shared_ptr<LookupTable> l2_table;
    // 同时检查状态码和输出指针，零返回值也可能表示仍在等表。
    int r = l2_table_lookup(request.l2_table_offset, &l2_table);
    // 即使装入失败，也要移除队首并把错误交给它的回调。
    if (r < 0) {
      lderr(cct) << "failed to load L2 table: l2_table_offset="
                 << request.l2_table_offset << ": "
                 << cpp_strerror(r) << dendl;
    } else if (l2_table == nullptr) {
      // table not in cache -- will restart once its loaded
      // 输出为空时保留队首，由流完成回调重新调度。
      return;
    } else if (request.cluster_offset != nullptr) {
      // 单项查询只复制目标项，避免为单次读转换整张表。
      auto cluster_offset = l2_table->cluster_offsets[request.l2_table_index];
      // 尚未整表解码时只交换副本的字节序。
      if (!l2_table->decoded) {
        // table hasn't been byte-swapped
        cluster_offset = big_to_native(cluster_offset);
      }

      // 清除格式指定的高位标志，低位仍参与后续零簇判断。
      *request.cluster_offset = cluster_offset & qcow_format->m_cluster_mask;
      // 此处比较整个掩码结果是否恰好等于显式零标志。
      if (*request.cluster_offset == QCOW_OFLAG_ZERO) {
        ldout(cct, 20) << "l2_table_offset=" << request.l2_table_offset << ", "
                       << "l2_table_index=" << request.l2_table_index << ", "
                       << "cluster_offset=zeroed" << dendl;
      } else {
        ldout(cct, 20) << "l2_table_offset=" << request.l2_table_offset << ", "
                       << "l2_table_index=" << request.l2_table_index << ", "
                       << "cluster_offset=" << *request.cluster_offset
                       << dendl;
      }
    } else if (request.l2_table != nullptr) {
      // ensure it's in the correct byte-order
      // 整表消费者需要所有项可直接比较，先原地解码再共享。
      l2_table->decode();
      *request.l2_table = l2_table;
    } else {
      // 请求必须提供一种结果接收位置。
      ceph_assert(false);
    }

    // 先撤下已完成项并记住是否还有工作，回调可能释放最后一个持有者。
    requests.pop_front();
    bool more = !requests.empty();

    // complete the L2 cache request
    // expect to be destroyed after posting completion if there are no
    // more requests
    // 只把结果码和回调交给引擎，通知无需重新访问缓存槽。
    boost::asio::post(*qcow_format->m_image_ctx->asio_engine,
                      [r, ctx=request.on_finish]() { ctx->complete(r); });

    // process next request (if any)
    // 已知仍有队列项时才继续调度。
    if (more) {
      dispatch_request();
    }
  }

  // 负值表示失败，返回零时还要看输出指针，有表才是命中，空指针表示等待。
  int l2_table_lookup(uint64_t l2_offset,
                      std::shared_ptr<LookupTable>* l2_table) {
    auto cct = qcow_format->m_image_ctx->cct;

    // 清除旧引用，使所有等待分支都能用空输出表示未就绪。
    l2_table->reset();

    // find a match in the existing cache
    // 逐槽比较物理位置，同一张表可被多个版本引用。
    for (auto idx = 0U; idx < l2_cache_entries.size(); ++idx) {
      auto& l2_cache = l2_cache_entries[idx];
      if (l2_cache.l2_offset == l2_offset) {
        // 同地址仍在装入时不重复发起流读。
        if (l2_cache.in_flight) {
          ldout(cct, 20) << "l2_offset=" << l2_offset << ", "
                         << "index=" << idx << " (in-flight)" << dendl;
          return 0;
        }

        // 上次装入错误只交给本次查找，后续请求可以重新装入。
        if (l2_cache.ret_val < 0) {
          ldout(cct, 20) << "l2_offset=" << l2_offset << ", "
                         << "index=" << idx << " (error): "
                         << cpp_strerror(l2_cache.ret_val) << dendl;
          // 先取出错误再复位槽，避免持续命中失败状态。
          int r = l2_cache.ret_val;
          l2_cache = L2Cache{};

          return r;
        }

        // 成功复用后增加使用次数。
        ++l2_cache.count;
        // 任一计数达到上限就将全部计数减半，给后续命中留出空间。
        if (l2_cache.count == std::numeric_limits<uint32_t>::max()) {
          for (auto& entry : l2_cache_entries) {
            entry.count >>= 1;
          }
        }

        ldout(cct, 20) << "l2_offset=" << l2_offset << ", " << "index=" << idx
                       << dendl;
        // 交付共享引用，替换缓存槽不会撤销已交付的表。
        *l2_table = l2_cache.l2_table;
        return 0;
      }
    }

    // find the least used entry
    // 用负下标表示尚未找到可复用的槽。
    int32_t min_idx = -1;
    uint32_t min_count = std::numeric_limits<uint32_t>::max();
    utime_t min_timestamp;
    // 未命中时扫描全部槽，顺便衰减非在途槽的计数。
    for (uint32_t idx = 0U; idx < l2_cache_entries.size(); ++idx) {
      auto& l2_cache = l2_cache_entries[idx];
      // 跳过仍被底层读取填充的缓冲。
      if (l2_cache.in_flight) {
        continue;
      }

      // 只递减正数，避免无符号计数从零回绕。
      if (l2_cache.count > 0) {
        --l2_cache.count;
      }

      // 新候选的计数必须不高于当前候选。
      if (l2_cache.count <= min_count) {
        // 除首个候选外还要求装入时间更早，计数更低本身并不足够。
        if (min_idx == -1 || l2_cache.timestamp < min_timestamp) {
          min_timestamp = l2_cache.timestamp;
          min_count = l2_cache.count;
          min_idx = idx;
        }
      }
    }

    // 全部槽都忙时保持输出指针为空，等待在途操作唤醒队列。
    if (min_idx == -1) {
      // no space in the cache due to in-flight requests
      ldout(cct, 20) << "l2_offset=" << l2_offset << ", "
                     << "index=DNE (cache busy)" << dendl;
      return 0;
    }

    ldout(cct, 20) << "l2_offset=" << l2_offset << ", "
                   << "index=" << min_idx << " (loading)" << dendl;
    // 为新物理位置换入独立表对象，旧引用可由比较请求继续持有。
    auto& l2_cache = l2_cache_entries[min_idx];
    l2_cache.l2_table = std::make_shared<LookupTable>(qcow_format->m_l2_size);
    l2_cache.l2_offset = l2_offset;
    // 记录本次装入时间并以一次使用开始计数。
    l2_cache.timestamp = ceph_clock_now();
    l2_cache.count = 1;
    // 提交流读前占住槽，避免其他查找复用同一缓冲。
    l2_cache.in_flight = true;

    // read the L2 table into the L2 cache entry
    // 保存槽下标和地址，流回调回到串行序列后再发布结果。
    auto ctx = new LambdaContext([this, index=min_idx, l2_offset](int r) {
      boost::asio::post(m_strand, [this, index, l2_offset, r]() {
        handle_l2_table_lookup(r, index, l2_offset); }); });
    // 按表项数乘八读取整个二级表，数据直接落入槽内缓冲。
    qcow_format->m_stream->read(
      {{l2_offset, qcow_format->m_l2_size * sizeof(uint64_t)}},
      &l2_cache.l2_table->bl, ctx);
    // 已提交读取但输出仍为空，本轮队首不能出队。
    return 0;
  }

  // 结束槽的在途状态，再让原队首通过正常查找取得结果。
  void handle_l2_table_lookup(int r, uint32_t index, uint64_t l2_offset) {
    auto cct = qcow_format->m_image_ctx->cct;
    ldout(cct, 20) << "r=" << r << ", "
                   << "l2_offset=" << l2_offset << ", "
                   << "index=" << index << dendl;

    auto& l2_cache = l2_cache_entries[index];
    // 只有持有在途标记的槽才能接收此次完成。
    ceph_assert(l2_cache.in_flight);
    l2_cache.in_flight = false;

    // 失败时不建立表指针，保存错误供重查报告。
    if (r < 0) {
      lderr(cct) << "failed to load L2 table: "
                 << "l2_offset=" << l2_cache.l2_offset << ": "
                 << cpp_strerror(r) << dendl;
      l2_cache.ret_val = r;
    } else {
      // keep the L2 table in big-endian byte-order until the full table
      // is requested
      // 成功后先建立连续视图，单项请求无需整表转换。
      l2_cache.l2_table->init();
    }

    // restart the state machine
    // 重新处理尚未弹出的队首，统一执行错误或成功通知。
    dispatch_request();
  }

};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::QCOWFormat::ReadRequest: " \
                           << this << " " << __func__ << ": "

// 一笔逻辑读先汇合所有地址查询，再把各片的数据完成责任交给异步读对象。
template <typename I>
class QCOWFormat<I>::ReadRequest {
public:
  // 固定本次读取使用的版本根，并接管原始逻辑区间。
  ReadRequest(QCOWFormat* qcow_format, io::AioCompletion* aio_comp,
              const LookupTable* l1_table, io::Extents&& image_extents)
    : qcow_format(qcow_format), aio_comp(aio_comp), l1_table(l1_table),
      image_extents(std::move(image_extents)) {
  }

  // 先查齐所有片段的位置，避免地址解析失败时已有部分数据读取在途。
  void send() {
    get_cluster_offsets();
  }

private:
  // 借用格式对象访问两层缓存及源镜像引擎。
  QCOWFormat* qcow_format;
  // 保存调用方的异步完成对象，地址失败和分片完成都由它上报。
  io::AioCompletion* aio_comp;

  // 指向 HEAD 或指定历史版本常驻的一级表。
  const LookupTable* l1_table;
  // 请求方移交的逻辑字节范围，拆分时保持原始顺序。
  io::Extents image_extents;

  // 预留的区间下标，当前按片段向量遍历时未使用。
  size_t image_extents_idx = 0;
  // 预留的段内进度，实际拼接位置由每个片段单独保存。
  uint32_t image_extent_offset = 0;

  // 存放拆分结果，直到所有映射回调结束都不能移动其中的元素。
  ClusterExtents cluster_extents;

  // 为每个簇片段安排一次查表，并在全部收齐后统一处理。
  void get_cluster_offsets() {
    auto cct = qcow_format->m_image_ctx->cct;
    // 先完成整笔请求的拆分，随后回调才能稳定引用各项。
    populate_cluster_extents(cct, qcow_format->m_cluster_size, image_extents,
                             &cluster_extents);

    ldout(cct, 20) << dendl;
    // 最终回调接收整组查表结果，决定能否进入数据阶段。
    auto ctx = new LambdaContext([this](int r) {
      handle_get_cluster_offsets(r); });
    // 汇合器只统计查表，后续读数据另由异步完成对象计数。
    auto gather_ctx = new C_Gather(cct, ctx);

    // 每一片以自己的逻辑起点选择二级表项。
    for (auto& cluster_extent : cluster_extents) {
      // 每片先单独解释缺失状态，再把处理后的结果交给汇合器。
      auto sub_ctx = new LambdaContext(
        [this, &cluster_extent, on_finish=gather_ctx->new_sub()](int r) {
          handle_get_cluster_offset(r, cluster_extent, on_finish); });
      // 将查得的描述值直接填入对应片段，允许查询乱序完成。
      qcow_format->m_l2_table_cache->get_cluster_offset(
        l1_table, cluster_extent.image_offset,
        &cluster_extent.cluster_offset, sub_ctx);
    }

    // 全部片段登记完成后才允许最后一个回调推进数据读取。
    gather_ctx->activate();
  }

  // 把查表阶段的缺失结果转成可继续读取的空洞片段。
  void handle_get_cluster_offset(int r, const ClusterExtent& cluster_extent,
                                 Context* on_finish) {
    auto cct = qcow_format->m_image_ctx->cct;
    ldout(cct, 20) << "r=" << r << ", "
                   << "image_offset=" << cluster_extent.image_offset << ", "
                   << "cluster_offset=" << cluster_extent.cluster_offset
                   << dendl;

    // 这里按错误码统一接受缺失，片段仍以零地址进入下一阶段。
    if (r == -ENOENT) {
      ldout(cct, 20) << "image offset DNE in QCOW image" << dendl;
      r = 0;
    } else if (r < 0) {
      // 其他负值保留给整组查表结果。
      lderr(cct) << "failed to map image offset " << cluster_extent.image_offset
                 << ": " << cpp_strerror(r) << dendl;
    }

    // 只完成本片的查表计数，尚未交付任何数据。
    on_finish->complete(r);
  }

  // 等所有引用片段的查表回调都结束后再决定请求寿命。
  void handle_get_cluster_offsets(int r) {
    auto cct = qcow_format->m_image_ctx->cct;
    ldout(cct, 20) << "r=" << r << dendl;

    // 任一未消化的映射错误都会阻止整批数据子请求发出。
    if (r < 0) {
      lderr(cct) << "failed to retrieve cluster extents: " << cpp_strerror(r)
                 << dendl;
      // 直接让整笔读失败并销毁查表请求，不再等待数据回调。
      aio_comp->fail(r);
      delete this;
      return;
    }

    // 地址已经齐备，可以一次确定异步读的子请求数。
    read_clusters();
  }

  // 对未分配、显式零和普通数据分别构造完成结果。
  void read_clusters() {
    auto cct = qcow_format->m_image_ctx->cct;
    ldout(cct, 20) << dendl;

    // 先登记总片数，空洞和显式零同样各占一次完成。
    aio_comp->set_request_count(cluster_extents.size());
    // 各片独立完成，按拆分时记录的位置组装结果。
    for (auto& cluster_extent : cluster_extents) {
      // 保存输出偏移和本片逻辑范围，供完成时在结果锁内归并。
      auto read_ctx = new io::ReadResult::C_ImageReadRequest(
        aio_comp, cluster_extent.buffer_offset,
        {{cluster_extent.image_offset, cluster_extent.cluster_length}});
      // 允许缺失片段按请求长度完成，由读结果层处理空洞。
      read_ctx->ignore_enoent = true;

      // 回调保存日志参数和读完成对象，投递后请求本身可能已经销毁。
      // 这里仍捕获了请求指针，后续成员调用与请求释放的先后需要特别留意。
      auto log_ctx = new LambdaContext(
        [this, cct=qcow_format->m_image_ctx->cct,
         image_offset=cluster_extent.image_offset,
         image_length=cluster_extent.cluster_length, ctx=read_ctx](int r) {
          handle_read_clusters(cct, r, image_offset, image_length, ctx);
        });

      // 文件开头用于头部，零地址走缺失通知而不读取文件头。
      if (cluster_extent.cluster_offset == 0) {
        // QCOW header is at offset 0, implies cluster DNE
        // 将缺失状态异步交给允许忽略 ENOENT 的读结果回调。
        boost::asio::post(*qcow_format->m_image_ctx->asio_engine,
                          [log_ctx] { log_ctx->complete(-ENOENT); });
      // 仅当整个描述值等于零标志时才走显式补零路径。
      } else if (cluster_extent.cluster_offset == QCOW_OFLAG_ZERO) {
        // explicitly zeroed section
        // 只生成本片请求的字节数，无需装入整簇。
        read_ctx->bl.append_zero(cluster_extent.cluster_length);
        // 补零完成也通过引擎结算一个子请求。
        boost::asio::post(*qcow_format->m_image_ctx->asio_engine,
                          [log_ctx] { log_ctx->complete(0); });
      } else {
        // request the (sub)cluster from the cluster cache
        // 普通片段按文件簇地址查缓存，再按簇内偏移和长度取数据。
        qcow_format->m_cluster_cache->get_cluster(
          cluster_extent.cluster_offset, cluster_extent.cluster_length,
          cluster_extent.intra_cluster_offset, &read_ctx->bl, log_ctx);
      }
    }

    // 所有分片均已移交，释放拆分状态时数据回调可能尚未执行。
    delete this;
  }

  // 用已捕获的参数记录单片错误并把结果交给读完成对象。
  void handle_read_clusters(CephContext* cct, int r, uint64_t image_offset,
                            uint64_t image_length, Context* on_finish) const {
    // NOTE: treat as static function, expect object has been deleted

    ldout(cct, 20) << "r=" << r << ", "
                   << "image_offset=" << image_offset << ", "
                   << "image_length=" << image_length << dendl;

    // 缺失是空洞的预期通知，其他负值才在这里记录读失败。
    if (r != -ENOENT && r < 0) {
      lderr(cct) << "failed to read image extent " << image_offset << "~"
                 << image_length << ": " << cpp_strerror(r) << dendl;
    }

    // 原样传递结果，让读结果层按忽略缺失的设置结算本片。
    on_finish->complete(r);
  }
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::QCOWFormat::" \
                           << "ListSnapsRequest: " << this << " " \
                           << __func__ << ": "

// 固定一个一级索引，沿版本顺序比较其覆盖的所有请求片段。
template <typename I>
class QCOWFormat<I>::ListSnapsRequest {
public:
  // 接管本组片段并复制待遍历的版本表，组间可以各自推进。
  ListSnapsRequest(
      QCOWFormat* qcow_format, uint32_t l1_table_index,
      ClusterExtents&& cluster_extents,
      const std::map<uint64_t, const LookupTable*>& snap_id_to_l1_table,
      io::SnapshotDelta* snapshot_delta, Context* on_finish)
    : qcow_format(qcow_format), l1_table_index(l1_table_index),
      cluster_extents(std::move(cluster_extents)),
      snap_id_to_l1_table(snap_id_to_l1_table), snapshot_delta(snapshot_delta),
      on_finish(on_finish) {
  }

  // 从最早版本开始取得当前索引对应的二级表。
  void send() {
    get_l2_table();
  }

private:
  // 借用格式对象的缓存和差异写入执行序列。
  QCOWFormat* qcow_format;
  // 本组所有片段共有的一级表下标。
  uint32_t l1_table_index;
  // 仅保存落入这一张二级表覆盖范围的请求片段。
  ClusterExtents cluster_extents;
  // 按编号取出并删除已开始处理的版本，HEAD 排在最后。
  std::map<uint64_t, const LookupTable*> snap_id_to_l1_table;
  // 各索引组共同写入调用者的差异表。
  io::SnapshotDelta* snapshot_delta;
  // 通知外层汇合器本索引已完成或提前出错。
  Context* on_finish;

  // 持有上一版本的表，即使缓存换槽也能继续比较。
  std::shared_ptr<const LookupTable> previous_l2_table;
  // 当前版本表缺失时保持空引用。
  std::shared_ptr<const LookupTable> l2_table;

  // 每轮只取一个版本，保留紧邻的前一版作为基准。
  void get_l2_table() {
    auto cct = qcow_format->m_image_ctx->cct;
    // 所有版本都已消费时结束本索引的子请求。
    if (snap_id_to_l1_table.empty()) {
      finish(0);
      return;
    }

    // 有序表首项给出下一个待比较的版本。
    auto it = snap_id_to_l1_table.begin();
    auto [snap_id, l1_table] = *it;
    // 发起异步操作前移除已选项，下一轮不会重复处理。
    snap_id_to_l1_table.erase(it);

    // 把上一轮结果转为比较基准，清空本轮输出以表示可能缺表。
    previous_l2_table = l2_table;
    l2_table.reset();

    // 捕获数字编号，避免回调引用已经删除的映射条目。
    auto ctx = new LambdaContext([this, snap_id = snap_id](int r) {
      // 即使直接判定缺表也排到同一序列，防止多个索引同时更新差异表。
      boost::asio::post(qcow_format->m_strand, [this, snap_id, r]() {
        handle_get_l2_table(r, snap_id);
        });
    });

    // 历史版本可能较小，索引越界或一级项为零都按缺表处理。
    if (l1_table_index >= l1_table->size ||
        l1_table->cluster_offsets[l1_table_index] == 0) {
      ldout(cct, 20) << "l1_table_index=" << l1_table_index << ", "
                     << "snap_id=" << snap_id << ": DNE" << dendl;
      // 通过统一回调比较缺失与前一版的关系。
      ctx->complete(-ENOENT);
      return;
    }

    // 按格式掩码从一级项取出二级表的文件位置。
    uint64_t l2_table_offset = l1_table->cluster_offsets[l1_table_index] &
                               qcow_format->m_cluster_mask;

    ldout(cct, 20) << "l1_table_index=" << l1_table_index << ", "
                   << "snap_id=" << snap_id << ", "
                   << "l2_table_offset=" << l2_table_offset << dendl;
    // 请求整张已解码的表，使本组各片共用一次表查询。
    qcow_format->m_l2_table_cache->get_l2_table(l1_table, l2_table_offset,
                                                &l2_table, ctx);
  }

  // 对比相邻两版的映射，仅登记请求覆盖且描述值有变化的部分。
  void handle_get_l2_table(int r, uint64_t snap_id) {
    // 多组可同时查表，修改共享输出时必须回到格式对象的串行序列。
    ceph_assert(qcow_format->m_strand.running_in_this_thread());

    auto cct = qcow_format->m_image_ctx->cct;
    ldout(cct, 20) << "r=" << r << ", "
                   << "snap_id=" << snap_id << dendl;

    // 缺表用空引用参与差异计算，仍需判断旧数据是否消失。
    if (r == -ENOENT) {
      l2_table.reset();
    } else if (r < 0) {
      lderr(cct) << "failed to retrieve L2 table for snapshot " << snap_id
                 << ": " << cpp_strerror(r) << dendl;
      // 其他查表错误终止本组，已写入的变化不会在这里撤销。
      finish(r);
      return;
    }

    // compare the cluster offsets at each requested L2 offset between
    // the previous snapshot's L2 table and the current L2 table.
    // 暂以本版同时作为写入和读取版本，等待外层合并。
    auto& sparse_extents = (*snapshot_delta)[{snap_id, snap_id}];
    // 每轮只检查一个请求片段对应的二级项。
    for (auto& cluster_extent : cluster_extents) {
      // 从逻辑簇号低位提取同一组内的表下标。
      uint32_t l2_table_index =
        (cluster_extent.image_offset >> qcow_format->m_cluster_bits) &
        (qcow_format->m_l2_size - 1);

      // 无值表示没有可读表项，表项存在且数值为零则仍然有值。
      std::optional<uint64_t> cluster_offset;
      // 仅在本版表存在且下标有效时提取掩码后的描述值。
      if (l2_table && l2_table_index < l2_table->size) {
        cluster_offset = l2_table->cluster_offsets[l2_table_index] &
                         qcow_format->m_cluster_offset_mask;
      }

      std::optional<uint64_t> prev_cluster_offset;
      // 对上一版本使用相同掩码，首轮没有前表可取。
      if (previous_l2_table && l2_table_index < previous_l2_table->size) {
        prev_cluster_offset =
          previous_l2_table->cluster_offsets[l2_table_index] &
          qcow_format->m_cluster_offset_mask;
      }

      ldout(cct, 20) << "l1_table_index=" << l1_table_index << ", "
                     << "snap_id=" << snap_id << ", "
                     << "image_offset=" << cluster_extent.image_offset << ", "
                     << "l2_table_index=" << l2_table_index << ", "
                     << "cluster_offset=" << cluster_offset << ", "
                     << "prev_cluster_offset=" << prev_cluster_offset << dendl;

      // 变化默认按数据报告，只有下方两种条件改成清零。
      auto state = io::SPARSE_EXTENT_STATE_DATA;
      // 两版均缺项或取出的值相等时跳过，不逐字节比较内容。
      if (cluster_offset == prev_cluster_offset) {
        continue;
      } else if ((prev_cluster_offset && !cluster_offset) ||
                 *cluster_offset == QCOW_OFLAG_ZERO) {
        // 前版有项而本版缺项，或本版值恰为显式零标志，均记录清零。
        // explicitly zeroed or deallocated
        state = io::SPARSE_EXTENT_STATE_ZEROED;
      }

      // 即使整个簇映射变化，也只登记调用者实际请求的子区间。
      sparse_extents.insert(
        cluster_extent.image_offset, cluster_extent.cluster_length,
        {state, cluster_extent.cluster_length});
    }

    ldout(cct, 20) << "l1_table_index=" << l1_table_index << ", "
                   << "snap_id=" << snap_id << ", "
                   << "sparse_extents=" << sparse_extents << dendl;

    // continue processing the L2 table at this index for all snapshots
    // 当前版本已写完，再经引擎推进同一索引的下一版。
    boost::asio::post(*qcow_format->m_image_ctx->asio_engine,
                      [this]() { get_l2_table(); });
  }


  // 归还本组的完成计数并释放所持的两版表引用。
  void finish(int r) {
    auto cct = qcow_format->m_image_ctx->cct;
    ldout(cct, 20) << "r=" << r << dendl;

    // 通知外层后不再访问格式对象或共享结果。
    on_finish->complete(r);
    delete this;
  }
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::QCOWFormat: " << this \
                           << " " << __func__ << ": "

// 复制源描述并为所有差异组创建共同的串行执行序列。
template <typename I>
QCOWFormat<I>::QCOWFormat(
    I* image_ctx, const json_spirit::mObject& json_object,
    const SourceSpecBuilder<I>* source_spec_builder)
  : m_image_ctx(image_ctx), m_json_object(json_object),
    m_source_spec_builder(source_spec_builder),
    m_strand(boost::asio::make_strand(*image_ctx->asio_engine)) {
}

// 根据源描述先创建字节流，再通过流回调开始解释文件。
template <typename I>
void QCOWFormat<I>::open(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 构造器由打开源镜像的栈帧借出，在异步操作之前用完。
  int r = m_source_spec_builder->build_stream(m_json_object, &m_stream);
  // 后端配置无效时直接交回错误，尚无流可供探测。
  if (r < 0) {
    lderr(cct) << "failed to build migration stream handler: "
               << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  // 保留原打开通知，底层打开只完成第一个阶段。
  auto ctx = new LambdaContext([this, on_finish](int r) {
    handle_open(r, on_finish); });
  // 将连接结果送入格式层，成功后仍需读取映射元数据。
  m_stream->open(ctx);
}

// 只有可读的源流才能继续探测格式。
template <typename I>
void QCOWFormat<I>::handle_open(int r, Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 直接上报流错误，此分支没有调用格式层关闭接口。
  if (r < 0) {
    lderr(cct) << "failed to open QCOW image: " << cpp_strerror(r)
               << dendl;
    on_finish->complete(r);
    return;
  }

  // 成功后先读取公共前缀，避免按错误布局解释字段。
  probe(on_finish);
}

// 读取所有版本共有的魔数和版本号。
template <typename I>
void QCOWFormat<I>::probe(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 由探测回调选择后续读取路径，沿用原打开通知。
  auto ctx = new LambdaContext([this, on_finish](int r) {
    handle_probe(r, on_finish); });
  // 清空复用缓冲后从文件零偏移读取八字节。
  m_bl.clear();
  m_stream->read({{0, 8}}, &m_bl, ctx);
}

// 验证公共前缀并选择本次打开的头部解析流程。
template <typename I>
void QCOWFormat<I>::handle_probe(int r, Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 底层读取失败时不解释缓冲，直接返回原错误。
  if (r < 0) {
    lderr(cct) << "failed to probe QCOW image: " << cpp_strerror(r)
               << dendl;
    on_finish->complete(r);
    return;
  }

  // 在缓冲被下一阶段清空前复制紧凑前缀。
  auto header_probe = *reinterpret_cast<QCowHeaderProbe*>(
    m_bl.c_str());
  // 两个大端整数都必须先转换才能与本地常量比较。
  header_probe.magic = big_to_native(header_probe.magic);
  header_probe.version = big_to_native(header_probe.version);

  // 魔数不匹配时返回参数错误，不尝试当作 RAW 读取。
  if (header_probe.magic != QCOW_MAGIC) {
    lderr(cct) << "invalid QCOW header magic" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 前缀已复制，后续需从文件头重新读入完整结构。
  m_bl.clear();
  // 第一版仅在编入相应读取器时可用，否则返回不支持。
  if (header_probe.version == 1) {
#ifdef WITH_RBD_MIGRATION_FORMAT_QCOW_V1
    read_v1_header(on_finish);
#else // WITH_RBD_MIGRATION_FORMAT_QCOW_V1
    lderr(cct) << "QCOW is not supported" << dendl;
    on_finish->complete(-ENOTSUP);
#endif // WITH_RBD_MIGRATION_FORMAT_QCOW_V1
    return;
  } else if (header_probe.version >= 2 && header_probe.version <= 3) {
    // 第二和第三版复用同一解析入口，按版本决定扩展字段有效性。
    read_v2_header(on_finish);
    return;
  } else {
    lderr(cct) << "invalid QCOW header version " << header_probe.version
               << dendl;
    // 其余版本号不对应已知布局，直接拒绝。
    on_finish->complete(-EINVAL);
    return;
  }
}

// 可选的 read_v1_header 从零偏移重读紧凑头，流失败时直接传回错误。
// handle_read_v1_header 转换大端字段并复核魔数、版本、两种位宽、加密方式及容量对齐。
// 第一版按独立的二级位宽推算一级项数，检查容量后建立缓存并跳过快照目录。
#ifdef WITH_RBD_MIGRATION_FORMAT_QCOW_V1

template <typename I>
void QCOWFormat<I>::read_v1_header(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  auto ctx = new LambdaContext([this, on_finish](int r) {
    handle_read_v1_header(r, on_finish); });
  m_bl.clear();
  m_stream->read({{0, sizeof(QCowHeaderV1)}}, &m_bl, ctx);
}

template <typename I>
void QCOWFormat<I>::handle_read_v1_header(int r, Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << dendl;

  if (r < 0) {
    lderr(cct) << "failed to read QCOW header: " << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  auto header = *reinterpret_cast<QCowHeaderV1*>(m_bl.c_str());

  // byte-swap important fields
  header.magic = big_to_native(header.magic);
  header.version = big_to_native(header.version);
  header.backing_file_offset = big_to_native(header.backing_file_offset);
  header.backing_file_size = big_to_native(header.backing_file_size);
  header.size = big_to_native(header.size);
  header.crypt_method = big_to_native(header.crypt_method);
  header.l1_table_offset = big_to_native(header.l1_table_offset);

  if (header.magic != QCOW_MAGIC || header.version != 1) {
    // honestly shouldn't happen since we've already validated it
    lderr(cct) << "header is not QCOW" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  if (header.cluster_bits < QCOW_MIN_CLUSTER_BITS ||
      header.cluster_bits > QCOW_MAX_CLUSTER_BITS) {
    lderr(cct) << "invalid cluster bits: " << header.cluster_bits << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  if (header.l2_bits < (QCOW_MIN_CLUSTER_BITS - 3) ||
      header.l2_bits > (QCOW_MAX_CLUSTER_BITS - 3)) {
    lderr(cct) << "invalid L2 bits: " << header.l2_bits << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  if (header.crypt_method != QCOW_CRYPT_NONE) {
    lderr(cct) << "invalid or unsupported encryption method" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  m_size = header.size;
  if (p2roundup(m_size, static_cast<uint64_t>(512)) != m_size) {
    lderr(cct) << "image size is not a multiple of block size" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  m_backing_file_offset = header.backing_file_offset;
  m_backing_file_size = header.backing_file_size;

  m_cluster_bits = header.cluster_bits;
  m_cluster_size = 1UL << header.cluster_bits;
  m_cluster_offset_mask = (1ULL << (63 - header.cluster_bits)) - 1;
  m_cluster_mask = ~QCOW_OFLAG_COMPRESSED;

  m_l2_bits = header.l2_bits;
  m_l2_size = (1UL << m_l2_bits);

  m_l1_shift = m_cluster_bits + m_l2_bits;
  m_l1_table.size = (m_size + (1LL << m_l1_shift) - 1) >> m_l1_shift;
  m_l1_table_offset = header.l1_table_offset;
  if (m_size > (std::numeric_limits<uint64_t>::max() - (1ULL << m_l1_shift)) ||
      m_l1_table.size >
        (std::numeric_limits<int32_t>::max() / sizeof(uint64_t))) {
    lderr(cct) << "image size too big: " << m_size << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  ldout(cct, 15) << "size=" << m_size << ", "
                 << "cluster_bits=" << m_cluster_bits << ", "
                 << "l2_bits=" << m_l2_bits << dendl;

  // allocate memory for L1 table and L2 + cluster caches
  m_l2_table_cache = std::make_unique<L2TableCache>(this);
  m_cluster_cache = std::make_unique<ClusterCache>(this);

  read_l1_table(on_finish);
}

#endif // WITH_RBD_MIGRATION_FORMAT_QCOW_V1

// 从文件起点读取可容纳第三版扩展字段的共用头结构。
template <typename I>
void QCOWFormat<I>::read_v2_header(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 完整头的读取结果由版本感知的解析回调接收。
  auto ctx = new LambdaContext([this, on_finish](int r) {
    handle_read_v2_header(r, on_finish); });
  // 复用探测缓冲，按结构大小取字节，有效字段仍取决于版本和头长。
  m_bl.clear();
  m_stream->read({{0, sizeof(QCowHeader)}}, &m_bl, ctx);
}

// 验证镜像是否能按单流、普通二级表布局读取，并计算寻址参数。
template <typename I>
void QCOWFormat<I>::handle_read_v2_header(int r, Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 完整头读取失败时没有可用的索引参数，立即上报。
  if (r < 0) {
    lderr(cct) << "failed to read QCOW2 header: " << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  // 复制磁盘头后在本地副本转换字段，后续可以复用流缓冲。
  auto header = *reinterpret_cast<QCowHeader*>(m_bl.c_str());

  // byte-swap important fields
  // 先转换版本与布局字段，引用计数表不参与此处只读寻址。
  header.magic = big_to_native(header.magic);
  header.version = big_to_native(header.version);
  header.backing_file_offset = big_to_native(header.backing_file_offset);
  header.backing_file_size = big_to_native(header.backing_file_size);
  header.cluster_bits = big_to_native(header.cluster_bits);
  header.size = big_to_native(header.size);
  header.crypt_method = big_to_native(header.crypt_method);
  // 一级表项数和文件偏移分别用于检查覆盖范围和定位表。
  header.l1_size = big_to_native(header.l1_size);
  header.l1_table_offset = big_to_native(header.l1_table_offset);
  // 快照总数和首记录位置共同控制目录扫描。
  header.nb_snapshots = big_to_native(header.nb_snapshots);
  header.snapshots_offset = big_to_native(header.snapshots_offset);

  // 第二版在偏移 72 之后没有这些头字段，不能把读到的后续内容当作特性。
  if (header.version == 2) {
    // valid only for version >= 3
    header.incompatible_features = 0;
    header.compatible_features = 0;
    header.autoclear_features = 0;
    header.header_length = 72;
    header.compression_type = 0;
  } else {
    // 第三版以大端记录三组特性位和有效头长。
    header.incompatible_features = big_to_native(header.incompatible_features);
    header.compatible_features = big_to_native(header.compatible_features);
    header.autoclear_features = big_to_native(header.autoclear_features);
    header.header_length = big_to_native(header.header_length);
  }

  // 重读后的魔数和版本仍须满足当前解析器的布局前提。
  if (header.magic != QCOW_MAGIC || header.version < 2 || header.version > 3) {
    // honestly shouldn't happen since we've already validated it
    lderr(cct) << "header is not QCOW2" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 限定指数后再进行移位，簇大小允许从 512 字节到 2 MiB。
  if (header.cluster_bits < QCOW_MIN_CLUSTER_BITS ||
      header.cluster_bits > QCOW_MAX_CLUSTER_BITS) {
    lderr(cct) << "invalid cluster bits: " << header.cluster_bits << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 本路径不解密，非零加密方法会使打开失败。
  if (header.crypt_method != QCOW_CRYPT_NONE) {
    lderr(cct) << "invalid or unsupported encryption method" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 保存逻辑容量，后续一级表覆盖量和 HEAD 查询都使用它。
  m_size = header.size;
  // 向上取整后若有变化，说明容量没有按 512 字节对齐。
  if (p2roundup(m_size, static_cast<uint64_t>(512)) != m_size) {
    lderr(cct) << "image size is not a multiple of block size" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 有效头未覆盖压缩类型字节时，忽略缓冲在该处的内容。
  if (header.header_length <= offsetof(QCowHeader, compression_type)) {
    header.compression_type = 0;
  }

  // 非默认压缩类型或显式压缩特性任一出现都会返回参数错误。
  if ((header.compression_type != 0) ||
      ((header.incompatible_features & QCOW2_INCOMPAT_COMPRESSION) != 0)) {
    lderr(cct) << "invalid or unsupported compression type" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 外置数据需要第二个源流，当前实现只创建一个。
  if ((header.incompatible_features & QCOW2_INCOMPAT_DATA_FILE) != 0) {
    lderr(cct) << "external data file feature not supported" << dendl;
    // 此处通知不支持后没有立即返回，控制流仍会进入后续检查。
    on_finish->complete(-ENOTSUP);
  }

  // 扩展二级项带额外位图，后续固定八字节的索引计算不适用。
  if ((header.incompatible_features & QCOW2_INCOMPAT_EXTL2) != 0) {
    lderr(cct) << "extended L2 table feature not supported" << dendl;
    on_finish->complete(-ENOTSUP);
    return;
  }

  // 剔除所有已知位，包括未在上面单独拒绝的脏标记和损坏标记。
  header.incompatible_features &= ~QCOW2_INCOMPAT_MASK;
  // 剩余任一未知不兼容位都令当前布局无法被接受。
  if (header.incompatible_features != 0) {
    lderr(cct) << "unknown incompatible feature enabled" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 暂存后备路径位置和长度，活动一级表就绪后再决定是否支持。
  m_backing_file_offset = header.backing_file_offset;
  m_backing_file_size = header.backing_file_size;

  // 由簇位宽确定拆分逻辑区间时的边界。
  m_cluster_bits = header.cluster_bits;
  m_cluster_size = 1UL << header.cluster_bits;
  // 快照比较只取低位描述值，普通读取另用下一行的掩码。
  m_cluster_offset_mask = (1ULL << (63 - header.cluster_bits)) - 1;
  // 普通查表同时清除压缩和独占位，后面的缓存收到的是处理后的值。
  m_cluster_mask = ~(QCOW_OFLAG_COMPRESSED | QCOW_OFLAG_COPIED);

  // L2 table is fixed a (1) cluster block to hold 8-byte (3 bit) offsets
  // 每项占八字节，所以二级索引比簇内偏移少三位。
  m_l2_bits = m_cluster_bits - 3;
  m_l2_size = (1UL << m_l2_bits);

  // 一级项覆盖的字节数等于簇大小乘二级表项数。
  m_l1_shift = m_cluster_bits + m_l2_bits;
  // 按覆盖量向上取整，只读取活动容量必需的一级项。
  m_l1_table.size = (m_size + (1LL << m_l1_shift) - 1) >> m_l1_shift;
  m_l1_table_offset = header.l1_table_offset;
  // 检查容量加法余量以及按八字节换算后的一级表长度限制。
  if (m_size > (std::numeric_limits<uint64_t>::max() - (1ULL << m_l1_shift)) ||
      m_l1_table.size >
        (std::numeric_limits<int32_t>::max() / sizeof(uint64_t))) {
    lderr(cct) << "image size too big: " << m_size << dendl;
    on_finish->complete(-EINVAL);
    return;
  } else if (m_l1_table.size > header.l1_size) {
    // 声明的表可以有额外条目，但不能小到无法覆盖活动容量。
    lderr(cct) << "invalid L1 table size in header (" << header.l1_size
               << " < " << m_l1_table.size << ")" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 以头部声明的记录数和偏移初始化目录遍历。
  m_snapshot_count = header.nb_snapshots;
  m_snapshots_offset = header.snapshots_offset;

  ldout(cct, 15) << "size=" << m_size << ", "
                 << "cluster_bits=" << m_cluster_bits << ", "
                 << "l1_table_offset=" << m_l1_table_offset << ", "
                 << "snapshot_count=" << m_snapshot_count << ", "
                 << "snapshots_offset=" << m_snapshots_offset << dendl;

  // allocate memory for L1 table and L2 + cluster caches
  // 两个缓存依赖刚算出的簇布局，实际内容按需装入。
  m_l2_table_cache = std::make_unique<L2TableCache>(this);
  m_cluster_cache = std::make_unique<ClusterCache>(this);

  // 先扫描内部快照，目录结束后再读活动一级表。
  read_snapshot(on_finish);
}

// 逐条读取内部快照目录，结束后切换到当前镜像的映射根。
template <typename I>
void QCOWFormat<I>::read_snapshot(Context* on_finish) {
  // 目录偏移为零或条目数已满都结束扫描，包括没有内部快照的镜像。
  if (m_snapshots_offset == 0 || m_snapshots.size() == m_snapshot_count) {
    // 切换到独立的活动表偏移，不再沿目录游标读取。
    read_l1_table(on_finish);
    return;
  }

  // header is always aligned on 8 byte boundary
  // 前一条变长记录可能不满八字节，跳过填充再取固定头。
  m_snapshots_offset = p2roundup(m_snapshots_offset, static_cast<uint64_t>(8));

  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "snap_id=" << (m_snapshots.size() + 1) << ", "
                 << "offset=" << m_snapshots_offset << dendl;

  // 固定头读完才能知道后面各段的长度。
  auto ctx = new LambdaContext([this, on_finish](int r) {
    handle_read_snapshot(r, on_finish); });
  // 清掉上一阶段的缓冲，只取本条记录固定大小的部分。
  m_bl.clear();
  m_stream->read({{m_snapshots_offset, sizeof(QCowSnapshotHeader)}}, &m_bl,
                 ctx);
}

// 从固定头建立新版本条目并预留变长字段的空间。
template <typename I>
void QCOWFormat<I>::handle_read_snapshot(int r, Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << ", "
                 << "index=" << m_snapshots.size() << dendl;

  // 固定头读取失败就终止打开，不递增快照编号。
  if (r < 0) {
    lderr(cct) << "failed to read QCOW2 snapshot header: " << cpp_strerror(r)
               << dendl;
    on_finish->complete(r);
    return;
  }

  // 按本次返回的字节数把目录游标推进到扩展起点。
  m_snapshots_offset += m_bl.length();
  auto header = *reinterpret_cast<QCowSnapshotHeader*>(m_bl.c_str());

  // 按目录顺序分配从一开始的数字键，文件内字符串标识另存。
  auto& snapshot = m_snapshots[m_snapshots.size() + 1];
  // 先把两个字符串调整到声明长度，随后据此计算和切分读取范围。
  snapshot.id.resize(big_to_native(header.id_str_size));
  snapshot.name.resize(big_to_native(header.name_size));
  // 记录本版一级表的位置和项数，读取该表不改变目录游标。
  snapshot.l1_table_offset = big_to_native(header.l1_table_offset);
  snapshot.l1_table.size = big_to_native(header.l1_size);
  // 将秒与纳秒分别写入导出快照所用的时间戳。
  snapshot.timestamp.sec_ref() = big_to_native(header.date_sec);
  snapshot.timestamp.nsec_ref() = big_to_native(header.date_nsec);
  // 扩展长度也包含本实现不解释的字段，需要整体跳过。
  snapshot.extra_data_size = big_to_native(header.extra_data_size);

  ldout(cct, 10) << "snap_id=" << m_snapshots.size() << ", "
                 << "id_str_len=" << snapshot.id.size() << ", "
                 << "name_str_len=" << snapshot.name.size() << ", "
                 << "l1_table_offset=" << snapshot.l1_table_offset << ", "
                 << "l1_size=" << snapshot.l1_table.size << ", "
                 << "extra_data_size=" << snapshot.extra_data_size << dendl;

  // 用本条记录的长度继续读取扩展和文本，此时还不能把游标当作下一条固定头。
  read_snapshot_extra(on_finish);
}

// 一次读取紧随固定头的三个变长部分。
template <typename I>
void QCOWFormat<I>::read_snapshot_extra(Context* on_finish) {
  // 固定头已建立条目，最大数字键就是当前正在填充的快照。
  ceph_assert(!m_snapshots.empty());
  auto& snapshot = m_snapshots.rbegin()->second;

  // 扩展、原标识和名称在文件中连续存放，长度均以字节计。
  uint32_t length = snapshot.extra_data_size +
                    snapshot.id.size() +
                    snapshot.name.size();
  // 三段合计为零时没有内容可从流读取。
  if (length == 0) {
    uuid_d uuid_gen;
    // 为无名记录生成当前打开期间使用的名字。
    uuid_gen.generate_random();
    snapshot.name = uuid_gen.to_string();

    // 此分支直接继续目录扫描，跳过容量回填和本版一级表装入。
    read_snapshot(on_finish);
    return;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "snap_id=" << m_snapshots.size() << ", "
                 << "offset=" << m_snapshots_offset << ", "
                 << "length=" << length << dendl;

  // 保存当前记录的变长区起点，再把游标移到该区末尾。
  auto offset = m_snapshots_offset;
  m_snapshots_offset += length;

  // 回调按固定头保存的长度分割读取结果。
  auto ctx = new LambdaContext([this, on_finish](int r) {
    handle_read_snapshot_extra(r, on_finish); });
  // 清除固定头字节后再复用缓冲，保证扩展从缓冲首字节开始。
  m_bl.clear();
  m_stream->read({{offset, length}}, &m_bl, ctx);
}

// 解析创建快照时的磁盘容量和两段文本，为读取该版本映射做准备。
template <typename I>
void QCOWFormat<I>::handle_read_snapshot_extra(int r, Context* on_finish) {
  // 同一时间只解析一条快照，尾条目对应刚返回的变长区。
  ceph_assert(!m_snapshots.empty());
  auto& snapshot = m_snapshots.rbegin()->second;

  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << ", "
                 << "snap_id=" << m_snapshots.size() << dendl;

  // 变长区读取失败时不继续使用已前移的目录游标。
  if (r < 0) {
    lderr(cct) << "failed to read QCOW2 snapshot header extra: "
               << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  // 扩展必须覆盖完整的八字节磁盘容量，避免误读紧随其后的标识。
  if (snapshot.extra_data_size >=
        offsetof(QCowSnapshotExtraData, disk_size) + sizeof(uint64_t))  {
    auto extra = reinterpret_cast<const QCowSnapshotExtraData*>(m_bl.c_str());
    // 采用创建快照时记录的逻辑字节数，允许与 HEAD 容量不同。
    snapshot.size = big_to_native(extra->disk_size);
  } else {
    // 缺少完整容量字段时用当前镜像容量代替。
    snapshot.size = m_size;
  }

  auto data = reinterpret_cast<const char*>(m_bl.c_str());
  // 越过全部扩展字节，包括尚未识别的尾部字段。
  data += snapshot.extra_data_size;

  // 标识存在时按确切长度复制并推进名称起点。
  if (!snapshot.id.empty()) {
    snapshot.id = std::string(data, snapshot.id.size());
    data += snapshot.id.size();
  }

  // 名称按声明长度截取，无需依赖文件中的终止符。
  if (!snapshot.name.empty()) {
    snapshot.name = std::string(data, snapshot.name.size());
    data += snapshot.name.size();
  } else {
    // 名称长度为零时临时生成新名字，数字键仍按目录顺序确定。
    uuid_d uuid_gen;
    uuid_gen.generate_random();
    snapshot.name = uuid_gen.to_string();
  }

  ldout(cct, 10) << "snap_id=" << m_snapshots.size() << ", "
                 << "name=" << snapshot.name << ", "
                 << "size=" << snapshot.size << dendl;
  // 用固定头记录的偏移加载本版本自己的一级映射。
  read_snapshot_l1_table(on_finish);
}

// 将快照一级映射直接读入该版本长期持有的表缓冲。
template <typename I>
void QCOWFormat<I>::read_snapshot_l1_table(Context* on_finish) {
  // 读取对象是刚完成名称和容量解析的最新条目。
  ceph_assert(!m_snapshots.empty());
  auto& snapshot = m_snapshots.rbegin()->second;

  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "snap_id=" << m_snapshots.size() << ", "
                 << "l1_table_offset=" << snapshot.l1_table_offset
                 << dendl;

  // 等本版一级表就绪后才允许推进目录。
  auto ctx = new LambdaContext([this, on_finish](int r) {
    handle_read_snapshot_l1_table(r, on_finish); });
  // 文件偏移以字节计，项数乘以八才是本次读取长度。
  m_stream->read({{snapshot.l1_table_offset,
                   snapshot.l1_table.size * sizeof(uint64_t)}},
                 &snapshot.l1_table.bl, ctx);
}

// 为历史版本准备可直接索引的主机字节序一级表。
template <typename I>
void QCOWFormat<I>::handle_read_snapshot_l1_table(int r, Context* on_finish) {
  // 在继续插入新记录之前取得当前表的拥有者。
  ceph_assert(!m_snapshots.empty());
  auto& snapshot = m_snapshots.rbegin()->second;

  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << ", "
                 << "snap_id=" << m_snapshots.size() << dendl;

  // 本版映射读取失败时终止打开，不能继续交付其余版本。
  if (r < 0) {
    lderr(cct) << "failed to read snapshot L1 table: " << cpp_strerror(r)
               << dendl;
    on_finish->complete(r);
    return;
  }

  // 原地解码本版的表项，后续查表无需再次交换字节序。
  snapshot.l1_table.decode();
  // 回到保留的目录游标，判断是否还有下一条快照。
  read_snapshot(on_finish);
}

// 从活动表位置装入 HEAD 逻辑容量所需的映射。
template <typename I>
void QCOWFormat<I>::read_l1_table(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 活动表完成回调还要检查后备文件依赖。
  auto ctx = new LambdaContext([this, on_finish](int r) {
    handle_read_l1_table(r, on_finish); });
  // 使用计算得到的项数读取字节，结果常驻于活动表中。
  m_stream->read({{m_l1_table_offset,
                   m_l1_table.size * sizeof(uint64_t)}},
                 &m_l1_table.bl, ctx);
}

// 活动映射就绪后执行打开流程的最后一个依赖检查。
template <typename I>
void QCOWFormat<I>::handle_read_l1_table(int r, Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 即使历史表已经装入，活动表读取失败仍会使整个打开失败。
  if (r < 0) {
    lderr(cct) << "failed to read L1 table: " << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  // 把活动表转换为与历史表相同的主机字节序。
  m_l1_table.decode();
  // 直到排除外部后备依赖才能确认单流读取成立。
  read_backing_file(on_finish);
}

// 只检查头部记录的后备路径信息，不在此处打开父镜像。
template <typename I>
void QCOWFormat<I>::read_backing_file(Context* on_finish) {
  // 偏移或长度任一个为零就按无需后备文件处理。
  if (m_backing_file_offset == 0 || m_backing_file_size == 0) {
    // all data is within the specified file
    // 完成最初的打开回调，上层随后可查询容量和快照。
    on_finish->complete(0);
    return;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // TODO add support for backing files
  // 两者都非零时返回不支持，没有沿路径读取缺失簇的回退步骤。
  on_finish->complete(-ENOTSUP);
}

// 对已构造的源流发起关闭并移交结束通知。
template <typename I>
void QCOWFormat<I>::close(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 关闭只委托给流，一级表和缓存仍由格式对象持有。
  m_stream->close(on_finish);
}

// 将文件内快照转换为上层可安装到源镜像的用户快照信息。
template <typename I>
void QCOWFormat<I>::get_snapshots(SnapInfos* snap_infos, Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 先清空输出，活动版本另有独立入口，不在此表中。
  snap_infos->clear();
  // 对每个迁移编号复制名字、容量和创建时间。
  for (auto& [snap_id, snapshot] : m_snapshots) {
    // 使用用户快照命名空间，未从后备路径构造父镜像信息。
    SnapInfo snap_info(snapshot.name, cls::rbd::UserSnapshotNamespace{},
                       snapshot.size, {}, 0, 0, snapshot.timestamp);
    // 保留目录遍历生成的编号，后续读请求按同一键选表。
    snap_infos->emplace(snap_id, snap_info);
  }

  // 全部记录已复制，调用者此时可以建立快照上下文。
  on_finish->complete(0);
}

// 按调用方提供的版本号查询缓存的虚拟字节数。
template <typename I>
void QCOWFormat<I>::get_image_size(uint64_t snap_id, uint64_t* size,
                                  Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "snap_id=" << snap_id << dendl;

  // HEAD 使用文件头容量，无需查快照目录。
  if (snap_id == CEPH_NOSNAP) {
    *size = m_size;
  } else {
    auto snapshot_it = m_snapshots.find(snap_id);
    // 未知历史编号直接返回缺失，保持输出参数原值。
    if (snapshot_it == m_snapshots.end()) {
      on_finish->complete(-ENOENT);
      return;
    }

    auto& snapshot = snapshot_it->second;
    // 历史版本返回解析该记录时保存的容量。
    *size = snapshot.size;
  }

  // 两种命中路径都在写回容量后完成。
  on_finish->complete(0);
}

// 为整笔逻辑读选定唯一的一级表，再异步解析各片段。
template <typename I>
void QCOWFormat<I>::read(
    io::AioCompletion* aio_comp, uint64_t snap_id, io::Extents&& image_extents,
    io::ReadResult&& read_result, int op_flags, int read_flags,
    const ZTracer::Trace &parent_trace) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "snap_id=" << snap_id << ", "
                 << "image_extents=" << image_extents << dendl;

  const LookupTable* l1_table = nullptr;
  // 当前视图直接使用活动映射。
  if (snap_id == CEPH_NOSNAP) {
    l1_table = &m_l1_table;
  } else {
    // 历史视图必须按迁移编号查找，不能按文件内标识字符串查找。
    auto snapshot_it = m_snapshots.find(snap_id);
    if (snapshot_it == m_snapshots.end()) {
      // 未知版本令整笔读失败，此时还没有可忽略缺失的分片回调。
      aio_comp->fail(-ENOENT);
      return;
    }

    auto& snapshot = snapshot_it->second;
    // 固定历史表后，后续簇查询不会转向 HEAD。
    l1_table = &snapshot.l1_table;
  }

  // 在移交区间前保存结果目标和原始顺序，供异步片段重组。
  aio_comp->read_result = std::move(read_result);
  aio_comp->read_result.set_image_extents(image_extents);

  // 请求接管逻辑区间，一级表仍由格式对象持有。
  auto read_request = new ReadRequest(this, aio_comp, l1_table,
                                      std::move(image_extents));
  // 由请求负责映射失败收尾或向各数据读回调移交完成责任。
  read_request->send();
}

// 按一级表索引拆组，同一组内顺序比较所有版本的二级表。
template <typename I>
void QCOWFormat<I>::list_snaps(io::Extents&& image_extents,
                              io::SnapIds&& snap_ids, int list_snaps_flags,
                              io::SnapshotDelta* snapshot_delta,
                              const ZTracer::Trace &parent_trace,
                              Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "image_extents=" << image_extents << dendl;

  // 先沿簇边界切分，确保一个片段只涉及一个二级项。
  ClusterExtents cluster_extents;
  populate_cluster_extents(cct, m_cluster_size, image_extents,
                           &cluster_extents);

  // map L1 table indexes to cluster extents
  // 每组对应一张二级表覆盖的逻辑范围。
  std::map<uint64_t, ClusterExtents> l1_cluster_extents;
  // 取逻辑地址的高位作为分组键，允许多个输入段落在同一组。
  for (auto& cluster_extent : cluster_extents) {
    uint32_t l1_table_index = cluster_extent.image_offset >> m_l1_shift;
    auto& l1_cluster_extent = l1_cluster_extents[l1_table_index];
    // 按全部片段数预留容量，再把当前片段追加到对应组。
    l1_cluster_extent.reserve(cluster_extents.size());
    l1_cluster_extent.push_back(cluster_extent);
  }

  // 保存每个版本的常驻表指针，比较期间不复制整张一级表。
  std::map<uint64_t, const LookupTable*> snap_id_to_l1_table;
  // 先纳入全部历史记录，以便识别未请求版本中发生的变化。
  for (auto& [snap_id, snapshot] : m_snapshots) {
    snap_id_to_l1_table[snap_id] = &snapshot.l1_table;
  }
  // 将活动表放在最后一个版本位置，比较最后快照到当前的变化。
  snap_id_to_l1_table[CEPH_NOSNAP] = &m_l1_table;

  // 留住原区间和目标版本列表，供全部组完成后处理缩容和归并。
  on_finish = new LambdaContext([this, image_extents,
                                 snap_ids=std::move(snap_ids),
                                 snapshot_delta, on_finish](int r) mutable {
    handle_list_snaps(r, std::move(image_extents), std::move(snap_ids),
                      snapshot_delta, on_finish);
  });

  // 汇合器按一级索引组计数，每组内部自行遍历版本。
  auto gather_ctx = new C_Gather(cct, on_finish);

  // 各索引组可独立查表，共享差异结果的写入由格式层串行化。
  for (auto& [l1_table_index, cluster_extents] : l1_cluster_extents) {
    // 移交本组的片段，并为其分配独立的完成通知。
    auto list_snaps_request = new ListSnapsRequest(
      this, l1_table_index, std::move(cluster_extents), snap_id_to_l1_table,
      snapshot_delta, gather_ctx->new_sub());
    // 从本组的首个版本开始比较，完成后请求自行释放。
    list_snaps_request->send();
  }

  // 全组登记后开放最终通知，空请求也可进入收尾。
  gather_ctx->activate();
}

// 在表项变化之外补记相邻版本的容量缩减，再按目标版本归并。
template <typename I>
void QCOWFormat<I>::handle_list_snaps(int r, io::Extents&& image_extents,
                                      io::SnapIds&& snap_ids,
                                      io::SnapshotDelta* snapshot_delta,
                                      Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << ", "
                 << "snapshot_delta=" << *snapshot_delta << dendl;

  // 尚无前一版时不推断缩容，零容量本身仍是有效值。
  std::optional<uint64_t> previous_size = std::nullopt;
  // 按编号递增遍历，保留上一轮的虚拟容量。
  for (auto& [snap_id, snapshot] : m_snapshots) {
    auto sparse_extents = &(*snapshot_delta)[{snap_id, snap_id}];
    // 只把请求与本次截断尾部相交的部分写为清零，并更新前值。
    util::zero_shrunk_snapshot(cct, image_extents, snap_id, snapshot.size,
                               &previous_size, sparse_extents);
  }

  // HEAD 另存，必须补做最后历史版本到当前容量的比较。
  auto sparse_extents = &(*snapshot_delta)[{CEPH_NOSNAP, CEPH_NOSNAP}];
  util::zero_shrunk_snapshot(cct, image_extents, CEPH_NOSNAP, m_size,
                             &previous_size, sparse_extents);

  // 将未请求版本的变化归入后续目标版本，保留读取来源并剔除被覆盖的旧区间。
  // 合并函数要求目标编号列表非空，并按递增顺序向后寻找写入版本。
  util::merge_snapshot_delta(snap_ids, snapshot_delta);
  // 即使有组失败也会执行上述整理，调用者仍须检查原汇合状态。
  on_finish->complete(r);
}

} // namespace migration
} // namespace librbd

template class librbd::migration::QCOWFormat<librbd::ImageCtx>;
