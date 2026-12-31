// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/SourceSpecBuilder.h"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/migration/FileStream.h"
#include "librbd/migration/HttpStream.h"
#include "librbd/migration/S3Stream.h"
#if defined(HAVE_LIBNBD)
#include "librbd/migration/NBDStream.h"
#endif
#include "librbd/migration/NativeFormat.h"
#include "librbd/migration/QCOWFormat.h"
#include "librbd/migration/RawFormat.h"
#include "librbd/migration/RawSnapshot.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::SourceSpecBuilder: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace migration {

namespace {

// 每个独立的字节源都在所属对象的这个字段下描述。
const std::string STREAM_KEY{"stream"};
// 同名字段在格式、快照和流三层分别解析。
const std::string TYPE_KEY{"type"};

} // anonymous namespace

// 将源描述解析为后续工厂可按键查询的对象。
template <typename I>
int SourceSpecBuilder<I>::parse_source_spec(
    const std::string& source_spec,
    json_spirit::mObject* source_spec_object) {
  json_spirit::mValue json_root;
  // 语法解析成功后仍需排除数组、标量等非对象根节点。
  if (json_spirit::read(source_spec, json_root)) {
    try {
      // 取出完整对象后才更新调用方的输出。
      *source_spec_object = json_root.get_obj();
      return 0;
    // 根类型错误与语法错误统一返回消息格式错误。
    } catch (std::runtime_error&) {
    }
  }

  // 此时尚未选择格式，字段缺失会在后续阶段单独报错。
  return -EBADMSG;
}

// 为外部迁移源选择负责解释镜像布局的格式对象。
template <typename I>
int SourceSpecBuilder<I>::build_format(
    const json_spirit::mObject& source_spec_object,
    std::unique_ptr<FormatInterface>* format) const {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 从顶层取格式名，避免与嵌套的流类型混淆。
  auto type_value_it = source_spec_object.find(TYPE_KEY);
  // 缺少字符串类型名属于参数错误。
  if (type_value_it == source_spec_object.end() ||
      type_value_it->second.type() != json_spirit::str_type) {
    lderr(cct) << "failed to locate format type value" << dendl;
    return -EINVAL;
  }

  // 原生源已由打开请求提前分流，这里只处理外部镜像格式。
  auto& type = type_value_it->second.get_str();
  // QCOW 从同一个文件中解析活动映射和内部快照。
  if (type == "qcow") {
    // 交出格式所有权，打开时再借此构造器创建底层流。
    format->reset(QCOWFormat<I>::create(m_image_ctx, source_spec_object, this));
  } else if (type == "raw") {
    // RAW 将顶层对象作为 HEAD，并单独解析各历史版本。
    format->reset(RawFormat<I>::create(m_image_ctx, source_spec_object, this));
  } else {
    lderr(cct) << "unknown or unsupported format type '" << type << "'"
               << dendl;
    // 类型名有效但此工厂没有对应格式实现。
    return -ENOSYS;
  }
  return 0;
}

// 为 RAW 版本表建立单个条目，此时还没有发起流读取。
template <typename I>
int SourceSpecBuilder<I>::build_snapshot(
    const json_spirit::mObject& source_spec_object, uint64_t index,
    std::shared_ptr<SnapshotInterface>* snapshot) const {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 每个快照描述都要自行给出类型，不能沿用顶层字段。
  auto type_value_it = source_spec_object.find(TYPE_KEY);
  // 缺失或类型不符时拒绝构造该版本。
  if (type_value_it == source_spec_object.end() ||
      type_value_it->second.type() != json_spirit::str_type) {
    lderr(cct) << "failed to locate snapshot type value" << dendl;
    return -EINVAL;
  }

  auto& type = type_value_it->second.get_str();
  // 当前快照工厂只接受完整的 RAW 版本。
  if (type == "raw") {
    // 将序号传给快照以区分需要名字的历史版本和 HEAD。
    snapshot->reset(RawSnapshot<I>::create(m_image_ctx, source_spec_object,
                                           this, index));
  } else {
    lderr(cct) << "unknown or unsupported snapshot type '" << type << "'"
               << dendl;
    // 未实现的快照类型会使整组版本构造失败。
    return -ENOSYS;
  }
  return 0;
}

// 按嵌套描述选择提供物理字节的后端。
template <typename I>
int SourceSpecBuilder<I>::build_stream(
    const json_spirit::mObject& source_spec_object,
    std::shared_ptr<StreamInterface>* stream) const {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 从当前版本或 QCOW 顶层定位流配置。
  auto stream_value_it = source_spec_object.find(STREAM_KEY);
  // 没有对象形式的配置就无法进一步选择后端。
  if (stream_value_it == source_spec_object.end() ||
      stream_value_it->second.type() != json_spirit::obj_type) {
    lderr(cct) << "failed to locate stream object" << dendl;
    return -EINVAL;
  }

  // 后端只接收流子对象，不会读取外层的快照数组。
  auto& stream_obj = stream_value_it->second.get_obj();
  auto type_value_it = stream_obj.find(TYPE_KEY);
  // 要求流类型为字符串，具体地址由后端打开时校验。
  if (type_value_it == stream_obj.end() ||
      type_value_it->second.type() != json_spirit::str_type) {
    lderr(cct) << "failed to locate stream type value" << dendl;
    return -EINVAL;
  }

  auto& type = type_value_it->second.get_str();
  // 本地文件由文件流解释偏移和空洞。
  if (type == "file") {
    stream->reset(FileStream<I>::create(m_image_ctx, stream_obj));
  } else if (type == "http") {
    // 普通 HTTP 源通过范围请求读取字节。
    stream->reset(HttpStream<I>::create(m_image_ctx, stream_obj));
  } else if (type == "s3") {
    // S3 在 HTTP 请求上附加认证，后续 NBD 分支仅在编入支持时存在。
    stream->reset(S3Stream<I>::create(m_image_ctx, stream_obj));
#if defined(HAVE_LIBNBD)
  } else if (type == "nbd") {
    stream->reset(NBDStream<I>::create(m_image_ctx, stream_obj));
#endif
  } else {
    lderr(cct) << "unknown or unsupported stream type '" << type << "'"
               << dendl;
    // 未编入的后端与未知类型都返回未实现。
    return -ENOSYS;
  }

  // 到这里仅完成对象创建，连接失败由 open 回调报告。
  return 0;
}

} // namespace migration
} // namespace librbd

template class librbd::migration::SourceSpecBuilder<librbd::ImageCtx>;
