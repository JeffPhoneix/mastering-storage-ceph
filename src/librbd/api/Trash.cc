// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/Trash.h"
#include "include/rados/librados.hpp"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/dout.h"
#include "common/errno.h"
#include "common/Cond.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/AsioEngine.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/internal.h"
#include "librbd/Operations.h"
#include "librbd/TrashWatcher.h"
#include "librbd/Utils.h"
#include "librbd/api/DiffIterate.h"
#include "librbd/exclusive_lock/Policy.h"
#include "librbd/image/RemoveRequest.h"
#include "librbd/mirror/DisableRequest.h"
#include "librbd/mirror/EnableRequest.h"
#include "librbd/trash/MoveRequest.h"
#include "librbd/trash/RemoveRequest.h"
#include <json_spirit/json_spirit.h>
#include "librbd/journal/DisabledPolicy.h"
#include "librbd/image/ListWatchersRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::api::Trash: " << __func__ << ": "

namespace librbd {
namespace api {

// 普通恢复接受用户、镜像同步和用户父镜像条目，迁移另传来源集合。
template <typename I>
const typename Trash<I>::TrashImageSources Trash<I>::ALLOWED_RESTORE_SOURCES {
    cls::rbd::TRASH_IMAGE_SOURCE_USER,
    cls::rbd::TRASH_IMAGE_SOURCE_MIRRORING,
    cls::rbd::TRASH_IMAGE_SOURCE_USER_PARENT
  };

namespace {

// 在移出活动目录前停用镜像同步。
template <typename I>
int disable_mirroring(I *ictx) {
  ldout(ictx->cct, 10) << dendl;

  C_SaferCond ctx;
  // 不强制停用，但要求移除同步记录。
  auto req = mirror::DisableRequest<I>::create(ictx, false, true, &ctx);
  req->send();
  // 等待异步停用完成，失败时向移入流程返回原错误。
  int r = ctx.wait();
  if (r < 0) {
    lderr(ictx->cct) << "failed to disable mirroring: " << cpp_strerror(r)
                     << dendl;
    return r;
  }

  return 0;
}

// 恢复目录后按池策略重新启用日志模式同步。
template <typename I>
int enable_mirroring(IoCtx &io_ctx, const std::string &image_id) {
  auto cct = reinterpret_cast<CephContext*>(io_ctx.cct());

  uint64_t features;
  uint64_t incompatible_features;
  // 按 ID 读取头对象特性，此时无需重新打开整幅镜像。
  int r = cls_client::get_features(&io_ctx, util::header_name(image_id), true,
                                   &features, &incompatible_features);
  if (r < 0) {
    lderr(cct) << "failed to retrieve features: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 没有日志特性时跳过自动启用。
  if ((features & RBD_FEATURE_JOURNALING) == 0) {
    return 0;
  }

  cls::rbd::MirrorMode mirror_mode;
  // 查询池级同步策略，除记录缺失外的读取错误直接返回。
  r = cls_client::mirror_mode_get(&io_ctx, &mirror_mode);
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to retrieve mirror mode: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 只有整池同步模式才自动为恢复的镜像启用日志同步。
  if (mirror_mode != cls::rbd::MIRROR_MODE_POOL) {
    ldout(cct, 10) << "not pool mirroring mode" << dendl;
    return 0;
  }

  ldout(cct, 10) << dendl;

  // 临时引擎为启用请求提供工作队列，作用域覆盖等待过程。
  AsioEngine asio_engine(io_ctx);

  C_SaferCond ctx;
  // 按镜像 ID 启用日志模式，不预设镜像已清理。
  auto req = mirror::EnableRequest<I>::create(
    io_ctx, image_id, cls::rbd::MIRROR_IMAGE_MODE_JOURNAL, "", false,
    asio_engine.get_work_queue(), &ctx);
  req->send();
  // 等待最终回调，恢复流程可单独决定是否忽略错误。
  r = ctx.wait();
  if (r < 0) {
    lderr(cct) << "failed to enable mirroring: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  return 0;
}

// 分页读取完整内部记录，供公开列举和中断恢复使用。
int list_trash_image_specs(
    librados::IoCtx &io_ctx,
    std::map<std::string, cls::rbd::TrashImageSpec>* trash_image_specs,
    bool exclude_user_remove_source) {
  CephContext *cct((CephContext *)io_ctx.cct());
  ldout(cct, 20) << "list_trash_image_specs " << &io_ctx << dendl;

  bool more_entries;
  // 每批最多取一千零二十四条，首次从空游标开始。
  uint32_t max_read = 1024;
  std::string last_read;
  do {
    std::map<std::string, cls::rbd::TrashImageSpec> trash_entries;
    // 以原始页最后一个 ID 为下一页的排他起点。
    int r = cls_client::trash_list(&io_ctx, last_read, max_read,
                                   &trash_entries);
    // 普通读错中止整次列举，回收站对象不存在则结束扫描。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "error listing rbd trash entries: " << cpp_strerror(r)
                 << dendl;
      return r;
    } else if (r == -ENOENT) {
      break;
    }

    // 空页没有可推进的游标。
    if (trash_entries.empty()) {
      break;
    }

    // 按 ID 汇总本页，过滤依据为来源字段而非状态字段。
    for (const auto &entry : trash_entries) {
      if (exclude_user_remove_source &&
          entry.second.source == cls::rbd::TRASH_IMAGE_SOURCE_REMOVING) {
        continue;
      }

      // 保留完整状态，供按名重试时辨认未完成的移动。
      trash_image_specs->insert({entry.first, entry.second});
    }

    // 用过滤前的末项和条数判断是否续读，避免整页被过滤后漏项。
    last_read = trash_entries.rbegin()->first;
    more_entries = (trash_entries.size() >= max_read);
  } while (more_entries);

  return 0;
}

} // anonymous namespace

// 按已知 ID 检查镜像并把名称从活动目录转入回收站。
template <typename I>
int Trash<I>::move(librados::IoCtx &io_ctx, rbd_trash_image_source_t source,
                   const std::string &image_name, const std::string &image_id,
                   uint64_t delay) {
  // 名称用于还原目录，编号用于定位头对象和回收站记录。
  ceph_assert(!image_name.empty() && !image_id.empty());
  CephContext *cct((CephContext *)io_ctx.cct());
  ldout(cct, 20) << &io_ctx << " name=" << image_name << ", id=" << image_id
                 << dendl;

  // 按编号打开且跳过父镜像，移入过程无需读取父数据。
  auto ictx = new I("", image_id, nullptr, io_ctx, false);
  int r = ictx->state->open(OPEN_FLAG_SKIP_OPEN_PARENT);

  // 允许镜像已找不到时继续完成目录转移，其他打开错误立即返回。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to open image: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 仅成功打开的上下文可以参与同步和锁检查。
  if (r == 0) {
    cls::rbd::MirrorImage mirror_image;
    // 先辨别同步模式，决定应在申请独占锁前还是之后停用。
    int mirror_r = cls_client::mirror_image_get(&ictx->md_ctx, ictx->id,
                                                &mirror_image);
    // 缺少同步记录可继续，其他查询错误在此直接返回，未显式关闭镜像。
    if (mirror_r == -ENOENT) {
      ldout(ictx->cct, 10) << "mirroring is not enabled for this image"
                           << dendl;
    } else if (mirror_r < 0) {
      lderr(ictx->cct) << "failed to retrieve mirror image: "
                       << cpp_strerror(mirror_r) << dendl;
      return mirror_r;
    // 快照模式的远端同步进程可能持锁，先通知其停止同步。
    } else if (mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
      // a remote rbd-mirror might own the exclusive-lock on this image
      // and therefore we need to disable mirroring so that it closes the image
      r = disable_mirroring<I>(ictx);
      if (r < 0) {
        // 停用失败时关闭已打开的上下文，不再申请锁。
        ictx->state->close();
        return r;
      }
    }

    // 对启用日志的镜像，仅替换当前上下文的日志策略。
    if (ictx->test_features(RBD_FEATURE_JOURNALING)) {
      // 写锁保护策略指针替换，防止其他路径同时访问旧策略。
      std::unique_lock image_locker{ictx->image_lock};
      ictx->set_journal_policy(new journal::DisabledPolicy());
    }

    // 以所有权读锁保护独占锁指针的检查与使用。
    ictx->owner_lock.lock_shared();
    if (ictx->exclusive_lock != nullptr) {
      // 先增加一层管理请求阻塞，操作层取锁时只会撤销自己增加的那一层。
      ictx->exclusive_lock->block_requests(0);

      // 操作层可放开读锁再申请独占锁，返回时仍持读锁，锁对象可能已更换。
      r = ictx->operations->prepare_image_update(
        exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL, true);
      // 取锁失败统一报忙，关闭前先释放本地所有权锁。
      if (r < 0) {
        lderr(cct) << "cannot obtain exclusive lock - not removing" << dendl;
        ictx->owner_lock.unlock_shared();
        ictx->state->close();
        return -EBUSY;
      }
    }
    // 退出所有权检查后再读取迁移和组元数据。
    ictx->owner_lock.unlock_shared();

    // 共享锁使两项准入判断看到同一份本地镜像状态。
    ictx->image_lock.lock_shared();
    // 已有迁移信息时拒绝移动，先解锁再关闭上下文。
    if (!ictx->migration_info.empty()) {
      lderr(cct) << "cannot move migrating image to trash" << dendl;
      ictx->image_lock.unlock_shared();
      ictx->state->close();
      return -EBUSY;
    }
    // 迁移隐藏源镜像时允许保留组关系，普通移动则返回多链接错误。
    if (ictx->group_spec.is_valid() &&
        source != RBD_TRASH_IMAGE_SOURCE_MIGRATION) {
      lderr(cct) << "image is in a group - not moving to trash" << dendl;
      ictx->image_lock.unlock_shared();
      ictx->state->close();
      return -EMLINK;
    }
    // 释放元数据读锁后才能等待异步停用和关闭。
    ictx->image_lock.unlock_shared();

    // 之前未停用的其他同步模式在通过准入检查后处理。
    if (mirror_r >= 0 &&
        mirror_image.mode != cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
      r = disable_mirroring<I>(ictx);
      if (r < 0) {
        // 停用失败也要关闭上下文，目录转移尚未开始。
        ictx->state->close();
        return r;
      }
    }

    // 先关闭镜像，后面的目录操作只使用池连接和镜像标识。
    ictx->state->close();
  }

  // 以本次移入时间为起点，加上调用方指定的延迟秒数。
  utime_t delete_time{ceph_clock_now()};
  utime_t deferment_end_time{delete_time};
  deferment_end_time += delay;
  // 将来源、原名和两个时间写入同一条回收站记录。
  cls::rbd::TrashImageSpec trash_image_spec{
    static_cast<cls::rbd::TrashImageSource>(source), image_name,
    delete_time, deferment_end_time};

  // 先标为移动中，便于目录已经删除时按原名续做。
  trash_image_spec.state = cls::rbd::TRASH_IMAGE_STATE_MOVING;
  // 移动请求借用完成条件，目录更新结束前不能退出当前作用域。
  C_SaferCond ctx;
  // 先加回收站记录再删名称对象和目录项，重试时容许记录已存在或待删项已消失。
  auto req = trash::MoveRequest<I>::create(io_ctx, image_id, trash_image_spec,
                                           &ctx);
  req->send();

  // 等待请求结束，即使失败也会尝试将移动中状态改为正常。
  r = ctx.wait();
  trash_image_spec.state = cls::rbd::TRASH_IMAGE_STATE_NORMAL;
  // 以移动中为预期旧状态，避免无条件覆盖其他状态。
  int ret = cls_client::trash_state_set(&io_ctx, image_id,
                                        trash_image_spec.state,
                                        cls::rbd::TRASH_IMAGE_STATE_MOVING);
  // 兼容不支持状态更新的旧端，其他状态错误优先于移动错误返回。
  if (ret < 0 && ret != -EOPNOTSUPP) {
    lderr(cct) << "error setting trash image state: "
               << cpp_strerror(ret) << dendl;
    return ret;
  }
  // 状态更新被接受后仍需检查原移动请求是否成功。
  if (r < 0) {
    return r;
  }

  C_SaferCond notify_ctx;
  // 成功后向观察者发送包含正常状态的新增记录。
  TrashWatcher<I>::notify_image_added(io_ctx, image_id, trash_image_spec,
                                      &notify_ctx);
  // 等待通知结束，发送失败只记日志，不撤回目录变化。
  r = notify_ctx.wait();
  if (r < 0) {
    lderr(cct) << "failed to send update notification: " << cpp_strerror(r)
               << dendl;
  }

  return 0;
}

// 通过目录或未完成的移动记录解析镜像 ID。
template <typename I>
int Trash<I>::move(librados::IoCtx &io_ctx, rbd_trash_image_source_t source,
                   const std::string &image_name, uint64_t delay) {
  CephContext *cct((CephContext *)io_ctx.cct());
  ldout(cct, 20) << &io_ctx << " name=" << image_name << dendl;

  // try to get image id from the directory
  std::string image_id;
  // 优先在新版镜像目录中按名称查询。
  int r = cls_client::dir_get_id(&io_ctx, RBD_DIRECTORY, image_name,
                                 &image_id);
  // 目录缺项时先探测按名称保存的旧格式镜像头。
  if (r == -ENOENT) {
    r = io_ctx.stat(util::old_header_name(image_name), nullptr, nullptr);
    // 旧格式没有此路径所需的新版镜像 ID。
    if (r == 0) {
      // cannot move V1 image to trash
      ldout(cct, 10) << "cannot move v1 image to trash" << dendl;
      return -EOPNOTSUPP;
    }

    // search for an interrupted trash move request
    std::map<std::string, cls::rbd::TrashImageSpec> trash_image_specs;
    // 扫描回收站以恢复目录已移除但状态尚未更新的移动。
    int r = list_trash_image_specs(io_ctx, &trash_image_specs, true);
    if (r < 0) {
      return r;
    }
    // 只匹配用户来源、移动中且原名相同的条目。
    if (auto found_image =
        std::find_if(
          trash_image_specs.begin(), trash_image_specs.end(),
          [&](const auto& pair) {
            const auto& spec = pair.second;
            return (spec.source == cls::rbd::TRASH_IMAGE_SOURCE_USER &&
                    spec.state == cls::rbd::TRASH_IMAGE_STATE_MOVING &&
                    spec.name == image_name);
          });
        found_image != trash_image_specs.end()) {
      // 复用已记录的 ID，避免把同名普通回收站条目当作重试目标。
      image_id = found_image->first;
    } else {
      // 两处都无法定位时向调用方报告不存在。
      return -ENOENT;
    }
    ldout(cct, 15) << "derived image id " << image_id << " from existing "
                   << "trash entry" << dendl;
  // 目录读取本身出错时不能按缺项恢复。
  } else if (r < 0) {
    lderr(cct) << "failed to retrieve image id: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 进入按 ID 重载前先满足其非空断言。
  if (image_name.empty() || image_id.empty()) {
    lderr(cct) << "invalid image name/id" << dendl;
    return -EINVAL;
  }

  // 将解析结果和延迟秒数交给统一的移动流程。
  return Trash<I>::move(io_ctx, source, image_name, image_id, delay);
}

// 查询单条回收站记录并转换成公开结构。
template <typename I>
int Trash<I>::get(IoCtx &io_ctx, const std::string &id,
              trash_image_info_t *info) {
  CephContext *cct((CephContext *)io_ctx.cct());
  ldout(cct, 20) << __func__ << " " << &io_ctx << dendl;

  cls::rbd::TrashImageSpec spec;
  // 以稳定的镜像 ID 查找，原名可能已被其他镜像复用。
  int r = cls_client::trash_get(&io_ctx, id, &spec);
  // 缺项直接返回，批量清理据此识别已被连带删除的父镜像。
  if (r == -ENOENT) {
    return r;
  } else if (r < 0) {
    lderr(cct) << "error retrieving trash entry: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 转换来源枚举，公开时间只保留整秒。
  rbd_trash_image_source_t source = static_cast<rbd_trash_image_source_t>(
    spec.source);
  *info = trash_image_info_t{id, spec.name, source, spec.deletion_time.sec(),
                             spec.deferment_end_time.sec()};
  return 0;
}

// 将内部记录转换后追加到调用方已有列表。
template <typename I>
int Trash<I>::list(IoCtx &io_ctx, std::vector<trash_image_info_t> &entries,
                   bool exclude_user_remove_source) {
  CephContext *cct((CephContext *)io_ctx.cct());
  ldout(cct, 20) << __func__ << " " << &io_ctx << dendl;

  std::map<std::string, cls::rbd::TrashImageSpec> trash_image_specs;
  // 先完成分页读取，读取失败时不输出半份列表。
  int r = list_trash_image_specs(io_ctx, &trash_image_specs,
                                 exclude_user_remove_source);
  if (r < 0) {
    return r;
  }

  entries.reserve(trash_image_specs.size());
  // 按镜像 ID 顺序复制原名、来源和两个秒级时间。
  for (const auto& [image_id, spec] : trash_image_specs) {
    rbd_trash_image_source_t source =
        static_cast<rbd_trash_image_source_t>(spec.source);
    entries.push_back({image_id, spec.name, source,
                       spec.deletion_time.sec(),
                       spec.deferment_end_time.sec()});
  }

  return 0;
}

// 合并容量和到期时间选出的镜像，分轮清理有依赖的条目。
template <typename I>
int Trash<I>::purge(IoCtx& io_ctx, time_t expire_ts,
                    float threshold, ProgressContext& pctx) {
  auto *cct((CephContext *) io_ctx.cct());
  ldout(cct, 20) << &io_ctx << dendl;

  std::vector<librbd::trash_image_info_t> trash_entries;
  // 列举时排除删除流程产生的内部来源，失败则不开始清理。
  int r = librbd::api::Trash<I>::list(io_ctx, trash_entries, true);
  if (r < 0) {
    return r;
  }

  // 仅保留用户移入的镜像及用户父镜像，避免误删迁移源。
  trash_entries.erase(
      std::remove_if(trash_entries.begin(), trash_entries.end(),
                     [](librbd::trash_image_info_t info) {
                       return info.source != RBD_TRASH_IMAGE_SOURCE_USER &&
                         info.source != RBD_TRASH_IMAGE_SOURCE_USER_PARENT;
                     }),
      trash_entries.end());

  // 用 ID 集合合并两种筛选结果，重复入选只删除一次。
  std::set<std::string> to_be_removed;
  // 负一表示跳过容量筛选，其他值必须是零到一的使用率。
  if (threshold != -1) {
    if (threshold < 0 || threshold > 1) {
      lderr(cct) << "argument 'threshold' is out of valid range"
                 << dendl;
      return -EINVAL;
    }

    librados::bufferlist outbl;
    std::string pool_name = io_ctx.get_pool_name();

    librados::Rados rados(io_ctx);
    // 向监视器取得各池容量统计，后面按池名关联镜像。
    rados.mon_command(R"({"prefix": "df", "format": "json"})", {},
                      &outbl, nullptr);

    json_spirit::mValue json;
    // 无法解析统计结果时返回坏消息错误，不按空池处理。
    if (!json_spirit::read(outbl.to_str(), json)) {
      lderr(cct) << "ceph df json output could not be parsed"
                 << dendl;
      return -EBADMSG;
    }

    json_spirit::mArray arr = json.get_obj()["pools"].get_array();

    double pool_percent_used = 0;
    uint64_t pool_total_bytes = 0;

    // 每个数据池独立积累候选镜像 ID。
    std::map<std::string, std::vector<std::string>> datapools;

    // 先按延迟期结束时间升序排列，使各池优先选择更早到期者。
    std::sort(trash_entries.begin(), trash_entries.end(),
        [](librbd::trash_image_info_t a, librbd::trash_image_info_t b) {
          return a.deferment_end_time < b.deferment_end_time;
        }
    );

    // 逐个查镜像头，实际数据可能放在另一个池。
    for (const auto &entry : trash_entries) {
      int64_t data_pool_id = -1;
      r = cls_client::get_data_pool(&io_ctx, util::header_name(entry.id),
                                    &data_pool_id);
      // 缺项或不支持查询时容许沿用默认池，其他错误终止。
      if (r < 0 && r != -ENOENT && r != -EOPNOTSUPP) {
        lderr(cct) << "failed to query data pool: " << cpp_strerror(r) << dendl;
        return r;
      } else if (data_pool_id == -1) {
        // 未配置独立数据池时使用当前元数据池。
        data_pool_id = io_ctx.get_id();
      }

      // 外部数据池需要另开连接以解析池名。
      if (data_pool_id != io_ctx.get_id()) {
        librados::IoCtx data_io_ctx;
        r = util::create_ioctx(io_ctx, "image", data_pool_id,
                               {}, &data_io_ctx);
        // 无法访问该池时仅跳过本条的容量估算。
        if (r < 0) {
          lderr(cct) << "error accessing data pool" << dendl;
          continue;
        }
        auto data_pool = data_io_ctx.get_pool_name();
        // 保持前面排好的到期顺序，追加到对应池。
        datapools[data_pool].push_back(entry.id);
      } else {
        datapools[pool_name].push_back(entry.id);
      }
    }

    uint64_t bytes_to_free = 0;

    // 遍历监视器返回的池，只估算有候选镜像的池。
    for (uint8_t i = 0; i < arr.size(); ++i) {
      json_spirit::mObject obj = arr[i].get_obj();
      std::string name = obj.find("name")->second.get_str();
      auto img = datapools.find(name);
      if (img != datapools.end()) {
        json_spirit::mObject stats = arr[i].get_obj()["stats"].get_obj();
        pool_percent_used = stats["percent_used"].get_real();
        // 未超过目标使用率时无需按容量额外选择镜像。
        if (pool_percent_used <= threshold) continue;

        // 每个超限池从零重新累计预计可释放字节。
        bytes_to_free = 0;

        // 用可用量与已用量之和估算总字节数。
        pool_total_bytes = stats["max_avail"].get_uint64() +
                           stats["bytes_used"].get_uint64();

        // 按超出目标的比例换算本池需要释放的字节数。
        auto bytes_threshold = (uint64_t) (pool_total_bytes *
                                          (pool_percent_used - threshold));

        // 依次估算候选镜像，达到目标后停止扫描本池。
        for (const auto &it : img->second) {
          auto ictx = new I("", it, nullptr, io_ctx, false);
          // 跳过父镜像打开，找不到或打不开的候选不参与本轮估算。
          r = ictx->state->open(OPEN_FLAG_SKIP_OPEN_PARENT);
          if (r == -ENOENT) {
            continue;
          } else if (r < 0) {
            lderr(cct) << "failed to open image " << it << ": "
                       << cpp_strerror(r) << dendl;
            continue;
          }

          // 从镜像起点按整对象遍历差异，排除父镜像数据。
          r = librbd::api::DiffIterate<I>::diff_iterate(
            ictx, 0, 0, ictx->size, false, true,
            [](uint64_t offset, size_t len, int exists, void *arg) {
                auto *to_free = reinterpret_cast<uint64_t *>(arg);
                // 只累计存在的区段长度，所得为估算字节数。
                if (exists)
                  (*to_free) += len;
                return 0;
            }, &bytes_to_free);

          // 无论遍历是否成功都先关闭镜像。
          ictx->state->close();
          // 遍历失败不选入该镜像，回调已累计的长度未在这里扣回。
          if (r < 0) {
            lderr(cct) << "failed to calculate disk usage for image " << it
                       << ": " << cpp_strerror(r) << dendl;
            continue;
          }

          // 先选入当前镜像再检查累计值，可能超过目标字节数。
          to_be_removed.insert(it);
          if (bytes_to_free >= bytes_threshold) {
            break;
          }
        }
      }
    }

    // 此处检查最后保留的累计值，为零时连后续到期筛选也会跳过。
    if (bytes_to_free == 0) {
      ldout(cct, 10) << "pool usage is lower than or equal to "
                     << (threshold * 100)
                     << "%" << dendl;
      return 0;
    }
  }

  // 截止时间为零时取当前实时时钟的整秒值。
  if (expire_ts == 0) {
    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    expire_ts = now.tv_sec;
  }

  // 将已到期的用户条目并入容量候选，恰好到期也计入。
  for (const auto &entry : trash_entries) {
    if (expire_ts >= entry.deferment_end_time) {
      to_be_removed.insert(entry.id);
    }
  }

  // 屏蔽单幅镜像内部进度，对外按初始候选总数计数。
  NoOpProgressContext remove_pctx;
  uint64_t list_size = to_be_removed.size(), i = 0;
  int remove_err = 1;
  // 标记一允许再扫一轮，整轮没有成功删除就停止重试。
  while (!to_be_removed.empty() && remove_err == 1) {
    remove_err = 0;
    for (auto it = to_be_removed.begin(); it != to_be_removed.end(); ) {
      trash_image_info_t trash_info;
      // 每次删除前重查条目，前一幅镜像的删除可能已解除父子关系。
      r = Trash<I>::get(io_ctx, *it, &trash_info);
      if (r == -ENOENT) {
        // likely RBD_TRASH_IMAGE_SOURCE_USER_PARENT image removed as a side
        // effect of a preceeding remove (last child detach)
        // 已消失的条目计入完成数并移出集合。
        pctx.update_progress(++i, list_size);
        it = to_be_removed.erase(it);
        continue;
      // 无法确认条目是否存在时直接返回查询错误。
      } else if (r < 0) {
        lderr(cct) << "error getting image id " << *it
                   << " info: " << cpp_strerror(r) << dendl;
        return r;
      }

      // 强制删除允许容量筛选出的镜像尚未到期。
      r = Trash<I>::remove(io_ctx, *it, true, remove_pctx);
      // 暂时无法删除的条目保留到下一轮，其他错误直接中止。
      if (r == -ENOTEMPTY || r == -EBUSY || r == -EMLINK || r == -EUCLEAN) {
        // 本轮尚无成功删除时记住首个可重试错误。
        if (!remove_err) {
          remove_err = r;
        }
        ++it;
        continue;
      } else if (r < 0) {
        lderr(cct) << "error removing image id " << *it
                   << ": " << cpp_strerror(r) << dendl;
        return r;
      }
      // 只有成功删除才在报告进度后设置再扫标记。
      pctx.update_progress(++i, list_size);
      it = to_be_removed.erase(it);
      remove_err = 1;
    }
    ldout(cct, 20) << "remove_err=" << remove_err << dendl;
  }

  // 若仍有残留，返回最后一轮记录的失败原因。
  if (!to_be_removed.empty()) {
    ceph_assert(remove_err < 0);
    ldout(cct, 10) << "couldn't remove " << to_be_removed.size()
                   << " expired images" << dendl;
    return remove_err;
  }

  return 0;
}

// 检查延迟期与条目状态后请求实际删除镜像。
template <typename I>
int Trash<I>::remove(IoCtx &io_ctx, const std::string &image_id, bool force,
                     ProgressContext& prog_ctx) {
  CephContext *cct((CephContext *)io_ctx.cct());
  ldout(cct, 20) << "trash_remove " << &io_ctx << " " << image_id
                 << " " << force << dendl;

  cls::rbd::TrashImageSpec trash_spec;
  // 从回收站读取当前状态，缺项也作为错误返回。
  int r = cls_client::trash_get(&io_ctx, image_id, &trash_spec);
  if (r < 0) {
    lderr(cct) << "error getting image id " << image_id
               << " info from trash: " << cpp_strerror(r) << dendl;
    return r;
  }

  utime_t now = ceph_clock_now();
  // 未到期且未强制时拒绝删除，强制标志还会传入下层。
  if (now < trash_spec.deferment_end_time && !force) {
    lderr(cct) << "error: deferment time has not expired." << dendl;
    return -EPERM;
  }
  // 移动未完成可能仍有活动目录项，强制模式也返回 EUCLEAN。
  if (trash_spec.state == cls::rbd::TRASH_IMAGE_STATE_MOVING) {
    lderr(cct) << "error: image is pending moving to the trash."
               << dendl;
    return -EUCLEAN;
  // 正常或正在删除的条目可继续，恢复中的条目返回忙。
  } else if (trash_spec.state != cls::rbd::TRASH_IMAGE_STATE_NORMAL &&
             trash_spec.state != cls::rbd::TRASH_IMAGE_STATE_REMOVING) {
    lderr(cct) << "error: image is pending restoration." << dendl;
    return -EBUSY;
  }

  // 引擎和完成条件留在栈上，请求通知等待方后自行销毁。
  AsioEngine asio_engine(io_ctx);

  C_SaferCond cond;
  // 请求先标记删除中，删除镜像失败时尝试恢复正常状态并保留删除错误。
  auto req = librbd::trash::RemoveRequest<I>::create(
      io_ctx, image_id, asio_engine.get_work_queue(), force, prog_ctx, &cond);
  req->send();

  // 镜像删除后清理回收站记录的错误只记日志，回调成功并不保证记录已消失。
  r = cond.wait();
  if (r < 0) {
    return r;
  }

  C_SaferCond notify_ctx;
  // 删除成功才通知观察者，通知失败不改变删除结果。
  TrashWatcher<I>::notify_image_removed(io_ctx, image_id, &notify_ctx);
  r = notify_ctx.wait();
  if (r < 0) {
    lderr(cct) << "failed to send update notification: " << cpp_strerror(r)
               << dendl;
  }

  return 0;
}

// 验证来源后按可重试的顺序恢复名称、目录和同步设置。
template <typename I>
int Trash<I>::restore(librados::IoCtx &io_ctx,
                      const TrashImageSources& trash_image_sources,
                      const std::string &image_id,
                      const std::string &image_new_name) {
  CephContext *cct((CephContext *)io_ctx.cct());
  ldout(cct, 20) << "trash_restore " << &io_ctx << " " << image_id << " "
                 << image_new_name << dendl;

  cls::rbd::TrashImageSpec trash_spec;
  // 先读取原名及状态，无法定位记录就不能重建目录。
  int r = cls_client::trash_get(&io_ctx, image_id, &trash_spec);
  if (r < 0) {
    lderr(cct) << "error getting image id " << image_id
               << " info from trash: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 按本次调用允许的来源校验，防止普通恢复接管迁移条目。
  if (trash_image_sources.count(trash_spec.source) == 0) {
    lderr(cct) << "Current trash source '" << trash_spec.source << "' "
               << "does not match expected: "
               << trash_image_sources << dendl;
    return -EINVAL;
  }

  std::string image_name = image_new_name;
  // 仅接受正常状态或上次未完成的恢复。
  if (trash_spec.state != cls::rbd::TRASH_IMAGE_STATE_NORMAL &&
      trash_spec.state != cls::rbd::TRASH_IMAGE_STATE_RESTORING) {
    lderr(cct) << "error restoring image id " << image_id
               << ", which is pending deletion" << dendl;
    return -EBUSY;
  }
  // 服务端允许从正常转到恢复中，也接受已是恢复中的重试，旧端不支持时继续。
  r = cls_client::trash_state_set(&io_ctx, image_id,
                                  cls::rbd::TRASH_IMAGE_STATE_RESTORING,
                                  cls::rbd::TRASH_IMAGE_STATE_NORMAL);
  if (r < 0 && r != -EOPNOTSUPP) {
    lderr(cct) << "error setting trash image state: "
               << cpp_strerror(r) << dendl;
    return r;
  }

  // 未指定替代名称时采用回收站保存的原名。
  if (image_name.empty()) {
    // if user didn't specify a new name, let's try using the old name
    image_name = trash_spec.name;
    ldout(cct, 20) << "restoring image id " << image_id << " with name "
                   << image_name << dendl;
  }

  // check if no image exists with the same name
  bool create_id_obj = true;
  std::string existing_id;
  // 先检查名称对应的 ID 对象，以区分重试和重名冲突。
  r = cls_client::get_id(&io_ctx, util::id_obj_name(image_name), &existing_id);
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "error checking if image " << image_name << " exists: "
               << cpp_strerror(r) << dendl;
    // 查询失败时尝试退回正常状态，保留最初的查询错误。
    int ret = cls_client::trash_state_set(&io_ctx, image_id,
                                          cls::rbd::TRASH_IMAGE_STATE_NORMAL,
                                          cls::rbd::TRASH_IMAGE_STATE_RESTORING);
    if (ret < 0 && ret != -EOPNOTSUPP) {
      lderr(cct) << "error setting trash image state: "
                 << cpp_strerror(ret) << dendl;
    }
    return r;
  } else if (r != -ENOENT){
    // checking if we are recovering from an incomplete restore
    // 同名对象指向别的镜像时不能覆盖它。
    if (existing_id != image_id) {
      ldout(cct, 2) << "an image with the same name already exists" << dendl;
      // 尝试撤销恢复标志，撤销失败也仍向调用方返回重名错误。
      int r2 = cls_client::trash_state_set(&io_ctx, image_id,
                                           cls::rbd::TRASH_IMAGE_STATE_NORMAL,
                                           cls::rbd::TRASH_IMAGE_STATE_RESTORING);
      if (r2 < 0 && r2 != -EOPNOTSUPP) {
      lderr(cct) << "error setting trash image state: "
                 << cpp_strerror(r2) << dendl;
     }
      return -EEXIST;
    }
    // 已存在且 ID 一致说明可跳过建对象这一步。
    create_id_obj = false;
  }

  // 缺少名称对象时需要新建并写入镜像 ID。
  if (create_id_obj) {
    ldout(cct, 2) << "adding id object" << dendl;
    librados::ObjectWriteOperation op;
    // 排他创建和写 ID 合为一次对象操作，避免覆盖并发创建者。
    op.create(true);
    cls_client::set_id(&op, image_id);
    r = io_ctx.operate(util::id_obj_name(image_name), &op);
    // 创建失败直接返回，保留恢复中状态以便续做。
    if (r < 0) {
      lderr(cct) << "error adding id object for image " << image_name
                 << ": " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  ldout(cct, 2) << "adding rbd image to v2 directory..." << dendl;
  // 名称对象就绪后重新加入目录，允许目录项已存在。
  r = cls_client::dir_add_image(&io_ctx, RBD_DIRECTORY, image_name,
                                image_id);
  if (r < 0 && r != -EEXIST) {
    lderr(cct) << "error adding image to v2 directory: "
               << cpp_strerror(r) << dendl;
    return r;
  }

  // 尝试按池策略恢复日志同步，其失败不阻断回收站清理。
  r = enable_mirroring<I>(io_ctx, image_id);
  if (r < 0) {
    // not fatal -- ignore
  }

  ldout(cct, 2) << "removing image from trash..." << dendl;
  // 最后删除回收站条目，已不存在也视作清理完成。
  r = cls_client::trash_remove(&io_ctx, image_id);
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "error removing image id " << image_id << " from trash: "
               << cpp_strerror(r) << dendl;
    return r;
  }

  C_SaferCond notify_ctx;
  // 通知观察者条目已移出回收站，通知失败不回滚恢复。
  TrashWatcher<I>::notify_image_removed(io_ctx, image_id, &notify_ctx);
  r = notify_ctx.wait();
  if (r < 0) {
    lderr(cct) << "failed to send update notification: " << cpp_strerror(r)
               << dendl;
  }

  return 0;
}

} // namespace api
} // namespace librbd

template class librbd::api::Trash<librbd::ImageCtx>;
