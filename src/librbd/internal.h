// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_INTERNAL_H
#define CEPH_LIBRBD_INTERNAL_H

#include "include/int_types.h"

#include <map>
#include <set>
#include <string>
#include <vector>

#include "include/buffer_fwd.h"
#include "include/rbd/librbd.hpp"
#include "include/rbd_types.h"
#include "cls/rbd/cls_rbd_types.h"
#include "common/ceph_time.h"
#include "librbd/Types.h"

namespace librbd {

  // 镜像上下文提供当前快照、布局和两级调度器。
  struct ImageCtx;
  namespace io {
  // 完成队列交给调用者的是每笔异步操作的完成对象指针。
  struct AioCompletion;
  // 区域决定偏移从数据区还是加密头起算。
  enum class ImageArea;
  }

  // 供未提供进度回调的同步接口复用同一条执行路径。
  class NoOpProgressContext : public ProgressContext
  {
  public:
    // 空实现无需保存调用方状态。
    NoOpProgressContext()
    {
    }
    // 忽略已处理位置和总量，始终返回成功。
    int update_progress(uint64_t offset, uint64_t src_size) override
    {
      return 0;
    }
  };

  // 先查旧头再查新版标识对象，两项输出均可省略，大小指命中对象的字节数。
  int detect_format(librados::IoCtx &io_ctx, const std::string &name,
		    bool *old_format, uint64_t *size);

  // 父池编号有效且字节偏移不超过重叠边界时返回真。
  bool has_parent(int64_t parent_pool_id, uint64_t off, uint64_t overlap);

  std::string image_option_name(int optname);
  // 创建空选项表，返回需单独销毁的句柄。
  void image_options_create(rbd_image_options_t* opts);
  // 新句柄与原句柄共享表，任一方修改都对另一方可见。
  void image_options_create_ref(rbd_image_options_t* opts,
				rbd_image_options_t orig);
  // 将已设置的选项复制到独立表，后续改动互不影响。
  void image_options_copy(rbd_image_options_t *opts,
			  const ImageOptions &orig);
  // 释放单个句柄，最后一个引用消失时才释放表。
  void image_options_destroy(rbd_image_options_t opts);
  // 仅字符串类型的选项可用此接口写入。
  int image_options_set(rbd_image_options_t opts, int optname,
			const std::string& optval);
  // 数值按无符号整数保存，具体范围由消费选项的请求检查。
  int image_options_set(rbd_image_options_t opts, int optname, uint64_t optval);
  // 读取字符串，合法但未设置的选项返回 ENOENT。
  int image_options_get(rbd_image_options_t opts, int optname,
			std::string* optval);
  // 读取数值，类型不匹配时保留原输出并返回 EINVAL。
  int image_options_get(rbd_image_options_t opts, int optname,
			uint64_t* optval);
  // 区分未知选项和已知但尚未赋值的选项。
  int image_options_is_set(rbd_image_options_t opts, int optname,
                           bool* is_set);
  // 删除单个已设置的键，缺失时返回 ENOENT。
  int image_options_unset(rbd_image_options_t opts, int optname);
  // 清空所有共享该表的句柄所见的选项。
  void image_options_clear(rbd_image_options_t opts);
  // 判断表中是否没有显式设置的键。
  bool image_options_is_empty(rbd_image_options_t opts);

  // 按字节容量创建镜像，调用者通过指针传入并取回对象大小指数。
  int create(librados::IoCtx& io_ctx, const char *imgname, uint64_t size,
	     int *order);
  // 显式指定格式、特性、条带单元字节数和每组对象数。
  int create(librados::IoCtx& io_ctx, const char *imgname, uint64_t size,
	     bool old_format, uint64_t features, int *order,
	     uint64_t stripe_unit, uint64_t stripe_count);
  // 按选项创建镜像，可指定镜像标识和非主副本信息或跳过启用镜像复制。
  int create(IoCtx& io_ctx, const std::string &image_name,
	     const std::string &image_id, uint64_t size, ImageOptions& opts,
             const std::string &non_primary_global_image_id,
             const std::string &primary_mirror_uuid,
             bool skip_mirror_enable);
  // 按父镜像名与快照名克隆，子镜像可以位于其他池。
  int clone(IoCtx& p_ioctx, const char *p_name, const char *p_snap_name,
	    IoCtx& c_ioctx, const char *c_name,
	    uint64_t features, int *c_order,
	    uint64_t stripe_unit, int stripe_count);
  // 父镜像与父快照各自按名称或标识二选一定位。
  int clone(IoCtx& p_ioctx, const char *p_id, const char *p_name,
            uint64_t p_snap_id, const char *p_snap_name, IoCtx& c_ioctx,
            const char *c_id, const char *c_name, ImageOptions& c_opts,
            const std::string &non_primary_global_image_id,
            const std::string &primary_mirror_uuid);
  // 在同一池上下文中打开源镜像并执行改名。
  int rename(librados::IoCtx& io_ctx, const char *srcname, const char *dstname);
  // 按需刷新后填充镜像容量、对象布局和名称前缀。
  int info(ImageCtx *ictx, image_info_t& info, size_t image_size);
  // 成功时以非零值表示旧版格式。
  int get_old_format(ImageCtx *ictx, uint8_t *old);
  // 返回当前视图数据区的字节数。
  int get_size(ImageCtx *ictx, uint64_t *size);
  // 读取刷新后的镜像特性位图。
  int get_features(ImageCtx *ictx, uint64_t *features);
  // 返回当前视图中可由父镜像覆盖的数据字节数。
  int get_overlap(ImageCtx *ictx, uint64_t *overlap);
  // 按当前快照编号读取状态标志。
  int get_flags(ImageCtx *ictx, uint64_t *flags);
  // 为异步完成事件初始化通知描述符，拒绝重复初始化。
  int set_image_notification(ImageCtx *ictx, int fd, int type);
  // 查询成功时仍须检查布尔输出才能判定是否持锁。
  int is_exclusive_lock_owner(ImageCtx *ictx, bool *is_owner);
  // 选择独占锁策略并等待获取结果。
  int lock_acquire(ImageCtx *ictx, rbd_lock_mode_t lock_mode);
  // 仅本端持有受管独占锁时才能请求释放。
  int lock_release(ImageCtx *ictx);
  // 成功时以当前持有者地址替换输出列表。
  int lock_get_owners(ImageCtx *ictx, rbd_lock_mode_t *lock_mode,
                      std::list<std::string> *lock_owners);
  // 按指定地址核对独占锁持有者后请求破锁。
  int lock_break(ImageCtx *ictx, rbd_lock_mode_t lock_mode,
                 const std::string &lock_owner);

  // 先按选项创建目标，再复制元数据和数据，稀疏粒度以字节计。
  int copy(ImageCtx *ictx, IoCtx& dest_md_ctx, const char *destname,
	   ImageOptions& opts, ProgressContext &prog_ctx, size_t sparse_size);
  // 向已打开的目标复制，跳过的全零区间不会覆盖目标原有数据。
  int copy(ImageCtx *src, ImageCtx *dest, ProgressContext &prog_ctx, size_t sparse_size);

  /* cooperative locking */
  // 可分别获取协作锁的持有者列表、独占标志和标签。
  int list_lockers(ImageCtx *ictx,
		   std::list<locker_t> *locks,
		   bool *exclusive,
		   std::string *tag);
  // 在镜像头上按凭据申请协作锁，共享模式还传入标签。
  int lock(ImageCtx *ictx, bool exclusive, const std::string& cookie,
	   const std::string& tag);
  // 共享锁声明保留独立入口，公开接口实际调用上面的通用加锁函数。
  int lock_shared(ImageCtx *ictx, const std::string& cookie,
		  const std::string& tag);
  // 按本客户端的凭据释放协作锁。
  int unlock(ImageCtx *ictx, const std::string& cookie);
  // 用客户端实体名和凭据指定要解除的协作锁。
  int break_lock(ImageCtx *ictx, const std::string& client,
		 const std::string& cookie);

  // 向缓冲链追加旧版头对象内容，可选取回最后一次读的版本。
  int read_header_bl(librados::IoCtx& io_ctx, const std::string& md_oid,
		     ceph::bufferlist& header, uint64_t *ver);
  // 校验并复制固定头，忽略后续可变长快照记录。
  int read_header(librados::IoCtx& io_ctx, const std::string& md_oid,
		  struct rbd_obj_header_ondisk *header, uint64_t *ver);
  // 将旧版镜像名登记到目录对象。
  int tmap_set(librados::IoCtx& io_ctx, const std::string& imgname);
  // 从旧版目录移除名称，不删除镜像头。
  int tmap_rm(librados::IoCtx& io_ctx, const std::string& imgname);
  // 此声明接收只读上下文，实现文件中供内部查询使用的重载接收可变上下文。
  void image_info(const ImageCtx *ictx, image_info_t& info, size_t info_size);
  // 从符合镜像命名规则的对象名中提取十六进制序号。
  uint64_t oid_to_object_no(const std::string& oid,
			    const std::string& object_prefix);
  // 调用者须持有镜像锁，成功时长度可能缩短到指定区域末尾。
  int clip_io(ImageCtx* ictx, uint64_t off, uint64_t* len, io::ImageArea area);
  // 用字节容量、对象大小指数和实例编号初始化旧版磁盘头。
  void init_rbd_header(struct rbd_obj_header_ondisk& ondisk,
		       uint64_t size, int order, uint64_t bid);

  // 按序回调各段，回调偏移相对请求起点，负返回值中止迭代。
  int64_t read_iterate(ImageCtx *ictx, uint64_t off, uint64_t len,
		       int (*cb)(uint64_t, size_t, const char *, void *),
		       void *arg);

  // 等待缓存失效处理结束，必要时再请求插件丢弃写回缓存。
  int invalidate_cache(ImageCtx *ictx);
  // 非阻塞取回至多指定数量的完成对象，返回实际取出数。
  int poll_io_events(ImageCtx *ictx, io::AioCompletion **comps, int numcomp);
  // 从给定键之后列举元数据，数量为零时不设总条数上限。
  int metadata_list(ImageCtx *ictx, const std::string &last, uint64_t max,
		    std::map<std::string, bufferlist> *pairs);
  // 从镜像头按键读取单个元数据值。
  int metadata_get(ImageCtx *ictx, const std::string &key, std::string *value);

  // 用镜像头对象的观察者记录填充地址、编号和注册凭据。
  int list_watchers(ImageCtx *ictx, std::list<librbd::image_watcher_t> &watchers);
}

std::ostream &operator<<(std::ostream &os, const librbd::ImageOptions &opts);

#endif
