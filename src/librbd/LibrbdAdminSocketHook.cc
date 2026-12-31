// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/errno.h"

#include "librbd/ImageCtx.h"
#include "librbd/LibrbdAdminSocketHook.h"
#include "librbd/internal.h"
#include "librbd/api/Io.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbdadminsocket: "

namespace librbd {

// 用统一接口接收同一镜像的刷新与失效操作。
class LibrbdAdminSocketCommand {
public:
  // 允许命令表通过基类指针销毁两种缓存命令。
  virtual ~LibrbdAdminSocketCommand() {}
  // 由具体命令返回底层缓存操作的结果码。
  virtual int call(Formatter *f) = 0;
};

// 将针对单个镜像的缓存刷新转入正常的镜像刷新路径。
class FlushCacheCommand : public LibrbdAdminSocketCommand {
public:
  // 固定目标镜像，后续调用无需再次按名称打开。
  explicit FlushCacheCommand(ImageCtx *ictx) : ictx(ictx) {}

  // 等待镜像刷新完成，向调用者透传错误码。
  int call(Formatter *f) override {
    // 同步接口内部发起异步刷新并等待完成通知。
    return api::Io<>::flush(*ictx);
  }

private:
  // 借用注册此命令的镜像，命令本身不持有镜像所有权。
  ImageCtx *ictx;
};

// 让指定镜像走缓存失效流程，后续读取需重新取得失效数据。
struct InvalidateCacheCommand : public LibrbdAdminSocketCommand {
public:
  // 将失效操作绑定到当前打开的镜像实例。
  explicit InvalidateCacheCommand(ImageCtx *ictx) : ictx(ictx) {}

  // 通过镜像内部入口统一执行状态检查和缓存失效。
  int call(Formatter *f) override {
    // 内部先按需刷新镜像状态，再等待镜像分发层完成失效。
    return invalidate_cache(ictx);
  }

private:
  // 失效目标与创建命令时的镜像实例一致。
  ImageCtx *ictx;
};

// 将当前镜像的两种缓存操作分别注册到所属集群。
LibrbdAdminSocketHook::LibrbdAdminSocketHook(ImageCtx *ictx) :
  admin_socket(ictx->cct->get_admin_socket()) {

  std::string command;
  std::string imagename;
  int r;

  // 以元数据池名和镜像名区分缓存操作的目标。
  imagename = ictx->md_ctx.get_pool_name() + "/" + ictx->name;
  command = "rbd cache flush " + imagename;

  // 注册返回值决定本实例是否拥有该刷新入口。
  r = admin_socket->register_command(command, this,
				     "flush rbd image " + imagename +
				     " cache");
  // 只有刷新入口注册成功才保存对应的镜像操作。
  if (r == 0) {
    commands[command] = new FlushCacheCommand(ictx);
  }

  // 失效入口独立注册，刷新入口失败不会跳过这里。
  command = "rbd cache invalidate " + imagename;
  // 单独尝试登记失效操作，避免将两个入口的结果混用。
  r = admin_socket->register_command(command, this,
				     "invalidate rbd image " + imagename + 
				     " cache");
  // 注册成功后才接管失效命令对象。
  if (r == 0) {
    commands[command] = new InvalidateCacheCommand(ictx);
  }
}

// 先阻止继续分发，再销毁命令表持有的对象。
LibrbdAdminSocketHook::~LibrbdAdminSocketHook() {
  // 先撤销入口，再释放借用镜像指针的缓存命令。
  (void)admin_socket->unregister_commands(this);
  // 逐个释放成功登记的命令，失败的注册没有对应对象。
  for (Commands::const_iterator i = commands.begin(); i != commands.end();
       ++i) {
    delete i->second;
  }
}

// 在已注册的缓存操作中按名称分发本次调用。
int LibrbdAdminSocketHook::call(std::string_view command,
				const cmdmap_t& cmdmap,
				const bufferlist&,
				Formatter *f,
				std::ostream& errss,
				bufferlist& out) {
  // 用完整命令名选中已绑定镜像的缓存操作。
  Commands::const_iterator i = commands.find(command);
  // 分发只应收到本实例成功登记的命令。
  ceph_assert(i != commands.end());
  // 将刷新或失效的实际结果直接交回。
  return i->second->call(f);
}

} // namespace librbd
