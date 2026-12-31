// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/param.h>
#include <sys/bio.h>
#include <sys/disk.h>
#include <sys/linker.h>
#include <sys/queue.h>
#include <sys/stat.h>

#include <geom/gate/g_gate.h>

#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <libgeom.h>

#include "debug.h"
#include "ggate_drv.h"

// 读取内核为这笔请求分配的序号，回送沿用同一控制块。
uint64_t ggate_drv_req_id(ggate_drv_req_t req) {
  struct g_gate_ctl_io *ggio = (struct g_gate_ctl_io *)req;

  return ggio->gctl_seq;
}

// 将 FreeBSD 的 BIO 命令转换为接收线程可直接分派的编号。
int ggate_drv_req_cmd(ggate_drv_req_t req) {
  struct g_gate_ctl_io *ggio = (struct g_gate_ctl_io *)req;

  // 根据内核交付的操作选择数据流向或控制操作。
  switch (ggio->gctl_cmd) {
  // 写数据已随取件传入用户空间。
  case BIO_WRITE:
    return GGATE_DRV_CMD_WRITE;
  // 读取需由用户空间在完成时提供数据。
  case BIO_READ:
    return GGATE_DRV_CMD_READ;
  // 刷新被单独提交到镜像，不按零长度读写处理。
  case BIO_FLUSH:
    return GGATE_DRV_CMD_FLUSH;
  // 删除范围对应镜像丢弃操作。
  case BIO_DELETE:
    return GGATE_DRV_CMD_DISCARD;
  // 保留未知类型，由接收线程决定如何终止服务。
  default:
    return GGATE_DRV_CMD_UNKNOWN;
  }
}

// 设备偏移已经以字节计，可直接作为镜像偏移。
uint64_t ggate_drv_req_offset(ggate_drv_req_t req) {
  struct g_gate_ctl_io *ggio = (struct g_gate_ctl_io *)req;

  return ggio->gctl_offset;
}

// 取件成功后长度字段给出实际请求字节数。
size_t ggate_drv_req_length(ggate_drv_req_t req) {
  struct g_gate_ctl_io *ggio = (struct g_gate_ctl_io *)req;

  return ggio->gctl_length;
}

// 借出控制块保留的数据区，成功读在回送前写入这里。
void *ggate_drv_req_buf(ggate_drv_req_t req) {
  struct g_gate_ctl_io *ggio = (struct g_gate_ctl_io *)req;

  return ggio->gctl_data;
}

// 读出控制块状态，回送前据此决定是否复制读结果。
int ggate_drv_req_error(ggate_drv_req_t req) {
  struct g_gate_ctl_io *ggio = (struct g_gate_ctl_io *)req;

  return ggio->gctl_error;
}

// 将上层转换好的错误号写入内核完成通知。
void ggate_drv_req_set_error(ggate_drv_req_t req, int error) {
  struct g_gate_ctl_io *ggio = (struct g_gate_ctl_io *)req;

  ggio->gctl_error = error;
}

// 将写载荷的释放责任移交给 Ceph 缓冲区。
void *ggate_drv_req_release_buf(ggate_drv_req_t req) {
  struct g_gate_ctl_io *ggio = (struct g_gate_ctl_io *)req;

  void *data = ggio->gctl_data;
  // 清空原指针，回送清理时不会再次释放同一内存。
  ggio->gctl_data = NULL;

  return data;
}

// 一个活动映射通过控制设备和单元号定位。
struct ggate_drv {
  // 创建时打开的控制描述符，收发和改容共用。
  int fd;
  // 创建命令返回的单元号，即使指定了名称也用它提交后续操作。
  int unit;
};

// 确认内核是否已有 Gate 支持，缺失时尝试加载。
int ggate_drv_load() {
  // 已能找到模块时无需再次加载。
  if (modfind("g_gate") != -1) {
    /* Present in kernel. */
    return 0;
  }

  // 加载成功后还要按内核模块名复查。
  if (kldload("geom_gate") == -1 || modfind("g_gate") == -1) {
    // 容许模块已存在的情况，其余错误以负值返回。
    if (errno != EEXIST) {
      err("failed to load geom_gate module");
      return -errno;
    }
  }
  return 0;
}

// 为指定镜像视图创建块设备，并保存后续收发使用的控制信息。
int ggate_drv_create(char *name, size_t namelen, size_t sectorsize,
    size_t mediasize, bool readonly, const char *info, ggate_drv_t *drv_) {
  struct ggate_drv *drv;
  struct g_gate_ctl_create ggiocreate;

  debug(20, "%s: name=%s, sectorsize=%zd, mediasize=%zd, readonly=%d, info=%s",
      __func__, name, sectorsize, mediasize, (int)readonly, info);

  // 指定名称时还要满足内核结构中的字段上限。
  if (*name != '\0') {
    // 预留一个字节存放字符串终止符，避免截断后指向其他名称。
    if (namelen > sizeof(ggiocreate.gctl_name) - 1) {
      return -ENAMETOOLONG;
    }
  }

  /*
   * We communicate with ggate via /dev/ggctl. Open it.
   */
  // 通过控制节点提交创建命令，成功后继续复用此描述符。
  int fd = open("/dev/" G_GATE_CTL_NAME, O_RDWR);
  // 未打开控制节点时尚无设备或句柄需要清理。
  if (fd == -1) {
    err("failed to open /dev/" G_GATE_CTL_NAME);
    return -errno;
  }

  // 分配供创建成功后跨请求使用的设备结构。
  drv = calloc(1, sizeof(*drv));
  // 分配失败只需关闭已打开的控制节点。
  if (drv == NULL) {
    errno = ENOMEM;
    goto fail_close;
  }

  /*
   * Create provider.
   */
  // 清零未指定字段并标明本次控制请求使用的接口版本。
  memset(&ggiocreate, 0, sizeof(ggiocreate));
  ggiocreate.gctl_version = G_GATE_VERSION;
  // 介质总容量和逻辑扇区大小都按字节传给内核。
  ggiocreate.gctl_mediasize = mediasize;
  ggiocreate.gctl_sectorsize = sectorsize;
  // 快照映射和显式只读映射都通过此标志限制写入。
  ggiocreate.gctl_flags = readonly ? G_GATE_FLAG_READONLY : 0;
  // 队列计数和超时参数均传零，本层没有另设等待计时器。
  ggiocreate.gctl_maxcount = 0;
  ggiocreate.gctl_timeout = 0;
  // 用户给定名称时用特殊单元值指示内核读取名称字段。
  if (*name != '\0') {
    ggiocreate.gctl_unit = G_GATE_NAME_GIVEN;
    strlcpy(ggiocreate.gctl_name, name, sizeof(ggiocreate.gctl_name));
  } else {
    // 未给名称时请求内核挑选空闲单元号。
    ggiocreate.gctl_unit = G_GATE_UNIT_AUTO;
  }
  // 将映射描述写入有界字段，后续可从设备拓扑读取。
  strlcpy(ggiocreate.gctl_info, info, sizeof(ggiocreate.gctl_info));
  // 创建失败时尚未交出句柄，转入释放结构和关闭描述符的路径。
  if (ioctl(fd, G_GATE_CMD_CREATE, &ggiocreate) == -1) {
    err("failed to create " G_GATE_PROVIDER_NAME " device");
    goto fail;
  }

  debug(20, "%s: created, unit: %d, name: %s", __func__, ggiocreate.gctl_unit,
      ggiocreate.gctl_name);

  // 保存实际单元号与控制描述符，后续操作不再按名称查找。
  drv->fd = fd;
  drv->unit = ggiocreate.gctl_unit;
  // 创建成功后才将句柄交给上层。
  *drv_ = drv;

  // 自动命名时用设备前缀和分配到的单元号回填名称。
  if (*name == '\0') {
    snprintf(name, namelen, "%s%d", G_GATE_PROVIDER_NAME, drv->unit);
  }

  return 0;

fail:
  // 创建命令失败时先释放尚未交出的设备结构。
  free(drv);
fail_close:
  // 两条失败路径在此关闭控制描述符。
  close(fd);
  return -errno;
}

// 用当前映射的单元号强制销毁设备，保留调用前的错误号。
void ggate_drv_destroy(ggate_drv_t drv_) {
  struct ggate_drv *drv = (struct ggate_drv *)drv_;
  struct g_gate_ctl_destroy ggiodestroy;

  debug(20, "%s %p", __func__, drv);

  memset(&ggiodestroy, 0, sizeof(ggiodestroy));
  ggiodestroy.gctl_version = G_GATE_VERSION;
  // 按创建时返回的单元号定位设备并请求强制销毁。
  ggiodestroy.gctl_unit = drv->unit;
  ggiodestroy.gctl_force = 1;

  // Remember errno.
  int rerrno = errno;

  // 使用已有控制描述符提交销毁，失败只记录错误。
  int r = ioctl(drv->fd, G_GATE_CMD_DESTROY, &ggiodestroy);
  if (r == -1) {
    err("failed to destroy /dev/%s%d device", G_GATE_PROVIDER_NAME,
        drv->unit);
  }
  // Restore errno.
  errno = rerrno;

  // 无论内核结果如何都释放结构，此处未关闭其中的控制描述符。
  free(drv);
}

// 将新的镜像字节数同步到已有设备的容量字段。
int ggate_drv_resize(ggate_drv_t drv_, size_t newsize) {
  struct ggate_drv *drv = (struct ggate_drv *)drv_;

  debug(20, "%s %p: newsize=%zd", __func__, drv, newsize);

  struct g_gate_ctl_modify ggiomodify;

  memset(&ggiomodify, 0, sizeof(ggiomodify));
  ggiomodify.gctl_version = G_GATE_VERSION;
  // 选中原设备，仅将介质大小标记为待修改。
  ggiomodify.gctl_unit = drv->unit;
  ggiomodify.gctl_modify = GG_MODIFY_MEDIASIZE;
  ggiomodify.gctl_mediasize = newsize;

  // 向内核提交修改，调用方据返回值决定是否更新本地容量。
  int r = ioctl(drv->fd, G_GATE_CMD_MODIFY, &ggiomodify);
  // 系统调用失败时先保存负错误码再记录日志。
  if (r == -1) {
    r = -errno;
    err("failed to resize /dev/%s%d device", G_GATE_PROVIDER_NAME, drv->unit);
  }
  return r;
}

// 解除映射进程没有创建时的句柄，改用设备名定位。
int ggate_drv_kill(const char *devname) {
  debug(20, "%s %s", __func__, devname);

  // 单独打开控制节点，仅在本次销毁期间使用。
  int fd = open("/dev/" G_GATE_CTL_NAME, O_RDWR);
  // 控制节点不可用时直接返回，未提交销毁命令。
  if (fd == -1) {
    err("failed to open /dev/" G_GATE_CTL_NAME);
    return -errno;
  }

  struct g_gate_ctl_destroy ggiodestroy;
  memset(&ggiodestroy, 0, sizeof(ggiodestroy));
  ggiodestroy.gctl_version = G_GATE_VERSION;
  // 指示内核按名称查找设备并强制销毁。
  ggiodestroy.gctl_unit = G_GATE_NAME_GIVEN;
  ggiodestroy.gctl_force = 1;

  // 复制去掉目录前缀的名称，长度受内核字段限制。
  strlcpy(ggiodestroy.gctl_name, devname, sizeof(ggiodestroy.gctl_name));

  // 销毁的是块设备映射，镜像仍由服务进程负责关闭。
  int r = ioctl(fd, G_GATE_CMD_DESTROY, &ggiodestroy);
  // 先保存失败状态，避免关闭描述符影响返回值。
  if (r == -1) {
    r = -errno;
    err("failed to destroy %s device", devname);
  }

  // 不论销毁是否成功都关闭本次临时打开的控制节点。
  close(fd);
  return r;
}

// 为一次取件分配独立控制块和数据区，便于多笔请求同时在途。
int ggate_drv_recv(ggate_drv_t drv_, ggate_drv_req_t *req) {
  struct ggate_drv *drv = (struct ggate_drv *)drv_;
  struct g_gate_ctl_io *ggio;
  int error, r;

  debug(20, "%s", __func__);

  // 清零控制块，内核将回填序号、操作、范围及状态。
  ggio = calloc(1, sizeof(*ggio));
  // 控制块分配失败时没有请求可交给接收线程。
  if (ggio == NULL) {
    return -ENOMEM;
  }

  ggio->gctl_version = G_GATE_VERSION;
  // 只从本映射对应的单元取件。
  ggio->gctl_unit = drv->unit;
  // 预留最大传输缓冲区，此处未单独检查数据区分配结果。
  ggio->gctl_data = malloc(MAXPHYS);
  // 取件前长度表示可用容量，成功后变为本笔操作的长度。
  ggio->gctl_length = MAXPHYS;

  debug(20, "%s: waiting for request from kernel",  __func__);
  // 等待内核交付请求，系统调用自身失败与控制块报错分开处理。
  if (ioctl(drv->fd, G_GATE_CMD_START, ggio) == -1) {
    err("%s: G_GATE_CMD_START failed", __func__);
    // 此处直接返回，没有经过下方释放控制块和数据区的路径。
    return -errno;
  }

  debug(20, "%s: got request from kernel: "
        "unit=%d, seq=%ju, cmd=%u, offset=%ju, length=%ju, error=%d, data=%p",
        __func__, ggio->gctl_unit, (uintmax_t)ggio->gctl_seq, ggio->gctl_cmd,
        (uintmax_t)ggio->gctl_offset, (uintmax_t)ggio->gctl_length,
        ggio->gctl_error, ggio->gctl_data);

  // 系统调用成功仍需检查内核填入的请求状态。
  error = ggio->gctl_error;
  switch (error) {
  // 仅零状态能将控制块交给上层。
  case 0:
    break;
  // 取消走清理路径，接收线程将其视作停机信号。
  case ECANCELED:
    debug(10, "%s: canceled: exit gracefully",  __func__);
    r = -error;
    goto fail;
  // 缓冲区不足和其他取件错误一样返回，本层不扩容重试。
  case ENOMEM:
    /*
     * Buffer too small? Impossible, we allocate MAXPHYS
     * bytes - request can't be bigger than that.
     */
    /* FALLTHROUGH */
  case ENXIO:
  default:
    // 将内核报告的错误号交给日志接口，并以负值传给接收线程。
    errno = error;
    err("%s: G_GATE_CMD_START failed", __func__);
    r = -error;
    goto fail;
  }

  // 成功时数据区随控制块移交，写请求随后会单独摘下数据。
  *req = ggio;
  return 0;

fail:
  // 控制块报告错误时尚未移交数据区，按分配的逆序释放。
  free(ggio->gctl_data);
  free(ggio);
  return r;
}

// 使用原控制块向内核完成一笔请求，随后消耗请求资源。
int ggate_drv_send(ggate_drv_t drv_, ggate_drv_req_t req) {
  struct ggate_drv *drv = (struct ggate_drv *)drv_;
  struct g_gate_ctl_io *ggio = (struct g_gate_ctl_io *)req;
  int r = 0;

  debug(20, "%s: send request to kernel: "
        "unit=%d, seq=%ju, cmd=%u, offset=%ju, length=%ju, error=%d, data=%p",
        __func__, ggio->gctl_unit, (uintmax_t)ggio->gctl_seq, ggio->gctl_cmd,
        (uintmax_t)ggio->gctl_offset, (uintmax_t)ggio->gctl_length,
        ggio->gctl_error, ggio->gctl_data);

  // 原序号关联内核请求，镜像操作的成败已经写在控制块中。
  if (ioctl(drv->fd, G_GATE_CMD_DONE, ggio) == -1) {
    err("%s: G_GATE_CMD_DONE failed", __func__);
    // 这里返回的是完成通知自身的失败原因。
    r = -errno;
  }

  // 写数据已被摘走时指针为空，其余请求在这里释放数据区。
  free(ggio->gctl_data);
  // 回送失败也释放控制块，调用方不能再用该控制块重试。
  free(ggio);
  return r;
}

// 从单个 GEOM 实例读取指定配置项，缺项时提供空字符串。
static const char * get_conf(struct ggeom *gp, const char *name) {
	struct gconfig *conf;

	// 逐项比较配置名，首个匹配值由当前拓扑持有。
	LIST_FOREACH(conf, &gp->lg_config, lg_config) {
		if (strcmp(conf->lg_name, name) == 0)
			return (conf->lg_val);
	}
	return "";
}

// 从 GEOM 拓扑提取全部 Gate 设备，交由上层按描述筛选。
int ggate_drv_list(struct ggate_drv_info *info, size_t *size) {
  struct gmesh mesh;
  struct gclass *class;
  struct ggeom *gp;
  int r;
  size_t max_size;

  // 读取本轮拓扑快照，计数和复制共用同一棵树。
  r = geom_gettree(&mesh);
  // 读取失败时直接报错，不进入拓扑遍历。
  if (r != 0) {
    return -errno;
  }

  // 保留调用方容量，再将输出计数重置为零。
  max_size = *size;
  *size = 0;

  // 遍历设备类，只采集 Gate 类中的实例。
  LIST_FOREACH(class, &mesh.lg_class, lg_class) {
    if (strcmp(class->lg_name, G_GATE_CLASS_NAME) == 0) {
      // 先统计完整条数，使上层能据此一次调整数组容量。
      LIST_FOREACH(gp, &class->lg_geom, lg_geom) {
        (*size)++;
      }
      // 容量不足时保留所需条数，不写入不完整的设备列表。
      if (*size > max_size) {
        r = -ERANGE;
        goto done;
      }
      // 容量足够才逐项复制，避免释放拓扑后继续引用树内字符串。
      LIST_FOREACH(gp, &class->lg_geom, lg_geom) {
        // 单元号用作索引，名称用于销毁，描述用于匹配镜像。
        strlcpy(info->id, get_conf(gp, "unit"), sizeof(info->id));
        strlcpy(info->name, gp->lg_name, sizeof(info->name));
        strlcpy(info->info, get_conf(gp, "info"), sizeof(info->info));
        // 下一个实例写入下一条记录。
        info++;
      }
    }
  }

done:
  // 正常返回和容量不足都要释放本轮拓扑。
  geom_deletetree(&mesh);
  return r;
}
