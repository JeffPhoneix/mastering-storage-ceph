// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Header.h"

#include <errno.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include "common/dout.h"
#include "common/errno.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::luks::Header: " << this << " " \
                           << __func__ << ": "

namespace librbd {
namespace crypto {
namespace luks {

// 以未打开文件、未取得设备的状态开始，便于按需初始化。
Header::Header(CephContext* cct) : m_cct(cct), m_fd(-1), m_cd(nullptr) {
}

// 分别检查两类资源，兼容只创建了匿名文件的失败路径。
Header::~Header() {
  // 文件创建成功后，即使设备初始化失败也要关闭描述符。
  if (m_fd != -1) {
    close(m_fd);
    m_fd = -1;
  }
  // 仅对已取得的库句柄执行释放。
  if (m_cd != nullptr) {
    crypt_free(m_cd);
    m_cd = nullptr;
  }
}

void Header::libcryptsetup_log_wrapper(int level, const char* msg, void* header) {
  ((Header*)header)->libcryptsetup_log(level, msg);
}

void Header::libcryptsetup_log(int level, const char* msg) {
  switch (level) {
    case CRYPT_LOG_NORMAL:
      ldout(m_cct, 5) << "[libcryptsetup] " << msg << dendl;
      break;
    case CRYPT_LOG_ERROR:
      lderr(m_cct) << "[libcryptsetup] " << msg << dendl;
      break;
    case CRYPT_LOG_VERBOSE:
      ldout(m_cct, 10) << "[libcryptsetup] " << msg << dendl;
      break;
    case CRYPT_LOG_DEBUG:
      ldout(m_cct, 20) << "[libcryptsetup] " << msg << dendl;
      break;
  }
}

// 为库提供可按路径访问的内存文件，使补读片段能沿用此前的头内容。
int Header::init() {
  // 已有描述符就直接复用，首次初始化失败由请求终止路径清理。
  if (m_fd != -1) {
    return 0;
  }

  // create anonymous file
  // 创建仅用于头部交换的匿名文件，不直接把镜像交给库。
  m_fd = syscall(SYS_memfd_create, "LibcryptsetupInterface", 0);
  // 系统调用失败时按负错误码约定通知请求。
  if (m_fd == -1) {
    lderr(m_cct) << "error creating anonymous file: " << cpp_strerror(-errno)
                 << dendl;
    return -errno;
  }
  // 将当前进程的描述符映射为库可以重新打开的路径。
  std::string path =
          "/proc/" + std::to_string(getpid()) + "/fd/" + std::to_string(m_fd);

  if (m_cct->_conf->subsys.should_gather<dout_subsys, 30>()) {
    crypt_set_debug_level(CRYPT_DEBUG_ALL);
  }

  // init libcryptsetup handle
  // 把设备句柄绑定到匿名文件，后续创建或解析都在此操作。
  auto r = crypt_init(&m_cd, path.c_str());
  // 失败时保留已打开的描述符交给析构函数回收。
  if (r != 0) {
    lderr(m_cct) << "crypt_init failed: " << cpp_strerror(r) << dendl;
    return r;
  }

  // redirect logging
  crypt_set_log_callback(m_cd, &libcryptsetup_log_wrapper, this);

  return 0;
}

// 加载请求把每轮镜像读取结果顺序写进同一文件。
int Header::write(const ceph::bufferlist& bl) {
  // 写入前必须已成功创建匿名文件。
  ceph_assert(m_fd != -1);

  // 从当前文件位置续写，补读时保留先前的前缀。
  auto r = bl.write_fd(m_fd);
  // 写入失败原样返回，加载方将终止解析。
  if (r != 0) {
    lderr(m_cct) << "error writing header: " << cpp_strerror(r) << dendl;
  }
  return r;
}

// 格式化完成并添加密钥槽后，从匿名文件导出待写内容。
ssize_t Header::read(ceph::bufferlist* bl) {
  // 导出依赖有效描述符，文件位置由此前的操作决定。
  ceph_assert(m_fd != -1);

  // get current header size
  struct stat st;
  // 以文件实际长度确定读取量，不用数据起点推算导出长度。
  ssize_t r = fstat(m_fd, &st);
  // 取长度失败时先保存负错误码，避免后续调用改变它。
  if (r < 0) {
    r = -errno;
    lderr(m_cct) << "failed to stat anonymous file: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  // 从当前文件位置读取，调用者按实际返回的缓冲区长度补齐条带。
  r = bl->read_fd(m_fd, st.st_size);
  // 负值向上传递，非负值保留实际读取量。
  if (r < 0) {
    lderr(m_cct) << "error reading header: " << cpp_strerror(r) << dendl;
  }

  ldout(m_cct, 20) << "read size = " << r << dendl;
  return r;
}

// 将镜像布局转成相应版本的库参数，在内存文件中创建头。
int Header::format(const char* type, const char* alg, const char* key,
                   size_t key_size, const char* cipher_mode,
                   uint32_t sector_size, uint32_t data_alignment,
                   bool insecure_fast_mode) {
  // 创建格式前必须已将设备句柄绑定到匿名文件。
  ceph_assert(m_cd != nullptr);

  ldout(m_cct, 20) << "sector size: " << sector_size << ", data alignment: "
                   << data_alignment << dendl;

  // required for passing libcryptsetup device size check
  // 先把临时设备设为 4096 字节以通过容量检查，失败时不再调用格式化接口。
  if (ftruncate(m_fd, 4096) != 0) {
    lderr(m_cct) << "failed to truncate anonymous file: "
                 << cpp_strerror(-errno) << dendl;
    return -errno;
  }

  struct crypt_params_luks1 luks1params;
  struct crypt_params_luks2 luks2params;

  // 对齐量固定用 512 字节为单位，即使加密扇区为 4096 字节也一样。
  const size_t converted_data_alignment = data_alignment / 512;

  // 通用参数指针需指向与版本匹配的结构。
  void* params = nullptr;
  // 第一版清零未指定选项，只覆盖数据对齐要求。
  if (strcmp(type, CRYPT_LUKS1) == 0) {
    memset(&luks1params, 0, sizeof(luks1params));
    luks1params.data_alignment = converted_data_alignment;
    params = &luks1params;
  } else if (strcmp(type, CRYPT_LUKS2) == 0) {
    // 第二版除了条带对齐，还需指定数据加密扇区大小。
    memset(&luks2params, 0, sizeof(luks2params));
    luks2params.data_alignment = converted_data_alignment;
    // 扇区大小直接按字节传入，不做对齐量的单位换算。
    luks2params.sector_size = sector_size;
    params = &luks2params;
  }

  // this mode should be used for testing only
  if (insecure_fast_mode) {
    struct crypt_pbkdf_type pbkdf;
    memset(&pbkdf, 0, sizeof(pbkdf));
    pbkdf.type = CRYPT_KDF_PBKDF2;
    pbkdf.flags = CRYPT_PBKDF_NO_BENCHMARK;
    pbkdf.hash = "sha256";
    pbkdf.iterations = 1000;
    pbkdf.time_ms = 1;
    auto r = crypt_set_pbkdf_type(m_cd, &pbkdf);
    if (r != 0) {
      lderr(m_cct) << "crypt_set_pbkdf_type failed: " << cpp_strerror(r)
                   << dendl;
      return r;
    }
  }

  // 使用调用方生成的卷密钥和版本参数创建头，口令槽稍后单独添加。
  auto r = crypt_format(
          m_cd, type, alg, cipher_mode, NULL, key, key_size, params);
  // 创建失败时保留库错误码，阻止调用者继续添加密钥槽。
  if (r != 0) {
    lderr(m_cct) << "crypt_format failed: " << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

// 为刚创建的卷密钥添加一个由口令保护的槽位。
int Header::add_keyslot(const char* passphrase, size_t passphrase_size) {
  // 依赖格式化阶段留在同一设备句柄中的卷密钥。
  ceph_assert(m_cd != nullptr);

  // 让库选择空槽并复用设备中的卷密钥，口令按显式字节数读取。
  auto r = crypt_keyslot_add_by_volume_key(
          m_cd, CRYPT_ANY_SLOT, NULL, 0, passphrase, passphrase_size);
  // 负值才是错误，非负槽号统一转换成成功状态。
  if (r < 0) {
    lderr(m_cct) << "crypt_keyslot_add_by_volume_key failed: "
                 << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

// 在临时设备上解析已有头，成功后才能查询布局和尝试解锁。
int Header::load(const char* type) {
  // 解析与此前写入的镜像前缀必须对应同一设备。
  ceph_assert(m_cd != nullptr);

  // libcryptsetup checks if device size matches the header and keyslots size
  // in LUKS2, 2 X 4MB header + 128MB keyslots
  // 调整到 136 MiB 仅满足设备长度检查，不代表已从镜像读取这些字节。
  if (ftruncate(m_fd, 136 * 1024 * 1024) != 0) {
    lderr(m_cct) << "failed to truncate anonymous file: "
                 << cpp_strerror(-errno) << dendl;
    return -errno;
  }

  // 传入调用方选择的类型，允许自动探测或限定具体版本。
  auto r = crypt_load(m_cd, type, NULL);
  // 解析失败交回加载请求，由其根据已读长度决定是否补读。
  if (r != 0) {
    ldout(m_cct, 20) << "crypt_load failed: " << cpp_strerror(r) << dendl;
    return r;
  }

  ldout(m_cct, 20) << "sector size: " << get_sector_size() << ", data offset: "
                   << get_data_offset() << dendl;

  return 0;
}

// 用口令从任一匹配槽位取出卷密钥，输出给调用方的临时缓冲区。
int Header::read_volume_key(const char* passphrase, size_t passphrase_size,
                            char* volume_key, size_t* volume_key_size) {
  // 取密钥依赖已经解析头部的设备状态。
  ceph_assert(m_cd != nullptr);

  // 传入可写容量，成功后由库回填实际写入的密钥字节数。
  auto r = crypt_volume_key_get(
          m_cd, CRYPT_ANY_SLOT, volume_key, volume_key_size, passphrase,
          passphrase_size);
  // 取密钥失败不在此判定口令有误，调用者可能还需补读槽位。
  if (r < 0) {
    ldout(m_cct, 20) << "crypt_volume_key_get failed: " << cpp_strerror(r)
                     << dendl;
    return r;
  }

  // 非负结果表示命中的槽号，对上层统一返回成功。
  return 0;
}

// 从有效设备读取加密扇区大小，供分块加密接口使用。
int Header::get_sector_size() {
  ceph_assert(m_cd != nullptr);
  return crypt_get_sector_size(m_cd);
}

// 将库返回的 512 字节扇区数换算为镜像字节偏移。
uint64_t Header::get_data_offset() {
  ceph_assert(m_cd != nullptr);
  return crypt_get_data_offset(m_cd) << 9;
}

// 读取实际算法名，加载方据此筛选支持的算法。
const char* Header::get_cipher() {
  ceph_assert(m_cd != nullptr);
  return crypt_get_cipher(m_cd);
}

// 读取完整模式名，加载方还会核对初始化向量方案。
const char* Header::get_cipher_mode() {
  ceph_assert(m_cd != nullptr);
  return crypt_get_cipher_mode(m_cd);
}

// 在解析成功后取具体版本名，替换初步探测的通用名称。
const char* Header::get_format_name() {
  ceph_assert(m_cd != nullptr);
  return crypt_get_type(m_cd);
}

} // namespace luks
} // namespace crypto
} // namespace librbd
