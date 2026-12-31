// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_LUKS_HEADER_H
#define CEPH_LIBRBD_CRYPTO_LUKS_HEADER_H

#include <libcryptsetup.h>
#include "common/ceph_context.h"
#include "include/buffer.h"

namespace librbd {
namespace crypto {
namespace luks {

// 用匿名内存文件在镜像字节流与需要设备路径的库之间传递头部。
class Header {
public:
    // 构造时只借用上下文，文件和设备句柄按需创建。
    Header(CephContext* cct);
    // 负责清理已取得的资源，包括初始化中途失败的情况。
    ~Header();
    // 首次建立设备，后续补读沿用同一文件及写入位置。
    int init();

    // 从当前文件位置写入本次读取的镜像片段。
    int write(const ceph::bufferlist& bl);
    // 导出生成的头，返回实际读取字节数或负错误码。
    ssize_t read(ceph::bufferlist* bl);

    // 按指定版本创建头，密钥长度、扇区大小和数据对齐量均以字节传入。
    int format(const char* type, const char* alg, const char* key,
               size_t key_size, const char* cipher_mode, uint32_t sector_size,
               uint32_t data_alignment, bool insecure_fast_mode);
    // 用给定长度的口令保护卷密钥，槽位由库选择。
    int add_keyslot(const char* passphrase, size_t passphrase_size);
    // 解析已写入的头，类型可指定具体版本或允许自动识别。
    int load(const char* type);
    // 用口令尝试可用槽位，长度指针传入容量并接收实际密钥字节数。
    int read_volume_key(const char* passphrase, size_t passphrase_size,
                        char* volume_key, size_t* volume_key_size);

    // 返回数据加密使用的扇区字节数。
    int get_sector_size();
    // 返回加密数据相对原始镜像开头的字节偏移。
    uint64_t get_data_offset();
    // 从库句柄取得算法名，供加载方检查支持范围。
    const char* get_cipher();
    // 返回头中记录的工作模式及初始化向量方案。
    const char* get_cipher_mode();
    // 返回实际解析出的格式名，供外层记录识别结果。
    const char* get_format_name();

private:
    void libcryptsetup_log(int level, const char* msg);
    static void libcryptsetup_log_wrapper(int level, const char* msg,
                                          void* header);

    // 借用镜像所属的进程上下文，不负责释放。
    CephContext* m_cct;
    // 匿名文件描述符，负一表示尚未打开。
    int m_fd;
    // 库维护的设备状态，初始化前为空，由本对象负责释放。
    struct crypt_device *m_cd;
};

} // namespace luks
} // namespace crypto
} // namespace librbd

#endif // CEPH_LIBRBD_CRYPTO_LUKS_HEADER_H
