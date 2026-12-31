// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_TYPES_H
#define CEPH_LIBRBD_CRYPTO_TYPES_H

namespace librbd {
namespace crypto {

// 后端创建上下文时确定方向，归还时沿用同一取值。
enum CipherMode {
    // 将明文转换为对象中存放的密文。
    CIPHER_MODE_ENC,
    // 读回密文后恢复明文。
    CIPHER_MODE_DEC,
};

} // namespace crypto
} // namespace librbd

#endif // CEPH_LIBRBD_CRYPTO_DATA_CRYPTOR_H
