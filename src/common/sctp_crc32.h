#ifndef CEPH_COMMON_SCTP_CRC32_H
#define CEPH_COMMON_SCTP_CRC32_H

#ifdef __cplusplus
extern "C" {
#endif

// 从给定余数续算指定字节数的 CRC32C，空指针代表全零段，返回值可直接作为下一段初值。
extern uint32_t ceph_crc32c_sctp(uint32_t crc, unsigned char const *data, unsigned length);

#ifdef __cplusplus
}
#endif

#endif
