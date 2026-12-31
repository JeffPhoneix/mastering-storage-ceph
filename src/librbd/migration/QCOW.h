// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/* Based on QEMU block/qcow.cc and block/qcow2.h, which has this license: */

/*
 * Block driver for the QCOW version 2 format
 *
 * Copyright (c) 2004-2006 Fabrice Bellard
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL
 * THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

#ifndef CEPH_LIBRBD_MIGRATION_QCOW2_H
#define CEPH_LIBRBD_MIGRATION_QCOW2_H

#include "include/ceph_assert.h"
#include "include/int_types.h"
#include "librbd/migration/QCOW.h"

// 探测时按大端读取文件前四字节，再与此魔数比较。
#define QCOW_MAGIC (('Q' << 24) | ('F' << 16) | ('I' << 8) | 0xfb)

// 迁移读取器只接受未加密镜像，下面两个编号用于区分其他磁盘格式。
#define QCOW_CRYPT_NONE 0
#define QCOW_CRYPT_AES  1
#define QCOW_CRYPT_LUKS 2

// 这些格式常量描述簇和快照数量限制，不能据此推断读取器逐项做了校验。
#define QCOW_MAX_CRYPT_CLUSTERS 32
#define QCOW_MAX_SNAPSHOTS 65536

/* Field widths in qcow2 mean normal cluster offsets cannot reach
 * 64PB; depending on cluster size, compressed clusters can have a
 * smaller limit (64PB for up to 16k clusters, then ramps down to
 * 512TB for 2M clusters).  */
// 普通簇地址字段只占低 56 位中的有效偏移位。
#define QCOW_MAX_CLUSTER_OFFSET ((1ULL << 56) - 1)

/* 8 MB refcount table is enough for 2 PB images at 64k cluster size
 * (128 GB for 512 byte clusters, 2 EB for 2 MB clusters) */
#define QCOW_MAX_REFTABLE_SIZE (1ULL << 23)

/* 32 MB L1 table is enough for 2 PB images at 64k cluster size
 * (128 GB for 512 byte clusters, 2 EB for 2 MB clusters) */
// 这里的上限以字节计，头部的 l1_size 则以表项计。
#define QCOW_MAX_L1_SIZE (1ULL << 25)

/* Allow for an average of 1k per snapshot table entry, should be plenty of
 * space for snapshot names and IDs */
#define QCOW_MAX_SNAPSHOTS_SIZE (1024 * QCOW_MAX_SNAPSHOTS)

/* Maximum amount of extra data per snapshot table entry to accept */
#define QCOW_MAX_SNAPSHOT_EXTRA_DATA 1024

/* Bitmap header extension constraints */
#define QCOW2_MAX_BITMAPS 65535
#define QCOW2_MAX_BITMAP_DIRECTORY_SIZE (1024 * QCOW2_MAX_BITMAPS)

/* Maximum of parallel sub-request per guest request */
#define QCOW2_MAX_WORKERS 8

/* indicate that the refcount of the referenced cluster is exactly one. */
// 独占标志占用高位，提取普通簇地址时要剔除。
#define QCOW_OFLAG_COPIED     (1ULL << 63)
/* indicate that the cluster is compressed (they never have the copied flag) */
// 压缩描述符的位布局与普通文件偏移不同。
#define QCOW_OFLAG_COMPRESSED (1ULL << 62)
/* The cluster reads as all zeros */
// 低位表示显式读零，读取路径会区分它与值为零的未分配项。
#define QCOW_OFLAG_ZERO (1ULL << 0)

// 扩展二级项把一个簇细分为 32 份，当前迁移读取器拒绝该特性。
#define QCOW_EXTL2_SUBCLUSTERS_PER_CLUSTER 32

/* The subcluster X [0..31] is allocated */
// 位图低半部逐位记录子簇是否分配。
#define QCOW_OFLAG_SUB_ALLOC(X)   (1ULL << (X))
/* The subcluster X [0..31] reads as zeroes */
// 高半部对应同一组子簇的读零状态。
#define QCOW_OFLAG_SUB_ZERO(X)    (QCOW_OFLAG_SUB_ALLOC(X) << 32)
/* Subclusters [X, Y) (0 <= X <= Y <= 32) are allocated */
#define QCOW_OFLAG_SUB_ALLOC_RANGE(X, Y) \
    (QCOW_OFLAG_SUB_ALLOC(Y) - QCOW_OFLAG_SUB_ALLOC(X))
/* Subclusters [X, Y) (0 <= X <= Y <= 32) read as zeroes */
#define QCOW_OFLAG_SUB_ZERO_RANGE(X, Y) \
    (QCOW_OFLAG_SUB_ALLOC_RANGE(X, Y) << 32)
/* L2 entry bitmap with all allocation bits set */
#define QCOW_L2_BITMAP_ALL_ALLOC  (QCOW_OFLAG_SUB_ALLOC_RANGE(0, 32))
/* L2 entry bitmap with all "read as zeroes" bits set */
#define QCOW_L2_BITMAP_ALL_ZEROES (QCOW_OFLAG_SUB_ZERO_RANGE(0, 32))

/* Size of normal and extended L2 entries */
// 普通二级项占八字节，扩展项再附加一个等宽位图。
#define QCOW_L2E_SIZE_NORMAL   (sizeof(uint64_t))
#define QCOW_L2E_SIZE_EXTENDED (sizeof(uint64_t) * 2)

/* Size of L1 table entries */
// 一级表读长度需要将项数乘以单项字节数。
#define QCOW_L1E_SIZE (sizeof(uint64_t))

/* Size of reftable entries */
#define QCOW_REFTABLE_ENTRY_SIZE (sizeof(uint64_t))

// 允许的簇大小指数从 9 到 21，对应 512 字节到 2 MiB。
#define QCOW_MIN_CLUSTER_BITS 9
#define QCOW_MAX_CLUSTER_BITS 21

/* Defined in the qcow2 spec (compressed cluster descriptor) */
// 压缩描述符以固定大小的扇区表示范围。
#define QCOW2_COMPRESSED_SECTOR_SIZE 512U
#define QCOW2_COMPRESSED_SECTOR_MASK (~(QCOW2_COMPRESSED_SECTOR_SIZE - 1ULL))

// 迁移读取器按此数量预建二级表缓存槽。
#define QCOW_L2_CACHE_SIZE 16

/* Must be at least 2 to cover COW */
#define QCOW_MIN_L2_CACHE_SIZE 2 /* cache entries */

/* Must be at least 4 to cover all cases of refcount table growth */
#define QCOW_MIN_REFCOUNT_CACHE_SIZE 4 /* clusters */

#define QCOW_DEFAULT_L2_CACHE_MAX_SIZE (1ULL << 25)
#define QCOW_DEFAULT_CACHE_CLEAN_INTERVAL 600  /* seconds */

// 实际读请求按文件头中的指数拆簇，不直接套用默认字节数。
#define QCOW_DEFAULT_CLUSTER_SIZE 65536

// 以下是格式选项名，迁移源的 JSON 构造器只按自身支持的字段选取后端。
#define QCOW2_OPT_DATA_FILE "data-file"
#define QCOW2_OPT_LAZY_REFCOUNTS "lazy-refcounts"
#define QCOW2_OPT_DISCARD_REQUEST "pass-discard-request"
#define QCOW2_OPT_DISCARD_SNAPSHOT "pass-discard-snapshot"
#define QCOW2_OPT_DISCARD_OTHER "pass-discard-other"
#define QCOW2_OPT_OVERLAP "overlap-check"
#define QCOW2_OPT_OVERLAP_TEMPLATE "overlap-check.template"
#define QCOW2_OPT_OVERLAP_MAIN_HEADER "overlap-check.main-header"
#define QCOW2_OPT_OVERLAP_ACTIVE_L1 "overlap-check.active-l1"
#define QCOW2_OPT_OVERLAP_ACTIVE_L2 "overlap-check.active-l2"
#define QCOW2_OPT_OVERLAP_REFCOUNT_TABLE "overlap-check.refcount-table"
#define QCOW2_OPT_OVERLAP_REFCOUNT_BLOCK "overlap-check.refcount-block"
#define QCOW2_OPT_OVERLAP_SNAPSHOT_TABLE "overlap-check.snapshot-table"
#define QCOW2_OPT_OVERLAP_INACTIVE_L1 "overlap-check.inactive-l1"
#define QCOW2_OPT_OVERLAP_INACTIVE_L2 "overlap-check.inactive-l2"
#define QCOW2_OPT_OVERLAP_BITMAP_DIRECTORY "overlap-check.bitmap-directory"
#define QCOW2_OPT_CACHE_SIZE "cache-size"
#define QCOW2_OPT_L2_CACHE_SIZE "l2-cache-size"
#define QCOW2_OPT_L2_CACHE_ENTRY_SIZE "l2-cache-entry-size"
#define QCOW2_OPT_REFCOUNT_CACHE_SIZE "refcount-cache-size"
#define QCOW2_OPT_CACHE_CLEAN_INTERVAL "cache-clean-interval"

// 各版本共享八字节前缀，探测后才决定完整头的布局。
typedef struct QCowHeaderProbe {
    // 大端魔数用于排除其他类型的源文件。
    uint32_t magic;
    // 版本决定是否需要可选的第一版解析器。
    uint32_t version;
} __attribute__((__packed__)) QCowHeaderProbe;

// 第一版按紧凑布局读取，一级表项数需从虚拟容量和两级索引宽度推算。
typedef struct QCowHeaderV1
{
    // 完整头读回后再次核对文件标识。
    uint32_t magic;
    // 此布局只在版本值为一时有效。
    uint32_t version;
    // 后备文件名在源流中的字节位置，零表示无需读取路径。
    uint64_t backing_file_offset;
    // 路径所占字节数，非零且偏移非零时当前实现拒绝打开。
    uint32_t backing_file_size;
    // 第一版保留的修改时间字段，迁移路径不据此生成快照时间。
    uint32_t mtime;
    // 客户机可见容量，打开时要求按 512 字节对齐。
    uint64_t size; /* in bytes */
    // 单字节指数决定一个数据簇包含多少字节。
    uint8_t cluster_bits;
    // 第一版独立给出二级表项数的以二为底的对数。
    uint8_t l2_bits;
    // 填充字节保持后续字段在磁盘中的固定位置。
    uint16_t padding;
    // 非零加密方式会在读取映射表之前被拒绝。
    uint32_t crypt_method;
    // 活动一级表在文件中的起始字节偏移。
    uint64_t l1_table_offset;
} __attribute__((__packed__)) QCowHeaderV1;

// 第二、三版共用此前缀，磁盘字段按大端存放并紧凑排列。
typedef struct QCowHeader {
    // 完整读取后仍要验证魔数与探测结果相符。
    uint32_t magic;
    // 第二版只解释前 72 字节，第三版另有特性和头长字段。
    uint32_t version;
    // 后备路径的文件内偏移，不能当成 RBD 父镜像标识。
    uint64_t backing_file_offset;
    // 与路径偏移共同决定能否只靠当前流读取。
    uint32_t backing_file_size;
    // 簇字节数为二的该次幂，普通二级表恰占一簇。
    uint32_t cluster_bits;
    // 活动镜像的逻辑字节数，独立于源文件长度。
    uint64_t size; /* in bytes */
    // 此读取路径没有解密阶段，只允许值为零。
    uint32_t crypt_method;
    // 文件声明的活动一级表项数，至少要覆盖全部逻辑地址。
    uint32_t l1_size; /* XXX: save number of clusters instead ? */
    // 从该字节位置读取活动映射，历史快照另有各自的入口。
    uint64_t l1_table_offset;
    // 引用计数表的文件偏移，只读地址转换不查此表。
    uint64_t refcount_table_offset;
    // 引用计数表占用的簇数，与一级表项数单位不同。
    uint32_t refcount_table_clusters;
    // 内部快照记录数，不包含活动版本。
    uint32_t nb_snapshots;
    // 第一条快照记录的文件偏移，零会跳过整个目录。
    uint64_t snapshots_offset;

    /* The following fields are only valid for version >= 3 */
    // 不兼容位需要逐项判断，已知位也可能对应不支持的布局。
    uint64_t incompatible_features;
    // 兼容特性位在本读取路径不改变查表方式。
    uint64_t compatible_features;
    // 可自动清除的特性位，迁移读取器不回写文件头。
    uint64_t autoclear_features;

    // 单个引用计数的位宽为二的该次幂。
    uint32_t refcount_order;
    // 头部有效字节数决定能否解释后面的压缩字段。
    uint32_t header_length;

    /* Additional fields */
    // 字段未被头长覆盖时按零处理。
    uint8_t compression_type;

    /* header must be a multiple of 8 */
    // 补齐紧凑结构，使头部长度仍为八字节的倍数。
    uint8_t padding[7];
} __attribute__((__packed__)) QCowHeader;

// 每条内部快照以固定头开始，后接扩展、标识和名称。
typedef struct QCowSnapshotHeader {
    /* header is 8 byte aligned */
    // 此版本独立的一级表起点，读取后还要回到快照目录继续遍历。
    uint64_t l1_table_offset;

    // 该快照一级表的项数，每项八字节。
    uint32_t l1_size;
    // 按字节切出原始标识字符串，迁移编号另按遍历顺序生成。
    uint16_t id_str_size;
    // 名称紧随标识之后，无需查找字符串终止符。
    uint16_t name_size;

    // 快照创建时刻的整秒部分。
    uint32_t date_sec;
    // 同一时刻不足一秒的纳秒部分。
    uint32_t date_nsec;

    // 虚拟机自身的时钟值，不用作快照创建时间。
    uint64_t vm_clock_nsec;

    // 随快照保存的虚拟机状态长度，与磁盘容量分开记录。
    uint32_t vm_state_size;
    // 扩展总字节数决定标识起点和磁盘容量字段是否存在。
    uint32_t extra_data_size; /* for extension */
    /* extra data follows */
    /* id_str follows */
    /* name follows  */
} __attribute__((__packed__)) QCowSnapshotHeader;

// 只有记录声明的扩展范围内的完整字段才可解释。
typedef struct QCowSnapshotExtraData {
    // 用更宽的字节计数表示虚拟机状态大小。
    uint64_t vm_state_size_large;
    // 创建快照时的虚拟磁盘字节数，可能与当前容量不同。
    uint64_t disk_size;
    // 保存快照时的虚拟机指令计数。
    uint64_t icount;
} __attribute__((__packed__)) QCowSnapshotExtraData;


// 含指针的内存表示不能直接映射磁盘，迁移器另用自己的 Snapshot 保存查表状态。
typedef struct QCowSnapshot {
    // 快照一级表的文件字节偏移。
    uint64_t l1_table_offset;
    // 以条目为单位记录一级表长度。
    uint32_t l1_size;
    // 指向快照原始标识文本。
    char *id_str;
    // 指向显示名称，与内部标识分开存放。
    char *name;
    // 此版本可见的磁盘字节数。
    uint64_t disk_size;
    // 虚拟机状态占用的字节数。
    uint64_t vm_state_size;
    // 保存快照的时间戳秒值。
    uint32_t date_sec;
    // 时间戳的纳秒余数。
    uint32_t date_nsec;
    // 以纳秒记录虚拟机时钟。
    uint64_t vm_clock_nsec;
    /* icount value for the moment when snapshot was taken */
    // 与本次快照对应的指令计数。
    uint64_t icount;
    /* Size of all extra data, including QCowSnapshotExtraData if available */
    // 包含已知字段在内的完整扩展长度。
    uint32_t extra_data_size;
    /* Data beyond QCowSnapshotExtraData, if any */
    // 已知布局之外的扩展内容单独保留。
    void *unknown_extra_data;
} QCowSnapshot;

// 加密头扩展描述额外元数据的位置，迁移打开流程不解密。
typedef struct Qcow2CryptoHeaderExtension {
    // 加密头所在的文件字节位置。
    uint64_t offset;
    // 加密头占用的字节数。
    uint64_t length;
} __attribute__((__packed__)) Qcow2CryptoHeaderExtension;

// 未识别的头扩展以类型和长度界定其载荷。
typedef struct Qcow2UnknownHeaderExtension {
    // 用魔数区分扩展类型。
    uint32_t magic;
    // 随后载荷的有效字节数。
    uint32_t len;
    // 变长内容紧随固定字段。
    uint8_t data[];
} Qcow2UnknownHeaderExtension;

// 特性描述中的类型选择文件头里的哪一组位图。
enum {
    QCOW2_FEAT_TYPE_INCOMPATIBLE    = 0,
    QCOW2_FEAT_TYPE_COMPATIBLE      = 1,
    QCOW2_FEAT_TYPE_AUTOCLEAR       = 2,
};

/* Incompatible feature bits */
// 先定义位号再构造掩码，读取器用已知位集合筛出未知特性。
enum {
    QCOW2_INCOMPAT_DIRTY_BITNR      = 0,
    QCOW2_INCOMPAT_CORRUPT_BITNR    = 1,
    // 数据位于另一文件时无法只用当前流完成读取。
    QCOW2_INCOMPAT_DATA_FILE_BITNR  = 2,
    // 该位要求解释压缩类型，读取器对此返回参数错误。
    QCOW2_INCOMPAT_COMPRESSION_BITNR = 3,
    // 扩展项多出子簇位图，不能按普通八字节表项寻址。
    QCOW2_INCOMPAT_EXTL2_BITNR      = 4,
    QCOW2_INCOMPAT_DIRTY            = 1 << QCOW2_INCOMPAT_DIRTY_BITNR,
    QCOW2_INCOMPAT_CORRUPT          = 1 << QCOW2_INCOMPAT_CORRUPT_BITNR,
    QCOW2_INCOMPAT_DATA_FILE        = 1 << QCOW2_INCOMPAT_DATA_FILE_BITNR,
    QCOW2_INCOMPAT_COMPRESSION      = 1 << QCOW2_INCOMPAT_COMPRESSION_BITNR,
    QCOW2_INCOMPAT_EXTL2            = 1 << QCOW2_INCOMPAT_EXTL2_BITNR,

    // 此集合也包含脏标记和损坏标记，仅表示位号已知。
    QCOW2_INCOMPAT_MASK             = QCOW2_INCOMPAT_DIRTY
                                    | QCOW2_INCOMPAT_CORRUPT
                                    | QCOW2_INCOMPAT_DATA_FILE
                                    | QCOW2_INCOMPAT_COMPRESSION
                                    | QCOW2_INCOMPAT_EXTL2,
};

/* Compatible feature bits */
// 兼容位描述引用计数可否延迟更新。
enum {
    QCOW2_COMPAT_LAZY_REFCOUNTS_BITNR = 0,
    QCOW2_COMPAT_LAZY_REFCOUNTS       = 1 << QCOW2_COMPAT_LAZY_REFCOUNTS_BITNR,

    QCOW2_COMPAT_FEAT_MASK            = QCOW2_COMPAT_LAZY_REFCOUNTS,
};

/* Autoclear feature bits */
// 自动清除位分别涉及持久位图和外部数据文件的原始布局。
enum {
    QCOW2_AUTOCLEAR_BITMAPS_BITNR       = 0,
    QCOW2_AUTOCLEAR_DATA_FILE_RAW_BITNR = 1,
    QCOW2_AUTOCLEAR_BITMAPS             = 1 << QCOW2_AUTOCLEAR_BITMAPS_BITNR,
    QCOW2_AUTOCLEAR_DATA_FILE_RAW       = 1 << QCOW2_AUTOCLEAR_DATA_FILE_RAW_BITNR,

    QCOW2_AUTOCLEAR_MASK                = QCOW2_AUTOCLEAR_BITMAPS
                                        | QCOW2_AUTOCLEAR_DATA_FILE_RAW,
};

// 按丢弃操作的来源区分策略，只读迁移不向源文件发出丢弃操作。
enum qcow2_discard_type {
    QCOW2_DISCARD_NEVER = 0,
    QCOW2_DISCARD_ALWAYS,
    QCOW2_DISCARD_REQUEST,
    QCOW2_DISCARD_SNAPSHOT,
    QCOW2_DISCARD_OTHER,
    QCOW2_DISCARD_MAX
};

// 一条特性描述把位图类别和位号关联到固定长度的名称。
typedef struct Qcow2Feature {
    // 类别对应不兼容、兼容或自动清除位图。
    uint8_t type;
    // 指定类别内的位序号。
    uint8_t bit;
    // 特性名称在记录中固定占 46 字节。
    char    name[46];
} __attribute__((__packed__)) Qcow2Feature;

// 用起点和长度描述待丢弃的连续字节范围。
typedef struct Qcow2DiscardRegion {
    // 范围的首字节偏移。
    uint64_t offset;
    // 从起点算起的字节数。
    uint64_t bytes;
} Qcow2DiscardRegion;

// 按数组下标读取不同位宽的引用计数。
typedef uint64_t Qcow2GetRefcountFunc(const void *refcount_array,
                                      uint64_t index);
// 通过同一索引约定更新引用计数，源迁移读取不调用写接口。
typedef void Qcow2SetRefcountFunc(void *refcount_array,
                                  uint64_t index, uint64_t value);

// 位图扩展定位文件内的位图目录，与 RBD 对象映射分开。
typedef struct Qcow2BitmapHeaderExt {
    // 目录中声明的位图数量。
    uint32_t nb_bitmaps;
    // 保留字段占据固定的四字节位置。
    uint32_t reserved32;
    // 目录本身的总字节数。
    uint64_t bitmap_directory_size;
    // 目录在源文件内的起始字节位置。
    uint64_t bitmap_directory_offset;
} __attribute__((__packed__)) Qcow2BitmapHeaderExt;

#define QCOW_RC_CACHE_SIZE QCOW_L2_CACHE_SIZE;

// 写时复制区间相对请求触及的首簇计量。
typedef struct Qcow2COWRegion {
    /**
     * Offset of the COW region in bytes from the start of the first cluster
     * touched by the request.
     */
    // 以首簇开头为零点的字节偏移。
    unsigned    offset;

    /** Number of bytes to copy */
    // 需要保留的原始数据长度。
    unsigned    nb_bytes;
} Qcow2COWRegion;

/**
 * Describes an in-flight (part of a) write request that writes to clusters
 * that are not referenced in their L2 table yet.
 */
// 记录尚未写入二级表的新簇分配，迁移读路径不创建这种写请求。
typedef struct QCowL2Meta
{
    /** Guest offset of the first newly allocated cluster */
    // 新分配范围在虚拟磁盘中的起点。
    uint64_t offset;

    /** Host offset of the first newly allocated cluster */
    // 对应范围在宿主文件中的起点。
    uint64_t alloc_offset;

    /** Number of newly allocated clusters */
    // 连续分配的簇数决定此次覆盖的边界。
    int nb_clusters;

    /** Do not free the old clusters */
    // 为真时保留此前映射的旧簇。
    bool keep_old_clusters;

    /**
     * The COW Region between the start of the first allocated cluster and the
     * area the guest actually writes to.
     */
    // 首簇中实际写入起点之前需保留的前缀。
    Qcow2COWRegion cow_start;

    /**
     * The COW Region between the area the guest actually writes to and the
     * end of the last allocated cluster.
     */
    // 末簇中实际写入终点之后需保留的后缀。
    Qcow2COWRegion cow_end;

    /*
     * Indicates that COW regions are already handled and do not require
     * any more processing.
     */
    // 已完成两端复制时跳过重复工作。
    bool skip_cow;

    /**
     * Indicates that this is not a normal write request but a preallocation.
     * If the image has extended L2 entries this means that no new individual
     * subclusters will be marked as allocated in the L2 bitmap (but any
     * existing contents of that bitmap will be kept).
     */
    // 预分配保留原有子簇位图，不将新子簇标作已写入。
    bool prealloc;

    /** Pointer to next L2Meta of the same write request */
    // 串起同一写请求的后续分配范围。
    struct QCowL2Meta *next;
} QCowL2Meta;

// 零簇还可按是否占用宿主空间细分，不能只根据读出全零判断分配状态。
typedef enum QCow2ClusterType {
    QCOW2_CLUSTER_UNALLOCATED,
    QCOW2_CLUSTER_ZERO_PLAIN,
    QCOW2_CLUSTER_ZERO_ALLOC,
    QCOW2_CLUSTER_NORMAL,
    QCOW2_CLUSTER_COMPRESSED,
} QCow2ClusterType;

// 元数据重叠检查按区域分配独立位，活动映射和历史映射分别计入。
typedef enum QCow2MetadataOverlap {
    QCOW2_OL_MAIN_HEADER_BITNR      = 0,
    QCOW2_OL_ACTIVE_L1_BITNR        = 1,
    QCOW2_OL_ACTIVE_L2_BITNR        = 2,
    QCOW2_OL_REFCOUNT_TABLE_BITNR   = 3,
    QCOW2_OL_REFCOUNT_BLOCK_BITNR   = 4,
    QCOW2_OL_SNAPSHOT_TABLE_BITNR   = 5,
    QCOW2_OL_INACTIVE_L1_BITNR      = 6,
    QCOW2_OL_INACTIVE_L2_BITNR      = 7,
    QCOW2_OL_BITMAP_DIRECTORY_BITNR = 8,

    QCOW2_OL_MAX_BITNR              = 9,

    QCOW2_OL_NONE             = 0,
    QCOW2_OL_MAIN_HEADER      = (1 << QCOW2_OL_MAIN_HEADER_BITNR),
    QCOW2_OL_ACTIVE_L1        = (1 << QCOW2_OL_ACTIVE_L1_BITNR),
    QCOW2_OL_ACTIVE_L2        = (1 << QCOW2_OL_ACTIVE_L2_BITNR),
    QCOW2_OL_REFCOUNT_TABLE   = (1 << QCOW2_OL_REFCOUNT_TABLE_BITNR),
    QCOW2_OL_REFCOUNT_BLOCK   = (1 << QCOW2_OL_REFCOUNT_BLOCK_BITNR),
    QCOW2_OL_SNAPSHOT_TABLE   = (1 << QCOW2_OL_SNAPSHOT_TABLE_BITNR),
    QCOW2_OL_INACTIVE_L1      = (1 << QCOW2_OL_INACTIVE_L1_BITNR),
    /* NOTE: Checking overlaps with inactive L2 tables will result in bdrv
     * reads. */
    QCOW2_OL_INACTIVE_L2      = (1 << QCOW2_OL_INACTIVE_L2_BITNR),
    QCOW2_OL_BITMAP_DIRECTORY = (1 << QCOW2_OL_BITMAP_DIRECTORY_BITNR),
} QCow2MetadataOverlap;

/* Perform all overlap checks which can be done in constant time */
#define QCOW2_OL_CONSTANT \
    (QCOW2_OL_MAIN_HEADER | QCOW2_OL_ACTIVE_L1 | QCOW2_OL_REFCOUNT_TABLE | \
     QCOW2_OL_SNAPSHOT_TABLE | QCOW2_OL_BITMAP_DIRECTORY)

/* Perform all overlap checks which don't require disk access */
#define QCOW2_OL_CACHED \
    (QCOW2_OL_CONSTANT | QCOW2_OL_ACTIVE_L2 | QCOW2_OL_REFCOUNT_BLOCK | \
     QCOW2_OL_INACTIVE_L1)

/* Perform all overlap checks */
#define QCOW2_OL_ALL \
    (QCOW2_OL_CACHED | QCOW2_OL_INACTIVE_L2)

// 普通一级项的地址掩码排除标志位和扇区内低位。
#define QCOW_L1E_OFFSET_MASK 0x00fffffffffffe00ULL
// 普通二级项也按扇区取址，压缩项需另行解释。
#define QCOW_L2E_OFFSET_MASK 0x00fffffffffffe00ULL
// 压缩项的低 62 位共同承载偏移和长度。
#define QCOW_L2E_COMPRESSED_OFFSET_SIZE_MASK 0x3fffffffffffffffULL

// 引用计数表偏移忽略扇区内的低九位。
#define REFT_OFFSET_MASK 0xfffffffffffffe00ULL

// 用全一值表示无效偏移，区别于文件开头。
#define INV_OFFSET (-1ULL)

// 将前缀的簇内相对位置还原为虚拟磁盘字节起点。
static inline uint64_t l2meta_cow_start(QCowL2Meta *m)
{
    return m->offset + m->cow_start.offset;
}

// 后缀起点加长度得到复制范围的开区间终点。
static inline uint64_t l2meta_cow_end(QCowL2Meta *m)
{
    return m->offset + m->cow_end.offset + m->cow_end.nb_bytes;
}

// 总用较大的无符号计数减去较小的计数，得到差值的绝对量。
static inline uint64_t refcount_diff(uint64_t r1, uint64_t r2)
{
    return r1 > r2 ? r1 - r2 : r2 - r1;
}

#endif // CEPH_LIBRBD_MIGRATION_QCOW2_H
