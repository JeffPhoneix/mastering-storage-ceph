/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Intel Corporation
 *
 * Author: Qiaowei Ren <qiaowei.ren@intel.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#include <qatzip.h>

#include "common/ceph_context.h"
#include "common/common_init.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "QatAccel.h"
#include "zlib.h"

// -----------------------------------------------------------------------------
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_compressor
#undef dout_prefix
#define dout_prefix _prefix(_dout)

static std::ostream& _prefix(std::ostream* _dout)
{
  return *_dout << "QatAccel: ";
}
// -----------------------------------------------------------------------------
// default window size for Zlib 1.2.8, negated for raw deflate
#define ZLIB_DEFAULT_WIN_SIZE -15
// 在窗口位数上加此偏移，向 zlib 解码端指明 gzip 封装。
#define GZIP_WRAPPER 16

/* Estimate data expansion after decompression */
// 按输入字节数的倍数估算输出容量，缓冲不足时依次提高估值。
static const unsigned int expansion_ratio[] = {5, 20, 50, 100, 200, 1000, 10000};

// 独占引用释放时先让库拆除会话，再回收外层结构。
void QzSessionDeleter::operator() (struct QzSession_S *session) {
  qzTeardownSession(session);
  delete session;
}

// 将忙轮询开关映射为持续轮询或周期轮询。
QzPollingMode_T busy_polling(bool isSet) {
  return isSet ? QZ_BUSY_POLLING : QZ_PERIODICAL_POLLING;
}

// 用当前配置建立可双向使用的会话，失败由调用者的独占指针收尾。
static bool setup_session(const std::string &alg, QatAccel::session_ptr &session) {
  int rc;
  // 初始化时沿用库的默认软件后备策略。
  rc = qzInit(session.get(), QZ_SW_BACKUP_DEFAULT);
  // 库已初始化也允许继续设置当前会话。
  if (rc != QZ_OK && rc != QZ_DUPLICATE)
    return false;
  // 这里只实现了 zlib 的会话参数。
  if (alg == "zlib") {
    QzSessionParamsDeflate_T params;
    // 先取库默认值，未显式覆盖的字段沿用这些值。
    rc = qzGetDefaultsDeflate(&params);
    // 无法取得默认参数就放弃本次创建。
    if (rc != QZ_OK)
      return false;

    // 扩展 gzip 封装与写给读端的窗口参数相配。
    params.data_fmt = QZ_DEFLATE_GZIP_EXT;
    params.common_params.comp_algorithm = QZ_DEFLATE;
    // 压缩级别在新建会话时读取，复用时不重新设置。
    params.common_params.comp_lvl = g_ceph_context->_conf->compressor_zlib_level;
    // 同一个空闲池同时服务压缩和解压。
    params.common_params.direction = QZ_DIR_BOTH;
    // 创建时按配置选定等待结果的轮询方式。
    params.common_params.polling_mode = busy_polling(g_ceph_context->_conf.get_val<bool>("qat_compressor_busy_polling"));
    // 把上述参数绑定到本次分配的会话。
    rc = qzSetupSessionDeflate(session.get(), &params);
    // 配置失败的会话不能交给调用方使用。
    if (rc != QZ_OK)
      return false;
  }
  else {
    // later, there also has lz4.
    // 其他算法尚无可用的会话设置路径。
    return false;
  }
  return true;
}

// put the session back to the session pool in a RAII manner
// 让正常返回和中途报错都走同一条会话归还路径。
struct cached_session_t {
  // 接管借出的独占指针，同时记住归还目标。
  cached_session_t(QatAccel* accel, QatAccel::session_ptr&& sess)
    : accel{accel}, session{std::move(sess)} {}

  // 析构时按当时的缓存上限决定保留还是释放。
  ~cached_session_t() {
    // 与取出路径共用锁，防止并发归还同时占用最后一个空位。
    std::scoped_lock lock{accel->mutex};
    // if the cache size is still under its upper bound, the current session is put into
    // accel->sessions. otherwise it's released right
    // 这里限制的是空闲数量，设为零会让每次归还都释放会话。
    uint64_t sessions_num = g_ceph_context->_conf.get_val<uint64_t>("qat_compressor_session_max_number");
    // 池满时保留成员所有权，离开析构函数体后自动拆除会话。
    if (accel->sessions.size() < sessions_num) {
      // 移入池后当前对象不再负责拆除。
      accel->sessions.push_back(std::move(session));
    }
  }

  // 只借出供库调用的裸指针，所有权留在作用域对象内。
  struct QzSession_S* get() {
    // 归还或移走后的空指针不能再用于编解码。
    assert(static_cast<bool>(session));
    return session.get();
  }

  // 加速器必须活到本次归还结束。
  QatAccel* accel;
  // 当前调用独占该会话，其他线程只能从池中领取别的会话。
  QatAccel::session_ptr session;
};

// 优先取最近归还的会话，未命中时在锁外创建。
QatAccel::session_ptr QatAccel::get_session() {
  {
    // 把判断、移走和删除尾槽放在同一临界区内。
    std::scoped_lock lock{mutex};
    // 只有池中有空闲项时才能读取尾部。
    if (!sessions.empty()) {
      // 移出所有权后删除空槽，避免下一次借到空指针。
      auto session = std::move(sessions.back());
      sessions.pop_back();
      return session;
    }
  }

  // If there are no available session to use, we try allocate a new
  // session.
  // 此时已退出临界区，库初始化不会阻塞其他调用归还会话。
  session_ptr session(new struct QzSession_S());
  // 向库传入清零的会话结构。
  memset(session.get(), 0, sizeof(struct QzSession_S));
  // 只把配置成功的会话交给本次请求。
  if (setup_session(alg_name, session)) {
    return session;
  } else {
    // 返回空引用时局部指针会清理未完成的会话。
    return nullptr;
  }
}

// 延迟到首次实际编解码才申请会话。
QatAccel::QatAccel() {}

// 销毁时不再加锁，要求使用者已停止借用和归还。
QatAccel::~QatAccel() {
  // First, we should uninitialize all QATzip session that disconnects all session
  // from a hardware instance and deallocates buffers.
  // 清空池会逐个触发自定义删除器。
  sessions.clear();
  // Then we close the connection with QAT.
  // where the value of the parameter passed to qzClose() does not matter. as long as
  // it is not nullptr.
  // 所有缓存会话拆除后才关闭库连接。
  qzClose((QzSession_T*)1);
}

// 首次初始化只确定算法和流格式，不探测设备是否可用。
bool QatAccel::init(const std::string &alg) {
  // 串行设置名称与窗口参数，避免并发初始化看到半套配置。
  std::scoped_lock lock(mutex);
  // 已经选定算法时直接复用，不重新核对传入的名称。
  if (!alg_name.empty()) {
    return true;
  }

  dout(15) << "First use for QAT compressor" << dendl;
  // 首次传入其他算法会保留空名称，允许以后再初始化。
  if (alg != "zlib") {
    return false;
  }

  // 记录供后续按需建会话使用的算法。
  alg_name = alg;
  // 这个值也供 ZlibCompressor 在读回时判断能否走 QAT。
  windowBits = GZIP_WRAPPER + MAX_WBITS;

  return true;
}

// 将各输入段分别压成完整流，整张表只带一个变体标记。
int QatAccel::compress(const bufferlist &in, bufferlist &out, std::optional<int32_t> &compressor_message) {
  dout(20) << "QAT compress" << dendl;
  // 本次所有输入段共用一个会话。
  auto s = get_session(); // get a session from the pool
  // 建会话失败时尚未写出消息或数据。
  if (!s) {
    return -1; // session initialization failed
  }
  // 此后即使某一段失败也会尝试归还会话。
  auto session = cached_session_t{this, std::move(s)}; // returns to the session pool on destruction
  // 先交回窗口参数，调用方只有在压缩成功时才应保存它。
  compressor_message = windowBits;

  // 首段为变体标记预留一个字节。
  int begin = 1;
  // 逐个读取连续内存段，避免先合并整个输入表。
  for (auto &i : in.buffers()) {
    const unsigned char* c_in = (unsigned char*) i.c_str();
    unsigned int len = i.length();
    // 按该段最大压缩长度分配，首段另加标记空间。
    unsigned int out_len = qzMaxCompressedLength(len, session.get()) + begin;

    // 将输出写入页对齐缓冲区，首段从标记之后开始。
    bufferptr ptr = buffer::create_small_page_aligned(out_len);
    unsigned char* c_out = (unsigned char*)ptr.c_str() + begin;
    QzSession_T *sess = session.get();
    // 末参数为一，每段都结束当前流，返回后 out_len 表示产出字节数。
    int rc = qzCompress(sess, c_in, &len, c_out, &out_len, 1);
    // 硬件状态只用于报告，软件后备也可能成功产生输出。
    if(sess->hw_session_stat != QZ_OK) {
      if(sess->hw_session_stat == QZ_NO_HW) {
        dout(1) << "QAT compressor NOT OK - Using SW: No QAT HW detected" << dendl;
      } else {
        dout(1) << "QAT compressor NOT OK - session state=" << sess->hw_session_stat << dendl;
      }
    }
    // 以库调用结果判定失败，先前已追加的段不会回滚。
    if (rc != QZ_OK)
      return -1;
    // 仅第一次把标记计入输出长度，后续段从缓冲区起点写入。
    if (begin) {
      // put a compressor variation mark in front of compressed stream, not used at the moment
      ptr.c_str()[0] = 0;
      out_len += begin;
      begin = 0;
    }
    // 只追加实际产出的字节，丢弃预估容量中的空余部分。
    out.append(ptr, 0, out_len);

  }

  return 0;
}

// 整表入口从首字节开始，复用迭代器版本。
int QatAccel::decompress(const bufferlist &in, bufferlist &out, std::optional<int32_t> compressor_message) {
  auto i = in.begin();
  // 传入的总字节数包含开头的变体标记。
  return decompress(i, in.length(), out, compressor_message);
}

// ZlibCompressor 已按消息筛选 gzip 格式，此处直接交给 QATzip。
int QatAccel::decompress(bufferlist::const_iterator &p,
		 size_t compressed_len,
		 bufferlist &dst,
		 std::optional<int32_t> compressor_message) {
  dout(20) << "QAT decompress" << dendl;
  // 先取得会话，失败时不会推进调用方的迭代器。
  auto s = get_session(); // get a session from the pool
  if (!s) {
    return -1; // session initialization failed
  }
  // 解压失败的返回路径也会执行归还逻辑。
  auto session = cached_session_t{this, std::move(s)}; // returns to the session pool on destruction
  // 整个载荷只跳过一个变体标记。
  int begin = 1;

  int rc = 0;
  bufferlist tmp;
  // 倍率下标在外层循环之间沿用，每次调用库后都会增加。
  unsigned int ratio_idx = 0;
  const char* c_in = nullptr;
  // 先复制到表尾并推进原迭代器，尾部填充也会进入临时表。
  p.copy_all(tmp);
  // 将临时表整理成库可直接读取的连续内存。
  c_in = tmp.c_str();
  // 再以头部给出的载荷长度截断，排除后面的对齐填充。
  unsigned int len = std::min<unsigned int>(tmp.length(), compressed_len);

  // 这里直接做无符号减法，要求有效输入至少含一个标记字节。
  len -= begin;
  c_in += begin;
  begin = 0;

  bufferptr ptr;
  // 每轮从上次未消费的输入位置继续解压。
  do {
    // 以库的硬件缓冲区大小为起点估算本轮容量。
    unsigned int out_len = QZ_HW_BUFF_SZ;
    // 库会回填实际消耗量，内层重试沿用回填后的长度。
    unsigned int len_current = len;
    do {
      // 按当前倍率估计所需字节数，不足时将容量逐次翻倍。
      while (out_len <= len_current * expansion_ratio[ratio_idx]) {
        out_len *= 2;
      }

      // 每次尝试分配独立输出区，失败的尝试不追加到目标表。
      ptr = buffer::create_small_page_aligned(out_len);
      QzSession_T *sess = session.get();
      // 两个长度参数分别回传已消耗的输入和已产生的输出字节数。
      rc = qzDecompress(sess, (const unsigned char*)c_in, &len_current, (unsigned char*)ptr.c_str(), &out_len);
      // 硬件不可用时仍需查看调用结果，不能直接判定解压失败。
      if(sess->hw_session_stat != QZ_OK) {
        if(sess->hw_session_stat == QZ_NO_HW) {
          dout(1) << "QAT decompress NOT OK - Using SW: No QAT HW detected" << dendl;
        } else {
          dout(1) << "QAT decompress NOT OK - session state=" << sess->hw_session_stat << dendl;
        }
      }
      // 下标在成功时也递增，下面的上界检查只约束缓冲不足时的重试。
      ratio_idx++;
    } while (rc == QZ_BUF_ERROR && ratio_idx < std::size(expansion_ratio));
    // 按库报告的消耗量同步推进指针并扣减剩余字节数。
    c_in += len_current;
    len -= len_current;

    // 只有成功的这轮输出才能追加到目标表。
    if (rc == QZ_OK) {
      dst.append(ptr, 0, out_len);
    // 数据错误不会通过扩大输出区恢复。
    } else if (rc == QZ_DATA_ERROR) {
      dout(1) << "QAT compressor DATA ERROR" << dendl;
      return -1;
    // 可用倍率用尽仍装不下时停止重试。
    } else if (rc == QZ_BUF_ERROR) {
      dout(1) << "QAT compressor BUF ERROR" << dendl;
      return -1;
    // 其余库错误也统一向上返回负值，已追加数据由调用者舍弃。
    } else if (rc != QZ_OK) {
      dout(1) << "QAT compressor NOT OK" << dendl;
      return -1;
    }

  // 仍有输入时继续处理，重新进入外层不会重置倍率下标。
  } while (len != 0);
  return 0;
}
