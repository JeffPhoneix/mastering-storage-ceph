#include "brotli/encode.h"
#include "brotli/decode.h"
#include "BrotliCompressor.h"
#include "include/scope_guard.h"

// 每次解码最多写出一页明文，页大小不限制整个流的长度。
#define MAX_LEN (CEPH_PAGE_SIZE)

// 把分散的输入编码到同一条流中，只追加压缩载荷，不改写 compressor_message。
int BrotliCompressor::compress(const bufferlist &in, bufferlist &out, boost::optional<int32_t> &compressor_message) 
{
  // 使用默认分配器为本次调用单独创建编码状态，避免不同输入共用历史窗口。
  BrotliEncoderState* s = BrotliEncoderCreateInstance(nullptr,
                                                      nullptr,
                                                      nullptr);
  // 创建失败时还没有向输出追加任何字节。
  if (!s) {
    return -1;
  }
  // 从这里起，正常结束和中途报错都会销毁编码器。
  auto sg = make_scope_guard([&s] { BrotliEncoderDestroyInstance(s); });
  // 在送入首段前请求质量等级 9，下面两次参数设置都没有检查返回值。
  BrotliEncoderSetParameter(s, BROTLI_PARAM_QUALITY, (uint32_t)9);
  // 窗口参数按字节数的以二为底的对数表示，22 对应约 4 MiB。
  BrotliEncoderSetParameter(s, BROTLI_PARAM_LGWIN, 22);
  // 每轮直接读取一个连续段，空列表会跳过整个循环，也不会发出流尾。
  for (auto i = in.buffers().begin(); i != in.buffers().end();) {
    // 用当前段的字节数估算输出容量，编码器还可能留有前几段的待输出数据。
    size_t available_in = i->length();
    size_t max_comp_size = BrotliEncoderMaxCompressedSize(available_in);
    // 剩余容量会被编码器递减，保留初始容量以便计算已写字节数。
    size_t available_out =  max_comp_size;
    // 为当前段分配输出空间，输入指针直接借用原缓冲区。
    bufferptr ptr = buffer::create_small_page_aligned(max_comp_size);
    uint8_t* next_out = (uint8_t*)ptr.c_str();
    const uint8_t* next_in = (uint8_t*)i->c_str();
    // 保存当前段指针后提前查看下一段，只有末段才要求编码器结束整条流。
    ++i;
    BrotliEncoderOperation finish = i != in.buffers().end() ?
                                         BROTLI_OPERATION_PROCESS :
                                         BROTLI_OPERATION_FINISH;
    do {
      // 编码器同时推进读写指针并更新剩余字节数，处理中间段时可能暂不产出数据。
      if (!BrotliEncoderCompressStream(s,
                                       finish,
                                       &available_in,
                                       &next_in,
                                       &available_out,
                                       &next_out,
                                       nullptr)) {
        // 之前追加的片段仍在 out 中，调用方不能把它们当作完整载荷使用。
        return -1;
      }
      // 从缓冲区起点追加累计写出的部分，未写入的尾部不计入载荷长度。
      unsigned have = max_comp_size - available_out;
      out.append(ptr, 0, have);
      // 写满时沿用原指针和零剩余容量重试，若仍成功就可能重复追加同一段。
    } while (available_out == 0);
    // 编码器报告流尾已经输出时，结束对输入段的遍历。
    if (BrotliEncoderIsFinished(s)) {
      break;
    }
  }
  // 返回零只表示这条路径未报错，BlueStore 还要计入头部和对齐开销再决定是否采用。
  return 0;
}

// 从调用方指定的位置解码一段有长度上限的载荷，Brotli 不读取附加消息。
int BrotliCompressor::decompress(bufferlist::const_iterator &p,
                                 size_t compressed_size,
                                 bufferlist &out,
				 boost::optional<int32_t> compressor_message) 
{
  // 同一次解压的各个输入段共用解码状态，以便跨段恢复明文。
  BrotliDecoderState* s = BrotliDecoderCreateInstance(nullptr,
                                                      nullptr,
                                                      nullptr);
  // 创建失败时迭代器和输出都还保持原状。
  if (!s) {
    return -1;
  }
  // 即使后续解码失败，也会在退出时释放本次调用的状态。
  auto sg = make_scope_guard([&s] { BrotliDecoderDestroyInstance(s); });
  // 取实际余量与声明长度的较小值，按 BlueStore 压缩头限定输入时不会读入尾部填充。
  size_t remaining = std::min<size_t>(p.get_remaining(), compressed_size);
  // 外层按尚未取出的压缩字节推进，内层可从同一段生成多页明文。
  while (remaining) {
    const uint8_t* next_in;
    // 取出当前连续段时 p 就已前移，即使解码器提前结束也不会退回未消费的字节。
    size_t len = p.get_ptr_and_advance(remaining, (const char**)&next_in);
    // remaining 排除整段，available_in 单独跟踪段内尚未消费的字节。
    remaining -= len;
    size_t available_in = len;
    BrotliDecoderResult result = BROTLI_DECODER_RESULT_ERROR;
    do {
      // 每轮换一页新空间，已追加到 out 的页仍由输出列表引用。
      size_t available_out = MAX_LEN;
      bufferptr ptr = buffer::create_page_aligned(MAX_LEN);
      uint8_t* next_out = (uint8_t*)ptr.c_str();
      // 让解码器更新段内读指针和页内写指针，无需另行累计全流输出量。
      result = BrotliDecoderDecompressStream(s,
                                             &available_in,
                                             &next_in,
                                             &available_out,
                                             &next_out,
                                             0);
      // 只有错误状态为零，返回时不回滚 p 和此前追加的明文。
      if (!result) {
        return -1;
      }
      // 只追加本页实际生成的字节，末页可以不足一页。
      unsigned have = MAX_LEN - available_out;
      out.append(ptr, 0, have);
      // 还需要输出空间时先排完当前段的数据，避免过早取下一段覆盖输入指针。
    } while (result == BROTLI_DECODER_RESULT_NEEDS_MORE_OUTPUT);
    // 到达流尾后停止取段，即使长度预算还有剩余也不继续解下一条流。
    if (BrotliDecoderIsFinished(s)) {
      break;
    }
  }
  // 输入耗尽时没有再核对流尾，解码器仍需输入的截断流也可能返回零。
  return 0;
}

// 整表入口使用局部迭代器，调用方只接收追加的明文和解码返回码。
int BrotliCompressor::decompress(const bufferlist &in, bufferlist &out, boost::optional<int32_t> compressor_message) 
{  
  auto i = std::cbegin(in);
  // 以整表字节数为上限，复用分段解码和错误收尾逻辑。
  return decompress(i, in.length(), out, compressor_message);
}
