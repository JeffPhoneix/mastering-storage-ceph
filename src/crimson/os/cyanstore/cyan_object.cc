#include "cyan_object.h"
#include <algorithm>

#include "include/encoding.h"

namespace crimson::os {

// 容量统计按逻辑长度计算，不能从已分配页数推算。
size_t Object::get_size() const {
  return size;
}

// 写入或截短清尾前取得独占可写页，保护先前返回的读结果。
ceph::bufferptr& Object::get_writable_page(uint64_t idx)
{
  // 用页号定位槽位，缺页时才插入空缓冲指针。
  auto [p, inserted] = pages.try_emplace(idx);
  // 首次写入可能只覆盖一部分，新页需要先整页清零。
  if (inserted) {
    p->second = ceph::bufferptr(ceph::buffer::create_page_aligned(DATA_PAGE_SIZE));
    // 新分配的缓冲区没有旧校验值，清零时可跳过缓存失效。
    p->second.zero(false);
  // 仍有其他引用时必须分离，只有独占的旧页能直接复用。
  } else if (p->second.raw_nref() > 1) {
    // still referenced by a read result or a clone: copy before writing
    ceph::bufferptr copy(ceph::buffer::create_page_aligned(DATA_PAGE_SIZE));
    // 整页复制保留本次写入范围之外的字节。
    copy.copy_in(0, DATA_PAGE_SIZE, p->second.c_str(), false);
    // 仅替换当前对象的页表项，其他引用继续看到旧数据。
    p->second = std::move(copy);
  }
  // 返回页表内的引用，避免增加一个共享持有者。
  return p->second;
}

// 截短后清除末页残留，防止再次扩展时读到旧内容。
void Object::zero_tail(uint64_t from)
{
  // 页边界上没有残尾，落在空洞中也无需分配页。
  if (auto off = from % DATA_PAGE_SIZE; off && pages.contains(from / DATA_PAGE_SIZE)) {
    // (resetting the page's cached crc: see write())
    // 先隔离共享页，再清零到页末并使旧校验值失效。
    get_writable_page(from / DATA_PAGE_SIZE).zero(off, DATA_PAGE_SIZE - off);
  }
}

// 按请求长度拼接数据，本层不检查逻辑末尾。
ceph::bufferlist Object::read(uint64_t offset, uint64_t len) const
{
  bufferlist ret;
  // 从起始字节推进到右开端点，每轮只处理当前页。
  for (uint64_t pos = offset, end = offset + len; pos < end;) {
    // 取余得到页内偏移，片段长度同时受页尾和请求末尾限制。
    uint64_t off = pos % DATA_PAGE_SIZE;
    uint64_t n = std::min(DATA_PAGE_SIZE - off, end - pos);
    // 命中时仅追加共享切片，读结果可以比当前页表项活得更久。
    if (auto p = pages.find(pos / DATA_PAGE_SIZE); p != pages.end()) {
      ret.append(ceph::bufferptr(p->second, off, n));
    } else {
      // 空洞按相同长度补零，不改变对象的页表。
      ret.append_zero(n);
    }
    // 按实际片段长度前进，跨页后页内偏移回到零。
    pos += n;
  }
  return ret;
}

// 将可能分成多段的输入依次复制到目标页。
int Object::write(uint64_t offset, const bufferlist &src)
{
  // 源游标跨页保留，终点由输入总字节数确定。
  auto it = src.cbegin();
  const uint64_t end = offset + src.length();
  // 逐页推进目标位置，首尾两页都可能只写一部分。
  for (uint64_t pos = offset; pos < end;) {
    uint64_t off = pos % DATA_PAGE_SIZE;
    // 本轮最多写到当前页尾，避免覆盖下一页。
    uint64_t n = std::min(DATA_PAGE_SIZE - off, end - pos);
    // 在修改任何字节前处理缺页和共享页。
    auto& page = get_writable_page(pos / DATA_PAGE_SIZE);
    // through copy_in(), which resets the crc32c cached in the page's
    // buffer: a read result's crc32c() (e.g. the OSD's data digest check)
    // caches it there, and it would no longer match the page's data
    // 一页可能对应多个源片段，累计到本轮目标长度才换页。
    for (uint64_t done = 0; done < n;) {
      const char* data;
      // 获取当前连续片段并同步推进源游标，最多取本页剩余量。
      const auto len = it.get_ptr_and_advance(n - done, &data);
      // 从页内已写位置继续复制，同时废弃旧数据的校验缓存。
      page.copy_in(off + done, len, data);
      done += len;
    }
    // 当前页片段全部写完后才推进对象内偏移。
    pos += n;
  }
  // 覆盖中间区域不能缩短对象，越过旧末尾才增加逻辑长度。
  size = std::max(size, end);
  return 0;
}

// 分片整对象克隆传入两个零偏移，数据页可延迟到改写时复制。
int Object::clone(Object *src, uint64_t srcoff, uint64_t len,
                  uint64_t dstoff)
{
  // 快速路径实际比较偏移是否相等及长度是否等于源大小。
  if (srcoff == dstoff && len == src->get_size()) {
    // pages are shared and copied on the next write to either object
    // 复制页表和逻辑长度，目标原有而源中没有的页也随之移除。
    pages = src->pages;
    size = src->size;
    return 0;
  }
  // 其他范围先取得源切片再写入，重叠时读引用保护原字节。
  return write(dstoff, src->read(srcoff, len));
}

// 调整逻辑末尾，只有缩短才需要处理现有页。
int Object::truncate(uint64_t new_size)
{
  if (new_size < size) {
    // 新长度向上取整得到首个可删除页号，保留仍含有效字节的末页。
    pages.erase(pages.lower_bound((new_size + DATA_PAGE_SIZE - 1) / DATA_PAGE_SIZE),
                pages.end());
    // 整页移除后再处理跨越新末尾的那一页。
    zero_tail(new_size);
  }
  // 扩展只更新字节数，未分配的区间由读取路径补零。
  size = new_size;
  return 0;
}

// 卸载按逻辑顺序保存对象，文件中不记录页号或共享关系。
void Object::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 从零读到对象末尾，空洞也会编码为零字节序列。
  bufferlist data = read(0, size);
  encode(data, bl);
  // 数据后依次保存扩展属性、映射头和键值表。
  encode(xattr, bl);
  encode(omap_header, bl);
  encode(omap, bl);
  ENCODE_FINISH(bl);
}

// 挂载时从版本化对象记录重建内存页表。
void Object::decode(bufferlist::const_iterator& p) {
  DECODE_START(1, p);
  bufferlist data;
  // 先取出带长度的数据，随后由写入路径恢复逻辑大小。
  decode(data, p);
  // 同时清除旧页和旧长度，避免短记录留下先前的尾部。
  pages.clear();
  size = 0;
  // 从头写回会为编码中的零区间也分配页。
  write(0, data);
  // 沿同一游标恢复数据之后的三类元数据。
  decode(xattr, p);
  decode(omap_header, p);
  decode(omap, p);
  DECODE_FINISH(p);
}

}
