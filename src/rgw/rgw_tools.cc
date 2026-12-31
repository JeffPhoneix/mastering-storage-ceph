// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <cerrno>
#include <unordered_map>

#include "common/errno.h"
#include "common/safe_io.h" // for safe_read()
#include "common/split.h"

#include "driver/rados/rgw_tools.h"

#define dout_subsys ceph_subsys_rgw
#define dout_context g_ceph_context

#define READ_CHUNK_LEN (512 * 1024)

using namespace std;

namespace {
// 初始化后由请求共享扩展名表，查找返回的视图借用表内字符串。
std::unique_ptr<std::map<std::string, std::string, std::less<>>> ext_mime_map;

// 将一行中的全部扩展名映射到首列媒体类型。
void parse_mime_map_line(std::string_view line)
{
  // 列分隔符与行首允许跳过的空白集合略有不同。
  static constexpr std::string_view delims{" \t\n\r"};
  static constexpr std::string_view wschars{" \f\n\r\t\v"};
  auto spaces = line.find_first_not_of(wschars);
  // 全空白行没有可登记的类型。
  if (spaces == line.npos) {
    return;
  }
  // 去掉缩进后再定位第一列。
  line.remove_prefix(spaces);

  // 分列视图只在当前文件缓冲有效期间使用。
  auto splitline = ceph::split(line, delims);
  auto iter = splitline.begin();
  // 没有首列就不能建立映射。
  if (iter == splitline.end()) {
    return;
  }
  // 首列作为后续每个扩展名的共同值。
  auto mime = *iter;
  ++iter;
  // 仅有类型而无扩展名的行不会写表。
  while (iter != splitline.end()) {
    // 拷贝键和值，重复扩展名以后读到的类型为准。
    (*ext_mime_map)[std::string{*iter}] = mime;
    ++iter;
  }
}

// 在文件缓冲上切出不含换行符的行。
void parse_mime_map(const char *buf)
{
  const char *start = buf, *end = buf;
  while (*end) {
    // 扫到换行或字符串结束符即交出当前行。
    while (*end && *end != '\n') {
      end++;
    }
    // 解析期间缓冲仍由初始化函数持有。
    parse_mime_map_line({start, end});
    // 无条件跨过分隔符，末行缺换行时也会越过终止符。
    end++;
    start = end;
  }
}

// 按打开文件的长度读取映射，大小不一致时重新打开。
int ext_mime_map_init(const DoutPrefixProvider *dpp, CephContext *cct, const char *ext_map)
{
  // 只读打开配置中的类型文件。
  int fd = open(ext_map, O_RDONLY);
  char *buf = NULL;
  int ret;
  // 打开失败直接保留负错误码，尚无描述符需要回收。
  if (fd < 0) {
    ret = -errno;
    ldpp_dout(dpp, 0) << __func__ << " failed to open file=" << ext_map
                  << " : " << cpp_strerror(-ret) << dendl;
    return ret;
  }

  struct stat st;
  // 以已打开的描述符取大小，供后续读取比对。
  ret = fstat(fd, &st);
  // 查询失败转到共同关闭路径。
  if (ret < 0) {
    ret = -errno;
    ldpp_dout(dpp, 0) << __func__ << " failed to stat file=" << ext_map
                  << " : " << cpp_strerror(-ret) << dendl;
    goto done;
  }

  // 多留一个字节探测增长，并在长度稳定时存放终止符。
  buf = (char *)malloc(st.st_size + 1);
  // 内存不足也要关闭已打开的文件。
  if (!buf) {
    ret = -ENOMEM;
    ldpp_dout(dpp, 0) << __func__ << " failed to allocate buf" << dendl;
    goto done;
  }

  // 尝试多读一个字节，长度稳定时应恰好在原大小处遇到文件尾。
  ret = safe_read(fd, buf, st.st_size + 1);
  // 短读、文件增长和负返回值都进入同一重试分支。
  if (ret != st.st_size) {
    // huh? file size has changed?
    ldpp_dout(dpp, 0) << __func__ << " raced! will retry.." << dendl;
    // 释放本轮资源后递归重读，此处分支没有重试次数限制。
    free(buf);
    close(fd);
    return ext_mime_map_init(dpp, cct, ext_map);
  }
  // 为按字符扫描的解析器补上结束标记。
  buf[st.st_size] = '\0';

  // 表项已复制到全局表，解析后即可释放文件缓冲。
  parse_mime_map(buf);
  ret = 0;
done:
  // 成功和查询失败共用清理出口，空指针也可释放。
  free(buf);
  close(fd);
  return ret;
}
} // namespace

// Swift 上传可用扩展名推断媒体类型，调用必须处于表的生存期内。
std::string_view rgw_find_mime_by_ext(std::string_view ext)
{
  // 按传入的扩展名原样查表，不转换大小写。
  auto iter = ext_mime_map->find(ext);
  // 查不到时以空视图交给上层决定缺省类型。
  if (iter == ext_mime_map->end())
    return std::string_view{};

  return iter->second;
}

// 在接收查询前建立表，即使文件不可用也保留空表。
int rgw_tools_init(const DoutPrefixProvider *dpp, CephContext *cct)
{
  ext_mime_map = std::make_unique<std::map<std::string, std::string, std::less<>>>();
  // 文件加载错误不阻止网关初始化。
  ext_mime_map_init(dpp, cct, cct->_conf->rgw_mime_types_file.c_str());
  // ignore errors; missing mime.types is not fatal
  return 0;
}

// 释放整个表，此前返回的类型视图随之失效。
void rgw_tools_cleanup()
{
  ext_mime_map = nullptr;
}
