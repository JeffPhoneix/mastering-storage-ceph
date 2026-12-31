// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_rest.h"
#include "rgw_rest_s3.h"
#include "rgw_rest_user.h"
#include "rgw_os_lib.h"
#include "rgw_file_int.h"
#include "rgw_lib_frontend.h"

namespace rgw {

/* static */
  // 将库请求子类准备的相对路径拆入请求状态，后续操作初始化和权限检查共用这些字段。
  int RGWHandler_Lib::init_from_header(rgw::sal::Driver* driver,
				       req_state *s)
  {
    string req;
    string first;

    // 从相对路径起点读取，移动局部指针不会改写请求中保存的 URI。
    const char *req_name = s->relative_uri.c_str();
    const char *p;

    /* skip request_params parsing, rgw_file should not be
     * seeing any */
    // 以问号开头时把整段交给参数解析器，下面的路径检查会直接返回。
    if (*req_name == '?') {
      p = req_name;
    } else {
      // 普通路径的查询串由请求信息单独提供。
      p = s->info.request_params.c_str();
    }

    // 先设置待解析文本，再让对象分支按参数名取版本号。
    s->info.args.set(p);
    // 此处没有根据解析返回值中断请求。
    s->info.args.parse(s);

    // 没有前导斜杠时只处理参数，保留调用方已有的桶和对象。
    if (*req_name != '/')
      return 0;

    // 只剥去最前面的斜杠，后续斜杠可能属于对象名。
    req_name++;

    // 根路径没有可提取的桶名，列桶请求也能正常结束初始化。
    if (!*req_name)
      return 0;

    // 保存去掉前导斜杠的路径，按第一个分隔符寻找候选桶名。
    req = req_name;
    int pos = req.find('/');
    // 有分隔符时只截取第一段，余下部分留给对象键。
    if (pos >= 0) {
      first = req.substr(0, pos);
    } else {
      // 单段路径在尚未指定桶时只标识桶。
      first = req;
    }

    // 仅在请求子类未预填桶名时消费第一段。
    if (s->bucket_name.empty()) {
      s->bucket_name = std::move(first);
      // 只要存在分隔符就进入对象分支，尾随斜杠也会产生空对象名。
      if (pos >= 0) {
	// XXX ugh, another copy
	// 对象名保留后续目录层次，例如桶后面的 a/b 会作为一个键。
	s->object_key.name = req.substr(pos+1);
	// 将查询串中的版本号放入同一对象键，再交给存储驱动。
	s->object_key.instance = s->info.args.get("versionId");
	// 将驱动创建的对象句柄交给请求持有，此处尚未读取对象内容。
	s->object = driver->get_object(s->object_key);
      }
    } else {
      // 已知桶时整条剩余路径都是对象名，不能再丢掉第一段。
      s->object_key.name = req_name;
      // 预填桶的路径同样允许按版本定位对象。
      s->object_key.instance = s->info.args.get("versionId");
      // 用完整键创建句柄，供后续操作使用。
      s->object = driver->get_object(s->object_key);
    }
    // 零只表示完成状态填充，库请求仍须经过操作权限检查。
    return 0;
  } /* init_from_header */

} /* namespace rgw */
