// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <string.h>

#include <iostream>
#include <map>

#include <expat.h>

#include "include/types.h"
#include "include/utime.h"

#include "rgw_xml.h"

using namespace std;

// 默认游标等待查找函数设置起止位置。
XMLObjIter::
XMLObjIter()
{
}

// 游标不持有元素，结束遍历时无需释放节点。
XMLObjIter::
~XMLObjIter()
{
}

// 把子节点索引的一段半开区间交给游标。
void XMLObjIter::
set(const XMLObjIter::map_iter_t &_cur, const XMLObjIter::map_iter_t &_end)
{
  // 同时保存下一项和停止位置，使同名遍历不会跨入其他标签。
  cur = _cur;
  end = _end;
}

// 取出下一元素的借用指针，遍历完毕后持续返回空指针。
XMLObj *XMLObjIter::
get_next()
{
  XMLObj *obj = NULL;
  // 尾后位置不可解引用，只有仍有元素时才推进。
  if (cur != end) {
    // 先取节点再移动游标，调用者拿到的是移动前的元素。
    obj = cur->second;
    ++cur;
  }
  return obj;
}

// 查看下一个标签名，不改变下一次取元素的位置。
bool XMLObjIter::get_name(std::string& name) const
{
  // 到达末尾时保留调用方已有的名称。
  if (cur == end) {
    return false;
  }

  // 名称来自子节点索引的键，无需读取节点文本。
  name = cur->first;
  return true;
}

ostream& operator<<(ostream &out, const XMLObj &obj) {
   out << obj.obj_type << ": " << obj.data;
   return out;
}

// 节点不递归删除子节点，所有节点统一归解析器管理。
XMLObj::
~XMLObj()
{
}

// 在接收正文前记录当前标签的层级、名称和属性。
bool XMLObj::
xml_start(XMLObj *parent, const char *el, const char **attr)
{
  // 保留进入该元素之前的游标，结束回调沿它返回。
  this->parent = parent;
  obj_type = el;
  // 属性数组按名称和值成对排列，名字为空指针表示已读完。
  for (int i = 0; attr[i]; i += 2) {
    // 复制回调提供的文本，供回调返回后按属性名查询。
    attr_map[attr[i]] = std::string(attr[i + 1]);
  }
  return true;
}

// 普通节点只积累数据，闭合时没有额外的业务约束。
bool XMLObj::
xml_end(const char *el)
{
  return true;
}

// 同一标签可能收到多段字符数据，必须按顺序追加。
void XMLObj::
xml_handle_data(const char *s, int len)
{
  // 片段不要求以零结尾，长度由解析器按字节给出。
  data.append(s, len);
}

// 返回当前节点直接积累的文本，不拼接后代内容。
const std::string& XMLObj::
XMLObj::get_data() const
{
  return data;
}

// 把开始回调保存的标签名借给解码方。
const std::string& XMLObj::
XMLObj::get_obj_type() const
{
  return obj_type;
}

// 提供闭合元素后应恢复的上层游标。
XMLObj *XMLObj::
XMLObj::get_parent()
{
  return parent;
}

// 按名称登记直接子项，重复标签保留各自的节点地址。
void XMLObj::
add_child(const std::string& el, XMLObj *obj)
{
  children.insert(std::pair<std::string, XMLObj *>(el, obj));
}

// 查找属性时区分缺失和显式空字符串。
bool XMLObj::
get_attr(const std::string& name, std::string& attr) const
{
  // 只查当前元素的属性表，不向父节点回溯。
  const std::map<std::string, std::string>::const_iterator iter = attr_map.find(name);
  // 缺失时不覆盖调用者提供的输出。
  if (iter == attr_map.end())
    return false;
  // 命中后复制属性值，结果可以独立于节点存在。
  attr = iter->second;
  return true;
}

// 构造仅覆盖指定名字的子节点游标。
XMLObjIter XMLObj::
find(const std::string& name)
{
  XMLObjIter iter;
  // 从名称索引定位匹配项，缺失时起点就是表尾。
  const XMLObjIter::const_map_iter_t first = children.find(name);
  XMLObjIter::const_map_iter_t last;
  // 命中后用第一个更大的名称界定尾后位置。
  if (first != children.end()) {
    last = children.upper_bound(name);
  }else
    // 未命中时起止位置相同，首次取值即返回空指针。
    last = children.end();
  iter.set(first, last);
  return iter;
}

// 返回全部直接子项的遍历范围，顺序由名称索引决定。
XMLObjIter XMLObj::find_first()
{
  XMLObjIter iter;
  // 首尾取自同一张表，空节点自然得到空区间。
  const XMLObjIter::const_map_iter_t first = children.begin();
  const XMLObjIter::const_map_iter_t last = children.end();
  iter.set(first, last);
  return iter;
}

// 只需一个同名元素时直接返回节点，省去范围遍历。
XMLObj *XMLObj::
find_first(const std::string& name)
{
  const XMLObjIter::const_map_iter_t first = children.find(name);
  // 查找成功才访问节点指针，缺失则以空指针报告。
  if (first != children.end())
    return first->second;
  return nullptr;
}

// 为一份文档创建解析状态，尚未绑定事件回调。
RGWXMLParser::
RGWXMLParser() : buf(nullptr), buf_len(0), cur_obj(nullptr), success(true), init_called(false)
{
  // 由底层库识别输入编码，创建结果留给初始化入口检查。
  p = XML_ParserCreate(nullptr);
}

// 文档处理结束或中途失败时都由解析器统一回收资源。
RGWXMLParser::
~RGWXMLParser()
{
  // 先释放持有回调上下文的底层句柄。
  XML_ParserFree(p);

  // 原文由动态扩容分配，独立于节点保存的文本。
  free(buf);
  std::list<XMLObj *>::const_iterator iter;
  // 这里只逐个删除工厂节点，普通节点随成员链表自动析构。
  for (iter = allocated_objs.begin(); iter != allocated_objs.end(); ++iter) {
    XMLObj *obj = *iter;
    delete obj;
  }
}

// 开始标签回调负责创建节点、登记归属并下移当前游标。
void RGWXMLParser::call_xml_start(void* user_data, const char *el, const char **attr) {
  // 取回初始化时登记的解析器实例，继续使用同一棵树。
  RGWXMLParser *handler = static_cast<RGWXMLParser *>(user_data);
  // 让派生解析器根据标签名优先选择业务节点类型。
  XMLObj * obj = handler->alloc_obj(el);
  // 工厂没有提供专用对象时，在链表尾部建立地址稳定的普通节点。
  if (!obj) {
    handler->unallocated_objs.push_back(XMLObj());
    obj = &handler->unallocated_objs.back();
  } else {
    // 专用节点先登记到销毁列表，即使后续初始化失败也能释放。
    handler->allocated_objs.push_back(obj);
  }
  // 用旧游标建立父链并保存属性，失败时不挂接该节点。
  if (!obj->xml_start(handler->cur_obj, el, attr)) {
    // 回调以共享标志向解析入口报告失败。
    handler->success = false;
    return;
  }
  // 有活动节点时把新元素挂到该节点的直接子项中。
  if (handler->cur_obj) {
    handler->cur_obj->add_child(el, obj);
  } else {
    // 文档元素没有父指针，直接登记在解析器自己的子节点索引中。
    handler->children.insert(std::pair<std::string, XMLObj *>(el, obj));
  }
  // 随后到达的文本和嵌套元素都归新节点。
  handler->cur_obj = obj;

  // 另按进入顺序保存指针，释放仍依赖各自的归属容器。
  handler->objs.push_back(obj);
}

// 闭合标签时给派生节点一次验证完整内容的机会。
void RGWXMLParser::call_xml_end(void* user_data, const char *el) {
  RGWXMLParser *handler = static_cast<RGWXMLParser *>(user_data);
  // 在调用结束钩子之前保存返回位置。
  XMLObj *parent_obj = handler->cur_obj->get_parent();
  // 钩子拒绝内容时标记本次解析失败，并跳过本次游标回退。
  if (!handler->cur_obj->xml_end(el)) {
    handler->success = false;
    return;
  }
  // 成功后恢复父节点，下一兄弟元素才能挂到正确层级。
  handler->cur_obj = parent_obj;
}

// 将底层字符事件交给当前打开的元素。
void RGWXMLParser::call_xml_handle_data(void* user_data, const char *s, int len)
{
  RGWXMLParser *handler = static_cast<RGWXMLParser *>(user_data);
  // 透传片段长度，由具体节点决定如何累计或转换文本。
  handler->cur_obj->xml_handle_data(s, len);
}

// 为当前文档绑定元素、字符事件以及回调所需的实例。
bool RGWXMLParser::init()
{
  // 底层句柄创建失败时无法注册事件，调用者应停止解析。
  if (!p) {
    return false;
  }
  // 记录初始化前提，供后续分块入口断言。
  init_called = true;
  // 成对注册开始和结束事件，用父链维护嵌套层级。
  XML_SetElementHandler(p, RGWXMLParser::call_xml_start, RGWXMLParser::call_xml_end);
  // 字符数据单独到达，不能仅靠标签事件获得正文。
  XML_SetCharacterDataHandler(p, RGWXMLParser::call_xml_handle_data);
  // 使静态回调能找回本实例的游标和错误状态。
  XML_SetUserData(p, (void *)this);
  return true;
}

// 原文按块累积，底层解析器只消费本次新增的字节。
bool RGWXMLParser::parse(const char *_buf, int len, int done)
{
  // 未安装回调属于调用顺序错误，不能当作普通坏文档处理。
  ceph_assert(init_called);
  // 保存扩容前的字节数，作为新数据在累计缓冲区中的起点。
  int pos = buf_len;
  char *tmp_buf;
  // 按累计长度扩容，没有为字符串终止符另留空间。
  tmp_buf = (char *)realloc(buf, buf_len + len);
  // 扩容失败时放弃原文并返回假，旧长度没有复位，不宜继续追加。
  if (tmp_buf == NULL){
    free(buf);
    buf = NULL;
    return false;
  } else {
    // 扩容可能移动数据，后续复制必须使用新地址。
    buf = tmp_buf;
  }

  // 把新块复制到旧末尾，再更新已保存的总字节数。
  memcpy(&buf[buf_len], _buf, len);
  buf_len += len;

  // 每个分块重新置为成功，调用者必须检查每次返回值。
  success = true;
  // 从旧末尾开始解析，最后一块还会检查文档是否完整闭合。
  if (!XML_Parse(p, &buf[pos], len, done)) {
    fprintf(stderr, "Parse error at line %d:\n%s\n",
	      (int)XML_GetCurrentLineNumber(p),
	      XML_ErrorString(XML_GetErrorCode(p)));
    // 底层语法失败与节点钩子失败共用同一个返回标志。
    success = false;
  }

  // 即使底层接受了语法，结束钩子的拒绝也会保留到这里。
  return success;
}

// 从节点文本读取无符号长整数，允许数字后带空白。
void decode_xml_obj(unsigned long& val, XMLObj *obj)
{
  auto& s = obj->get_data();
  const char *start = s.c_str();
  char *p;

  // 清除旧错误号，十进制转换同时返回未消费部分的起点。
  errno = 0;
  val = strtoul(start, &p, 10);

  /* Check for various possible errors */

 // 结合错误号与结果判断溢出或转换异常，合法最大值仍可接受。
 if ((errno == ERANGE && val == ULONG_MAX) ||
     (errno != 0 && val == 0)) {
   throw RGWXMLDecoder::err("failed to number");
 }

 // 终点没有移动说明未读到数字，不能当作零。
 if (p == start) {
   throw RGWXMLDecoder::err("failed to parse number");
 }

 // 逐字节检查数字后的剩余文本，只允许空白。
 while (*p != '\0') {
   if (!isspace(*p)) {
     throw RGWXMLDecoder::err("failed to parse number");
   }
   p++;
 }
}


// 把节点内容按十进制转换为平台有符号长整数。
void decode_xml_obj(long& val, XMLObj *obj)
{
  const std::string s = obj->get_data();
  const char *start = s.c_str();
  char *p;

  // 先清空错误号，区分合法边界值与溢出时的饱和值。
  errno = 0;
  val = strtol(start, &p, 10);

  /* Check for various possible errors */

 // 正负两个方向的越界以及带错误的零结果都抛出解码异常。
 if ((errno == ERANGE && (val == LONG_MAX || val == LONG_MIN)) ||
     (errno != 0 && val == 0)) {
   throw RGWXMLDecoder::err("failed to parse number");
 }

 // 空文本或只有空白时没有完成任何数字转换。
 if (p == start) {
   throw RGWXMLDecoder::err("failed to parse number");
 }

 // 跳过所有尾随空白，遇到单位或其他字符立即拒绝。
 while (*p != '\0') {
   if (!isspace(*p)) {
     throw RGWXMLDecoder::err("failed to parse number");
   }
   p++;
 }
}

// 用较宽的有符号整数接收十进制字段。
void decode_xml_obj(long long& val, XMLObj *obj)
{
  const std::string s = obj->get_data();
  const char *start = s.c_str();
  char *p;

  // 记录本次转换的错误号和首个未消费位置。
  errno = 0;
  val = strtoll(start, &p, 10);

  /* Check for various possible errors */

 // 只有伴随范围错误的上下界才表示溢出。
 if ((errno == ERANGE && (val == LLONG_MAX || val == LLONG_MIN)) ||
     (errno != 0 && val == 0)) {
   throw RGWXMLDecoder::err("failed to parse number");
 }

 // 至少要消费一个数字，否则零结果没有意义。
 if (p == start) {
   throw RGWXMLDecoder::err("failed to parse number");
 }

 // 检查到字符串末尾，数字后的非空白字符会使整个字段失败。
 while (*p != '\0') {
   if (!isspace(*p)) {
     throw RGWXMLDecoder::err("failed to parse number");
   }
   p++;
 }
}

// 用无符号 long long 解析较宽的十进制字段。
void decode_xml_obj(unsigned long long& val, XMLObj *obj)
{
  const std::string s = obj->get_data();
  const char *start = s.c_str();
  char *p;

  // 清除旧错误并保留转换终点，供后续完整性检查。
  errno = 0;
  val = strtoull(start, &p, 10);

  /* Check for various possible errors */

 // 溢出返回最大值时还需检查范围错误，避免误拒合法上界。
 if ((errno == ERANGE && val == ULLONG_MAX) ||
     (errno != 0 && val == 0)) {
   throw RGWXMLDecoder::err("failed to parse number");
 }

 // 没有读入任何数字时抛错，不能默认为零。
 if (p == start) {
   throw RGWXMLDecoder::err("failed to parse number");
 }

 // 允许空白收尾，拒绝仍有其他内容的数字前缀。
 while (*p != '\0') {
   if (!isspace(*p)) {
     throw RGWXMLDecoder::err("failed to parse number");
   }
   p++;
 }
}

// 先复用长整数解析，在长整数更宽的平台额外检查目标上下界。
void decode_xml_obj(int& val, XMLObj *obj)
{
  long l;
  // 先写临时量，语法或范围检查失败时不改变目标整数。
  decode_xml_obj(l, obj);
#if LONG_MAX > INT_MAX
  if (l > INT_MAX || l < INT_MIN) {
    throw RGWXMLDecoder::err("integer out of range");
  }
#endif

  // 通过平台所需的范围检查后再缩窄。
  val = (int)l;
}

// 先按无符号长整数解码，必要时在转换前检查普通无符号整数上界。
void decode_xml_obj(unsigned& val, XMLObj *obj)
{
  unsigned long l;
  // 用临时量接收宽值，避免过早截断而漏掉越界。
  decode_xml_obj(l, obj);
#if ULONG_MAX > UINT_MAX
  if (l > UINT_MAX) {
    throw RGWXMLDecoder::err("unsigned integer out of range");
  }
#endif

  // 只有成功通过检查才写入目标。
  val = (unsigned)l;
}

// 布尔字段先尝试文本形式，未命中时再尝试整数形式。
void decode_xml_obj(bool& val, XMLObj *obj)
{
  const std::string s = obj->get_data();
  // 真值匹配忽略大小写，但不会预先去除前后空白。
  if (strncasecmp(s.c_str(), "true", 8) == 0) {
    val = true;
    return;
  }
  // 假值文本匹配后立即返回，避免进入数字解析。
  if (strncasecmp(s.c_str(), "false", 8) == 0) {
    val = false;
    return;
  }
  int i;
  // 其余输入必须通过整数解码，零为假，任意非零整数为真。
  decode_xml_obj(i, obj);
  val = (bool)i;
}

// 把元素文本按 Base64 解回二进制数据。
void decode_xml_obj(bufferlist& val, XMLObj *obj)
{
  const std::string s = obj->get_data();

  bufferlist bl;
  // 按实际字节长度构造解码输入，避免将终止符计入内容。
  bl.append(s.c_str(), s.size());
  try {
    // 由目标缓冲区执行解码，底层缓冲异常转换为字段解码错误。
    val.decode_base64(bl);
  } catch (buffer::error& err) {
   throw RGWXMLDecoder::err("failed to decode base64");
  }
}

// 解析日期文本，保留整秒和秒内的纳秒分量。
void decode_xml_obj(utime_t& val, XMLObj *obj)
{
  const std::string s = obj->get_data();
  uint64_t epoch;
  uint64_t nsec;
  // 日期解析接口以零表示成功，失败时不更新目标时间。
  int r = utime_t::parse_date(s, &epoch, &nsec);
  if (r == 0) {
    // 两个分量分别传入，避免把纳秒误作整秒。
    val = utime_t(epoch, nsec);
  } else {
    throw RGWXMLDecoder::err("failed to decode utime_t");
  }
}

// 将日期文本还原为实时时钟使用的时间点。
void decode_xml_obj(ceph::real_time& val, XMLObj *obj)
{
  const std::string s = obj->get_data();
  uint64_t epoch;
  uint64_t nsec;
  // 与传统时间类型共用日期解析规则和失败判定。
  int r = utime_t::parse_date(s, &epoch, &nsec);
  if (r == 0) {
    using namespace std::chrono;
    // 先为两部分附加各自单位，再相加得到距纪元的时长。
    val = real_time{seconds(epoch) + nanoseconds(nsec)};
  } else {
    throw RGWXMLDecoder::err("failed to decode real_time");
  }
}

// 将字符串交给格式化器输出为具名文本元素。
void encode_xml(const char *name, const string& val, Formatter *f)
{
  f->dump_string(name, val);
}

// 按视图给定范围写字段，允许使用原文中的子串。
void encode_xml(const char *name, const string_view & val, Formatter *f)
{
  f->dump_string(name, val);
}

// 将零结尾字符序列作为文本交给格式化器。
void encode_xml(const char *name, const char *val, Formatter *f)
{
  f->dump_string(name, val);
}

// 布尔字段使用首字母大写的真假文本。
void encode_xml(const char *name, bool val, Formatter *f)
{
  std::string s;
  // 按实际真值选择拼写，保持与数字字段的输出形式分离。
  if (val)
    s = "True";
  else
    s = "False";

  f->dump_string(name, s);
}

// 普通整数通过有符号接口输出，负数保留符号。
void encode_xml(const char *name, int val, Formatter *f)
{
  f->dump_int(name, val);
}

// 长整数直接输出，避免先缩窄到普通整数。
void encode_xml(const char *name, long val, Formatter *f)
{
  f->dump_int(name, val);
}

// 无符号字段不经过有符号整数转换。
void encode_xml(const char *name, unsigned val, Formatter *f)
{
  f->dump_unsigned(name, val);
}

// 以无符号接口保留长整数的高位。
void encode_xml(const char *name, unsigned long val, Formatter *f)
{
  f->dump_unsigned(name, val);
}

// 宽无符号字段可输出超过有符号上界的数值。
void encode_xml(const char *name, unsigned long long val, Formatter *f)
{
  f->dump_unsigned(name, val);
}

// 宽有符号字段沿用整数输出格式。
void encode_xml(const char *name, long long val, Formatter *f)
{
  f->dump_int(name, val);
}

// 直接向字段流写入格林尼治时间形式的日期。
void encode_xml(const char *name, const utime_t& val, Formatter *f)
{
  val.gmtime(f->dump_stream(name));
}

// 把二进制缓冲区转为适合嵌入 XML 的 Base64 文本。
void encode_xml(const char *name, const bufferlist& bl, Formatter *f)
{
  /* need to copy data from bl, as it is const bufferlist */
  // 保留调用者的只读输入，用局部副本调用编码接口。
  bufferlist src = bl;

  bufferlist b64;
  // 编码结果写入独立缓冲区，避免与输入混在一起。
  src.encode_base64(b64);

  // 按编码后的实际长度构造字符串，不依赖末尾是否有零。
  const std::string s(b64.c_str(), b64.length());

  // 复用普通字符串字段的输出路径。
  encode_xml(name, s, f);
}

