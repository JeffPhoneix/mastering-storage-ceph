// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <list>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>
#include <iosfwd>
#include "include/buffer_fwd.h"
#include <include/types.h>
#include <common/Formatter.h>
#include "common/ceph_time.h"

class XMLObj;
class RGWXMLParser;

// 在父节点的子元素索引中保存一个半开遍历区间，节点由解析器持有。
class XMLObjIter {
public:
  // 当前位置可沿名称索引向后移动。
  typedef std::map<std::string, XMLObj *>::iterator map_iter_t;
  // 设置范围时使用相同的迭代器类型，传入的边界本身不会被推进。
  typedef std::map<std::string, XMLObj *>::iterator const_map_iter_t;

  // 默认构造后由查找接口填入有效范围。
  XMLObjIter();
  // 销毁游标不影响节点树。
  virtual ~XMLObjIter();
  // 同时指定首项和不可访问的尾后位置。
  void set(const XMLObjIter::const_map_iter_t &_cur, const XMLObjIter::const_map_iter_t &_end);
  // 取出当前节点并前进，到达尾后时返回空指针。
  XMLObj *get_next();
  // 只查看下一项的名称，不消耗该项。
  bool get_name(std::string& name) const;

private:
  // 指向下一次尚未取出的节点。
  map_iter_t cur;
  // 同名查询的结束位置可以早于全部子节点的末尾。
  map_iter_t end;
};

/**
 * Represents a block of XML.
 * Give the class an XML blob, and it will parse the blob into
 * an attr_name->value map.
 * It shouldn't be the start point for any parsing. Look at RGWXMLParser for that.
 */
// 一个元素保存自己的文本、属性和直接子节点索引。
class XMLObj
{
private:
  // 闭合标签时沿此指针返回上层，文档元素的父指针为空。
  XMLObj *parent;
  // 记录开始标签名称，供解码时辨认节点类型。
  std::string obj_type;

protected:
  // 累积本元素收到的字符片段，子节点的字符另存。
  std::string data;
  // 同名子元素允许重复，索引只借用节点地址。
  std::multimap<std::string, XMLObj *> children;
  // 属性名映射到复制出的属性值，与子元素分开查询。
  std::map<std::string, std::string> attr_map;

  // invoked at the beginning of the XML tag, and populate any attributes
  // 进入元素时建立父链并复制成对的属性。
  bool xml_start(XMLObj *parent, const char *el, const char **attr);
  // callback invoked at the end of the XML tag
  // if objects are created while parsing, this should be overwritten in the drived class
  // 派生节点可在内容齐备时校验，返回假会标记本次解析失败。
  virtual bool xml_end(const char *el);
  // callback invoked for storing the data of the XML tag
  // if data manipulation is needed this could be overwritten in the drived class
  // 按回调给出的字节数接收文本，同一元素可能分多次到达。
  virtual void xml_handle_data(const char *s, int len);
  // get the parent object
  // 返回借用的上层节点，供解析游标回退。
  XMLObj *get_parent();
  // add a child XML object
  // 登记子节点名称和地址，保留同名兄弟。
  void add_child(const std::string& el, XMLObj *obj);

public:
  // 尚未接入树时没有父节点。
  XMLObj() : parent(nullptr) {}
  // 允许解析器通过基类指针销毁派生元素。
  virtual ~XMLObj();

  // get the data (as string)
  // 借用累计文本，引用不可超过节点寿命。
  const std::string& get_data() const;
  // get the type of the object (as string)
  // 返回元素名，属性名和文本不参与该值。
  const std::string& get_obj_type() const;
  // 按名称取属性，未找到时返回假且不改输出。
  bool get_attr(const std::string& name, std::string& attr) const;
  // return a list of sub-tags matching the name
  // 只遍历直接子节点中名称匹配的范围。
  XMLObjIter find(const std::string& name);
  // return the first sub-tag
  // 无参形式按名称索引遍历全部直接子节点。
  XMLObjIter find_first();
  // return the first sub-tags matching the name
  // 具名形式只返回一个匹配节点，缺失时为空。
  XMLObj *find_first(const std::string& name);

  friend std::ostream& operator<<(std::ostream &out, const XMLObj &obj);
  // 解析器回调需要直接维护节点关系并调用受保护的钩子。
  friend RGWXMLParser;
};

struct XML_ParserStruct;

// an XML parser is an XML object without a parent (root of the tree)
// the parser could be used in 2 ways:
//
// (1) lazy object creation/intrusive API: usually used within the RGWXMLDecode namespace (as RGWXMLDecode::XMLParser)
// the parser will parse the input and store info, but will not generate the target object. The object can be allocated outside
// of the parser (stack or heap), and require to implement the decode_xml() API for the values to be populated.
// note that the decode_xml() calls may throw exceptions if parsing fails
//
// (2) object creation while parsing: a new class needs to be derived from RGWXMLParser and implement alloc_obj()
// API that should create a set of classes derived from XMLObj implementing xml_end() to create the actual target objects
//
// There could be a mix-and-match of the 2 types, control over that is in the alloc_obj() call
// deciding for which tags objects are allocate during parsing and for which tags object allocation is external

// 把底层解析事件组织成节点树，同时管理原文缓冲区和节点生命期。
class RGWXMLParser : public XMLObj
{
private:
  // 保存跨分块使用的解析状态，由析构函数释放。
  XML_ParserStruct *p;
  // 按输入顺序保存原文字节，扩容后旧地址可能失效。
  char *buf;
  // 已复制的字节总数，也是下一块的写入位置。
  int buf_len;
  // 指向正在接收文本和子元素的节点，进入文档元素前为空。
  XMLObj *cur_obj;
  // 按开始标签出现次序收集节点指针，不负责释放。
  std::vector<XMLObj *> objs;
  // 收集工厂返回的堆对象，在解析器销毁时逐个删除。
  std::list<XMLObj *> allocated_objs;
  // 普通节点直接存入链表，追加兄弟时已有地址保持有效。
  std::list<XMLObj> unallocated_objs;
  // 当前一次解析调用共享的结果，语法错误或回调失败都能置假。
  bool success;
  // 记录是否已安装回调，解析入口断言此标记。
  bool init_called;

  // calls xml_start() on each parsed object
  // passed as static callback to actual parser, passes itself as user_data
  // 借用户数据找回本次请求的解析器并进入新元素。
  static void call_xml_start(void* user_data, const char *el, const char **attr);
  // calls xml_end() on each parsed object
  // passed as static callback to actual parser, passes itself as user_data
  // 关闭当前节点并在成功后恢复父节点。
  static void call_xml_end(void* user_data, const char *el);
  // calls xml_handle_data() on each parsed object
  // passed as static callback to actual parser, passes itself as user_data
  // 将当前文本片段转给正在解析的节点。
  static void call_xml_handle_data(void* user_data, const char *s, int len);

protected:
  // if objects are created while parsing, this should be implemented in the derived class
  // and be a factory for creating the classes derived from XMLObj
  // note that not all sub-tags has to be constructed here, any such tag which is not
  // constructed will be lazily created when decode_xml() is invoked on it
  //
  // note that in case of different tags sharing the same name at different levels
  // this method should not be used
  // 默认返回空指针，由解析器建立普通节点供稍后解码。
  virtual XMLObj *alloc_obj(const char *el) {
    return nullptr;
  }

public:
  // 创建底层句柄，实际可用性由初始化结果报告。
  RGWXMLParser();
  // 统一释放原文及工厂节点，外部借用的树指针随之失效。
  virtual ~RGWXMLParser() override;

  // initialize the parser, must be called before parsing
  // 注册元素和数据回调，句柄创建失败时返回假。
  bool init();
  // parse the XML buffer (can be invoked multiple times for incremental parsing)
  // receives the buffer to parse, its length, and boolean indication (0,1)
  // whether this is the final chunk of the buffer
  // 每次只传新字节，最后一块置结束标记，任一块失败都应停止使用该文档。
  bool parse(const char *buf, int len, int done);
  // get the XML blob being parsed
  // 返回累计原文的借用指针，缓冲区没有额外补终止符。
  const char *get_xml() const { return buf; }
};

namespace RGWXMLDecoder {
  // 字段缺失或类型转换失败时携带可向上补充的错误路径。
  struct err : std::runtime_error {
    using runtime_error::runtime_error;
  };

  // 复用通用节点树，解析完成后再填充协议对象。
  typedef RGWXMLParser XMLParser;

  // 只读首个同名子项，可选项缺失时重置输出并返回假。
  template<class T>
  bool decode_xml(const char *name, T& val, XMLObj* obj, bool mandatory = false);

  // 将全部同名子项依次解码到新清空的向量。
  template<class T>
  bool decode_xml(const char *name, std::vector<T>& v, XMLObj* obj, bool mandatory = false);

  // 选中首个容器节点后将容器和回调交给对应解码重载。
  template<class C>
  bool decode_xml(const char *name, C& container, void (*cb)(C&, XMLObj *obj), XMLObj *obj, bool mandatory = false);

  // 缺失时采用指定默认值，转换抛出解码异常时恢复默认值并继续抛出。
  template<class T>
  void decode_xml(const char *name, T& val, T& default_val, XMLObj* obj);
}

static inline std::ostream& operator<<(std::ostream &out, RGWXMLDecoder::err& err)
{
  return out << err.what();
}

// 复合类型负责从当前节点提取自身的子字段。
template<class T>
void decode_xml_obj(T& val, XMLObj *obj)
{
  val.decode_xml(obj);
}

// 字符串原样复制节点文本，保留前后空白。
static inline void decode_xml_obj(std::string& val, XMLObj *obj)
{
  val = obj->get_data();
}

// 按十进制读取无符号 long long，检查转换范围及尾部。
void decode_xml_obj(unsigned long long& val, XMLObj *obj);
// 按有符号 long long 的范围校验两个方向的溢出。
void decode_xml_obj(long long& val, XMLObj *obj);
// 无符号长整数沿用系统转换函数对符号的解释。
void decode_xml_obj(unsigned long& val, XMLObj *obj);
// 有符号长整数允许数字后存在空白。
void decode_xml_obj(long& val, XMLObj *obj);
// 先读取无符号长整数，在需要缩窄的平台检查上界。
void decode_xml_obj(unsigned& val, XMLObj *obj);
// 从长整数缩窄到普通整数前检查范围。
void decode_xml_obj(int& val, XMLObj *obj);
// 接受忽略大小写的布尔文本，也可从整数零与非零转换。
void decode_xml_obj(bool& val, XMLObj *obj);
// 将元素中的编码文本还原为二进制缓冲区。
void decode_xml_obj(ceph::bufferlist& val, XMLObj *obj);
class utime_t;
// 日期文本解出纪元秒和秒内纳秒。
void decode_xml_obj(utime_t& val, XMLObj *obj);
// 将相同的日期分量组合为实时时钟时间点。
void decode_xml_obj(ceph::real_time& val, XMLObj *obj);

// 节点存在时先构造可选值，再按内部类型解码。
template<class T>
void decode_xml_obj(std::optional<T>& val, XMLObj *obj)
{
  // 后续若抛错，此处已创建的值不会自动退回空状态。
  val.emplace();
  decode_xml_obj(*val, obj);
}

// 按指定子元素名重建链表，只保留成功解出的元素。
template<class T>
void do_decode_xml_obj(std::list<T>& l, const std::string& name, XMLObj *obj)
{
  // 先移除旧内容，缺少匹配节点时结果即为空表。
  l.clear();

  // 把遍历限制在当前节点的同名子项。
  XMLObjIter iter = obj->find(name);
  XMLObj *o;

  // 每次取一个兄弟节点，直到同名范围耗尽。
  while ((o = iter.get_next())) {
    T val;
    // 临时值解码成功才追加，后续异常不会回滚已追加的前缀。
    decode_xml_obj(val, o);
    l.push_back(val);
  }
}

// 单值读取区分缺失、格式错误和成功三种结果。
template<class T>
bool RGWXMLDecoder::decode_xml(const char *name, T& val, XMLObj *obj, bool mandatory)
{
  // 只消耗同名范围中的第一项，不检查是否重复。
  XMLObjIter iter = obj->find(name);
  XMLObj *o = iter.get_next();
  // 只有节点缺失才使用必填标志，空元素仍会进入类型转换。
  if (!o) {
    // 必填字段缺失抛出带字段名的异常。
    if (mandatory) {
      std::string s = "missing mandatory field " + std::string(name);
      throw err(s);
    }
    // 可选项缺失时覆盖旧值，用假返回值告知调用者。
    val = T();
    return false;
  }

  try {
    // 选择目标类型的解码重载，复合对象可继续递归。
    decode_xml_obj(val, o);
  } catch (const err& e) {
    // 在字段解码异常前补上当前名称，逐层形成错误路径。
    std::string s = std::string(name) + ": ";
    s.append(e.what());
    throw err(s);
  }

  return true;
}

// 向量读取按同名元素逐个构造，不复用上次结果。
template<class T>
bool RGWXMLDecoder::decode_xml(const char *name, std::vector<T>& v, XMLObj *obj, bool mandatory)
{
  // 预取首项以判断是否满足至少出现一次的要求。
  XMLObjIter iter = obj->find(name);
  XMLObj *o = iter.get_next();

  // 即使随后发现必填项缺失，原向量也已清空。
  v.clear();

  // 没有首项时按必填标记决定抛错还是返回假。
  if (!o) {
    if (mandatory) {
      std::string s = "missing mandatory field " + std::string(name);
      throw err(s);
    }
    return false;
  }

  // 从预取项开始依次处理，迭代器到界后结束。
  do {
    T val;
    try {
      // 每个元素独立解码，避免失败值进入向量。
      decode_xml_obj(val, o);
    } catch (const err& e) {
      // 错误补上集合字段名，已追加的元素仍留在输出中。
      std::string s = std::string(name) + ": ";
      s.append(e.what());
      throw err(s);
    }
    // 仅在当前项完整解出后扩展结果。
    v.push_back(val);
  } while ((o = iter.get_next()));
  return true;
}

// 容器回调形式把容器内部结构交给专门的解码重载。
template<class C>
bool RGWXMLDecoder::decode_xml(const char *name, C& container, void (*cb)(C&, XMLObj *), XMLObj *obj, bool mandatory)
{
  // 先丢弃旧容器内容，再判断外层节点是否存在。
  container.clear();

  // 仅取首个同名外层节点，无需在此遍历其内部条目。
  XMLObjIter iter = obj->find(name);
  XMLObj *o = iter.get_next();
  // 缺失时必填容器抛错，可选容器保持为空并返回假。
  if (!o) {
    if (mandatory) {
      std::string s = "missing mandatory field " + std::string(name);
      throw err(s);
    }
    return false;
  }

  try {
    // 传递回调及当前节点，由匹配的重载决定如何填充容器。
    decode_xml_obj(container, cb, o);
  } catch (const err& e) {
    // 保留下层原因并补上容器字段名。
    std::string s = std::string(name) + ": ";
    s.append(e.what());
    throw err(s);
  }

  return true;
}

// 显式默认值重载允许缺失，但仍向上传递格式错误。
template<class T>
void RGWXMLDecoder::decode_xml(const char *name, T& val, T& default_val, XMLObj *obj)
{
  // 按单值语义只取首项。
  XMLObjIter iter = obj->find(name);
  XMLObj *o = iter.get_next();
  // 没有匹配节点时直接采用调用者指定的缺省值。
  if (!o) {
    val = default_val;
    return;
  }

  try {
    // 存在的节点必须按目标类型实际解析。
    decode_xml_obj(val, o);
  } catch (const err& e) {
    // 转换失败后恢复默认值，再带上字段名重新抛出。
    val = default_val;
    std::string s = std::string(name) + ": ";
    s.append(e.what());
    throw err(s);
  }
}

// 为复合值建立具名外层元素，由对象输出内部字段。
template<class T>
static void encode_xml(const char *name, const T& val, ceph::Formatter *f)
{
  f->open_object_section(name);
  // 内部字段写完后关闭当前层，恢复父级输出位置。
  val.dump_xml(f);
  f->close_section();
}

// 需要 XML 命名空间时只在外层创建带命名空间的元素。
template<class T>
static void encode_xml(const char *name, const char *ns, const T& val, ceph::Formatter *f)
{
  f->open_object_section_in_ns(name, ns);
  // 对象继续使用同一格式化器写入内容。
  val.dump_xml(f);
  f->close_section();
}

// 按字符串实际长度输出文本字段。
void encode_xml(const char *name, const std::string& val, ceph::Formatter *f);
// 允许直接输出有明确边界的子串。
void encode_xml(const char *name, const std::string_view& val, ceph::Formatter *f);
// 字符指针按零结尾文本处理。
void encode_xml(const char *name, const char *val, ceph::Formatter *f);
// 布尔值输出为首字母大写的文本。
void encode_xml(const char *name, bool val, ceph::Formatter *f);
// 普通有符号整数保留负号。
void encode_xml(const char *name, int val, ceph::Formatter *f);
// 无符号整数走非负数输出接口。
void encode_xml(const char *name, unsigned val, ceph::Formatter *f);
// 长整数按有符号值写入。
void encode_xml(const char *name, long val, ceph::Formatter *f);
// 无符号长整数保留其完整取值范围。
void encode_xml(const char *name, unsigned long val, ceph::Formatter *f);
// 较宽的有符号值无需先缩窄到普通整数。
void encode_xml(const char *name, long long val, ceph::Formatter *f);
// 时间字段按格林尼治时间写入元素流。
void encode_xml(const char *name, const utime_t& val, ceph::Formatter *f);
// 二进制内容先转为可放入 XML 的编码文本。
void encode_xml(const char *name, const ceph::bufferlist& bl, ceph::Formatter *f);
// 宽无符号数直接交给无符号输出接口。
void encode_xml(const char *name, long long unsigned val, ceph::Formatter *f);

// 链表外层和每个条目可以分别指定标签名。
template<class T>
static void do_encode_xml(const char *name, const std::list<T>& l, const char *entry_name, ceph::Formatter *f)
{
  // 先打开集合，即使空表也保留外层结构。
  f->open_array_section(name);
  // 按链表顺序逐项调用对应类型的编码重载。
  for (typename std::list<T>::const_iterator iter = l.begin(); iter != l.end(); ++iter) {
    encode_xml(entry_name, *iter, f);
  }
  f->close_section();
}

// 向量直接生成重复的同名元素，不增加集合外壳。
template<class T>
static void encode_xml(const char *name, const std::vector<T>& l, ceph::Formatter *f)
{
  // 按向量顺序输出，空向量不产生元素。
  for (typename std::vector<T>::const_iterator iter = l.begin(); iter != l.end(); ++iter) {
    encode_xml(name, *iter, f);
  }
}

// 可选值只在有内容时生成字段。
template<class T>
static void encode_xml(const char *name, const std::optional<T>& o, ceph::Formatter *f)
{
  // 缺失值直接省略，避免与显式空元素混淆。
  if (!o) {
    return;
  }

  // 解引用后沿用内部类型的输出规则。
  encode_xml(name, *o, f);
}
