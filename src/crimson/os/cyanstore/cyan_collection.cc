#include "cyan_collection.h"

#include "cyan_object.h"

using std::make_pair;

namespace crimson::os
{

// 集合标识由基类保存，挂载时来自分片清单。
Collection::Collection(const coll_t& c)
  : FuturizedCollection{c}
{}

// 成员析构会分别解除两张索引对对象的持有。
Collection::~Collection() = default;

// 新写入和文件解码都从同一种空对象开始。
Collection::ObjectRef Collection::create_object() const
{
  // 返回引用接管新对象，登记键名留给调用方。
  return new crimson::os::Object;
}

// 读路径只查询哈希表，避免缺失对象被隐式创建。
Collection::ObjectRef Collection::get_object(ghobject_t oid)
{
  auto o = object_hash.find(oid);
  // 缺失时由上层决定返回不存在还是创建对象。
  if (o == object_hash.end())
    return ObjectRef();
  return o->second;
}

// 在分片内同步建立两张索引，期间没有异步让出点。
Collection::ObjectRef Collection::get_or_create_object(ghobject_t oid)
{
  // 用插入结果区分新键和已有对象，命中时保留原引用。
  auto result = object_hash.emplace(oid, ObjectRef{});
  // 仅新键需要分配对象，两处赋值共享同一实例。
  if (result.second)
    object_map[oid] = result.first->second = create_object();
  // 后续写入通过返回的引用直接更新索引中的对象。
  return result.first->second;
}

// 挂载时按逻辑字节重建分片用量。
uint64_t Collection::used_bytes() const
{
  uint64_t result = 0;
  // 只遍历有序表，避免把哈希表中的同一批对象重复计入。
  for (auto& obj : object_map) {
    result += obj.second->get_size();
  }
  return result;
}

// 卸载时为一个集合写入版本一的记录，集合标识另存于清单。
void Collection::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  // 先写集合级属性和布局标志，解码端按同一顺序消费。
  encode(xattr, bl);
  encode(use_page_set, bl);
  // 对象数量以三十二位无符号数保存，限定后续记录数。
  uint32_t s = object_map.size();
  encode(s, bl);
  // 按有序表逐项写标识和对象内容，无需另存哈希表。
  for (auto& [oid, obj] : object_map) {
    encode(oid, bl);
    // 对象自行编码数据、属性和有序键值。
    obj->encode(bl);
  }
  // 回填本层记录长度，封闭集合的编码范围。
  ENCODE_FINISH(bl);
}

// 挂载为每个标识新建集合后调用此处，已有索引不会先清空。
void Collection::decode(bufferlist::const_iterator& p)
{
  // 先校验版本并确定集合记录边界。
  DECODE_START(1, p);
  // 恢复集合头，布局标志不参与下方对象构造。
  decode(xattr, p);
  decode(use_page_set, p);
  uint32_t s;
  // 读出对象数，不能用缓冲区剩余字节推断条数。
  decode(s, p);
  // 每轮先取对象标识，再从同一游标读取对应内容。
  while (s--) {
    ghobject_t k;
    decode(k, p);
    // 先在索引外构造对象，解码成功后才对两种查询可见。
    auto o = create_object();
    o->decode(p);
    // 让范围遍历与按键查找共享刚恢复的对象。
    object_map.insert(make_pair(k, o));
    object_hash.insert(make_pair(k, o));
  }
  // 按记录边界结束解码，游标越界会触发解码错误。
  DECODE_FINISH(p);
}

}
