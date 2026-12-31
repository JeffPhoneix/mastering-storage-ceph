// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_datalog_notify.h"
#include "rgw_datalog.h"

// custom encoding for v1 notify API
// 用专门的参数类型选择旧版单项编码，避免改变新版协议。
struct EntryEncoderV1 {
  // 引用集合中的原条目，省去复制桶分片键。
  const rgw_data_notify_entry& entry;
};
// 把一组通知交给字符串数组编码器。
struct SetEncoderV1 {
  // 借用当前日志分片的集合，遍历期间保留原有代号排序。
  const bc::flat_set<rgw_data_notify_entry>& entries;
};

// encode rgw_data_notify_entry as string
// 旧端只识别桶分片键，无法从该字符串恢复桶日志代号。
void encode_json(const char *name, const EntryEncoderV1& e, Formatter *f)
{
  f->dump_string(name, e.entry.key); // encode the key only
}
// encode set<rgw_data_notify_entry> as set<string>
// 逐项降级时保留遍历次数，同键不同代可以输出相同字符串。
void encode_json(const char *name, const SetEncoderV1& e, Formatter *f)
{
  f->open_array_section(name);
  // 遍历按键和代号去重后的通知。
  for (auto& entry : e.entries) {
    // 通过包装类型绕开同时输出键和代号的默认编码。
    encode_json("obj", EntryEncoderV1{entry}, f);
  }
  f->close_section();
}
// encode map<int, set<rgw_data_notify_entry>> as map<int, set<string>>
// 把分片表写成旧接口约定的键值对数组。
void encode_json(const char *name, const rgw_data_notify_v1_encoder& e, Formatter *f)
{
  f->open_array_section(name);
  // 每个数组元素携带一个数据日志分片及其全部桶分片键。
  for (auto& [key, val] : e.shards) {
    f->open_object_section("entry");
    // 外层键是整数分片号，内层数组元素才是桶分片字符串。
    encode_json("key", key, f);
    // 仅对值集合应用旧版转换。
    encode_json("val", SetEncoderV1{val}, f);
    f->close_section();
  }
  f->close_section();
}

// 将单个字符串的解码结果写回新版通知。
struct EntryDecoderV1 {
  // 引用本轮临时条目，解码成功后才移入集合。
  rgw_data_notify_entry& entry;
};
// 为一个数据日志分片收集旧版通知。
struct SetDecoderV1 {
  // 引用当前分片独立的结果集，防止跨分片合并。
  bc::flat_set<rgw_data_notify_entry>& entries;
};

// decode string into rgw_data_notify_entry
// 按旧协议读取字符串并显式补齐缺失的代号。
void decode_json_obj(EntryDecoderV1& d, JSONObj *obj)
{
  // 整个数组元素就是键，无需查找对象字段。
  decode_json_obj(d.entry.key, obj);
  // 旧端无法区分重分片前后的代，接收端统一按第零代处理。
  d.entry.gen = 0;
}
// decode set<string> into set<rgw_data_notify_entry>
// 在一个分片内合并降级后无法区分的通知。
void decode_json_obj(SetDecoderV1& d, JSONObj *obj)
{
  // 每轮创建独立条目，避免沿用上一项的键。
  for (JSONObjIter o = obj->find_first(); !o.end(); ++o) {
    rgw_data_notify_entry val;
    auto decoder = EntryDecoderV1{val};
    // 先完成字符串解析，异常交给上层请求处理。
    decode_json_obj(decoder, *o);
    // 相同键现在都属于第零代，集合只保留一份。
    d.entries.insert(std::move(val));
  }
}
// decode map<int, set<string>> into map<int, set<rgw_data_notify_entry>>
// 恢复可直接交给多站同步唤醒接口的分片表。
void decode_json_obj(rgw_data_notify_v1_decoder& d, JSONObj *obj)
{
  // 逐个解析外层键值对，不预先清空调用方的表。
  for (JSONObjIter o = obj->find_first(); !o.end(); ++o) {
    int shard_id = 0;
    // 用外层编号定位待唤醒的数据日志分片。
    JSONDecoder::decode_json("key", shard_id, *o);
    bc::flat_set<rgw_data_notify_entry> val;
    // 让值数组先写入局部集合。
    SetDecoderV1 decoder{val};
    // 本分片解码失败时尚未替换表项，前面写入的分片仍在表中。
    JSONDecoder::decode_json("val", decoder, *o);
    // 重复出现同一分片号时以后一次的整组结果为准。
    d.shards[shard_id] = std::move(val);
  }
}
