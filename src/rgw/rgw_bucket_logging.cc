// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <time.h>
#include <random>
#include <thread>
#include <boost/asio/steady_timer.hpp>
#include <fmt/chrono.h>
#include "common/ceph_time.h"
#include "rgw_bucket_logging.h"
#include "rgw_bucket_logging_types.h"
#include "rgw_xml.h"
#include "rgw_sal.h"
#include "rgw_op.h"
#include "rgw_auth_s3.h"
#include <boost/lexical_cast.hpp>

#define dout_subsys ceph_subsys_rgw

namespace rgw::bucketlogging {

// 从桶日志状态中解析启用规则，关闭请求也属于有效配置。
bool configuration::decode_xml(XMLObj* obj) {
  const auto throw_if_missing = true;
  // 先清除开关，空状态节点会让上层走停用清理路径。
  enabled = false;
  // 只读取首个 LoggingEnabled 子节点。
  XMLObjIter iter = obj->find("LoggingEnabled");
  XMLObj* const o = iter.get_next();
  // 仅启用时才要求提供投递目标。
  if (o) {
    enabled = true;
    // 缺少目标桶会抛解码异常，前缀则允许省略。
    RGWXMLDecoder::decode_xml("TargetBucket", target_bucket, o, throw_if_missing);
    RGWXMLDecoder::decode_xml("TargetPrefix", target_prefix, o);
    // TODO: decode grant
    // 缺省周期采用调用方预置的秒数。
    RGWXMLDecoder::decode_xml("ObjectRollTime", obj_roll_time, default_obj_roll_time, o);
    std::string default_type{"Standard"};
    std::string type;
    // 省略日志类型时按标准访问记录解析。
    RGWXMLDecoder::decode_xml("LoggingType", type, default_type, o);
    // 标准模式不读取键过滤条件。
    if (type == "Standard") {
      logging_type = LoggingType::Standard;
    // Journal 可限制哪些对象变更需要投递。
    } else if (type == "Journal") {
      logging_type = LoggingType::Journal;
      // 仅在过滤节点存在时解出内部的对象键规则。
      if (iter = o->find("Filter"); XMLObj* const filter_o = iter.get_next()) {
        RGWXMLDecoder::decode_xml("S3Key", key_filter, filter_o);
      }
    } else {
      // we don't allow for type "Any" in the configuration
      // Any 只用于调用时通配，不能作为持久化格式。
      throw RGWXMLDecoder::err("invalid bucket logging record type: '" + type + "'");
    }
    // 读取批量条数选项，后面的写记录逻辑没有按此值攒批。
    RGWXMLDecoder::decode_xml("RecordsBatchSize", records_batch_size, o);
    // 整段键格式缺省时保留配置初始值。
    if (iter = o->find("TargetObjectKeyFormat"); XMLObj* const oo = iter.get_next()) {
      // 两个格式标签同时出现时先采用分区格式。
      if (iter = oo->find("PartitionedPrefix"); XMLObj* const ooo = iter.get_next()) {
        obj_key_format = KeyFormat::Partitioned;
        default_type = "DeliveryTime";
        // 分区未指定日期来源时默认选投递时间。
        RGWXMLDecoder::decode_xml("PartitionDateSource", type, default_type, ooo);
        if (type == "DeliveryTime") {
          date_source = PartitionDateSource::DeliveryTime;
        // 事件时间选项可往返序列化，命名逻辑仍使用当前时间。
        } else if (type == "EventTime") {
          date_source = PartitionDateSource::EventTime;
        } else {
          // 拒绝未知日期来源，避免把拼写错误当成默认值。
          throw RGWXMLDecoder::err("invalid bucket logging partition date source: '" + type + "'");
        }
      // 简单格式由标签本身标识，无需解析日期来源。
      } else if (iter = oo->find("SimplePrefix"); iter.get_next()) {
          obj_key_format = KeyFormat::Simple;
      } else {
        // 显式提供格式容器却没有受支持的子标签时拒绝请求。
        throw RGWXMLDecoder::err("TargetObjectKeyFormat must contain a format tag");
      }
    }
  }

  // 解析成功与是否启用分开返回，调用方还须检查 enabled。
  return true;
}

// 为读取桶日志配置的响应填充状态节点内部的 XML。
void configuration::dump_xml(Formatter *f) const {
  // 关闭时让调用方保留空的 BucketLoggingStatus 根节点。
  if (!enabled) {
    return;
  }
  // 启用时先回显目标位置及实际使用的轮转秒数。
  f->open_object_section("LoggingEnabled");
  ::encode_xml("TargetBucket", target_bucket, f);
  ::encode_xml("TargetPrefix", target_prefix, f);
  ::encode_xml("ObjectRollTime", obj_roll_time, f);
  // 日志类型控制是否附带对象键过滤规则。
  switch (logging_type) {
    case LoggingType::Standard:
      ::encode_xml("LoggingType", "Standard", f);
      break;
    case LoggingType::Journal:
      ::encode_xml("LoggingType", "Journal", f);
      // 仅为有效规则生成 Filter 和内层 S3Key。
      if (key_filter.has_content()) {
        f->open_object_section("Filter");
        ::encode_xml("S3Key", key_filter, f);
        f->close_section(); // Filter
      }
      break;
    // 内部通配值没有可供配置的名称，这里只输出空值。
    case LoggingType::Any:
      ::encode_xml("LoggingType", "", f);
      break;
  }
  // 批量条数独立于目标键的命名规则。
  ::encode_xml("RecordsBatchSize", records_batch_size, f);
  f->open_object_section("TargetObjectKeyFormat");
  switch (obj_key_format) {
    // 分区格式需要额外输出配置中保存的日期来源。
    case KeyFormat::Partitioned:
      f->open_object_section("PartitionedPrefix");
      switch (date_source) {
        case PartitionDateSource::DeliveryTime:
          ::encode_xml("PartitionDateSource", "DeliveryTime", f);
          break;
        case PartitionDateSource::EventTime:
          ::encode_xml("PartitionDateSource", "EventTime", f);
          break;
      }
      f->close_section(); // PartitionedPrefix
      break;
    // 简单格式用空元素表示，解码端依靠它区分缺失标签。
    case KeyFormat::Simple:
      f->open_object_section("SimplePrefix"); // empty section
      f->close_section();
      break;
  }
  f->close_section(); // TargetObjectKeyFormat
  f->close_section(); // LoggingEnabled
}

// 按 JSON 字段名展开配置，各层对象随局部变量离开作用域而关闭。
void configuration::dump(Formatter *f) const {
  Formatter::ObjectSection s(*f, "bucketLoggingStatus");
  // 关闭状态只保留最外层对象，避免访问尚未解析的周期。
  if (!enabled) {
    return;
  }
  {
    // 将投递位置和轮转周期放在启用对象内。
    Formatter::ObjectSection s(*f, "loggingEnabled");
    encode_json("targetBucket", target_bucket, f);
    encode_json("targetPrefix", target_prefix, f);
    encode_json("objectRollTime", obj_roll_time, f);
    // 通过配置类型选择标准字段或带过滤条件的 Journal 字段。
    switch (logging_type) {
      case LoggingType::Standard:
        encode_json("loggingType", "Standard", f);
        break;
      case LoggingType::Journal:
        encode_json("loggingType", "Journal", f);
        // 过滤器沿用 Filter 和 S3Key 的大小写及嵌套结构。
        if (key_filter.has_content()) {
          Formatter::ObjectSection s(*f, "Filter");
          encode_json("S3Key", key_filter, f);
        }
        break;
      // 通配值只用于匹配，序列化时不把它写成第三种日志类型。
      case LoggingType::Any:
        encode_json("loggingType", "", f);
        break;
    }
    encode_json("recordsBatchSize", records_batch_size, f);
    {
      // 在独立子对象中表示两种互斥的键格式。
      Formatter::ObjectSection s(*f, "targetObjectKeyFormat");
      switch (obj_key_format) {
        case KeyFormat::Partitioned:
        {
          Formatter::ObjectSection s(*f, "partitionedPrefix");
          // 按枚举回显日期来源，不在序列化时计算分区时间。
          switch (date_source) {
            case PartitionDateSource::DeliveryTime:
              encode_json("partitionDateSource", "DeliveryTime", f);
              break;
            case PartitionDateSource::EventTime:
              encode_json("partitionDateSource", "EventTime", f);
              break;
          }
        }
        break;
        case KeyFormat::Simple:
        {
          // 空对象本身即表示使用简单前缀。
          Formatter::ObjectSection s(*f, "simplePrefix");
        }
        break;
      }
    }
  }
}

// 将完整配置转换成可直接传给调用方的 JSON 文本。
std::string configuration::to_json_str() const {
  JSONFormatter f;
  // 复用同一套字段选择规则，待所有对象段关闭后再取文本。
  dump(&f);
  std::stringstream ss;
  // 刷入字符串流后才能取得格式化结果。
  f.flush(ss);
  return ss.str();
}

// create a random string of N characters
// 为日志对象名生成指定长度的随机部分，降低并发取名重合的概率。
template<size_t N>
std::string random_string() {
  // 可选字符为数字及大写 A 到 Y，下标上界包含最后一个字符。
  static const std::string possible_characters{"0123456789ABCDEFGHIJKLMNOPQRSTUVWXY"};
  static const auto max_possible_value = possible_characters.length() - 1;
  // 每次生成时用随机设备的结果初始化伪随机引擎。
  std::random_device rd;
  std::mt19937 engine(rd());
  // 在闭区间内均匀选择字符下标。
  std::uniform_int_distribution<> dist(0, max_possible_value);
  std::string str(N, '\0');
  // 逐个填满预分配的 N 个字符，不依赖字符串终止符。
  std::generate_n(str.begin(), N, [&](){return possible_characters[dist(engine)];});
  return str;
}

// create a string that start with an incremenatl counter
// of INC charecters and ends with a random string of RND characters
// fallback to a random string of INC+RND characters
// 在随机尾串前保留定宽十进制计数，区分同秒内连续轮转的日志。
template<size_t INC, size_t RND>
std::string incremental_string(const DoutPrefixProvider *dpp, std::optional<std::string> old_name) {
  // 按计数位宽在左边补零，后面直接拼接随机部分。
  static const auto format = fmt::format("{{:0>{}}}{{}}", INC);
  uint32_t counter = 0;
  // 首次命名从零开始，没有可继承的旧计数。
  if (!old_name) {
    const auto random_part = random_string<RND>();
    return fmt::vformat(format, fmt::make_format_args(counter, random_part));
  }
  // 从末尾反推计数位置，调用者传入的旧名须至少容纳整个后缀。
  const auto str_counter = old_name->substr(old_name->length() - (INC+RND), INC);
  try {
    // 仅解析计数段，随机部分每次重新生成。
    counter = boost::lexical_cast<uint32_t>(str_counter);
    // we are not concerned about overflow here, as the counter is only used to
    // distinguish between different logging objects created in the same second
    // 在旧计数上加一，跨秒轮转也不会主动归零。
    ++counter;
    const auto random_part = random_string<RND>();
    return fmt::vformat(format, fmt::make_format_args(counter, random_part));
  // 计数文本无法转成无符号整数时放弃延续序号。
  } catch (const boost::bad_lexical_cast& e) {
    ldpp_dout(dpp, 5) << "WARNING: failed to convert string '" << str_counter <<
      "' to counter. " << e.what() << ". will create random temporary logging file name" << dendl;
    // 全随机回退仍保留后缀总宽度，使时间戳定位不变。
    return random_string<INC+RND>();
  }
}

// 取名和反向解析时间戳共用十六字符的尾部长度。
constexpr size_t UniqueStringLength = 16;
// we need 10 characters for the counter (uint32_t)
// 十位十进制数可容纳完整的无符号三十二位计数。
constexpr size_t CounterStringLength = 10;
// 常规命名剩余六位用于随机字符。
constexpr size_t RandomStringLength = UniqueStringLength - CounterStringLength;

// 从当前日志名还原轮转计时起点，无须读取临时对象的修改时间。
ceph::coarse_real_time time_from_name(const std::string& obj_name, const DoutPrefixProvider *dpp) {
  static const auto time_format_length = std::string{"YYYY-MM-DD-hh-mm-ss"}.length();
  const auto obj_name_length = obj_name.length();
  ceph::coarse_real_time extracted_time;
  // 先验证尾段容得下时间戳、连字符和后缀，避免长度相减下溢。
  if (obj_name_length < time_format_length + UniqueStringLength + 1) {
    ldpp_dout(dpp, 1) << "ERROR: logging object name too short: " << obj_name << dendl;
    // 短名返回默认时间点，调用方仍会用它计算到期时间。
    return extracted_time;
  }
  // 从右侧定位可跳过长度不定的前缀和分区目录。
  const auto time_start_pos = obj_name_length - (time_format_length + UniqueStringLength + 1);
  // note: +1 is for the dash between the timestamp and the unique string
  std::string time_str = obj_name.substr(time_start_pos, time_format_length);

  std::tm t;
  memset(&t, 0, sizeof(tm));
  // 时间文本必须完整匹配到秒，残留字符也按失败处理。
  if (const char* ret = strptime(time_str.c_str(), "%Y-%m-%d-%H-%M-%S", &t); ret == nullptr || *ret != '\0') {
    ldpp_dout(dpp, 1) << "ERROR: invalid time format: '" << time_str << "' in logging object name: " << obj_name << dendl;
    return extracted_time;
  }
  // 与生成名称时的本地时间转换配对，还原为可比较的时钟值。
  extracted_time = ceph::coarse_real_time::clock::from_time_t(mktime(&t));
  ldpp_dout(dpp, 20) << "INFO: time '" << extracted_time << "' extracted from logging object name: " << obj_name << dendl;
  return extracted_time;
}

// 将租户限定的源桶名用于记录正文和分区目录。
std::string full_bucket_name(const rgw::sal::Bucket* bucket) {
  // 默认租户省去冒号，直接使用桶名。
  if (bucket->get_tenant().empty()) {
    return bucket->get_name();
  }
  return fmt::format("{}:{}", bucket->get_tenant(), bucket->get_name());
}

// 生成待写日志的最终键名，登记该名称和写入内容由后续步骤完成。
static std::string generate_logging_object_name(const configuration& conf,
    const DoutPrefixProvider *dpp,
    const std::string& region,
    rgw::sal::Bucket* source_bucket,
    std::optional<std::string> old_name) {
  // 使用取名时的系统时钟，和单条记录携带的事件时间分开。
  const auto tt = ceph::coarse_real_time::clock::to_time_t(ceph::coarse_real_time::clock::now());
  std::tm t{};
  // 将当前秒数展开为本地日历时间供目录和文件名复用。
  localtime_r(&tt, &t);

  // when rolling over "old_name", the counter in the unique part of the name is incremented
  // 首次创建和轮转共用后缀布局，后者还会尝试继承旧计数。
  const auto unique = incremental_string<CounterStringLength, RandomStringLength>(dpp, old_name);

  std::string obj_name;
  switch (conf.obj_key_format) {
    case KeyFormat::Simple:
      // [DestinationPrefix][YYYY]-[MM]-[DD]-[hh]-[mm]-[ss]-[UniqueString]
      // 前缀与时间戳直接相接，需要目录分隔符时由前缀提供。
      obj_name = fmt::format("{}{:%Y-%m-%d-%H-%M-%S}-{}",
        conf.target_prefix,
        t,
        unique);
      break;
    case KeyFormat::Partitioned:
      {
        // TODO: support both EventTime and DeliveryTime
        // [DestinationPrefix][SourceAccountId]/[SourceRegion]/[SourceBucket]/[YYYY]/[MM]/[DD]/[YYYY]-[MM]-[DD]-[hh]-[mm]-[ss]-[UniqueString]
        // 分区目录取源桶所有者、区域和完整桶名，日期与文件时间来自同一时刻。
        obj_name = fmt::format("{}{}/{}/{}/{:%Y/%m/%d}/{:%Y-%m-%d-%H-%M-%S}-{}",
          conf.target_prefix,
          to_string(source_bucket->get_owner()),
          region,
          full_bucket_name(source_bucket),
          t,
          t,
          unique);
      }
      break;
  }
  return obj_name;
}

// 登记新的待写键名，发生竞争时向调用方交回其他写者已登记的名字。
int new_logging_object(const configuration& conf,
    const std::unique_ptr<rgw::sal::Bucket>& target_bucket,
    std::string& obj_name,
    const DoutPrefixProvider *dpp,
    const std::string& region,
    rgw::sal::Bucket* source_bucket,
    optional_yield y,
    std::optional<std::string> old_name,
    RGWObjVersionTracker* objv_tracker) {
  // 先生成候选名，此时目标桶里还没有因本次调用而追加记录。
  obj_name = generate_logging_object_name(conf, dpp, region, source_bucket, old_name);
  const auto& target_bucket_id = target_bucket->get_key();
  // 没有旧名时排他创建名称对象，轮转时传递版本跟踪器以检查并发更新。
  int ret = target_bucket->set_logging_object_name(obj_name, conf.target_prefix, y, dpp, (old_name == std::nullopt), objv_tracker);
  // 首次创建撞名或版本条件失败都意味着要重新确认当前名。
  if (ret == -EEXIST || ret == -ECANCELED) {
   // 只回读名字，不更新原跟踪器，回读失败则无法安全选择追加目标。
   if (ret = target_bucket->get_logging_object_name(obj_name, conf.target_prefix, y, dpp, nullptr); ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to get name of logging object of logging bucket '" <<
        target_bucket_id << "' and prefix '" << conf.target_prefix << "', ret = " << ret << dendl;
      return ret;
    }
    ldpp_dout(dpp, 20) << "INFO: name already set. got name of logging object '" << obj_name <<  "' of logging bucket '" <<
      target_bucket_id << "' and prefix '" << conf.target_prefix << "'" << dendl;
    // 用取消码告知上层本次未取得轮转权，避免再次提交同一旧对象。
    return -ECANCELED;
  // 其他写入错误没有可复用的名称，保留驱动错误码。
  } else if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write name of logging object '" << obj_name << "' of logging bucket '" <<
      target_bucket_id << "'. ret = " << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "INFO: wrote name of logging object '" << obj_name <<  "' of logging bucket '" <<
      target_bucket_id << "'" << dendl;
  return 0;
}

// 按配置定位当前待写对象并同步提交，此辅助函数本身不切换名字。
int commit_logging_object(const configuration& conf,
    const DoutPrefixProvider *dpp,
    rgw::sal::Driver* driver,
    const std::string& tenant_name,
    optional_yield y,
    std::string* last_committed) {
  std::string target_bucket_name;
  std::string target_tenant_name;
  // 用调用方租户补全未限定的目标名，解析失败即停止。
  int ret = rgw_parse_url_bucket(conf.target_bucket, tenant_name, target_tenant_name, target_bucket_name);
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to parse logging bucket '" << conf.target_bucket << "' when committing logging object, ret = "
      << ret << dendl;
    return ret;
  }
  const rgw_bucket target_bucket_id(target_tenant_name, target_bucket_name);
  std::unique_ptr<rgw::sal::Bucket> target_bucket;
  // 加载目标桶以使用其实际实例和放置规则。
  ret = driver->load_bucket(dpp, target_bucket_id,
                               &target_bucket, y);
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get logging bucket '" << target_bucket_id << "' when committing logging object, ret = "
      << ret << dendl;
    return ret;
  }
  std::string obj_name;
  // 查找指定前缀的当前名，缺失时直接返回错误而不创建。
  if (const int ret = target_bucket->get_logging_object_name(obj_name, conf.target_prefix, y, dpp, nullptr); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get name of logging object of logging bucket '" <<
      target_bucket->get_key() << "'. ret = " << ret << dendl;
    return ret;
  }
  // 要求驱动同步提交，允许调用方接收最近提交名。
  if (const int ret = target_bucket->commit_logging_object(obj_name, y, dpp, conf.target_prefix, last_committed, false); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to commit logging object '" << obj_name << "' of logging bucket '" <<
      target_bucket->get_key() << "'. ret = " << ret << dendl;
    return ret;
  }
  return 0;
}

// 先为后续追加切换名字，再决定旧日志提交失败是否阻断当前操作。
int rollover_logging_object(const configuration& conf,
    const std::unique_ptr<rgw::sal::Bucket>& target_bucket,
    std::string& obj_name,
    const DoutPrefixProvider *dpp,
    const std::string& region,
    rgw::sal::Bucket* source_bucket,
    optional_yield y,
    bool must_commit,
    RGWObjVersionTracker* objv_tracker,
    bool async,
    std::string* last_committed,
    std::string* err_message) {
  std::string target_bucket_name;
  std::string target_tenant_name;
  // 按已加载桶的租户补全配置名，随后直接比较解析结果。
  std::ignore = rgw_parse_url_bucket(conf.target_bucket, target_bucket->get_tenant(), target_tenant_name, target_bucket_name);
  // 桶名和租户必须同时吻合，避免将旧日志提交给错误目标。
  if (target_bucket_name != target_bucket->get_name() || target_tenant_name != target_bucket->get_tenant()) {
    ldpp_dout(dpp, 1) << "ERROR: logging bucket name mismatch. conf= '" << conf.target_bucket <<
      "', bucket= '" << target_bucket->get_key() << "'" << dendl;
    return -EINVAL; // this should never happen
  }

  // 保存旧名副本，因为登记新名会覆盖传入的字符串。
  auto old_obj = obj_name.empty() ? std::nullopt : std::optional<std::string>(obj_name);

  // 统一补充切换名称的错误说明，保留返回码供调用者区分竞争。
  auto handle_error = [&dpp, &old_obj, &target_bucket, err_message](int ret) {
    if (ret < 0) {
      // 竞争路径已尝试回读当前名，本次不再负责提交旧名。
      if (ret == -ECANCELED) {
        ldpp_dout(dpp, 20) << "INFO: rollover already performed for logging object '" << old_obj <<  "' to logging bucket '" <<
          target_bucket->get_key() << "'. ret = " << ret << dendl;
        // 只有调用者提供输出位置时才写入竞争原因。
        if (err_message) {
          *err_message = fmt::format("Rollover already performed on logging bucket '{}'", target_bucket->get_name());
        }
      } else {
        ldpp_dout(dpp, 1) << "ERROR: failed to rollover logging object '" << old_obj << "' to logging bucket '" <<
          target_bucket->get_key() << "'. ret = " << ret << dendl;
        // 其他切换失败使用通用说明，具体错误仍通过返回值传递。
        if (err_message) {
          *err_message = fmt::format("Failed to rollover logging object of logging bucket '{}'", target_bucket->get_name());
        }
      }
    }
    return ret;
  };

  // 先更新共享名称，失败时立即退出，不能越过其他写者提交旧对象。
  if (const int ret = handle_error(new_logging_object(conf, target_bucket, obj_name, dpp, region, source_bucket, y, old_obj, objv_tracker)); ret < 0) {
    return ret;
  }
  // 显式刷新时可能尚无待写名，先把刚登记的名字作为本轮提交对象。
  if (!old_obj) {
    // first time logging old == new
    old_obj = obj_name;
    // 再切换一次，给后续记录留出不同于本轮提交对象的名字。
    if (const int ret = handle_error(new_logging_object(conf, target_bucket, obj_name, dpp, region, source_bucket, y, old_obj, objv_tracker)); ret < 0) {
      return ret;
    }
  }
  // RADOS 异步分支只登记待提交任务，同步分支才在本次调用中写日志对象头。
  if (const int ret = target_bucket->commit_logging_object(*old_obj, y, dpp, conf.target_prefix, last_committed, async); ret < 0) {
    // 强制提交时向上传递驱动错误，之前切换的新名不会回滚。
    if (must_commit) {
      // 可选错误文本只描述提交阶段，区别于上面的名称切换失败。
      if (err_message) {
        *err_message = fmt::format("Failed to commit logging object of logging bucket '{}'", target_bucket->get_name());
      }
      return ret;
    }
    // 非强制轮转保留新名并允许本条记录继续写入，此处不重试旧对象。
    ldpp_dout(dpp, 5) << "WARNING: failed to commit object '" << old_obj << "' to logging bucket '" <<
      target_bucket->get_key() << "'. ret = " << ret << dendl;
    // we still want to write the new records to the new object even if commit failed
    // TODO: should add commit retry mechanism
  }
  return 0;
}

// 固定列格式用短横线占位，带指针的形式先判空再读取对象字段。
#define dash_if_empty(S) (S).empty() ? "-" : S
#define dash_if_empty_or_null(P, S) (((P) == nullptr) || (S).empty()) ? "-" : S
#define dash_if_zero(I) (I) == 0 ? "-" : std::to_string(I)
#define dash_if_zero_or_null(P, I) (((P) == nullptr) || ((I) == 0)) ? "-" : std::to_string(I)

/* S3 bucket standard log record
 * based on: https://docs.aws.amazon.com/AmazonS3/latest/userguide/LogFormat.html
  - bucket owner
  - bucket name
  - The time at which the request was received at UTC time. The format, as follows: [%d/%b/%Y:%H:%M:%S %z]
  - The apparent IP address of the requester
  - The canonical user ID of the requester, or a - for unauthenticated requests
  - Request ID
  - REST.HTTP_method.resource_type or S3.action.resource_type for Lifecycle and logging
  - The key (object name) part of the request (source key in case of copy)
  - The Request-URI part of the HTTP request message
  - The numeric HTTP status code of the response
  - The S3 Error code, or - if no error occurred
  - The number of response bytes sent, excluding HTTP protocol overhead, or - if zero
  - Object Size
  - Total time: milliseconds including network transmission time. from first byte received to last byte transmitted
  - turn around time: milliseconds exluding networks transmission time. from last byte received to first byte transmitted
  - The value of the HTTP Referer header, if present, or - if not
  - User Agent
  - The version ID in the request, or - if the operation doesn't take a versionId parameter
  - Host ID: x-amz-id-2
  - SigV2 or SigV4, that was used to authenticate the request or a - for unauthenticated requests
  - SSL cipher that was negotiated for an HTTPS request or a - for HTTP
  - The type of request authentication used: AuthHeader, QueryString or a - for unauthenticated requests
  - Host Header: The RGW endpoint fqdn
  - TLS version negotiated by the client: TLSv1.1, TLSv1.2, TLSv1.3, or - if TLS wasn't used
  - ARN of the access point of the request. If the access point ARN is malformed or not used, the field will contain a -
  - A string that indicates whether the request required an (ACL) for authorization. If ACL is required, the string is Yes. If no ACLs were required, the string is -

S3 bucket short (ceph) log record
  - bucket owner
  - bucket name
  - The time at which the request was received at UTC time. The format, as follows: [%d/%b/%Y:%H:%M:%S %z]
  - REST.HTTP_method.resource_type or S3.action.resource_type for Lifecycle and logging
  - The key (object name) part of the request (source key in case of copy)
  - Object version in case of versioned bucket
  - Object Size
  - eTag
};*/

// 将 HTTP 请求转换成与后台任务共用的记录输入，再交由已选配置投递。
int log_record(rgw::sal::Driver* driver,
    const sal::Object* obj,
    req_state* s,
    const std::string& op_name,
    const std::string& etag,
    size_t size,
    const configuration& conf,
    const DoutPrefixProvider *dpp,
    optional_yield y,
    bool async_completion,
    bool log_source_bucket,
    bool bucket_deleted) {
  record_input input;
  // 借用请求桶并保留请求时间，后续加载的目标桶另由驱动持有。
  input.bucket = s->bucket.get();
  input.time = s->time;
  // 桶级操作可能没有对象，存在时才借用其版本标识。
  if (obj) {
    input.version_id = obj->get_instance();
  }
  // 为 Journal 失败预留请求错误消息的写入位置。
  input.journal_err_out = &s->err.message;
  // AWS S3 spec: log the assumed-role ARN for STS-credentialed requests.
  // 仅角色身份尝试读取会话调用者的 ARN。
  if (s->auth.identity && s->auth.identity->get_identity_type() == TYPE_ROLE) {
    // 身份实现可能没有提供调用者信息，此时保留空值供后面回退。
    if (auto caller_arn = s->auth.identity->get_caller_identity(); caller_arn) {
      input.user_or_account = caller_arn->to_string();
    }
  }
  // 未取得角色 ARN 时优先使用账户名。
  if (input.user_or_account.empty()) {
    // 无账户名时把用户标识转换成记录中的请求者字符串。
    if (s->account_name.empty()) {
      s->user->get_id().to_str(input.user_or_account);
    } else {
      input.user_or_account = s->account_name;
    }
  }
  // 主机名需在本地副本上补域名，避免改变请求原文。
  input.fqdn = s->info.host;
  // 两部分均非空才插入连接用的点号。
  if (!s->info.domain.empty() && !input.fqdn.empty()) {
    input.fqdn.append(".").append(s->info.domain);
  }
  // 同时提取签名版本和认证方式，分别填入标准记录的两列。
  rgw::auth::s3::get_aws_version_and_auth_type(s, input.aws_version, input.auth_type);
  // 在投递开始前采样已耗时间并截为整毫秒。
  input.time_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(s->time_elapsed());
  // 从请求环境读取客户端地址，缺失的环境字段以短横线占位。
  input.remote_addr = s->info.env->get("REMOTE_ADDR", "-");
  input.trans_id = s->trans_id;
  // 分别保留请求方法、路径和查询串，格式化时再合成请求行。
  input.method = s->info.method;
  input.request_uri = s->info.request_uri;
  input.request_params = s->info.request_params;
  // 引用请求环境中的来源页面和客户端标识。
  input.referrer = s->info.env->get("HTTP_REFERER", "-");
  input.user_agent = s->info.env->get("HTTP_USER_AGENT", "-");
  // 从连接环境取密码套件与协议版本，非加密请求可没有这些字段。
  input.ssl_cipher = s->info.env->get("SSL_CIPHER", "-");
  input.tls_version = s->info.env->get("TLS_VERSION", "-");
  // 主机标识来自元数据映射，查找时不向请求中添加新键。
  if (auto it = s->info.x_meta_map.find("x-amz-id-2");
      it != s->info.x_meta_map.end()) {
    input.x_amz_id_2 = it->second;
  } else {
    // 元数据缺失时仍须占据标准记录中对应的一列。
    input.x_amz_id_2 = "-";
  }
  // 保留此刻的响应状态、协议错误码和 ACL 授权结果。
  input.http_ret = s->err.http_ret;
  input.err_code = s->err.err_code;
  input.granted_by_acl = s->granted_by_acl;
  // 复制操作还要保留源端对象及桶名，以便单独记录源端访问。
  input.src_object = s->src_object.get();
  input.src_bucket_name = s->src_bucket_name;
  // 在局部输入及请求视图仍有效时完成格式化，驱动接收的是记录文本。
  return log_record(driver, obj, input, op_name, etag, size, conf,
                    dpp, y, async_completion, log_source_bucket, bucket_deleted);
}

// 按已选规则验证投递目标、选择临时对象并写入一条记录。
int log_record(rgw::sal::Driver* driver,
    const sal::Object* obj,
    const record_input& input,
    const std::string& op_name,
    const std::string& etag,
    size_t size,
    const configuration& conf,
    const DoutPrefixProvider *dpp,
    optional_yield y,
    bool async_completion,
    bool log_source_bucket,
    bool bucket_deleted) {
  // 将日志错误与请求错误分开，避免标准访问日志覆盖业务响应。
  auto set_journal_err = [&conf, &input](const std::string& err_message) {
    // 仅 Journal 且调用方提供了可写位置时才回填原因。
    if (conf.logging_type == LoggingType::Journal && input.journal_err_out) {
      *input.journal_err_out = err_message;
    }
  };
  std::string target_bucket_name;
  std::string target_tenant_name;
  // 目标名没有指定租户时沿用输入桶租户。
  int ret = rgw_parse_url_bucket(conf.target_bucket, input.bucket->get_tenant(),
                                 target_tenant_name, target_bucket_name);
  // 名称解析失败时还未访问目标桶，直接返回解析错误。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to parse logging bucket name '" << conf.target_bucket << "', ret = " << ret << dendl;
    set_journal_err(fmt::format("Failed to parse logging bucket name '{}'", conf.target_bucket));
    return ret;
  }
  const rgw_bucket target_bucket_id(target_tenant_name, target_bucket_name);
  std::unique_ptr<rgw::sal::Bucket> target_bucket;
  // 每次投递都加载目标桶，使用其当前策略、属性和配额。
  ret = driver->load_bucket(dpp, target_bucket_id,
                               &target_bucket, y);
  // 桶不存在或读取失败时终止本条投递。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to load logging bucket '" << target_bucket_id << "'. ret = " << ret << dendl;
    set_journal_err(fmt::format("Failed to load logging bucket '{}'", target_bucket_id.bucket_id));
    return ret;
  }

  // 按目标桶及配置前缀构造授权资源，此时尚未生成具体日志名。
  rgw::ARN target_resource_arn(target_bucket_id, conf.target_prefix);
  std::string err_message;
  // 用输入桶的 ARN 和所有者检查日志服务是否获准写入目标资源。
  if (ret = verify_target_bucket_policy(dpp, target_bucket.get(), target_resource_arn,
                                        dpp->get_cct(),
                                        rgw::ARN(input.bucket->get_key()).to_string(),
                                        to_string(input.bucket->get_owner()),
                                        &err_message); ret < 0) {
    // 策略不允许时转交具体原因，不再登记来源或追加正文。
    set_journal_err(err_message);
    return ret;
  }

  // 即使配置创建时已验证，也要拒绝后来开启不兼容选项的目标桶。
  if (ret = verify_target_bucket_attributes(dpp, target_bucket.get(), &err_message); ret < 0) {
    set_journal_err(err_message);
    return ret;
  }

  // 删除桶的末条记录不能把刚清理的来源重新登记到目标桶。
  if (!bucket_deleted) {
    // make sure that the logging source attribute is up-to-date if the src bucket is not being deleted
    // 尝试补齐反向来源集合，更新失败只告警，仍继续投递。
    if (ret = update_bucket_logging_sources(dpp, target_bucket, input.bucket->get_key(), true, y); ret < 0) {
      ldpp_dout(dpp, 5) << "WARNING: could not update bucket logging source '" <<
        input.bucket->get_key() << "' in logging bucket '" << target_bucket_id << "' attribute, during record logging. ret = " << ret << dendl;
    }
  }
  // 分区格式用当前区域组的 API 名作为区域目录。
  const auto region = driver->get_zone()->get_zonegroup().get_api_name();
  std::string obj_name;
  // 跟踪保存当前名的系统对象版本，供轮转时检测其他写者的更新。
  RGWObjVersionTracker objv_tracker;
  // 删除事件使用独立键名，不读取或替换同前缀其他源桶的待写名。
  if (bucket_deleted) {
    // last record of the deleted bucket: write it to its own logging object and commit
    // it below, instead of the pending logging object shared with other source buckets
    obj_name = generate_logging_object_name(conf, dpp, region, input.bucket, std::nullopt);
  // 普通记录按前缀读取当前名和版本，读取成功才检查轮转期限。
  } else if (ret = target_bucket->get_logging_object_name(obj_name, conf.target_prefix, y, dpp, &objv_tracker); ret == 0) {
    // 到期点等于名称中的创建时间加配置秒数，追加不会延长周期。
    const auto time_to_commit = time_from_name(obj_name, dpp) + ceph::timespan{std::chrono::seconds{conf.obj_roll_time}};
    // 由新记录触发检查，恰好等于到期点时仍沿用当前对象。
    if (ceph::coarse_real_time::clock::now() > time_to_commit) {
      ldpp_dout(dpp, 20) << "INFO: logging object '" << obj_name << "' exceeded its time, will be committed to logging bucket '" <<
        target_bucket_id << "'" << dendl;
      // 到期轮转允许旧日志异步提交失败，竞争落败则沿用回读的新名。
      if (ret = rollover_logging_object(conf, target_bucket, obj_name, dpp, region, input.bucket, y, false, &objv_tracker, true, nullptr, &err_message); ret < 0 && ret != -ECANCELED) {
        // 其他名称切换错误会阻止本条记录写入。
        set_journal_err(err_message);
        return ret;
      }
    } else {
      ldpp_dout(dpp, 20) << "INFO: record will be written to current logging object '" << obj_name << "'. will be committed at: " << time_to_commit << dendl;
    }
  // 只有名称对象不存在才进入首次创建路径。
  } else if (ret == -ENOENT) {
    // try to create the temporary log object for the first time
    // 以排他方式登记首个名字，首次实际追加才会创建临时正文。
    ret = new_logging_object(conf, target_bucket, obj_name, dpp, region, input.bucket, y, std::nullopt, &objv_tracker);
    // 本次创建成功时继续使用自己生成的名字。
    if (ret == 0) {
      ldpp_dout(dpp, 20) << "INFO: first time logging for logging bucket '" << target_bucket_id << "' and prefix '" <<
        conf.target_prefix << "'" << dendl;
    // 并发创建者已登记名字，后续追加使用回读结果。
    } else if (ret == -ECANCELED) {
      ldpp_dout(dpp, 20) << "INFO: logging object '" << obj_name << "' already exists for logging bucket '" << target_bucket_id << "' and prefix" <<
        conf.target_prefix << "'" << dendl;
    } else {
      ldpp_dout(dpp, 1) << "ERROR: failed to create first time logging object of logging bucket '" <<
        target_bucket_id << "' and prefix '" << conf.target_prefix << "'. ret = " << ret << dendl;
      // 无法确定首个待写名时将原因交给 Journal 调用者并返回失败。
      set_journal_err(fmt::format("Failed to create first time logging object of logging bucket '{}'", target_bucket->get_name()));
      return ret;
    }
  } else {
    ldpp_dout(dpp, 1) << "ERROR: failed to get name of logging object of logging bucket '" <<
      target_bucket_id << "'. ret = " << ret << dendl;
      // 读取名称的其他错误不得当成未初始化，否则可能覆盖现有投递位置。
      set_journal_err(fmt::format("Failed to get name of logging object of logging bucket '{}'", target_bucket->get_name()));
    return ret;
  }

  std::string record;
  // 正文时间来自输入事件，可能早于本次轮转生成的文件时间。
  const auto tt = ceph::coarse_real_time::clock::to_time_t(input.time);
  std::tm t{};
  // 将事件时间转换为带本地时区偏移的记录时间。
  localtime_r(&tt, &t);

  std::string bucket_owner;
  std::string bucket_name;
  // 仅标准模式的复制源端记录改用复制源桶的展示字段。
  if (log_source_bucket && conf.logging_type == LoggingType::Standard) {
    // log source bucket for COPY operations only in standard mode
    // 缺少复制源对象或关联桶时无法确定所有者，拒绝生成错误记录。
    if (!input.src_object || !input.src_object->get_bucket()) {
      ldpp_dout(dpp, 1) << "ERROR: source object or bucket is missing when logging source bucket" << dendl;
      return -EINVAL;
    }
    // 所有者取自源对象关联桶，桶名沿用请求给出的复制源名。
    bucket_owner = to_string(input.src_object->get_bucket()->get_owner());
    bucket_name = input.src_bucket_name;
  } else {
    // 其他记录使用输入桶所有者和带租户限定的桶名。
    bucket_owner = to_string(input.bucket->get_owner());
    bucket_name = full_bucket_name(input.bucket);
  }

  // 按配置选择正文列布局，调用时的通配类型不能决定格式。
  switch (conf.logging_type) {
    case LoggingType::Standard:
      // 标准记录按固定列拼接，请求行中的协议版本固定为 HTTP/1.1。
      record = fmt::format("{} {} [{:%d/%b/%Y:%H:%M:%S %z}] {} {} {} {} {} \"{} {}{}{} HTTP/1.1\" {} {} {} {} {} {} {} \"{}\" {} {} {} {} {} {} {} {} {}",
        dash_if_empty(bucket_owner),
        dash_if_empty(bucket_name),
        t,
        dash_if_empty(input.remote_addr),
        dash_if_empty(input.user_or_account),
        dash_if_empty(input.trans_id),
        op_name,
        // 桶级操作没有对象键，宏先检查指针再决定是否读取名称。
        dash_if_empty_or_null(obj, obj->get_name()),
        input.method,
        input.request_uri,
        // 仅在查询串非空时加问号，避免改变无参数请求的路径。
        input.request_params.empty() ? "" : "?",
        input.request_params,
        dash_if_zero(input.http_ret),
        dash_if_empty(input.err_code),
        "-", // not supported - bytes sent as response.
        // 此列取调用方提供的对象字节数，零值与未知值都显示为短横线。
        dash_if_zero(size),
        "-", // no total time when logging record
        // 这里写的是采集时已耗时间，完整传输耗时一栏仍为空缺。
        input.time_elapsed,
        dash_if_empty(input.referrer),
        dash_if_empty(input.user_agent),
        dash_if_empty(input.version_id),
        dash_if_empty(input.x_amz_id_2),
        dash_if_empty(input.aws_version),
        dash_if_empty(input.ssl_cipher),
        dash_if_empty(input.auth_type),
        dash_if_empty(input.fqdn),
        dash_if_empty(input.tls_version),
        "-", // no access point ARN
        // 仅在请求由 ACL 授权时标记 Yes。
        (input.granted_by_acl) ? "Yes" : "-");
      break;
    case LoggingType::Journal:
      // Journal 省略 HTTP 详情，键名之后依次写大小、版本及实体标签。
      record = fmt::format("{} {} [{:%d/%b/%Y:%H:%M:%S %z}] {} {} {} {} {}",
        dash_if_empty(bucket_owner),
        dash_if_empty(bucket_name),
        t,
        op_name,
        dash_if_empty_or_null(obj, obj->get_name()),
        dash_if_zero(size),
        dash_if_empty(input.version_id),
        dash_if_empty(etag));
      break;
    // Any 只用于上游筛选，若作为具体格式传到这里则报参数错误。
    case LoggingType::Any:
      ldpp_dout(dpp, 1) << "ERROR: failed to format record when writing to logging object '" <<
        obj_name << "' due to unsupported logging type" << dendl;
      return -EINVAL; // this should never happen
  }

  // get quota of the owner of the target bucket
  RGWQuota user_quota;
  // 按日志目标桶所有者读取配额，读取失败时不尝试追加。
  if (ret = get_owner_quota_info(dpp, y, driver, target_bucket->get_owner(), user_quota); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get quota of owner of logging bucket '" <<
      target_bucket_id << "' failed. ret = " << ret << dendl;
    set_journal_err(fmt::format("Failed to get quota of owner of logging bucket '{}'", target_bucket->get_name()));
    return ret;
  }
  // start with system default quota
  // and combine with the user quota
  RGWQuota quota;
  // 先取系统默认值，再分别覆盖桶级和用户级限制。
  driver->get_quota(quota);
  // 目标桶单独启用的配额优先于所有者提供的桶配额。
  if (target_bucket->get_info().quota.enabled) {
    quota.bucket_quota = target_bucket->get_info().quota;
  // 桶未单独设置时才使用所有者启用的桶级限制。
  } else if (user_quota.bucket_quota.enabled) {
    quota.bucket_quota = user_quota.bucket_quota;
  }
  // 用户总配额独立选择，不受前面桶级选择的影响。
  if (user_quota.user_quota.enabled) {
    quota.user_quota = user_quota.user_quota;
  }
  // verify there is enough quota to write the record
  // 按记录文本的字节数检查配额，未计入 RADOS 追加时补的换行符。
  if (ret = target_bucket->check_quota(dpp, quota, record.length(), y); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: quota check on logging bucket '" <<
      target_bucket_id << "' failed. ret = " << ret << dendl;
    // 配额不允许时返回失败，此前发生的名称轮转不会撤销。
    set_journal_err(fmt::format("Quota check on logging bucket '{}' failed", target_bucket->get_name()));
    return ret;
  }

  // For integration testing purposes: inject an artificial delay before writing to the logging object if configured
  if (bucket_deleted && dpp->get_cct()->_conf->rgw_inject_delay_sec > 0 &&
      std::string_view(dpp->get_cct()->_conf->rgw_inject_delay_pattern) == "delay_bucket_logging_delete_record") {
    const auto delay = ceph::make_timespan(dpp->get_cct()->_conf->rgw_inject_delay_sec);
    ldpp_dout(dpp, 0) << "INFO: injecting a delay of " << delay << " before writing record to logging object '" << obj_name << "'" << dendl;
    if (y) {
      boost::asio::steady_timer timer{y.get_yield_context().get_executor(), delay};
      boost::system::error_code ec;
      timer.async_wait(y.get_yield_context()[ec]);
    } else {
      std::this_thread::sleep_for(delay);
    }
  }

  // the dedicated logging object of a deleted bucket holds a single record and is
  // committed right after it is written, so it is written synchronously and never rolled over
  // 删除末条必须等追加完成才能提交，其他记录沿用调用者的异步选择。
  const bool async_write = async_completion && !bucket_deleted;
  // RADOS 将正文追加到临时对象，异步返回成功只代表请求已提交给驱动。
  if (ret = target_bucket->write_logging_object(obj_name,
        record,
        conf.target_prefix,
        y,
        dpp,
        async_write); ret < 0 && (ret != -EFBIG || bucket_deleted)) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write record to logging object '" <<
      obj_name << "'. ret = " << ret << dendl;
    // 除普通对象写满外，立即失败都直接返回，删除末条也不换名重试。
    set_journal_err(fmt::format("Failed to write record to logging object of logging bucket {}", target_bucket->get_name()));
    return ret;
  }
  // 只有本次调用直接收到写满错误才会轮转，异步回调中的错误不会回到这里。
  if (ret == -EFBIG) {
    ldpp_dout(dpp, 5) << "WARNING: logging object '" << obj_name << "' is full, will be committed to logging bucket '" <<
      target_bucket->get_key() << "'" << dendl;
    // 写满时要求旧对象提交任务登记成功，其他写者已换名则复用其结果。
    if (ret = rollover_logging_object(conf, target_bucket, obj_name, dpp, region, input.bucket, y, true, &objv_tracker, true, nullptr, &err_message); ret < 0 && ret != -ECANCELED) {
      set_journal_err(err_message);
      return ret;
    }
    // 对新名字仅重试一次原记录，仍按调用方指定的方式等待或异步返回。
    if (ret = target_bucket->write_logging_object(obj_name,
        record,
        conf.target_prefix,
        y,
        dpp,
        async_completion); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write record to logging object '" <<
      obj_name << "'. ret = " << ret << dendl;
    // 第二次失败即使仍是写满也直接返回，避免无限轮转。
    set_journal_err(fmt::format("Failed to write record to logging object of logging bucket {}", target_bucket->get_name()));
    return ret;
    }
  }

  ldpp_dout(dpp, 20) << "INFO: wrote logging record: '" << record << "' to '" << obj_name << "'" << dendl;

  // 删除后不会再有新访问触发到期检查，必须在此完成独立对象的提交。
  if (bucket_deleted) {
    // commit the last record now, as the source bucket will never be accessed again
    // 同步提交失败时把错误交给上层，已经追加的记录不会在此重写。
    if (ret = target_bucket->commit_logging_object(obj_name, y, dpp, conf.target_prefix, nullptr, false); ret < 0) {
      ldpp_dout(dpp, 5) << "WARNING: could not commit logging object '" << obj_name << "' of deleted bucket '" <<
        input.bucket->get_key() << "'. ret = " << ret << dendl;
      return ret;
    }
  }
  // 普通记录到此只完成追加或异步移交，日志名尚须提交后才进入桶索引流程。
  return 0;
}

// 用目标租户、桶实例及前缀定位名称对象，同前缀的不同来源共享它。
std::string object_name_oid(const rgw::sal::Bucket* bucket, const std::string& prefix) {
  // TODO: do i need bucket marker in the name?
  return fmt::format("logging.{}.bucket.{}/{}", bucket->get_tenant(), bucket->get_bucket_id(), prefix);
}

// HTTP 入口先在请求桶上筛选配置，命中后才提取请求字段并投递。
int log_record(rgw::sal::Driver* driver,
    LoggingType type,
    const sal::Object* obj,
    req_state* s,
    const std::string& op_name,
    const std::string& etag,
    size_t size,
    const DoutPrefixProvider *dpp,
    optional_yield y,
    bool async_completion,
    bool log_source_bucket,
    bool bucket_deleted) {
  // 缺少桶上下文属于无效调用，与桶未启用日志的正常跳过不同。
  if (!s->bucket) {
    ldpp_dout(dpp, 1) << "ERROR: only bucket operations are logged in bucket logging" << dendl;
    return -EINVAL;
  }
  // check if bucket logging is needed
  // 从当前请求持有的桶属性中读取规则，不额外加载源桶。
  const auto& bucket_attrs = s->bucket->get_attrs();
  auto iter = bucket_attrs.find(RGW_ATTR_BUCKET_LOGGING);
  // 未配置时直接成功返回，非分段 PUT 可继续执行对象写入的完成步骤。
  if (iter == bucket_attrs.end()) {
    return 0;
  }
  configuration configuration;
  try {
    // 二进制属性不含启用位，由属性存在性补上开关。
    configuration.enabled = true;
    auto bl_iter = iter->second.cbegin();
    // 先解出实际格式和可选过滤器，再与本次操作要求的类型比较。
    decode(configuration, bl_iter);
    // Any 可匹配任意已配置类型，指定类型不符则不写记录。
    if (type != LoggingType::Any && configuration.logging_type != type) {
      return 0;
    }
    // 只有存在实际规则时才要求操作携带对象。
    if (configuration.key_filter.has_content()) {
      // No-op (rather than crash) for bucket-level ops with no object: can't
      // tell if a missing key matches the filter.
      // 无对象或键名未命中均视为无需记录，返回零不表示发生追加。
      if (!obj || !match(configuration.key_filter, obj->get_name())) {
        return 0;
      }
    }
    ldpp_dout(dpp, 20) << "INFO: found matching logging configuration of bucket '" << s->bucket->get_key() <<
      "' configuration: " << configuration.to_json_str() << dendl;
    // 非分段 PUT 在完成原对象写入前同步调用 Journal，此处负值会使其提前返回。
    if (const int ret = log_record(driver, obj, s, op_name, etag, size, configuration, dpp, y, async_completion, log_source_bucket, bucket_deleted); ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to perform logging for bucket '" << s->bucket->get_key() <<
        "'. ret=" << ret << dendl;
      return ret;
    }
  // 属性解码异常转换为参数错误，不能当作日志未启用。
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 1) << "ERROR: failed to decode logging attribute '" << RGW_ATTR_BUCKET_LOGGING
      << "'. error: " << err.what() << dendl;
    return -EINVAL;
  }
  return 0;
}

// 供生命周期等无 HTTP 请求的调用者按输入桶配置选择日志格式。
int log_record(rgw::sal::Driver* driver,
    LoggingType type,
    const sal::Object* obj,
    const record_input& input,
    const std::string& op_name,
    const std::string& etag,
    size_t size,
    const DoutPrefixProvider *dpp,
    optional_yield y,
    bool async_completion,
    bool log_source_bucket,
    bool bucket_deleted) {
  // 调用者必须提供可读取属性的桶，单有对象不足以确定配置。
  if (!input.bucket) {
    ldpp_dout(dpp, 1) << "ERROR: only bucket operations are logged in bucket logging" << dendl;
    return -EINVAL;
  }
  // check if bucket logging is needed
  // 使用任务传入的桶读取日志属性，省去构造请求状态。
  const auto& bucket_attrs = input.bucket->get_attrs();
  auto iter = bucket_attrs.find(RGW_ATTR_BUCKET_LOGGING);
  // 桶未启用日志时无需加载目标桶，也无需投递。
  if (iter == bucket_attrs.end()) {
    return 0;
  }
  configuration configuration;
  try {
    // 用属性存在性恢复启用位，再从缓冲区读取具体规则。
    configuration.enabled = true;
    auto bl_iter = iter->second.cbegin();
    decode(configuration, bl_iter);
    // 指定格式不匹配时正常跳过，Any 则继续按桶内保存的格式处理。
    if (type != LoggingType::Any && configuration.logging_type != type) {
      return 0;
    }
    // 没有过滤条件时允许记录不携带对象的事件。
    if (configuration.key_filter.has_content()) {
      // No-op (rather than crash) for bucket-level ops with no object: can't
      // tell if a missing key matches the filter.
      // 键过滤必须有对象且名称匹配，否则本次任务无需写记录。
      if (!obj || !match(configuration.key_filter, obj->get_name())) {
        return 0;
      }
    }
    ldpp_dout(dpp, 20) << "INFO: found matching logging configuration of bucket '" << input.bucket->get_key() <<
      "' configuration: " << configuration.to_json_str() << dendl;
    // 直接使用调用方提供的事件时间和版本，投递失败原样返回给任务。
    if (const int ret = log_record(driver, obj, input, op_name, etag, size, configuration, dpp, y, async_completion, log_source_bucket, bucket_deleted); ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to perform logging for bucket '" << input.bucket->get_key() <<
        "'. ret=" << ret << dendl;
      return ret;
    }
  // 无法解码配置时报告参数错误，由后台调用者决定是否影响任务。
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 1) << "ERROR: failed to decode logging attribute '" << RGW_ATTR_BUCKET_LOGGING
      << "'. error: " << err.what() << dendl;
    return  -EINVAL;
  }
  return 0;
}

// 将配置中的目标串拆成租户与桶名，生成供驱动加载的桶标识。
int get_bucket_id(const std::string& bucket_name, const std::string& tenant_name, rgw_bucket& bucket_id) {
  std::string parsed_bucket_name;
  std::string parsed_tenant_name;
  // 先解析到局部变量，失败时保持调用方原有输出不变。
  if (const int ret = rgw_parse_url_bucket(bucket_name, tenant_name, parsed_tenant_name, parsed_bucket_name); ret < 0) {
      return ret;
  }
  // 此处只确定名称，具体桶实例仍需由驱动加载。
  bucket_id = rgw_bucket{parsed_tenant_name, parsed_bucket_name};
  return 0;
}

// 根据目标桶标识更新反向来源集合，适用于调用者尚未持有目标桶的情况。
int update_bucket_logging_sources(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver, const rgw_bucket& target_bucket_id, const rgw_bucket& src_bucket_id, bool add, optional_yield y) {
  std::unique_ptr<rgw::sal::Bucket> target_bucket;
  // 先加载目标桶取得现有属性，避免直接用单个来源覆盖整个集合。
  const int ret = driver->load_bucket(dpp, target_bucket_id, &target_bucket, y);
  // 无法读取目标桶时将错误交回配置更新方。
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: failed to get logging bucket '" << target_bucket_id  <<
      "' in order to update logging sources. ret = " << ret << dendl;
    return ret;
  }
  // 复用已加载桶的更新逻辑，保留增删方向。
  return update_bucket_logging_sources(dpp, target_bucket, src_bucket_id, add, y);
}

// 修改目标桶上记录来源的集合，尽量避免相同来源的重复写入。
int update_bucket_logging_sources(const DoutPrefixProvider* dpp, std::unique_ptr<rgw::sal::Bucket>& bucket, const rgw_bucket& src_bucket_id, bool add, optional_yield y) {
  // 属性写入返回版本冲突时最多再尝试十五轮，刷新成功后重新读取集合。
  return retry_raced_bucket_write(dpp, bucket.get(), [dpp, &bucket, &src_bucket_id, add, y] {
    // 每次重试都从桶重新取得属性，不能复用上一轮的迭代器。
    auto& attrs = bucket->get_attrs();
    auto iter = attrs.find(RGW_ATTR_BUCKET_LOGGING_SOURCES);
    // 缺失属性按空集合处理，增删路径的写入需求不同。
    if (iter == attrs.end()) {
      // 删除不存在的来源已满足要求，无须新建空属性。
      if (!add) {
        ldpp_dout(dpp, 20) << "INFO: no logging sources attribute '" << RGW_ATTR_BUCKET_LOGGING_SOURCES
          << "' for bucket '" << bucket->get_key() << "', nothing to remove" << dendl;
        return 0;
      }
      // 首次登记仅包含当前源桶，编码后并入目标桶属性。
      source_buckets sources{src_bucket_id};
      bufferlist bl;
      ceph::encode(sources, bl);
      attrs.insert(std::make_pair(RGW_ATTR_BUCKET_LOGGING_SOURCES, std::move(bl)));
      // 返回存储结果，让外层识别与其他来源更新之间的版本冲突。
      return bucket->merge_and_store_attrs(dpp, attrs, y);
    }
    try {
      source_buckets sources;
      // 先解码全部来源，保留其他桶已有的登记。
      ceph::decode(sources, iter->second);
      // 只有首次插入或确实删除了成员才需要写回。
      if ((add && sources.insert(src_bucket_id).second) ||
          (!add && sources.erase(src_bucket_id) > 0)) {
        bufferlist bl;
        // 删除最后一个来源仍编码空集合，属性本身继续保留。
        ceph::encode(sources, bl);
        iter->second = std::move(bl);
        // 将修改后的集合随桶属性一起保存，发生竞争时从刷新后的状态重做。
        return bucket->merge_and_store_attrs(dpp, attrs, y);
      }
    // 属性损坏时只告警并返回零，避免用不完整集合覆盖其他来源。
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 5) << "WARNING: failed to decode logging sources attribute '" << RGW_ATTR_BUCKET_LOGGING_SOURCES
        << "' for bucket '" << bucket->get_key() << "' when updating logging sources. error: " << err.what() << dendl;
    }
    // no change
    return 0;
  }, y);
}


// 删除桶时先处理它接收的待写日志，再清理它作为来源的投递关系。
int bucket_deletion_cleanup(const DoutPrefixProvider* dpp,
                                   sal::Driver* driver,
                                   sal::Bucket* bucket,
                                   optional_yield y) {
  // if the bucket is used a log bucket, we should delete all pending log objects
  // and also delete the object holding the pending object name
  auto& attrs = bucket->get_attrs();
  // 仅有来源属性才可反查哪些前缀可能留有临时对象。
  if (const auto iter = attrs.find(RGW_ATTR_BUCKET_LOGGING_SOURCES); iter != attrs.end()) {
    source_buckets sources;
    try {
      // 将反向来源表解码成集合，每个源桶提供自己的当前投递配置。
      ceph::decode(sources, iter->second);
    // 整个来源表无法读取时返回输入输出错误，后面的源桶清理也不会执行。
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 5) << "WARNING: failed to decode logging sources attribute '" << RGW_ATTR_BUCKET_LOGGING_SOURCES
        << "' for logging bucket '" << bucket->get_key() << "'. error: " << err.what() << dendl;
      return -EIO;
    }
    // since we removed the attribute, we should not return error code from now on
    // any retry, would find no attribute and return success
    // 逐个来源尝试清理，单个来源失败不阻止处理其余来源。
    for (const auto& source : sources) {
      std::unique_ptr<rgw::sal::Bucket> src_bucket;
      // 加载源桶查找前缀，源桶已消失或不可读时跳到下一项。
      if (const int ret = driver->load_bucket(dpp, source, &src_bucket, y); ret < 0) {
        ldpp_dout(dpp, 5) << "WARNING: failed to get logging source bucket '" << source << "' for logging bucket '" <<
          bucket->get_key() << "' during cleanup. ret = " << ret << dendl;
        continue;
      }
      auto& src_attrs = src_bucket->get_attrs();
      // 只在源桶仍带日志配置时才能从中取出前缀。
      if (const auto iter = src_attrs.find(RGW_ATTR_BUCKET_LOGGING); iter != src_attrs.end()) {
        configuration conf;
        try {
          auto bl_iter = iter->second.cbegin();
          // 这里使用源桶当前配置中的前缀，在正在删除的目标桶上查找名称。
          decode(conf, bl_iter);
        // 单份配置损坏只跳过该来源，与整个来源表损坏的处理不同。
        } catch (buffer::error& err) {
          ldpp_dout(dpp, 5) << "WARNING: failed to decode logging attribute '" << RGW_ATTR_BUCKET_LOGGING
            << "' of bucket '" << src_bucket->get_key() << "' during cleanup. error: " << err.what() << dendl;
          continue;
        }
        std::string obj_name;
        RGWObjVersionTracker objv;
        // 一并读取待写名和名称对象版本，多个来源可能共用同一前缀。
        if (const int ret = bucket->get_logging_object_name(obj_name, conf.target_prefix, y, dpp, &objv); ret < 0) {
          ldpp_dout(dpp, 5) << "WARNING: failed to get logging object name for logging bucket '" << bucket->get_key() <<
            "' during cleanup. ret = " << ret << dendl;
          continue;
        }
        // 按所读版本先删名称对象，失败时不再删除该名字指向的正文。
        if (const int ret = bucket->remove_logging_object_name(conf.target_prefix, y, dpp, &objv); ret < 0) {
          ldpp_dout(dpp, 5) << "WARNING: failed to delete object holding bucket logging object name for logging bucket '" <<
            bucket->get_key() << "' during cleanup. ret = " << ret << dendl;
          continue;
        }
        ldpp_dout(dpp, 20) << "INFO: successfully deleted object holding bucket logging object name from deleted logging bucket '" <<
          bucket->get_key() << "'" << dendl;
        // 目标桶即将消失，直接删除临时正文，失败后这里不会恢复名称对象。
        if (const int ret = bucket->remove_logging_object(obj_name, conf.target_prefix, y, dpp); ret < 0) {
          ldpp_dout(dpp, 5) << "WARNING: failed to delete pending logging object '" << obj_name << "' for logging bucket '" <<
            bucket->get_key() << "' during cleanup. ret = " << ret << dendl;
          continue;
        }
        ldpp_dout(dpp, 20) << "INFO: successfully deleted pending logging object '" << obj_name << "' from deleted logging bucket '" <<
            bucket->get_key() << "'" << dendl;
      } else {
        // 反向表可能仍列着已停用日志的来源，缺少配置时仅告警。
        ldpp_dout(dpp, 5) << "WARNING: no logging attribute '" << RGW_ATTR_BUCKET_LOGGING
          << "' found in logging source bucket '" << src_bucket->get_key() << "' during cleanup" << dendl;
      }
    }
  }

  // 继续处理此桶作为源桶的情形，删除桶本身时无需单独移除配置属性。
  return source_bucket_cleanup(dpp, driver, bucket, false, y, nullptr);
}

// 停用日志或删除源桶时保留旧配置，用它解除登记并提交待写日志。
int source_bucket_cleanup(const DoutPrefixProvider* dpp,
                                   sal::Driver* driver,
                                   sal::Bucket* bucket,
                                   bool remove_attr,
                                   optional_yield y,
                                   std::string* last_committed) {
  // 在属性更新之外保留配置副本，移除属性后仍能找到原投递位置。
  std::optional<configuration> conf;
  // 仅将源桶属性读改写纳入冲突重试，避免重复执行后面的提交。
  if (const int ret = retry_raced_bucket_write(dpp, bucket, [dpp, bucket, &conf, remove_attr, y] {
    auto& attrs = bucket->get_attrs();
    // 每轮按当前属性查找日志配置，缺失时不发起属性写入。
    if (auto iter = attrs.find(RGW_ATTR_BUCKET_LOGGING); iter != attrs.end()) {
      try {
        auto bl_iter = iter->second.cbegin();
        configuration tmp_conf;
        tmp_conf.enabled = true;
        // 先完整解码到临时值，成功后再保留给后续清理使用。
        decode(tmp_conf, bl_iter);
        conf = std::move(tmp_conf);
      // 旧配置损坏时返回输入输出错误，不直接抹掉无法解析的投递位置。
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 5) << "WARNING: failed to decode existing logging attribute '" << RGW_ATTR_BUCKET_LOGGING
          << "' of bucket '" << bucket->get_key() << "' during source cleanup. error: " << err.what() << dendl;
        return -EIO;
      }
      // 显式停用才删除配置，删桶路径只需取出副本。
      if (remove_attr) {
        attrs.erase(iter);
        // 把移除结果交给外层重试逻辑，成功后才处理目标桶。
        return bucket->merge_and_store_attrs(dpp, attrs, y);
      }
    }
    // nothing to remove or no need to remove
    return 0;
  }, y); ret < 0) {
    // 属性阶段失败直接返回，尚未进入后续尽力清理的阶段。
    if (remove_attr) {
      ldpp_dout(dpp, 5) << "WARNING: failed to remove logging attribute '" << RGW_ATTR_BUCKET_LOGGING <<
        "' from bucket '" << bucket->get_key() << "' during source cleanup. ret = " << ret << dendl;
    }
    return ret;
  }
  // 先清空可选输出，只有最后同步提交成功才填入日志名。
  if (last_committed) {
    last_committed->clear();
  }
  // 从未读到配置时没有目标需要清理。
  if (!conf) {
    // no logging attribute found
    return 0;
  }
  // since we removed the attribute, we should not return error code from now on
  // any retry, would find no attribute and return success
  rgw_bucket target_bucket_id;
  const auto& info = bucket->get_info();
  // 根据旧配置和源桶租户定位目标，解析失败仅告警并结束清理。
  if (const int ret = get_bucket_id(conf->target_bucket, info.bucket.tenant, target_bucket_id); ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: failed to parse logging bucket '" <<
      conf->target_bucket << "' during source cleanup. ret = " << ret << dendl;
    return 0;
  }
  std::unique_ptr<rgw::sal::Bucket> target_bucket;
  // 加载旧目标以解除来源登记，并查找该前缀尚未提交的日志。
  const int ret = driver->load_bucket(dpp, target_bucket_id, &target_bucket, y);
  // 此时源配置可能已经删除，加载失败不再向外报告可重试错误。
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: failed to get logging bucket '" << target_bucket_id  <<
      "' when doing source cleanup. ret = " << ret << dendl;
    return 0;
  }
  // 从反向集合移除当前来源，即使失败也继续尝试提交已有日志。
  if (const int ret = update_bucket_logging_sources(dpp, target_bucket, bucket->get_key(), false, y); ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: could not update bucket logging source '" <<
      bucket->get_key() << "' in logging bucket '" << target_bucket_id << "' attribute, during source cleanup. ret = " << ret << dendl;
  }
  std::string obj_name;
  RGWObjVersionTracker objv;
  // 取得待写名及对应版本，读取失败时宁可保留临时对象也不猜测提交目标。
  if (const int ret = target_bucket->get_logging_object_name(obj_name, conf->target_prefix, y, dpp, &objv); ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: failed to get logging object name for logging bucket '" << bucket->get_key() <<
      "' during source cleanup. ret = " << ret << dendl;
    // if name cannot be fetched, we should not commit or remove the object holding the name
    // it is better to leak an object than to cause a possible data loss
    return 0;
  }
  // 按版本删除共享名称，若其他清理或轮转已改动它就放弃本次提交。
  if (const int ret = target_bucket->remove_logging_object_name(conf->target_prefix, y, dpp, &objv); ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: failed to delete object holding bucket logging object name for bucket '" <<
      bucket->get_key() << "' during source cleanup. ret = " << ret << dendl;
    // this could be because of a race someone else trying to commit the object
    // (another bucket cleanup with shared prefix, rollover or an explicit commit)
    // and since committing the object twice will cause data loss, we should not try to commit it here
    return 0;
  }
  ldpp_dout(dpp, 20) << "INFO: successfully deleted object holding bucket logging object name for bucket '" <<
      bucket->get_key() << "' during source cleanup" << dendl;
  // since the object holding the name was deleted, we cannot fetch the last commited name from it
  // 名称对象已删除，直接同步提交保存的旧名，失败只告警且不恢复名称。
  if (const int ret = target_bucket->commit_logging_object(obj_name, y, dpp, conf->target_prefix, nullptr, false); ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: could not commit pending logging object of bucket '" <<
      bucket->get_key() << "' during source cleanup. ret = " << ret << dendl;
    return 0;
  }
  ldpp_dout(dpp, 20) << "INFO: successfully committed pending logging object of bucket '" <<
    bucket->get_key() << "' during source cleanup. ret = " << ret << dendl;
  // 直接把已提交的旧名交给调用方，无需再读已经删除的名称对象。
  if (last_committed) {
    *last_committed = obj_name;
  }
  return 0;
}

// 以日志服务身份按源桶条件检查向目标资源写对象的权限。
int verify_target_bucket_policy(const DoutPrefixProvider* dpp,
    rgw::sal::Bucket* target_bucket,
    const rgw::ARN& target_resource_arn,
    CephContext* cct,
    std::string source_bucket_arn,
    std::string source_account,
    std::string* err_message) {
  // verify target permissions for bucket logging
  // this is implementing the policy based permission granting from:
  // https://docs.aws.amazon.com/AmazonS3/latest/userguide/enable-server-access-logging.html#grant-log-delivery-permissions-general
  const auto& target_bucket_id = target_bucket->get_key();
  const auto& target_attrs = target_bucket->get_attrs();
  // 从目标桶读取资源策略，源桶上的权限不能代替目标授权。
  const auto policy_it = target_attrs.find(RGW_ATTR_IAM_POLICY);
  // 没有策略就无法取得明确许可，返回访问被拒绝。
  if (policy_it == target_attrs.end()) {
    ldpp_dout(dpp, 1) << "ERROR: logging bucket '" << target_bucket_id << "' must have bucket policy to allow logging" << dendl;
    // 可选输出向调用方区分策略缺失、拒绝与解析失败。
    if (err_message) {
      *err_message = fmt::format("Logging bucket '{}' must have policy to allow logging", target_bucket->get_name());
    }
    return -EACCES;
  }
  try {
    // 以目标租户为上下文解析策略，后续使用给定资源 ARN 求值。
    const rgw::IAM::Policy policy{cct, &target_bucket_id.tenant, policy_it->second.to_str(), false};
    ldpp_dout(dpp, 20) << "INFO: logging bucket '" << target_bucket_id <<
      "' policy: " << policy << dendl;
    // 待授权主体是日志投递服务，原请求的用户身份不参与此处求值。
    rgw::auth::ServiceIdentity ident(rgw::bucketlogging::service_principal);
    // The AWS-spec policy for the logging service principal references only
    // aws:SourceArn and aws:SourceAccount. Build a minimal env to match.
    // 构造局部条件环境，仅加入源桶 ARN 和源桶所有者标识。
    rgw::IAM::Environment env;
    const auto arn_it = env.emplace("aws:SourceArn", std::move(source_bucket_arn));
    const auto acct_it = env.emplace("aws:SourceAccount", std::move(source_account));
    boost::optional<rgw::auth::Principal> principal; // ignored
    // 必须显式允许对目标资源执行 PutObject，未命中规则也拒绝。
    if (policy.eval(dpp, env, ident, rgw::IAM::s3PutObject, target_resource_arn, principal) != rgw::IAM::Effect::Allow) {
      ldpp_dout(dpp, 1) << "ERROR: logging bucket: '" << target_bucket_id <<
        "' must have a bucket policy that allows logging service principal to put objects in the following resource ARN: '" <<
        target_resource_arn.to_string() << "' from source bucket ARN: '" << arn_it->second <<
        "' and source account: '" << acct_it->second << "'" <<  dendl;
      // 若调用方需要原因，说明已有策略未授予日志投递权限。
      if (err_message) {
        *err_message = fmt::format("Logging bucket '{}' policy does not allow logging", target_bucket->get_name());
      }
      return -EACCES;
    }
  // 无法解析策略时同样拒绝写入，不回退到默认放行。
  } catch (const rgw::IAM::PolicyParseException& err) {
    ldpp_dout(dpp, 1) << "ERROR: failed to parse logging bucket '" << target_bucket_id <<
      "' policy. error: " << err.what() << dendl;
    // 将策略格式问题与权限未命中区分开，返回码仍为访问被拒绝。
    if (err_message) {
      *err_message = fmt::format("Logging bucket '{}' has invalid policy", target_bucket->get_name());
    }
    return -EACCES;
  }
  return 0;
}

// 从 HTTP 请求所在桶提取策略条件，复用独立环境中的授权检查。
int verify_target_bucket_policy(const DoutPrefixProvider* dpp,
    rgw::sal::Bucket* target_bucket,
    const rgw::ARN& target_resource_arn,
    req_state* s,
    std::string* err_message) {
  // 来源账户取桶所有者，可能与发起请求的用户不同。
  return verify_target_bucket_policy(dpp, target_bucket, target_resource_arn,
                                     s->cct,
                                     rgw::ARN(s->bucket->get_key()).to_string(),
                                     to_string(s->bucket->get_owner()),
                                     err_message);
}

/*
 * a bucket encryption config that only blocks encryption types doesn't
 * encrypt anything, so it doesn't disqualify a logging target
 */
// 判定加密配置是否会使目标桶不适合接收日志。
static bool has_default_encryption(const bufferlist& bl) {
  RGWBucketEncryptionConfig conf;
  // 无法解码时按已配置默认加密处理，保守拒绝投递。
  if (decode_bl(bl, conf) < 0) {
    return true;
  }
  // 只禁止部分加密方式而未指定默认算法时仍可接收日志。
  return !conf.sse_algorithm().empty();
}

// 根据反向来源表判断桶是否承担接收日志的职责。
bool is_logging_target(const DoutPrefixProvider* dpp, const rgw::sal::Attrs& attrs) {
  const auto iter = attrs.find(RGW_ATTR_BUCKET_LOGGING_SOURCES);
  // 没有来源属性时无需施加日志目标桶的限制。
  if (iter == attrs.end()) {
    return false;
  }
  // the attribute is kept when the last source is removed, so check that
  // the list of sources is not empty
  source_buckets sources;
  try {
    auto bl_iter = iter->second.cbegin();
    // 需要检查实际成员，因为移除最后一个来源后属性仍可能存在。
    ceph::decode(sources, bl_iter);
  // 属性损坏时无法排除仍有来源，保守地将此桶视为日志目标。
  } catch (buffer::error& err) {
    // the attribute exists but cannot be decoded: assume the bucket
    // is a logging target
    ldpp_dout(dpp, 5) << "WARNING: failed to decode logging sources attribute '" << RGW_ATTR_BUCKET_LOGGING_SOURCES
      << "'. error: " << err.what() << dendl;
    return true;
  }
  // 只有解码成功且集合为空时，已有来源属性的桶才可解除限制。
  return !sources.empty();
}

// 检查目标桶是否满足投递限制，任一不兼容选项都返回参数错误。
int verify_target_bucket_attributes(const DoutPrefixProvider* dpp, rgw::sal::Bucket* target_bucket, std::string* err_message) {
  const auto& target_info = target_bucket->get_info();
  // 请求者付费模式不适用于日志服务投递。
  if (target_info.requester_pays) {
    // target bucket must not have requester pays set on it
    ldpp_dout(dpp, 1) << "ERROR: logging bucket '" << target_bucket->get_key() << "', is configured with requester pays" << dendl;
    // 调用者提供输出位置时指出具体被拒绝的目标桶及付费设置。
    if (err_message) {
      *err_message = fmt::format("Logging bucket '{}' is configured with requester pays", target_bucket->get_name());
    }
    return -EINVAL;
  }

  const auto& target_attrs = target_bucket->get_attrs();
  // 只要存在向外投递的日志属性就拒绝把此桶再作为目标，避免递归投递。
  if (target_attrs.find(RGW_ATTR_BUCKET_LOGGING) != target_attrs.end()) {
    // target bucket must not have logging set on it
    ldpp_dout(dpp, 1) << "ERROR: logging bucket '" << target_bucket->get_key() << "', is configured with bucket logging" << dendl;
    // 在错误文本中指出冲突的是目标桶自己的日志配置。
    if (err_message) {
      *err_message = fmt::format("Logging bucket '{}' is configured with bucket logging", target_bucket->get_name());
    }
    return -EINVAL;
  }
  // 存在加密属性时进一步检查默认算法，单纯的禁用列表不阻止投递。
  if (const auto i = target_attrs.find(RGW_ATTR_BUCKET_ENCRYPTION_POLICY);
      i != target_attrs.end() && has_default_encryption(i->second)) {
    // verify target bucket does not have encryption
    ldpp_dout(dpp, 1) << "ERROR: logging bucket '" << target_bucket->get_key() << "', is configured with encryption" << dendl;
    // 将不兼容的加密配置写入可选错误输出。
    if (err_message) {
      *err_message = fmt::format("Logging bucket '{}' is configured with encryption", target_bucket->get_name());
    }
    return -EINVAL;
  }
  return 0;
}

// 显式刷新日志时从源桶恢复配置，并向调用方交出已加载的目标桶。
int get_target_and_conf_from_source(
    const DoutPrefixProvider* dpp,
    rgw::sal::Driver* driver,
    rgw::sal::Bucket* src_bucket,
    const std::string& tenant,
    configuration& configuration,
    std::unique_ptr<rgw::sal::Bucket>& target_bucket,
    optional_yield y) {
  const auto src_bucket_id = src_bucket->get_key();
  const auto& bucket_attrs = src_bucket->get_attrs();
  // 查询的是源桶的投递规则，而非目标桶上的反向来源表。
  auto iter = bucket_attrs.find(RGW_ATTR_BUCKET_LOGGING);
  // 显式操作需要具体目标，缺少配置时返回 ENODATA 而非静默跳过。
  if (iter == bucket_attrs.end()) {
    ldpp_dout(dpp, 1) << "WARNING: no logging configured on bucket '" << src_bucket_id << "'" << dendl;
    return -ENODATA;
  }
  try {
    // 由属性存在性补上启用标志，再恢复目标名称和前缀等配置。
    configuration.enabled = true;
    auto bl_iter = iter->second.cbegin();
    decode(configuration, bl_iter);
  // 配置损坏返回参数错误，与未配置及目标桶不存在区分。
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 1) << "WARNING: failed to decode logging attribute '" << RGW_ATTR_BUCKET_LOGGING
      << "' for bucket '" << src_bucket_id << "', error: " << err.what() << dendl;
    return -EINVAL;
  }

  rgw_bucket target_bucket_id;
  // 目标串未指定租户时使用调用方提供的租户，解析失败不访问驱动。
  if (const int ret = get_bucket_id(configuration.target_bucket, tenant, target_bucket_id); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to parse logging bucket '" << configuration.target_bucket << "', ret = " << ret << dendl;
    return ret;
  }

  // 通过输出指针移交目标桶，只有加载成功才可继续校验权限和轮转。
  if (const int ret = driver->load_bucket(dpp, target_bucket_id,
                               &target_bucket, y); ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get logging bucket '" << target_bucket_id << "', ret = " << ret << dendl;
    return ret;
  }
  return 0;
}

} // namespace rgw::bucketlogging

