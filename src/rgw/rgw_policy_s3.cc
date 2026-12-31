// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_policy_s3.h"

#include <errno.h>

#include "common/ceph_json.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "include/timegm.h"
#include "rgw_common.h"
#include "rgw_crypt_sanitize.h"
#include "rgw_cksum.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 数组形式的字符串条件先展开表单字段，再由子类判断是否匹配。
class RGWPolicyCondition {
protected:
  // 左操作数保留策略中的原文，可引用表单字段。
  string v1;
  // 右操作数也会经过同样的变量展开。
  string v2;

  // 比较展开后的两个值，失败原因由具体运算符填写。
  virtual bool check(const string& first, const string& second, string& err_msg) = 0;

public:
  // 策略通过基类指针释放不同类型的条件。
  virtual ~RGWPolicyCondition() {}

  // 复制两项文本，避免依赖解析 JSON 时的临时容器。
  void set_vals(const string& _v1, const string& _v2) {
    v1 = _v1;
    v2 = _v2;
  }

  // 记录条件引用过的字段，并在比较失败时补充原始表达式。
  bool check(RGWPolicyEnv *env, map<string, bool, ltstr_nocase>& checked_vars, string& err_msg) {
     string first, second;
     // 这里忽略查找返回值，缺失的引用会留下默认空字符串。
     env->get_value(v1, first, checked_vars);
     // 两侧共用覆盖记录，右侧引用也会标记对应字段。
     env->get_value(v2, second, checked_vars);
     dout(1) << "policy condition check " << v1 << " ["
         << rgw::crypt_sanitize::s3_policy{v1, first}
         << "] " << v2 << " ["
         << rgw::crypt_sanitize::s3_policy{v2, second}
         << "]" << dendl;
     // 根据创建条件时选定的运算符比较实际值。
     bool ret = check(first, second, err_msg);
     // 失败信息追加原始操作数，便于定位策略中的条件。
     if (!ret) {
       err_msg.append(": ");
       err_msg.append(v1);
       err_msg.append(", ");
       err_msg.append(v2);
     }
     return ret;
  }

};


// 实现数组条件中的精确相等判断。
class RGWPolicyCondition_StrEqual : public RGWPolicyCondition {
protected:
  // 值按完整字符串比较，大小写差异也会导致失败。
  bool check(const string& first, const string& second, string& msg) override {
    bool ret = first.compare(second) == 0;
    // 先标明失败的运算符，外层再追加操作数。
    if (!ret) {
      msg = "Policy condition failed: eq";
    }
    return ret;
  }
};

// 实现以右操作数为前缀的匹配要求。
class RGWPolicyCondition_StrStartsWith : public RGWPolicyCondition {
protected:
  // 从首字节开始比较，空前缀可匹配空值。
  bool check(const string& first, const string& second, string& msg) override {
    bool ret = first.compare(0, second.size(), second) == 0;
    // 前缀不符时向策略检查返回具体原因。
    if (!ret) {
      msg = "Policy condition failed: starts-with";
    }
    return ret;
  }
};

// 将表单解析出的字段写入本次请求的策略环境。
void RGWPolicyEnv::add_var(const string& name, const string& value)
{
  // 比较器忽略名称大小写，后写入的值覆盖同名字段。
  vars[name] = value;
}

// 查询字段并区分缺失与存在但值为空两种情况。
bool RGWPolicyEnv::get_var(const string& name, string& val)
{
  map<string, string, ltstr_nocase>::iterator iter = vars.find(name);
  // 仅在命中时才改写调用方的输出字符串。
  if (iter == vars.end())
    return false;

  val = iter->second;

  return true;
}

// 解释条件操作数并登记变量引用。
bool RGWPolicyEnv::get_value(const string& s, string& val, map<string, bool, ltstr_nocase>& checked_vars)
{
  // 空串和不以美元符号开头的文本都直接按字面值使用。
  if (s.empty() || s[0] != '$') {
    val = s;
    return true;
  }

  // 去掉开头一个美元符号，余下全文作为字段名。
  const string& var = s.substr(1);
  // 先登记再查值，因此覆盖记录并不能证明字段存在。
  checked_vars[var] = true;

  return get_var(var, val);
}

// 从表单反查策略覆盖情况，防止只验证策略列出的少数字段。
bool RGWPolicyEnv::match_policy_vars(
       map<string, bool, ltstr_nocase>& policy_vars, string& err_msg)
{
  map<string, string, ltstr_nocase>::iterator iter;
  string ignore_prefix = "x-ignore-";
  // 逐项检查实际提交的字段，首个未覆盖项决定错误消息。
  for (iter = vars.begin(); iter != vars.end(); ++iter) {
    const string& var = iter->first;
    // 忽略前缀的比较不区分大小写，命中后跳过该字段。
    if (strncasecmp(ignore_prefix.c_str(), var.c_str(),
		    ignore_prefix.size()) == 0) {
      continue;
    }
    // 校验和头也豁免本轮覆盖检查。
    if (rgw::cksum::is_checksum_hdr(var)) {
      continue;
    }
    // 只判断字段名是否登记，不读取映射中的布尔值。
    if (policy_vars.count(var) == 0) {
      err_msg = "Policy missing condition: ";
      err_msg.append(iter->first);
      dout(1) << "env var missing in policy: " << iter->first << dendl;
      return false;
    }
  }
  return true;
} /* match_policy_vars */

// 清理策略拥有的全部动态条件对象。
RGWPolicy::~RGWPolicy()
{
  list<RGWPolicyCondition *>::iterator citer;
  // 即使后续条件解析失败，已入表的对象仍在这里释放。
  for (citer = conditions.begin(); citer != conditions.end(); ++citer) {
    RGWPolicyCondition *cond = *citer;
    delete cond;
  }
}

// 将策略指定的绝对过期时间换算为统一的秒数。
int RGWPolicy::set_expires(const string& e)
{
  struct tm t;
  // 无法按 ISO 8601 解析时不更新截止时间。
  if (!parse_iso8601(e.c_str(), &t))
      return -EINVAL;

  // 按 UTC 解释分解时间，供请求时钟直接比较。
  expires = internal_timegm(&t);

  return 0;
}

// 按运算符区分延后求值的字符串条件和立即合并的长度限制。
int RGWPolicy::add_condition(const string& op, const string& first, const string& second, string& err_msg)
{
  RGWPolicyCondition *cond = NULL;
  // 运算符忽略大小写，字段值的相等判断仍区分大小写。
  if (stringcasecmp(op, "eq") == 0) {
    cond = new RGWPolicyCondition_StrEqual;
  // 前缀比较保留左右操作数的次序。
  } else if (stringcasecmp(op, "starts-with") == 0) {
    cond = new RGWPolicyCondition_StrStartsWith;
  // 长度条件使用两个字节数边界，无需从表单展开变量。
  } else if (stringcasecmp(op, "content-length-range") == 0) {
    off_t min, max;
    // 先转换下界，失败时把转换错误返回给 JSON 解析方。
    int r = stringtoll(first, &min);
    if (r < 0) {
      err_msg = "Bad content-length-range param";
      dout(0) << "bad content-length-range param: " << first << dendl;
      return r;
    }

    // 上界也必须转换成功，之后才会改动已有范围。
    r = stringtoll(second, &max);
    if (r < 0) {
      err_msg = "Bad content-length-range param";
      dout(0) << "bad content-length-range param: " << second << dendl;
      return r;
    }

    // 多个范围取交集，下界只能升高。
    if (min > min_length)
      min_length = min;

    // 上界只能降低，此处没有单独拒绝交集为空的情形。
    if (max < max_length)
      max_length = max;

    // 长度由上传代码检查，无需加入字符串条件列表。
    return 0;
  }

  // 未识别的运算符不能作为无约束条件放行。
  if (!cond) {
    err_msg = "Invalid condition: ";
    err_msg.append(op);
    dout(0) << "invalid condition: " << op << dendl;
    return -EINVAL;
  }

  // 保存尚未展开的操作数，等检查时再读取请求环境。
  cond->set_vals(first, second);
  
  // 将条件的释放责任交给策略对象。
  conditions.push_back(cond);

  return 0;
}

// 按到期时间、简单条件、数组条件和字段覆盖的次序检查表单。
int RGWPolicy::check(RGWPolicyEnv *env, string& err_msg)
{
  // 获取网关当前纪元秒，与策略使用相同精度。
  uint64_t now = ceph_clock_now().sec();
  // 截止秒本身已过期，直接拒绝并跳过后续比较。
  if (expires <= now) {
    dout(0) << "NOTICE: policy calculated as expired: " << expiration_str << dendl;
    err_msg = "Policy expired";
    return -EACCES; // change to condition about expired policy following S3
  }

  list<pair<string, string> >::iterator viter;
  // 每个简单条件都要求字段实际存在且与给定值完全相等。
  for (viter = var_checks.begin(); viter != var_checks.end(); ++viter) {
    pair<string, string>& p = *viter;
    const string& name = p.first;
    const string& check_val = p.second;
    string val;
    // 即使期望值为空，字段缺失也会在这里被拒绝。
    if (!env->get_var(name, val)) {
      dout(20) << " policy check failed, variable not found: '" << name << "'" << dendl;
      err_msg = "Policy check failed, variable not found: ";
      err_msg.append(name);
      return -EACCES;
    }

    // 记下已找到的字段，供最后的反向检查使用。
    set_var_checked(name);

    dout(20) << "comparing " << name << " [" << val << "], " << check_val << dendl;
    // 值不符立即拒绝，错误消息指出字段名。
    if (val.compare(check_val) != 0) {
      err_msg = "Policy check failed, variable not met condition: ";
      err_msg.append(name);
      dout(1) << "policy check failed, val=" << val << " != " << check_val << dendl;
      return -EACCES;
    }
  }

  list<RGWPolicyCondition *>::iterator citer;
  // 所有字符串条件都须通过，遇到首个失败项便返回其错误。
  for (citer = conditions.begin(); citer != conditions.end(); ++citer) {
    RGWPolicyCondition *cond = *citer;
    // 展开变量会继续补充同一份字段覆盖记录。
    if (!cond->check(env, checked_vars, err_msg)) {
      return -EACCES;
    }
  }

  // 比较全部成功后仍须检查额外提交的字段。
  if (!env->match_policy_vars(checked_vars, err_msg)) {
    dout(1) << "missing policy condition" << dendl;
    return -EACCES;
  }
  return 0;
}

// 从已通过签名处理并解码的 POST 策略中提取期限和条件。
int RGWPolicy::from_json(std::string_view json_in, string& err_msg)
{
  JSONParser parser;
  // JSON 语法错误在字段校验之前返回参数错误。
  if (!parser.parse(json_in)) {
    err_msg = fmt::format("malformed JSON (RGWPolicy) length = {}:\n{}\n----\n", json_in.length(), json_in);
    dout(0) << err_msg << dendl;
    return -EINVAL;
  }

  // as no time was included in the request, we hope that the user has included a short timeout
  // 缺少到期时间无法限定表单有效期。
  JSONObjIter iter = parser.find_first("expiration");
  if (iter.end()) {
    err_msg = "Policy missing expiration";
    dout(0) << err_msg << dendl;
    return -EINVAL; // change to a "no expiration" error following S3
  }

  JSONObj *obj = *iter;
  // 原文用于过期日志，实际检查使用解析后的时间。
  expiration_str = obj->get_data();
  // 解析失败与策略已过期在这里走不同的错误路径。
  int r = set_expires(expiration_str);
  if (r < 0) {
    err_msg = "Failed to parse policy expiration";
    return r;
  }

  // 必须找到条件成员，后面才会遍历其子项。
  iter = parser.find_first("conditions");
  if (iter.end()) {
    err_msg = "Policy missing conditions";
    dout(0) << "conditions not found" << dendl;
    return -EINVAL; // change to a "no conditions" error following S3
  }

  obj = *iter;

  iter = obj->find_first();
  // 每轮只解析一条要求，失败时之前登记的条件仍归策略持有。
  for (; !iter.end(); ++iter) {
    JSONObj *child = *iter;
    dout(20) << "data=" << child->get_data() << dendl;
    dout(20) << "is_object=" << child->is_object() << dendl;
    dout(20) << "is_array=" << child->is_array() << dendl;
    JSONObjIter citer = child->find_first();
    // 数组形式依次给出运算符和两个操作数。
    if (child->is_array()) {
      vector<string> v;
      int i;
      // 最多提取三项，保留迭代器以识别多余参数。
      for (i = 0; !citer.end() && i < 3; ++citer, ++i) {
	JSONObj *o = *citer;
        v.push_back(o->get_data());
      }
      // 项数不足或仍有剩余项都拒绝。
      if (i != 3 || !citer.end()) { /* we expect exactly 3 arguments here */
        err_msg = "Bad condition array, expecting 3 arguments";
        return -EINVAL;
      }

      // 按运算符解释两项参数，未知运算符和长度转换错误会终止解析。
      int r = add_condition(v[0], v[1], v[2], err_msg);
      if (r < 0)
        return r;
    // 非数组分支只取首个子成员，不遍历同一对象内的其余键。
    } else if (!citer.end()) {
      JSONObj *c = *citer;
      dout(20) << "adding simple_check: " << c->get_name() << " : " << c->get_data() << dendl;

      // 简单条件的值直接作为字面量保存。
      add_simple_check(c->get_name(), c->get_data());
    } else {
      // 没有子成员可供提取时无法构成简单条件。
      return -EINVAL;
    }
  }
  return 0;
}

// 让缓冲区在解析调用期间提供连续的策略正文。
int RGWPolicy::from_json(bufferlist& bl, string& err_msg)
{
 // 显式传入字节数，避免依赖结尾的空字符。
 return from_json(std::string_view { bl.c_str(), bl.length() }, err_msg);
}

