#include <map>

#include "common/debug.h"
#include "auth/RotatingKeyRing.h"
#include "auth/KeyRing.h"

#define dout_subsys ceph_subsys_auth
#undef dout_prefix
#define dout_prefix *_dout << "RKR(" << this << ")." << __func__ << " "

// MonClient 加载实体凭据后创建此对象，轮换密钥要等 CephX 应答到达后再填入。
RotatingKeyRing::RotatingKeyRing(CephContext *cct_, uint32_t s, KeyRing *kr)
  :
    cct(cct_),
    // 记录本地服务类型，同一版本号不能跨服务取钥。
    service_id(s),
    // 复用调用方已有的实体表，避免复制长期凭据。
    keyring(kr),
    // 每个实例独立协调刷新与查询。
    lock{ceph::make_mutex("RotatingKeyRing::lock")}
{
  ldout(cct, 10) << "con" << dendl;
}

// 实例销毁时轮换表随成员释放，借用的实体密钥环不在这里删除。
RotatingKeyRing::~RotatingKeyRing()
{
  ldout(cct, 10) << "des" << dendl;
}

// MonClient 用无参查询区分密钥数量不足和当前密钥过早到期。
bool RotatingKeyRing::need_new_secrets() const
{
  // 与 set_secrets 互斥，读取一次完整替换之前或之后的条目数。
  std::lock_guard l{lock};
  // 少于三条就需补齐，即使已有条目尚未到期。
  auto answer = secrets.need_new_secrets();
  ldout(cct, 10) << "need_new_secrets: " << answer << dendl;
  return answer;
}

// 刷新请求和等待完成都由 MonClient 传入判断截止时刻，该值可以早于当前时间。
bool RotatingKeyRing::need_new_secrets(utime_t now) const
{
  // 数量检查和读取当前版本的到期时间必须针对同一组密钥。
  std::lock_guard l{lock};
  // 数量不足时短路，否则按版本升序取第二把，过期时间等于截止时刻也需更新。
  auto answer = secrets.need_new_secrets(now);
  ldout(cct, 10) << " now=" << now << ": " << answer << dendl;
  return answer;
}

// CephxClientHandler 用实体密钥成功解出轮换应答后，才将新表移交到这里。
void RotatingKeyRing::set_secrets(RotatingSecrets&& s)
{
  // 持锁直到替换结束，避免按版本查找的读者在复制密钥前失去原迭代器。
  std::lock_guard l{lock};
  ldout(cct, 10) << dendl;
  // 连同最大版本号整体接收，等待方仍需按自己的截止时刻复查。
  secrets = std::move(s);
  dump_rotating();
}

// MonClient 在持有 monc_lock 的清理路径中清空轮换条目，随后另行失效票据。
void RotatingKeyRing::wipe()
{
  ldout(cct, 10) << dendl;
  // 此处未取本实例锁，只清空版本映射，保留最大版本号和外部实体凭据。
  secrets.wipe();
}

void RotatingKeyRing::dump_rotating() const
{
  ldout(cct, 10) << "dump_rotating:" << dendl;
  for (auto iter = secrets.secrets.begin();
       iter != secrets.secrets.end();
       ++iter)
    ldout(cct, 10) << " id " << iter->first << " " << iter->second << dendl;
}

// CephX 验证使用通用服务密钥的票据时，按实体名走这条路径。
bool RotatingKeyRing::get_secret(const EntityName& name, CryptoKey& secret) const
{
  // 锁覆盖本次转查，无法约束通过 get_keyring 直接访问底层表的调用方。
  std::lock_guard l{lock};
  ldout(cct, 10) << name << dendl;
  // 透传实体查找结果，未找到时不改用轮换密钥。
  return keyring->get_secret(name, secret);
}

// 为票据解密取出签发时指定的服务密钥，后续验证由 CephX 协议层完成。
bool RotatingKeyRing::get_service_secret(uint32_t service_id_, uint64_t secret_id,
					 CryptoKey& secret) const
{
  ldout(cct, 30) << __func__ << ": service_id=" << service_id_ << " secret_id=" << secret_id << dendl;

  // 从查表到复制输出始终与整组替换互斥，任一返回路径都会释放锁。
  std::lock_guard l{lock};

  // 先限定服务类型，避免把其他服务的同号版本当成本地密钥。
  if (service_id_ != this->service_id) {
    ldout(cct, 0) << "do not have service " << ceph_entity_type_name(service_id_)
	    << ", i am " << ceph_entity_type_name(this->service_id) << dendl;
    return false;
  }

  // 精确查找票据携带的版本，刷新判断中的到期时间不参与这次匹配。
  auto iter = secrets.secrets.find(secret_id);
  // 本地窗口缺少指定版本时返回失败，当前版本不能替代它解密旧票据。
  if (iter == secrets.secrets.end()) {
    ldout(cct, 0) << "could not find secret_id=" << secret_id << dendl;
    dump_rotating();
    return false;
  }

  // 锁内复制密钥，调用方无需在解密期间持有表中的迭代器。
  secret = iter->second.key;
  return true;
}

// CephxClientHandler 缓存此借用指针，以便按本地实体名取出解密轮换应答的密钥。
KeyRing* RotatingKeyRing::get_keyring()
{
  ldout(cct, 10) << dendl;
  return keyring;
}
