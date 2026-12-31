#include "include/compat.h"
#include "include/types.h"
#include "include/fs_types.h"
#include <sys/stat.h>
#include "posix_acl.h"
#include "UserPerm.h"

// 检查属性的二进制边界和标签顺序，不在这里核验具名条目的编号是否重复。
int posix_acl_check(const void *xattr, size_t size)
{
  const acl_ea_header *header;
  // 连版本头都容不下时不能解引用属性。
  if (size < sizeof(*header))
    return -1;
  header = reinterpret_cast<const acl_ea_header*>(xattr);
  ceph_le32 expected_version;
  // 按属性的小端格式构造期望值，拒绝其他版本的记录布局。
  expected_version = ACL_EA_VERSION;
  if (header->a_version != expected_version)
    return -1;

  const acl_ea_entry *entry = header->a_entries;
  // 扣掉头部后只允许完整条目，尾部不足一条也视为损坏。
  size -= sizeof(*header);
  if (size % sizeof(*entry))
    return -1;

  int count = size / sizeof(*entry);
  // 仅有版本头是可识别的空列表，各调用者再决定是否接受。
  if (count == 0)
    return 0;

  // 用下一阶段允许的标签表示进度，非空列表必须以属主开始。
  int state = ACL_USER_OBJ;
  // 见过任一具名身份后，结束前必须出现掩码。
  int needs_mask = 0;
  // 每次消费一个定长条目，越过某一阶段后不能回到先前的身份类别。
  for (int i = 0; i < count; ++i) {
    __u16 tag = entry->e_tag;
    switch(tag) {
    case ACL_USER_OBJ:
      // 属主只能出现一次，随后允许零个或多个具名用户。
      if (state == ACL_USER_OBJ) {
        state = ACL_USER;
        break;
      }
      return -1;
    case ACL_USER:
      // 具名用户必须夹在属主和属组之间。
      if (state != ACL_USER)
        return -1;
      // 即使后面没有具名组，也已需要掩码。
      needs_mask = 1;
      break;
    case ACL_GROUP_OBJ:
      // 属组结束用户段并开启组段，缺少属主或重复属组都会失败。
      if (state == ACL_USER) {
        state = ACL_GROUP;
        break;
      }
      return -1;
    case ACL_GROUP:
      // 具名组只能跟在属组之后且必须先于掩码。
      if (state != ACL_GROUP)
        return -1;
      // 记录组段引入的掩码要求，跨条目保留到末项。
      needs_mask = 1;
      break;
    case ACL_MASK:
      // 掩码只能结束组段，之后只接受其他人条目。
      if (state != ACL_GROUP)
        return -1;
      state = ACL_OTHER;
      break;
    case ACL_OTHER:
      // 组段没有具名身份且用户段也没有具名身份时才可省略掩码。
      if (state == ACL_OTHER ||
          (state == ACL_GROUP && !needs_mask)) {
        // 终态不再接受后续条目，末项重复也会被拒绝。
        state = 0;
        break;
      }
      // fall-thru
    // 未知标签和提前出现的末项共用失败出口。
    default:
      return -1;
    }
    ++entry;
  }

  // 读完仍未见合法末项说明列表不完整。
  return state == 0 ? count : -1;
}

// 提取与访问 ACL 对应的九个权限位，同时判断能否省去独立属性。
int posix_acl_equiv_mode(const void *xattr, size_t size, mode_t *mode_p)
{
  // 调用者正在设置属性，格式错误按无效参数报告。
  if (posix_acl_check(xattr, size) < 0)
    return -EINVAL;

  // 先假定模式可独立表达权限，遇到扩展条目再推翻。
  int not_equiv = 0;
  mode_t mode = 0;

  const acl_ea_header *header = reinterpret_cast<const acl_ea_header*>(xattr);
  const acl_ea_entry *entry = header->a_entries;
  int count = (size - sizeof(*header)) / sizeof(*entry);
  // 依照已验证的顺序累计各类权限，后面的掩码可能改写组位。
  for (int i = 0; i < count; ++i) {
    __u16 tag = entry->e_tag;
    __u16 perm = entry->e_perm;
    switch(tag) {
      case ACL_USER_OBJ:
	// 将属主的低三位移到模式的用户权限区。
	mode |= (perm & S_IRWXO) << 6;
	break;
      case ACL_GROUP_OBJ:
	// 暂用属组权限填充组位，简单 ACL 到这里即可确定组权限。
	mode |= (perm & S_IRWXO) << 3;
	break;
      case ACL_OTHER:
	// 其他人的权限与模式低三位对齐。
	mode |= perm & S_IRWXO;
	break;
      case ACL_MASK:
	// 有掩码时，模式组位表示整类权限上限，覆盖先前写入的属组值。
	mode = (mode & ~S_IRWXG) | ((perm & S_IRWXO) << 3);
	/* fall through */
      case ACL_USER:
      case ACL_GROUP:
	// 掩码也会落入此处，即使没有具名身份也保留扩展 ACL。
	not_equiv = 1;
	break;
      default:
	// 无法投影到权限模型的标签按参数错误返回。
	return -EINVAL;
    }
    ++entry;
  }
  // 调用者可以只问是否等价，要求回填时保留文件类型和特殊位。
  if (mode_p)
    *mode_p = (*mode_p & ~ACCESSPERMS) | mode;
  return not_equiv;
}

// 用创建模式限制父目录默认 ACL 的副本，并把交集同步到子项模式。
int posix_acl_inherit_mode(bufferptr& acl, mode_t *mode_p)
{
  // 继承需要可用的权限条目，空模板和格式损坏都按存储错误返回。
  if (posix_acl_check(acl.c_str(), acl.length()) <= 0)
    return -EIO;

  // 先记下属组和掩码位置，遍历结束后才能确定组位作用于哪一项。
  acl_ea_entry *group_entry = NULL, *mask_entry = NULL;
  mode_t mode = *mode_p;
  int not_equiv = 0;

  acl_ea_header *header = reinterpret_cast<acl_ea_header*>(acl.c_str());
  acl_ea_entry *entry = header->a_entries;
  int count = (acl.length() - sizeof(*header)) / sizeof(*entry);
  // 只改子项副本，父目录的原始默认属性仍可传给新建子目录。
  for (int i = 0; i < count; ++i) {
    __u16 tag = entry->e_tag;
    __u16 perm = entry->e_perm;
    switch(tag) {
      case ACL_USER_OBJ:
	// 创建请求没有授予的属主权限不能从父目录补入。
	perm &= (mode >> 6) | ~S_IRWXO;
	// 反向收窄模式中的属主位，使两种表示一致。
	mode &= (perm << 6) | ~S_IRWXU;
	entry->e_perm = perm;
	break;
      case ACL_USER:
      case ACL_GROUP:
	// 具名权限保留原值，后续由统一掩码限制其实际效力。
	not_equiv = 1;
	break;
      case ACL_GROUP_OBJ:
	// 暂存属组，避免在读到掩码前就误改属组权限。
	group_entry = entry;
	break;
      case ACL_OTHER:
	// 其他人权限直接与创建模式低三位求交并写回双方。
	perm &= mode | ~S_IRWXO;
	mode &= perm | ~S_IRWXO;
	entry->e_perm = perm;
	break;
      case ACL_MASK:
	// 掩码本身也需要独立保存，不能只留下模式组位。
	mask_entry = entry;
	not_equiv = 1;
	break;
      default:
	// 无法解释继承模板时终止创建前的权限计算。
	return -EIO;

    }
    ++entry;
  }

  // 有掩码时只收窄掩码，保留属组条目的原始权限。
  if (mask_entry) {
    __u16 perm = mask_entry->e_perm;
    // 取创建模式组位与继承上限的交集，同时更新组位和掩码。
    perm &= (mode >> 3) | ~S_IRWXO;
    mode &= (perm << 3) | ~S_IRWXG;
    mask_entry->e_perm = perm;
  } else {
    // 无掩码又缺少属组就无法确定子项组权限。
    if (!group_entry)
      return -EIO;
    __u16 perm = group_entry->e_perm;
    // 简单 ACL 直接把组权限交集写入模式和属组条目。
    perm &= (mode >> 3) | ~S_IRWXO;
    mode &= (perm << 3) | ~S_IRWXG;
    group_entry->e_perm = perm;
  }

  // 返回收窄后的模式，调用者根据返回值决定是否还需编码访问属性。
  *mode_p = (*mode_p & ~ACCESSPERMS) | mode;
  return not_equiv;
}

// 将显式 chmod 的新权限替换到访问 ACL，允许扩大或缩小原有权限。
int posix_acl_access_chmod(bufferptr& acl, mode_t mode)
{
  // 缺失必要条目时不能据此生成新的访问属性。
  if (posix_acl_check(acl.c_str(), acl.length()) <= 0)
    return -EIO;

  acl_ea_entry *group_entry = NULL, *mask_entry = NULL;

  acl_ea_header *header = reinterpret_cast<acl_ea_header*>(acl.c_str());
  acl_ea_entry *entry = header->a_entries;
  int count = (acl.length() - sizeof(*header)) / sizeof(*entry);
  // 扫描时直接替换属主和其他人权限，推迟选择组位的写入位置。
  for (int i = 0; i < count; ++i) {
    __u16 tag = entry->e_tag;
    switch(tag) {
      case ACL_USER_OBJ:
	// 右移后仅留下属主的三位新权限。
	entry->e_perm = (mode & S_IRWXU) >> 6;
	break;
      case ACL_GROUP_OBJ:
	// 没有掩码时才会使用这条属组记录。
	group_entry = entry;
	break;
      case ACL_MASK:
	// 记录扩展 ACL 中代表模式组位的掩码。
	mask_entry = entry;
	break;
      case ACL_OTHER:
	// 其他人权限直接取自模式低位。
	entry->e_perm = mode & S_IRWXO;
	break;
      // chmod 保留具名用户和具名组条目的独立授权。
      default:
	break;
    }
    ++entry;
  }

  // 存在掩码时，新组位改变所有受限身份的共同上限。
  if (mask_entry) {
    mask_entry->e_perm = (mode & S_IRWXG) >> 3;
  } else {
    // 简单 ACL 必须能找到属组才能完成替换。
    if (!group_entry)
      return -EIO;
    // 去掉组位偏移后写回属组，用户和其他人位不参与。
    group_entry->e_perm = (mode & S_IRWXG) >> 3;
  }
  return 0;
}

// 依次匹配请求身份，选定权限来源后检查是否完整覆盖请求位。
int posix_acl_permits(const bufferptr& acl, uid_t i_uid, gid_t i_gid,
			 const UserPerm& perms, unsigned want)
{
  // 无法解析属性属于数据错误，不能退回其他人权限。
  if (posix_acl_check(acl.c_str(), acl.length()) < 0)
    return -EIO;

  const acl_ea_header *header = reinterpret_cast<const acl_ea_header*>(acl.c_str());
  const acl_ea_entry *entry = header->a_entries;
  const acl_ea_entry *next_entry;
  __u16 perm, tag;
  __u32 id;
  // 记住是否匹配过任一组，即使该组未满足请求也会影响最终判定。
  int group_found = 0;
  int idx;
  int count = (acl.length() - sizeof(*header)) / sizeof(*entry);
  // 按列表顺序寻找适用身份，命中用户后不再尝试组权限。
  for (idx = 0; idx < count; ++idx) {
    tag = entry->e_tag;
    perm = entry->e_perm;
    switch(tag) {
      case ACL_USER_OBJ:
	// 属主直接使用属主位，不受掩码限制。
	if (i_uid == perms.uid())
	  goto check_perm;
	break;
      case ACL_USER:
	id = entry->e_id;
	// 具名用户一旦命中就进入掩码检查，权限不足也不再回退。
	if (id == perms.uid())
	  goto check_mask;
	break;
      case ACL_GROUP_OBJ:
	/* fall through */
      case ACL_GROUP:
	// 属组取自 inode，具名组取自当前条目。
	id = (tag == ACL_GROUP_OBJ) ? i_gid : entry->e_id;
	// 主组和补充组都可成为候选。
	if (perms.gid_in_groups(id)) {
	  group_found = 1;
	  // 必须有一个组独自覆盖全部请求位，不能把多个组的权限拼起来。
	  if ((perm & want) == want)
	    goto check_mask;
	}
	break;
      // 掩码只用于裁剪已选中的权限，单独遇到它不能授权。
      case ACL_MASK:
	break;
      case ACL_OTHER:
	// 已经匹配过组却没有一组满足请求时，禁止再借其他人权限放行。
	if (group_found)
	  return -EACCES;
	else
	  // 所有用户和组均未命中才直接检查其他人权限。
	  goto check_perm;
	break;
      default:
	return -EIO;
    }
    ++entry;
  }
  // 空列表也会走到这里，不能据此作出有效授权。
  return -EIO;

check_mask:
  // 从命中项的下一条开始找掩码，保留原权限值供最终求交。
  next_entry = entry + 1;
  for (++idx; idx < count; ++idx) {
    tag = next_entry->e_tag;
    // 标签顺序已校验，找到唯一掩码即可作出决定。
    if (tag == ACL_MASK) {
      __u16 mask = next_entry->e_perm;
      // 掩码和原授权必须同时包含请求的每一位，否则立即拒绝。
      if ((perm & mask & want) == want)
	return 0;
      return -EACCES;
    }
    ++next_entry;
  }
check_perm:
  // 属主、其他人以及未找到掩码的属组直接按原权限判定。
  if ((perm & want) == want)
    return 0;
  return -EACCES;
}
