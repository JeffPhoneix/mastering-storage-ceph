#ifndef CEPH_POSIX_ACL
#define CEPH_POSIX_ACL

// 扩展属性头使用小端版本号，解析条目前先核对此值。
#define ACL_EA_VERSION          0x0002

// 属主条目直接与 inode 的用户编号匹配。
#define ACL_USER_OBJ            0x01
// 具名用户按条目编号匹配，权限受掩码限制。
#define ACL_USER                0x02
// 属组条目使用 inode 的组编号。
#define ACL_GROUP_OBJ           0x04
// 具名组可匹配请求的主组或补充组。
#define ACL_GROUP               0x08
// 限制具名用户、属组和具名组的有效权限。
#define ACL_MASK                0x10
// 只有前面的身份均未匹配时才使用其他人权限。
#define ACL_OTHER               0x20

// 访问属性决定当前 inode 的权限。
#define ACL_EA_ACCESS  "system.posix_acl_access"
// 目录默认属性为新建子项提供继承模板。
#define ACL_EA_DEFAULT "system.posix_acl_default"

// 每个定长条目按小端排列，头部之后可连续存放多个条目。
typedef struct {
  // 标签决定如何解释身份以及是否需要掩码。
  ceph_le16       e_tag;
  // 低三位依次表示读、写、执行权限。
  ceph_le16       e_perm;
  // 仅具名用户和具名组从这里取得身份编号。
  ceph_le32       e_id;
} acl_ea_entry;

// 头中没有条目计数，读取方从属性总字节数反推。
typedef struct {
  // 校验此版本后才能按当前条目格式遍历。
  ceph_le32       a_version;
  // 零长数组标出首条记录的位置，不占用头部长度。
  acl_ea_entry    a_entries[0];
} acl_ea_header;

// 访问判定借用请求身份及其组列表。
class UserPerm;

// 返回条目数，只有合法版本头时返回零，结构或顺序错误返回负一。
int posix_acl_check(const void *xattr, size_t size);
// 可选回填模式位，返回一表示仍需 ACL，零表示可由模式表达，负值表示错误。
int posix_acl_equiv_mode(const void *xattr, size_t size, mode_t *mode_p);
// 原地收窄默认 ACL 副本和创建模式，正值提示调用者保留扩展信息。
int posix_acl_inherit_mode(bufferptr& acl, mode_t *mode_p);
// 将 chmod 的权限位写回访问 ACL 副本，持久化由调用者负责。
int posix_acl_access_chmod(bufferptr& acl, mode_t mode);
// 所请求的权限位必须全部满足，拒绝返回负 EACCES，损坏的属性返回负 EIO。
int posix_acl_permits(const bufferptr& acl, uid_t i_uid, gid_t i_gid,
		      const UserPerm& groups, unsigned want);
#endif
