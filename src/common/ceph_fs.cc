/*
 * ceph_fs.cc - Some Ceph functions that are shared between kernel space and
 * user space.
 *
 */

/*
 * Some non-inline ceph helpers
 */

#include "include/ceph_fs.h"
#include "include/encoding.h"

// 客户端依据对端特性选择请求头版本，此处逐字段写入对应布局。
void encode(const struct ceph_mds_request_head& h, ceph::buffer::list& bl) {
  using ceph::encode;
  // 先写版本，让接收端能决定固定前缀之后还要读哪些字段。
  encode(h.version, bl);
  // 最早未完成的事务号为服务端清理旧请求记录提供界限。
  encode(h.oldest_client_tid, bl);
  // 随请求传递客户端所见的元数据映射版本和请求标志。
  encode(h.mdsmap_epoch, bl);
  encode(h.flags, bl);

  // For old MDS daemons
  // 兼容槽仅保留重试和转发次数的低八位。
  __u8 num_retry = __u32(h.ext_num_retry);
  __u8 num_fwd = __u32(h.ext_num_fwd);
  // 即使后面有扩展计数，旧字段也必须占据原位置。
  encode(num_retry, bl);
  encode(num_fwd, bl);

  // 释放记录数决定消息后段有多少条附带的释放信息。
  encode(h.num_releases, bl);
  // 操作码决定接收端应如何解释后面的联合体。
  encode(h.op, bl);
  // 调用者身份与新版请求中单独传递的所有者身份分开编码。
  encode(h.caller_uid, bl);
  encode(h.caller_gid, bl);
  // 写入请求携带的 inode 号，再按固定布局复制整个参数区。
  encode(h.ino, bl);
  bl.append((char*)&h.args, sizeof(h.args));

  // 第二版起额外保留完整的三十二位计数，避免超过二百五十五后只剩低位。
  if (h.version >= 2) {
    encode(h.ext_num_retry, bl);
    encode(h.ext_num_fwd, bl);
  }

  // 第三版起写入整段请求头长度和独立的所有者身份。
  if (h.version >= 3) {
    // 长度取本端结构大小，包含已写出的共同前缀。
    __u32 struct_len = sizeof(struct ceph_mds_request_head);
    encode(struct_len, bl);
    // 允许所有者用户和组与发起请求的身份不同。
    encode(h.owner_uid, bl);
    encode(h.owner_gid, bl);

    /*
     * Please, add new fields handling here.
     * You don't need to check h.version as we do it
     * in decode(), because decode can properly skip
     * all unsupported fields if h.version >= 3.
     */
  }
}

// 按请求头自身的版本恢复字段，返回时游标应位于后续消息内容的起点。
void decode(struct ceph_mds_request_head& h, ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  // 记录头部起点，稍后把相对长度换算为缓冲链绝对偏移。
  unsigned struct_end = bl.get_off();

  // 先读取各版本共有的版本号、事务边界、映射版本和标志。
  decode(h.version, bl);
  decode(h.oldest_client_tid, bl);
  decode(h.mdsmap_epoch, bl);
  decode(h.flags, bl);
  // 兼容计数始终占用两个单字节槽位。
  decode(h.num_retry, bl);
  decode(h.num_fwd, bl);
  // 取回释放记录数及解释参数所需的操作码。
  decode(h.num_releases, bl);
  decode(h.op, bl);
  // 保留调用者身份，旧版还要用它补齐所有者字段。
  decode(h.caller_uid, bl);
  decode(h.caller_gid, bl);
  // 先取 inode 号，再按固定大小复制操作参数。
  decode(h.ino, bl);
  bl.copy(sizeof(h.args), (char*)&(h.args));

  // 新版优先使用完整计数，旧槽可能已经截断。
  if (h.version >= 2) {
    decode(h.ext_num_retry, bl);
    decode(h.ext_num_fwd, bl);
  } else {
    // 第一版只有窄计数，扩展到后续逻辑统一访问的字段。
    h.ext_num_retry = h.num_retry;
    h.ext_num_fwd = h.num_fwd;
  }

  // 只有第三版及之后才能从线上获得头长和独立所有者。
  if (h.version >= 3) {
    decode(h.struct_len, bl);
    // 声明长度从头部起点计算，不能从当前游标再加一次。
    struct_end += h.struct_len;

    // 分别恢复所有者的用户和组标识。
    decode(h.owner_uid, bl);
    decode(h.owner_gid, bl);
  } else {
    /*
     * client is old: let's take caller_{u,g}id as owner_{u,g}id
     * this is how it worked before adding of owner_{u,g}id fields.
     */
    // 缺少独立身份时沿用旧客户端以调用者为所有者的约定。
    h.owner_uid = h.caller_uid;
    h.owner_gid = h.caller_gid;
  }

  /* add new fields handling here */

  /*
   * From version 3 we have struct_len field.
   * It allows us to properly handle a case
   * when client send struct ceph_mds_request_head
   * bigger in size than MDS supports. In this
   * case we just want to skip all remaining bytes
   * at the end.
   *
   * See also DECODE_FINISH macro. Unfortunately,
   * we can't start using it right now as it will be
   * an incompatible protocol change.
   */
  // 仅有长度字段的版本允许跳过未知扩展。
  if (h.version >= 3) {
    // 已消费字节超出声明边界说明头部布局不一致，拒绝继续解析。
    if (bl.get_off() > struct_end)
      throw ::ceph::buffer::malformed_input(DECODE_ERR_PAST(__PRETTY_FUNCTION__));
    // 跳过本端不认识的尾部字段，使下一次读取从路径开始。
    if (bl.get_off() < struct_end)
      bl += struct_end - bl.get_off();
  }
}

// 把协议打开标志归并为客户端和元数据服务共用的文件模式。
int ceph_flags_to_mode(int flags)
{
	/* because CEPH_FILE_MODE_PIN is zero, so mode = -1 is error */
	// 零是有效的固定模式，因此用负值标记尚未匹配。
	int mode = -1;

	// 目录直接固定引用，不再叠加数据访问或延迟读写模式。
	if ((flags & CEPH_O_DIRECTORY) == CEPH_O_DIRECTORY)
		return CEPH_FILE_MODE_PIN;

	// 只看访问位，创建和截断等标志不决定读写方向。
	switch (flags & O_ACCMODE) {
	// 只写请求需要写模式。
	case CEPH_O_WRONLY:
		mode = CEPH_FILE_MODE_WR;
		break;
	// 只读编码可为零，必须按访问掩码整体匹配。
	case CEPH_O_RDONLY:
		mode = CEPH_FILE_MODE_RD;
		break;
	// 读写组合和访问位全置的情况都按双向访问处理。
	case CEPH_O_RDWR:
	case O_ACCMODE: /* this is what the VFS does */
		mode = CEPH_FILE_MODE_RDWR;
		break;
	}

	// 普通文件在基础模式上额外叠加延迟读写位。
	if (flags & CEPH_O_LAZY)
		mode |= CEPH_FILE_MODE_LAZY;

	return mode;
}

// 推导打开文件希望持有的能力集合，实际授权仍由元数据服务决定。
int ceph_caps_for_mode(int mode)
{
	// 即使不读写数据也需要固定 inode。
	int caps = CEPH_CAP_PIN;

	// 读模式要求共享文件状态、读取数据和缓存数据的能力。
	if (mode & CEPH_FILE_MODE_RD)
		caps |= CEPH_CAP_FILE_SHARED |
			CEPH_CAP_FILE_RD | CEPH_CAP_FILE_CACHE;
	// 写模式还请求缓冲写入以及文件、权限和扩展属性相关能力。
	if (mode & CEPH_FILE_MODE_WR)
		caps |= CEPH_CAP_FILE_EXCL |
			CEPH_CAP_FILE_WR | CEPH_CAP_FILE_BUFFER |
			CEPH_CAP_AUTH_SHARED | CEPH_CAP_AUTH_EXCL |
			CEPH_CAP_XATTR_SHARED | CEPH_CAP_XATTR_EXCL;
	// 延迟读写单独追加能力，可与读写模式并存。
	if (mode & CEPH_FILE_MODE_LAZY)
		caps |= CEPH_CAP_FILE_LAZYIO;

	return caps;
}

// 将本机打开标志转换成协议约定的数值，避免直接透传平台位布局。
int ceph_flags_sys2wire(int flags)
{
       // 从空集合开始，只输出明确映射的标志。
       int wire_flags = 0;

       // 访问方式互斥，先按组合值选择只读、只写或读写。
       switch (flags & O_ACCMODE) {
       case O_RDONLY:
               wire_flags |= CEPH_O_RDONLY;
               break;
       case O_WRONLY:
               wire_flags |= CEPH_O_WRONLY;
               break;
       case O_RDWR:
               wire_flags |= CEPH_O_RDWR;
               break;
       }
       // 清除已处理的访问位，余下选项逐位转换。
       flags &= ~O_ACCMODE;

#define ceph_sys2wire(a) if (flags & a) { wire_flags |= CEPH_##a; flags &= ~a; }

       // 依次映射创建、排他创建和截断语义。
       ceph_sys2wire(O_CREAT);
       ceph_sys2wire(O_EXCL);
       ceph_sys2wire(O_TRUNC);

       // 目录限制与禁止跟随符号链接分别保留。
       ceph_sys2wire(O_DIRECTORY);
       ceph_sys2wire(O_NOFOLLOW);

#undef ceph_sys2wire

       // 本机剩余未映射的标志不会进入协议结果。
       return wire_flags;
}
