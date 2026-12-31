#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <errno.h>
#include <sys/mount.h>
#include <stdbool.h>
#include <sys/mman.h>
#include <wait.h>
#include <cap-ng.h>
#include <getopt.h>

#include "common/module.h"
#include "common/secret.h"
#include "include/addr_parsing.h"
#include "mount.ceph.h"

#ifndef MS_RELATIME
# define MS_RELATIME (1<<21)
#endif

bool verboseflag = false;
// 模拟模式只跳过挂载系统调用，配置和挂载表流程仍可能执行。
bool fakeflag = false;
// 指定不记账时跳过整个挂载表更新过程。
bool skip_mtab_flag = false;
// 配置查询先筛选 msgr2 地址，显式 legacy 或自动回退会改为旧协议。
bool v2_addrs = true;
// 请求限制语法回退时还要检查内核是否声明支持新语法。
bool no_fallback = false;
// 记录传输模式是否来自用户，防止自动选择覆盖显式要求。
bool ms_mode_specified = false;
// 地址来源标记与地址字符串分开保存，旧设备语法会重设此标记。
bool mon_addr_specified = false;
// 用固定指针表示命令行未给出选项，解析时无需改写它。
static const char * const EMPTY_STRING = "";

/* TODO duplicates logic from kernel */
// 旧语法未指定身份时按 guest 查找客户端凭据。
#define CEPH_AUTH_NAME_DEFAULT "guest"

/* path to sysfs for ceph */
#define CEPH_SYS_FS_PATH "/sys/module/ceph/"
#define CEPH_SYS_FS_PARAM_PATH CEPH_SYS_FS_PATH"/parameters"

/*
 * mount support hint from kernel -- we only need to check
 * v2 support for catching bugs.
 */
// 通过参数文件是否存在判断内核是否声明支持新设备语法。
#define CEPH_V2_MOUNT_SUPPORT_PATH CEPH_SYS_FS_PARAM_PATH"/mount_syntax_v2"

// 自动选择新协议时追加此模式，改查旧协议时尝试移除。
#define CEPH_DEFAULT_V2_MS_MODE "prefer-crc"
#define CEPH_ENOTSUPP 524	/* kernel-internal, not in errno.h */

#include "mtab.c"

// 设备格式决定挂载源的拼法，与监视器的通信协议分别选择。
enum mount_dev_format {
  // 旧格式把监视器地址放在冒号前。
  MOUNT_DEV_FORMAT_OLD = 0,
  // 新格式把身份和文件系统写入源串，地址另走选项。
  MOUNT_DEV_FORMAT_NEW = 1,
};

// 一次挂载共用这份状态，参数解析、配置补全和语法回退依次修改它。
struct ceph_mount_info {
	// 通用挂载标志以位掩码单独传给内核。
	unsigned long	cmi_flags;
	// 客户端短名用于引用内核密钥，读取配置时另加 client. 前缀。
	char		*cmi_name;
	// 文件系统名在旧语法回退时转为 mds_namespace 选项。
	char		*cmi_fsname;
	// 集群标识可由设备串指定，也可从配置补齐。
	char		*cmi_fsid;
	// 远端子路径与本地挂载点分开保存，新语法允许等号后留空。
	char		*cmi_path;
	// 持有解析前的监视器列表，切换协议重新查询前须清空它。
	char		*cmi_mons;
	// 可选的配置文件路径只供子进程初始化客户端配置。
	char		*cmi_conf;
	// 动态选项串会在语法回退时原地删除或追加键值对。
	char		*cmi_opts;
	// 以字节为单位传给 safe_cat 的容量参数，与当前写入偏移分开。
	int		cmi_opts_len;
	// 内嵌缓冲区保存密钥文本或重挂载占位符，首字节为零表示尚未取得。
	char 		cmi_secret[SECRET_BUFSIZE];

	/* mount dev syntax format */
	// 记录输入设备格式，决定是否先尝试新语法。
	enum mount_dev_format format;
};

// 将选项内的斜杠分隔符改成地址解析器接受的逗号。
static void mon_addr_as_resolve_param(char *mon_addr)
{
	for (; *mon_addr; ++mon_addr)
		if (*mon_addr == '/')
			*mon_addr = ',';
}

// 选项本身用逗号分隔，地址列表嵌入单个选项时须改用斜杠。
static void resolved_mon_addr_as_mount_opt(char *mon_addr)
{
	for (; *mon_addr; ++mon_addr)
		if (*mon_addr == ',')
			*mon_addr = '/';
}

// 旧挂载源单独承载地址列表，可恢复逗号分隔。
static void resolved_mon_addr_as_mount_dev(char *mon_addr)
{
	for (; *mon_addr; ++mon_addr)
		if (*mon_addr == '/')
			*mon_addr = ',';
}

// 在挂载与记账期间统一屏蔽或解除屏蔽信号，保留陷阱和段错误信号。
static void block_signals (int how)
{
     sigset_t sigs;

     sigfillset (&sigs);
     sigdelset(&sigs, SIGTRAP);
     sigdelset(&sigs, SIGSEGV);
     // 调用者传入阻塞或解除阻塞操作，这里不保存原掩码。
     sigprocmask (how, &sigs, (sigset_t *) 0);
}

void mount_ceph_debug(const char *fmt, ...)
{
	if (verboseflag) {
		va_list args;

		va_start(args, fmt);
		vprintf(fmt, args);
		va_end(args);
	}
}

/*
 * append a key value pair option to option string.
 */
// 从调用者的字节偏移追加一个选项，并把新串尾位置交回调用者。
static void append_opt(const char *key, const char *value,
		       struct ceph_mount_info *cmi, int *pos)
{
	// 已有选项时才需要在新键之前插入分隔符。
	if (*pos != 0)
		*pos = safe_cat(&cmi->cmi_opts, &cmi->cmi_opts_len, *pos, ",");

	// 非空指针表示键值形式，即使值是空串也会保留等号。
	if (value) {
		*pos = safe_cat(&cmi->cmi_opts, &cmi->cmi_opts_len, *pos, key);
		*pos = safe_cat(&cmi->cmi_opts, &cmi->cmi_opts_len, *pos, "=");
		*pos = safe_cat(&cmi->cmi_opts, &cmi->cmi_opts_len, *pos, value);
	} else {
		// 无值的开关只写键名，避免改变内核看到的语法。
		*pos = safe_cat(&cmi->cmi_opts, &cmi->cmi_opts_len, *pos, key);
	}
}

/*
 * remove a key value pair from option string. caller should ensure that the
 * key value pair is separated by "=".
 */
// 切换挂载方式前原地移除一个键值项，调用者可取走非空值的副本。
static int remove_opt(struct ceph_mount_info *cmi, const char *key, char **value)
{
	// 从首次命中的子串开始检查，此处没有验证键名前的选项边界。
	char *key_start = strstr(cmi->cmi_opts, key);
	if (!key_start) {
		return -ENOENT;
	}

	/* key present -- try to split */
	char *key_sep = strstr(key_start, "=");
	// 缺少等号时无法分离值，保留原选项串。
	if (!key_sep) {
		return -ENOENT;
	}

	// 命中内容到等号之间必须与目标键相符，否则直接报告未找到。
	if (strncmp(key, key_start, key_sep - key_start) != 0) {
		return -ENOENT;
	}

	++key_sep;
	// 下一个逗号或串尾限定本项的值，地址内部此时使用斜杠。
	char *value_end = strstr(key_sep, ",");
	if (!value_end)
		value_end = key_sep + strlen(key_sep);

	// 需要复用地址时先复制再移动后缀，分配失败时原串仍完整。
	if (value_end != key_sep && value) {
		size_t len1 = value_end - key_sep;
		*value = strndup(key_sep, len1+1);
		if (!*value)
			return -ENOMEM;
		// 截去副本中可能一同复制的分隔逗号。
		(*value)[len1] = '\0';
	}

	/* purge it */
	size_t len2 = strlen(value_end);
	// 后面还有选项时把后缀连同结束符一起前移。
	if (len2) {
		++value_end;
		memmove(key_start, value_end, len2);
	} else {
                /* last kv pair - swallow the comma */
		// 末项分支向前检查逗号，读取前一字节要求键名之前有可读空间。
		if (*(key_start - 1) == ',') {
			--key_start;
		}
		*key_start = '\0';
	}

	return 0;
}

// 把短名复制到挂载状态中，避免依赖临时设备名缓冲区的寿命。
static void record_name(const char *name, struct ceph_mount_info *cmi)
{
	int name_pos = 0;
	int name_len = 0;

	name_pos = safe_cat(&cmi->cmi_name, &name_len, name_pos, name);
}

/*
 * parse old device string of format: <mon_addr>:/<path>
 */
// 按旧语法拆出监视器和绝对子路径，缺省身份在此补齐。
static int parse_old_dev(const char *dev_str, struct ceph_mount_info *cmi,
			 int *opt_pos)
{
	size_t len;
	char *mount_path;

	// 用冒号紧跟斜杠定位路径，避免把地址内部的冒号当成边界。
	mount_path = strstr(dev_str, ":/");
	if (!mount_path) {
		fprintf(stderr, "source mount path was not specified\n");
		return -EINVAL;
	}

	len = mount_path - dev_str;
	// 设备串携带地址时先释放选项给出的列表，再以设备串为准。
	if (len != 0) {
		free(cmi->cmi_mons);
		/* overrides mon_addr passed via mount option (if any) */
		cmi->cmi_mons = strndup(dev_str, len);
		if (!cmi->cmi_mons)
			return -ENOMEM;
		// 设备中的非空地址阻止自动切换到配置中的其他协议端点。
		mon_addr_specified = true;
	} else {
		/* reset mon_addr=<> mount option */
		// 空前缀只复位显式来源标记，已有的地址指针仍可能保留。
		mon_addr_specified = false;
	}

	// 跳过冒号但保留根斜杠作为远端路径的一部分。
	mount_path++;
	cmi->cmi_path = strdup(mount_path);
	if (!cmi->cmi_path)
		return -ENOMEM;
	// 没有 name 选项时才用默认短名查询配置和密钥。
	if (!cmi->cmi_name)
		record_name(CEPH_AUTH_NAME_DEFAULT, cmi);

	// 后续直接构造旧挂载源，跳过新语法尝试。
	cmi->format = MOUNT_DEV_FORMAT_OLD;
	return 0;
}

/*
 * parse new device string of format: name@<fsid>.fs_name=/path
 */
// 解析新式挂载源并核对客户端身份，把省略的集群标识留给配置补齐。
static int parse_new_dev(const char *dev_str, struct ceph_mount_info *cmi,
			 int *opt_pos)
{
	size_t len;
	char *name;
	char *name_end;
	char *dot;
	char *fs_name;

	// 缺少分界符才返回允许改试旧语法的专用错误。
	name_end = strstr(dev_str, "@");
	if (!name_end) {
		mount_ceph_debug("invalid new device string format\n");
		return -ENODEV;
	}

	len = name_end - dev_str;
	// 已出现分界符却没有用户名属于新语法错误，不能改按旧格式解释。
	if (!len) {
		fprintf(stderr, "missing <name> in device\n");
		return -EINVAL;
	}

	// 先截取以空字符结尾的临时短名，供身份比对和复制。
	name = (char *)alloca(len+1);
	memcpy(name, dev_str, len);
	name[len] = '\0';

	// 同时指定两处身份时必须一致，避免查找凭据和挂载使用不同用户。
	if (cmi->cmi_name && strcmp(cmi->cmi_name, name)) {
		fprintf(stderr, "mismatching ceph user in mount option and device string\n");
		return -EINVAL;
	}

	/* record name and store in option string */
	// 选项中没有身份时才保存设备中的短名并补入内核选项。
	if (!cmi->cmi_name) {
		record_name(name, cmi);
		append_opt("name", name, cmi, opt_pos);
	}

	++name_end;
	/* check if an fsid is included in the device string */
	// 即使省略集群标识，也要保留点号作为文件系统名的起点。
	dot = strstr(name_end, ".");
	if (!dot) {
		fprintf(stderr, "invalid device string format\n");
		return -EINVAL;
	}
	len = dot - name_end;
	// 两个分隔符相邻时不分配标识字符串，允许后续查询配置。
	if (len) {
		/* check if this _looks_ like a UUID */
		// 这里只检查 UUID 文本长度，不校验字符或连字符位置。
		if (len != CLUSTER_FSID_LEN - 1) {
			fprintf(stderr, "invalid device string format\n");
			return -EINVAL;
		}

		// 单独保存集群标识，防止配置查询覆盖显式输入。
		cmi->cmi_fsid = strndup(name_end, len);
		if (!cmi->cmi_fsid)
			return -ENOMEM;
	}

	++dot;
	// 等号分开文件系统名和可选子路径，缺少它就无法拆分。
	fs_name = strstr(dot, "=");
	if (!fs_name) {
		fprintf(stderr, "invalid device string format\n");
		return -EINVAL;
	}
	len = fs_name - dot;
	// 文件系统名不可留空，即使挂载根目录也要指定。
	if (!len) {
		fprintf(stderr, "missing <fs_name> in device\n");
		return -EINVAL;
	}
	// 保存名称供新源串重组或旧语法回退时使用。
	cmi->cmi_fsname = strndup(dot, len);
	if (!cmi->cmi_fsname)
		return -ENOMEM;

	++fs_name;
	// 空后缀保持路径指针为空，重组新源串时仍写出等号。
	if (strlen(fs_name)) {
		cmi->cmi_path = strdup(fs_name);
		if (!cmi->cmi_path)
			return -ENOMEM;
	}

	/* new-style dev - force using v2 addrs first */
	// 只有模式和地址都由程序选择时才补入默认传输模式。
	if (!ms_mode_specified && !mon_addr_specified)
	  append_opt("ms_mode", CEPH_DEFAULT_V2_MS_MODE, cmi,
		     opt_pos);

	// 解析完毕后标记为优先尝试新语法。
	cmi->format = MOUNT_DEV_FORMAT_NEW;
	return 0;
}

// 依据新语法解析结果决定能否改用旧解析器。
static int parse_dev(const char *dev_str, struct ceph_mount_info *cmi,
		     int *opt_pos)
{
	int ret;

	// 先解析带客户端身份的形式，复用选项阶段记录的短名。
	ret = parse_new_dev(dev_str, cmi, opt_pos);
	// 除缺少分界符外，新语法解析错误在此统一转成参数错误。
	if (ret < 0 && ret != -ENODEV)
		return -EINVAL;
	// 只有前一步返回缺少分界符的错误时才继续解析旧格式。
	if (ret)
		ret = parse_old_dev(dev_str, cmi, opt_pos);
	if (ret < 0)
		fprintf(stderr, "error parsing device string\n");
	return ret;
}

/* resolve monitor host and optionally record in option string.
 * use opt_pos to determine if the caller wants to record the
 * resolved address in mount option (c.f., mount_old_device_format).
 */
// 统一解析监视器地址，按调用阶段写入选项串或交回独立副本。
static int finalize_src(struct ceph_mount_info *cmi, int *opt_pos,
			char **resolved_addr)
{
	char *src;
        size_t len = strlen(cmi->cmi_mons);
        char *addr = alloca(len+1);

        // 在栈副本上转换分隔符，保留挂载状态中的原始地址。
        memcpy(addr, cmi->cmi_mons, len+1);
        mon_addr_as_resolve_param(addr);

	// 展开主机名为数字地址列表，解析失败就停止构造挂载源。
	src = resolve_addrs(addr);
	if (!src)
		return -1;

	mount_ceph_debug("mount.ceph: resolved to: \"%s\"\n", src);
	// 提供写入位置时把整个列表作为一个 mon_addr 选项追加。
	if (opt_pos) {
		resolved_mon_addr_as_mount_opt(src);
		append_opt("mon_addr", src, cmi, opt_pos);
	} else if (resolved_addr) {
                // 旧语法重新查址时直接交回逗号分隔的副本，由调用者释放。
                *resolved_addr = strdup(src);
        }
	// 两种输出都不再引用解析器返回的临时字符串。
	free(src);
	return 0;
}

// 子进程在读取配置前收缩能力集，保留读取文件和搜索目录所需的能力。
static int
drop_capabilities()
{
	// 将能力操作指向派生后的进程，父进程仍负责执行挂载。
	capng_setpid(getpid());
	// 先清空待应用的能力集合，再逐项加入保留的权限。
	capng_clear(CAPNG_SELECT_BOTH);
	// 允许集须包含稍后要启用的读取和目录搜索能力。
	if (capng_update(CAPNG_ADD, CAPNG_PERMITTED, CAP_DAC_READ_SEARCH)) {
		fprintf(stderr, "Unable to update permitted capability set.\n");
		return EX_SYSERR;
	}
	// 同时加入有效集，使读取配置和密钥文件时能实际使用该能力。
	if (capng_update(CAPNG_ADD, CAPNG_EFFECTIVE, CAP_DAC_READ_SEARCH)) {
		fprintf(stderr, "Unable to update effective capability set.\n");
		return EX_SYSERR;
	}
	// 任一步失败都向子进程返回错误，阻止它继续解析配置。
	if (capng_apply(CAPNG_SELECT_BOTH)) {
		fprintf(stderr, "Unable to apply new capability set.\n");
		return EX_SYSERR;
	}
	return 0;
}

/*
 * Attempt to fetch info from the local config file, if one is present. Since
 * this involves activity that may be dangerous for a privileged task, we
 * fork(), have the child drop privileges and do the processing and then hand
 * back the results via memory shared with the parent.
 */
// 子进程降权读取本地配置，父进程等待后只补齐仍缺少的挂载字段。
static int fetch_config_info(struct ceph_mount_info *cmi)
{
	int ret = 0;
	pid_t pid;
	struct ceph_config_info *cci;

	/* Don't do anything if we already have requisite info */
	// 密钥非空且地址和集群标识指针都已设置时无需再派生进程。
	if (cmi->cmi_secret[0] && cmi->cmi_mons && cmi->cmi_fsid)
		return 0;

	// 匿名共享映射初始为零，子进程可逐项写回不含进程私有指针的结果。
	cci = mmap((void *)0, sizeof(*cci), PROT_READ | PROT_WRITE,
		   MAP_ANONYMOUS | MAP_SHARED, -1, 0);
	// 映射失败时没有可供交接的区域，直接报告系统错误。
	if (cci == MAP_FAILED) {
		mount_ceph_debug("Unable to allocate memory: %s\n",
				 strerror(errno));
		return EX_SYSERR;
	}

	// 先建立共享区再派生进程，普通挂载状态的修改不会自动传回父进程。
	pid = fork();
	// 派生失败仍需走公共出口解除映射。
	if (pid < 0) {
		mount_ceph_debug("fork() failure: %s\n", strerror(errno));
		ret = EX_SYSERR;
		goto out;
	}

	if (pid == 0) {
		char *entity_name = NULL;
		int name_pos = 0;
		int name_len = 0;

		/* child */
		// 必须先成功收缩子进程权限，再接触客户端配置。
		ret = drop_capabilities();
		if (ret)
			exit(1);

		// 用短名拼出完整客户端实体名，供配置节和密钥环共同匹配。
		name_pos = safe_cat(&entity_name, &name_len, name_pos, "client.");
		name_pos = safe_cat(&entity_name, &name_len, name_pos, cmi->cmi_name);
		// 本轮协议标记决定共享区中返回哪一类监视器地址。
		mount_ceph_get_config_info(cmi->cmi_conf, entity_name, v2_addrs, cci);
		free(entity_name);
		// 子进程正常结束允许结果不完整，父进程逐字段检查。
		exit(0);
	} else {
		/* parent */
		// 等待子进程结束后再检查共享区，代码只检查状态字。
		pid = wait(&ret);
		// 非正常退出时放弃导入子进程可能只写了一半的结果。
		if (!WIFEXITED(ret)) {
			mount_ceph_debug("Child process terminated abnormally.\n");
			ret = EX_SYSERR;
			goto out;
		}
		ret = WEXITSTATUS(ret);
		// 正常退出但状态非零也按系统错误收尾。
		if (ret) {
			mount_ceph_debug("Child exited with status %d\n", ret);
			ret = EX_SYSERR;
			goto out;
		}

		/*
		 * Copy values from MAP_SHARED buffer to cmi if we didn't
		 * already find anything and we got something from the child.
		 */
		size_t len;
		// 选项或文件提供的密钥优先，只有本地为空才接收共享区文本。
		if (!cmi->cmi_secret[0] && cci->cci_secret[0]) {

			// 在固定字节范围内确认存在结束符，过长则停止后续导入。
			len = strnlen(cci->cci_secret, SECRET_BUFSIZE);
			if (len < SECRET_BUFSIZE) {
				// 连同结束符复制到父进程自己的内嵌缓冲区。
				memcpy(cmi->cmi_secret, cci->cci_secret, len + 1);
			} else {
				mount_ceph_debug("secret is too long (len=%zu max=%zu)!\n", len, SECRET_BUFSIZE);
        ret = EX_SYSERR;
        goto out;
			}
		}
		// 显式地址优先，子进程没找到匹配协议时继续保留空指针。
		if (!cmi->cmi_mons && cci->cci_mons[0]) {
			len = strnlen(cci->cci_mons, MON_LIST_BUFSIZE);
			// 地址列表必须在共享字段范围内结束，随后按独立副本持有。
			if (len < MON_LIST_BUFSIZE)
				cmi->cmi_mons = strndup(cci->cci_mons, len + 1);
		}
		// 设备未指定集群标识时只检查共享字符串长度，空串也能被复制。
		if (!cmi->cmi_fsid) {
			len = strnlen(cci->cci_fsid, CLUSTER_FSID_LEN);
			if (len < CLUSTER_FSID_LEN)
				cmi->cmi_fsid = strndup(cci->cci_fsid, len + 1);
		}
	}
out:
	// 父进程在成功或失败出口解除映射，已复制的字段继续随挂载状态存活。
	munmap(cci, sizeof(*cci));
	return ret;
}

/*
 * this one is partially based on parse_options() from cifs.mount.c
 */
// 将命令行选项分流到通用标志、助手私有字段和内核选项串。
static int parse_options(const char *data, struct ceph_mount_info *cmi,
			 int *opt_pos)
{
	char * next_keyword = NULL;
	char *name = NULL;

	// 未传选项时跳过原地切分，仍要在出口准备可追加的空串。
	if (data == EMPTY_STRING)
		goto out;

	mount_ceph_debug("parsing options: %s\n", data);

	// 每轮默认在本地消费当前项，只有显式取消跳过才会写回选项串。
	do {
		char * value = NULL;
		bool skip = true;

		/*  check if ends with trailing comma */
		// 尾逗号后的空段不应生成额外选项。
		if(*data == 0)
			break;
		// 切断当前项前记住下一项位置，后续即使改写键名也能继续遍历。
		next_keyword = strchr(data,',');

		/* temporarily null terminate end of keyword=value pair */
		if(next_keyword)
			*next_keyword++ = 0;

		/* temporarily null terminate keyword to make keyword and value distinct */
		// 只切开第一个等号，保留密钥编码等值内的其余等号。
		if ((value = strchr(data, '=')) != NULL) {
			*value = '\0';
			value++;
		}

		// 相反的通用选项按输入顺序置位或清位，最后一次选择生效。
		if (strcmp(data, "ro") == 0) {
			// 请求内核以只读方式挂载。
			cmi->cmi_flags |= MS_RDONLY;
		} else if (strcmp(data, "rw") == 0) {
			// 后出现的读写请求撤销先前的只读标志。
			cmi->cmi_flags &= ~MS_RDONLY;
		} else if (strcmp(data, "nosuid") == 0) {
			// 禁用挂载点上可执行文件的身份提升语义。
			cmi->cmi_flags |= MS_NOSUID;
		} else if (strcmp(data, "suid") == 0) {
			// 允许内核按通常规则解释文件的特殊身份位。
			cmi->cmi_flags &= ~MS_NOSUID;
		} else if (strcmp(data, "dev") == 0) {
			// 清除禁止使用设备节点的挂载限制。
			cmi->cmi_flags &= ~MS_NODEV;
		} else if (strcmp(data, "nodev") == 0) {
			// 禁止将挂载点内的设备文件解释为设备。
			cmi->cmi_flags |= MS_NODEV;
		} else if (strcmp(data, "noexec") == 0) {
			// 禁止从此挂载点直接执行程序。
			cmi->cmi_flags |= MS_NOEXEC;
		} else if (strcmp(data, "exec") == 0) {
			// 撤销前面的禁止执行要求。
			cmi->cmi_flags &= ~MS_NOEXEC;
                } else if (strcmp(data, "sync") == 0) {
                        // 通过通用挂载标志向内核请求同步写入语义。
                        cmi->cmi_flags |= MS_SYNCHRONOUS;
                } else if (strcmp(data, "remount") == 0) {
                        // 要求内核修改已有挂载的属性。
                        cmi->cmi_flags |= MS_REMOUNT;
                } else if (strcmp(data, "mandlock") == 0) {
                        // 请求设置通用强制锁标志。
                        cmi->cmi_flags |= MS_MANDLOCK;
		} else if ((strcmp(data, "nobrl") == 0) ||
			   (strcmp(data, "nolock") == 0)) {
			// 两种禁锁拼写在此只清除强制锁标志。
			cmi->cmi_flags &= ~MS_MANDLOCK;
		} else if (strcmp(data, "noatime") == 0) {
			// 抑制访问时间更新，减少读取导致的元数据修改。
			cmi->cmi_flags |= MS_NOATIME;
		} else if (strcmp(data, "nodiratime") == 0) {
			// 单独抑制目录的访问时间更新。
			cmi->cmi_flags |= MS_NODIRATIME;
		} else if (strcmp(data, "relatime") == 0) {
			// 将相对访问时间策略交给内核。
			cmi->cmi_flags |= MS_RELATIME;
		} else if (strcmp(data, "strictatime") == 0) {
			// 设置严格访问时间标志，此处不清除其他时间策略位。
			cmi->cmi_flags |= MS_STRICTATIME;
		} else if (strcmp(data, "noauto") == 0) {
			// 自动挂载策略由上层决定，不传入 Ceph 选项。
			/* ignore */
		} else if (strcmp(data, "_netdev") == 0) {
			// 网络依赖标记供上层安排挂载顺序。
			/* ignore */
		} else if (strcmp(data, "nofail") == 0) {
			// 上层可选择容忍失败，此处仍按实际挂载结果返回。
			/* ignore */
		} else if (strcmp(data, "fs") == 0) {
			// 文件系统别名必须带非空名称才能转换为内核选项。
			if (!value || !*value) {
				fprintf(stderr, "mount option fs requires a value.\n");
				return -EINVAL;
			}
			// 保留原值，只把键名转换为内核识别的命名空间参数。
			data = "mds_namespace";
			skip = false;
		} else if (strcmp(data, "nofallback") == 0) {
			// 记录回退限制，等新语法失败后再结合内核支持提示判断。
			no_fallback = true;
		} else if (strcmp(data, "secretfile") == 0) {
			int ret;

			// 缺少文件名时不能从本地读取凭据。
			if (!value || !*value) {
				fprintf(stderr, "keyword secretfile found, but no secret file specified\n");
				return -EINVAL;
			}
			// 读取首行密钥文本到内嵌缓冲区，文件路径不随选项转发。
			ret = read_secret_from_file(value, cmi->cmi_secret, sizeof(cmi->cmi_secret));
			// 显式密钥文件读取失败时终止解析，不再尝试配置中的密钥。
			if (ret < 0) {
				fprintf(stderr, "error reading secret file: %d\n", ret);
				return ret;
			}
		} else if (strcmp(data, "secret") == 0) {
			size_t len;

			// 显式传入空密钥会被视为参数错误。
			if (!value || !*value) {
				fprintf(stderr, "mount option secret requires a value.\n");
				return -EINVAL;
			}

			// 将末尾空字符计入字节数，拒绝无法完整复制的文本。
			len = strnlen(value, sizeof(cmi->cmi_secret)) + 1;
			if (len <= sizeof(cmi->cmi_secret)) {
				// 暂存凭据，待内核模块加载后再选择如何传递。
				memcpy(cmi->cmi_secret, value, len);
      } else {
				fprintf(stderr, "mount option secret is too long.\n");
				return -EINVAL;
      }
		} else if (strcmp(data, "conf") == 0) {
			// 指定配置选项时必须提供路径，不能用空值表示默认搜索。
			if (!value || !*value) {
				fprintf(stderr, "mount option conf requires a value.\n");
				return -EINVAL;
			}
			/* keep pointer to value */
			// 将路径复制给稍后降权读取配置的子进程使用。
			cmi->cmi_conf = strdup(value);
			if (!cmi->cmi_conf)
				return -ENOMEM;
		} else if (strcmp(data, "name") == 0) {
			// 客户端短名必须非空，后面还要拼接实体名前缀。
			if (!value || !*value) {
				fprintf(stderr, "mount option name requires a value.\n");
				return -EINVAL;
			}
			/* keep pointer to value */
			// 暂存最后一个短名供设备解析核对，同时保留传给内核的选项。
			name = value;
			skip = false;
		} else if (strcmp(data, "ms_mode") == 0) {
			// 显式模式不能为空，否则无法判定配置查询所需的协议。
			if (!value || !*value) {
				fprintf(stderr, "mount option ms_mode requires a value.\n");
				return -EINVAL;
			}
			/* Only legacy ms_mode needs v1 addrs */
			// 仅明确指定 legacy 时选取旧地址，其他非空模式都筛选第二版地址。
			v2_addrs = strcmp(value, "legacy");
			skip = false;
			// 保留用户选择，后续找不到匹配地址时不自动降级。
			ms_mode_specified = true;
		} else if (strcmp(data, "mon_addr") == 0) {
			/* monitor address to use for mounting */
			// 显式空地址列表不能作为自动发现的请求。
			if (!value || !*value) {
				fprintf(stderr, "mount option mon_addr requires a value.\n");
				return -EINVAL;
			}
			// 先保存未解析的列表，待设备串可能覆盖它后再统一解析。
			cmi->cmi_mons = strdup(value);
			if (!cmi->cmi_mons)
				return -ENOMEM;
			// 显式列表会影响是否自动追加默认传输模式。
			mon_addr_specified = true;
		} else {
			/* unrecognized mount options, passing to kernel */
			// 未识别的键仍交给内核判断，保留带值和无值两种形式。
			skip = false;
		}

		/* Copy (possibly modified) option to out */
		// 仅重新拼接需要转发的项，通用标志和私有参数已另行保存。
		if (!skip)
                        append_opt(data, value, cmi, opt_pos);
		// 下一轮从原参数中逗号之后的位置开始。
		data = next_keyword;
	} while (data);

out:
	/*
	 * set ->cmi_name conditionally -- this gets checked when parsing new
	 * device format. for old device format, ->cmi_name is set to default
	 * user name when name option is not passed in.
	 */
	// 未给出短名时保持空指针，由具体设备语法选择身份。
	if (name)
		record_name(name, cmi);
	if (cmi->cmi_opts)
		mount_ceph_debug("mount.ceph: options \"%s\".\n",  cmi->cmi_opts);

	// 即使全部选项都在本地消费，后续取长度和追加也需要有效字符串。
	if (!cmi->cmi_opts) {
		cmi->cmi_opts = strdup(EMPTY_STRING);
		if (!cmi->cmi_opts)
			return -ENOMEM;
	}
	return 0;
}


// 取出远端挂载源和本地目录，并把剩余开关分派给挂载流程。
static int parse_arguments(int argc, char *const *const argv,
		const char **src, const char **node, const char **opts)
{
	int opt = 0;
	static struct option long_options[] = {
		{ "help",    no_argument,        0,  'h' },
		{ "no-mtab", no_argument,        0,  'n' },
		{ "verbose", no_argument,        0,  'v' },
		{ "fake",    no_argument,        0,  'f' },
		{ "options", required_argument,  0,  'o' },
		{ 0,         0,                  0,  0   }
	};

	if (argc < 2) {
		// There were no arguments. Just show the usage.
		return 1;
	}
	if ((!strcmp(argv[1], "-h")) || (!strcmp(argv[1], "--help"))) {
		// The user asked for help.
		return 1;
	}

	// The first two arguments are positional
	// 缺少本地挂载点时按调用错误退出。
	if (argc < 3)
		return -EINVAL;
	// 保存原始源串供挂载表使用，内核调用会另行重组源串。
	*src = argv[1];
	*node = argv[2];

	// Parse the remaining options
	// 未遇到选项参数时让解析器识别固定空串指针。
	*opts = EMPTY_STRING;
	while ((opt = getopt_long(argc, argv, "hnvfo:",
					long_options, NULL)) != -1) {
		switch (opt) {
			case 'h' : // -h or --help
				return 1;
			case 'n' : // -n or --no-mtab
				// 只关闭挂载表更新，仍尝试系统调用。
				skip_mtab_flag = true;
				break;
			case 'v' : // -v or --verbose
				verboseflag = true;
				break;
			case 'f' : // -f or --fake
				// 模拟挂载仍经过配置、凭据和地址准备。
				fakeflag = true;
				break;
			case 'o' : // -o or --options
				// 重复提供选项参数时只有最后一串交给后续解析。
				*opts = optarg;
				break;
			default:
				// 无法识别的开关由主流程转换为用法错误。
				return -EINVAL;
		}
	}
	return 0;
}

/* modprobe failing doesn't necessarily prevent from working, so this
   returns void */
// 在添加内核密钥前尝试加载 Ceph 模块，失败后仍继续挂载流程。
static void modprobe(void)
{
	int r;

	r = module_load("ceph", NULL);
	if (r)
		printf("failed to load ceph kernel module (%d)\n", r);
}

static void usage(const char *prog_name)
{
	printf("usage: %s [src] [mount-point] [-n] [-v] [-o ceph-options]\n",
		prog_name);
	printf("options:\n");
	printf("\t-h, --help\tPrint this help\n");
	printf("\t-n, --no-mtab\tDo not update /etc/mtab\n");
	printf("\t-v, --verbose\tVerbose\n");
	printf("\t-f, --fake\tFake mount, do not actually mount\n");
	printf("ceph-options: refer to mount.ceph(8)\n");
	printf("\n");
}

/*
 * The structure itself lives on the stack, so don't free it. Just the
 * pointers inside.
 */
// 统一回收各阶段保存的堆字符串，零初始化使部分解析失败也能清理。
static void ceph_mount_info_free(struct ceph_mount_info *cmi)
{
	free(cmi->cmi_opts);
	free(cmi->cmi_name);
	free(cmi->cmi_fsname);
	free(cmi->cmi_fsid);
	free(cmi->cmi_path);
	free(cmi->cmi_mons);
	free(cmi->cmi_conf);
}

// 两种设备语法在此共用内核挂载入口，模拟模式直接返回零。
static int call_mount_system_call(const char *rsrc, const char *node, struct ceph_mount_info *cmi)
{
	int r = 0;
	// 仅在真正挂载时把本地目录、通用标志和 Ceph 选项交给内核。
	if (!fakeflag) {
		r = mount(rsrc, node, "ceph", cmi->cmi_flags, cmi->cmi_opts);
	}
	return r;
}

// 按客户端、集群、文件系统和子路径重建新式挂载源。
static int mount_new_device_format(const char *node, struct ceph_mount_info *cmi)
{
	int r;
	char *rsrc = NULL;
	int pos = 0;
	int len = 0;

	// 没有集群标识指针时直接失败，尚未进入内核。
	if (!cmi->cmi_fsid) {
		fprintf(stderr, "missing ceph cluster-id");
		return -EINVAL;
	}

	// 逐次沿用返回的字节偏移，把配置补出的集群标识也写入源串。
	pos = safe_cat(&rsrc, &len, pos, cmi->cmi_name);
	pos = safe_cat(&rsrc, &len, pos, "@");
	pos = safe_cat(&rsrc, &len, pos, cmi->cmi_fsid);
	pos = safe_cat(&rsrc, &len, pos, ".");
	pos = safe_cat(&rsrc, &len, pos, cmi->cmi_fsname);
	pos = safe_cat(&rsrc, &len, pos, "=");
	// 未指定子路径时让源串以等号结束。
	if (cmi->cmi_path)
		safe_cat(&rsrc, &len, pos, cmi->cmi_path);

	mount_ceph_debug("mount.ceph: trying mount with new device syntax: %s\n",
			 rsrc);
	if (cmi->cmi_opts)
		mount_ceph_debug("mount.ceph: options \"%s\" will pass to kernel\n",
				 cmi->cmi_opts);
	// 地址已在选项中，系统调用只需接收重建的新式源串。
	r = call_mount_system_call(rsrc, node, cmi);
	// 在释放临时源串前保存负错误码，供上层判断能否换用旧语法。
	if (r)
		r = -errno;
	free(rsrc);
	return r;
}

// 把地址从选项移回挂载源，并将新格式中的文件系统和集群信息转为选项。
static int mount_old_device_format(const char *node, struct ceph_mount_info *cmi)
{
	int r;
	int len = 0;
	int pos = 0;
	char *mon_addr = NULL;
	char *rsrc = NULL;

	// 先取出已解析的地址副本，避免在旧源串和选项中重复传递。
	r = remove_opt(cmi, "mon_addr", &mon_addr);
	// 无法移出地址时不能组装旧源串，直接终止本次尝试。
	if (r) {
		fprintf(stderr, "failed to switch using old device format\n");
		return -EINVAL;
	}

	/* if we reach here and still have a v2 addr, we'd need to
	 * refresh with v1 addrs, since we'll be not passing ms_mode
	 * with the old syntax.
	 */
	// 仅在地址和模式都由程序自动选择时才把第二版端点换成旧版端点。
	if (v2_addrs && !ms_mode_specified && !mon_addr_specified) {
		mount_ceph_debug("mount.ceph: switching to using v1 address with old syntax\n");
		v2_addrs = false;
		// 清除解析结果和原地址，避免配置补全沿用上一轮的列表。
		free(mon_addr);
		free(cmi->cmi_mons);
		mon_addr = NULL;
		cmi->cmi_mons = NULL;
		// 保留已有身份和凭据，按旧协议重新筛选配置中的监视器。
		fetch_config_info(cmi);
		// 配置查询仅尽力补全，实际是否取得旧版地址决定能否继续。
		if (!cmi->cmi_mons) {
			fprintf(stderr, "unable to determine (v1) mon addresses\n");
			return -EINVAL;
		}
		// 这次直接取得源串所需的地址副本，不再追加 mon_addr 选项。
		r = finalize_src(cmi, NULL, &mon_addr);
		// 无法解析替换地址时放弃旧语法挂载。
		if (r) {
			fprintf(stderr, "failed to resolve (v1) mon addresses\n");
			return -EINVAL;
		}
		// 换用旧端点后尝试删掉自动追加的传输模式。
		remove_opt(cmi, "ms_mode", NULL);
	}

	// 删除选项改变了串长，追加旧格式参数前须重新定位串尾。
	pos = strlen(cmi->cmi_opts);
        // 从新格式回退时将文件系统名移到命名空间选项。
        if (cmi->cmi_fsname)
                append_opt("mds_namespace", cmi->cmi_fsname, cmi, &pos);
	// 已知集群标识时仍将它传给内核以限定目标集群。
	if (cmi->cmi_fsid)
		append_opt("fsid", cmi->cmi_fsid, cmi, &pos);

	// 另从偏移零开始拼装独立的旧式源串。
	pos = 0;
	// 将从选项取出的斜杠分隔列表恢复为源串中的逗号分隔列表。
	resolved_mon_addr_as_mount_dev(mon_addr);
	pos = safe_cat(&rsrc, &len, pos, mon_addr);
	pos = safe_cat(&rsrc, &len, pos, ":");
	// 有子路径时紧接冒号追加，路径自身保留开头的斜杠。
	if (cmi->cmi_path)
		safe_cat(&rsrc, &len, pos, cmi->cmi_path);

	mount_ceph_debug("mount.ceph: trying mount with old device syntax: %s\n",
			 rsrc);
	if (cmi->cmi_opts)
		mount_ceph_debug("mount.ceph: options \"%s\" will pass to kernel\n",
				 cmi->cmi_opts);

	// 旧语法直接返回系统调用结果，调用结束即可释放地址和源串。
	r = call_mount_system_call(rsrc, node, cmi);
	free(mon_addr);
	free(rsrc);

	return r;
}

/*
 * check whether to fall-back to using old-style mount syntax (called
 * when new-style mount syntax fails). this is mostly to catch any
 * new-style (v2) implementation bugs in the kernel and is primarly
 * used in teuthology tests.
 */
// 新语法失败时判断是否允许进一步尝试旧语法。
static bool should_fallback()
{
	int ret;
	struct stat stbuf;

	// 默认允许上层继续检查错误码和集群标识。
	if (!no_fallback)
		return true;

	// 指定限制回退时只探测支持标记是否存在，不读取参数值。
	ret = stat(CEPH_V2_MOUNT_SUPPORT_PATH, &stbuf);
	if (ret) {
		mount_ceph_debug("mount.ceph: v2 mount support check returned %d\n",
				 errno);
		if (errno == ENOENT)
			mount_ceph_debug("mount.ceph: kernel does not support v2"
					 " syntax\n");
		/* fallback on *all* errors */
		// 任意探测错误都放行回退判断，包括找不到参数文件。
		return true;
	}

	fprintf(stderr, "mount.ceph: kernel BUG!\n");
	// 只有探测成功且用户要求限制回退时才拒绝再试旧语法。
	return false;
}

// 先选定可用的监视器地址，再按设备语法尝试挂载并决定是否记账。
static int do_mount(const char *dev, const char *node,
		    struct ceph_mount_info *cmi) {
	int pos = 0;
	int retval= -EINVAL;
	bool fallback = true;

        /* no v2 addresses available via config - try v1 addresses */
	// 自动发现没有取得第二版地址且用户未指定模式或地址时才改查旧协议。
	if (v2_addrs &&
	    !cmi->cmi_mons &&
	    !ms_mode_specified &&
	    !mon_addr_specified) {
		mount_ceph_debug("mount.ceph: switching to using v1 address\n");
		v2_addrs = false;
		// 这一轮仍可使用新设备语法，只改变配置筛选的端点类型。
		fetch_config_info(cmi);
		// 尝试移除自动模式，旧格式输入可能根本没有此项。
		remove_opt(cmi, "ms_mode", NULL);
	}

	// 两轮选择后仍无地址时直接返回参数错误，不进入系统调用。
	if (!cmi->cmi_mons) {
		fprintf(stderr, "unable to determine mon addresses\n");
		return -EINVAL;
	}

	// 追加地址前按当前选项串长度定位，计入此前添加的凭据选项。
	pos = strlen(cmi->cmi_opts);
	// 两种设备格式先共用解析结果，旧格式稍后再从选项中取出地址。
	retval = finalize_src(cmi, &pos, NULL);
	// 主机名解析失败发生在语法选择之前，不能靠更换设备格式重试。
	if (retval) {
		fprintf(stderr, "failed to resolve source\n");
		return -EINVAL;
	}

	// 预置失败值让旧格式输入直接进入下方的旧语法分支。
	retval = -1;
	if (cmi->format == MOUNT_DEV_FORMAT_NEW) {
		// 新格式优先尝试保留设备串中的身份和文件系统信息。
		retval = mount_new_device_format(node, cmi);
		if (retval)
			// 回退须获策略允许、返回参数错误且已有集群标识指针。
			fallback = (should_fallback() && retval == -EINVAL && cmi->cmi_fsid);
	}

	/* pass-through or fallback to old-style mount device */
	// 旧格式直接走这一步，新格式成功后不会重复挂载。
	if (retval && fallback)
		retval = mount_old_device_format(node, cmi);
	// 挂载尝试失败统一返回 EX_FAIL，下面按当前 errno 给出提示。
	if (retval) {
		retval = EX_FAIL;
		switch (errno) {
		case ENODEV:
			fprintf(stderr, "mount error: ceph filesystem not supported by the system\n");
			break;
		case EHOSTUNREACH:
			fprintf(stderr, "mount error: no mds (Metadata Server) is up. "
			"The cluster might be laggy, or you may not be authorized\n");
			break;
		default:
			fprintf(stderr, "mount error %d = %s\n", errno, strerror(errno));
		}
	}

	// 模拟模式也可能返回零，是否记账还要看用户是否关闭挂载表更新。
	if (!retval && !skip_mtab_flag) {
		// 保留原始设备串并配上最终选项，回退后的内核源串已释放。
		update_mtab_entry(dev, node, "ceph", cmi->cmi_opts, cmi->cmi_flags, 0, 0);
	}

	return retval;
}

// 优先按客户端短名引用内核密钥，按支持情况选择凭据的传递方式。
static int append_key_or_secret_option(struct ceph_mount_info *cmi)
{
	int pos = strlen(cmi->cmi_opts);

	// 本地无密钥且内核也查不到同名密钥时不追加认证选项。
	if (!cmi->cmi_secret[0] && !is_kernel_secret(cmi->cmi_name))
		return 0;

	// 有其他选项时先为即将写入的凭据参数补分隔符。
	if (pos)
		pos = safe_cat(&cmi->cmi_opts, &cmi->cmi_opts_len, pos, ",");

	/* when parsing kernel options (-o remount) we get '<hidden>' as the secret */
	// 重挂载返回的隐藏占位符不能用作密钥，跳过导入并直接引用名称。
	if (cmi->cmi_secret[0] && (strcmp(cmi->cmi_secret, "<hidden>") != 0)) {
		// 将 Base64 解码后的密钥加入进程密钥环，供本次内核挂载使用。
		int ret = set_kernel_secret(cmi->cmi_secret, cmi->cmi_name);
		if (ret < 0) {
			// 仅设备或系统调用不可用时才退回在选项中直接传递密钥。
			if (ret == -ENODEV || ret == -ENOSYS) {
				/* old kernel; fall back to secret= in options */
				pos = safe_cat(&cmi->cmi_opts,
					       &cmi->cmi_opts_len, pos,
					       "secret=");
				pos = safe_cat(&cmi->cmi_opts,
					       &cmi->cmi_opts_len, pos,
					       cmi->cmi_secret);
				// 已写入完整密钥后立即返回，避免再拼接同名引用。
				return 0;
			}
			fprintf(stderr, "adding ceph secret key to kernel failed: %s\n",
				ret == -CEPH_ENOTSUPP ?
				"key type not supported (aes256k needs Linux 7.0)" :
				strerror(-ret));
			// 其他导入错误交给主流程终止挂载，不切换为直接传值。
			return ret;
		}
	}

	// 已导入、已有同名密钥或收到隐藏占位符时，向内核传递短名引用。
	pos = safe_cat(&cmi->cmi_opts, &cmi->cmi_opts_len, pos, "key=");
	pos = safe_cat(&cmi->cmi_opts, &cmi->cmi_opts_len, pos, cmi->cmi_name);

	return 0;
}

// 将一次命令行请求转换为内核 Ceph 挂载，退出前释放本次解析状态。
int main(int argc, char *argv[])
{
	int opt_pos = 0;
	const char *dev, *node, *opts;
	int retval;
	// 零值表示尚无显式字段或通用标志，也允许错误出口释放部分结果。
	struct ceph_mount_info cmi = { 0 };

	// 先分离位置参数和开关，保留原始源串供最终记账。
	retval = parse_arguments(argc, argv, &dev, &node, &opts);
	if (retval) {
		usage(argv[0]);
		// 请求帮助按成功返回，参数缺失等调用错误返回 EX_USAGE。
		retval = (retval > 0) ? 0 : EX_USAGE;
		goto out;
	}

	// 先提取选项中的身份和协议偏好，设备解析随后据此检查冲突。
	retval = parse_options(opts, &cmi, &opt_pos);
	if (retval) {
		fprintf(stderr, "failed to parse ceph_options: %d\n", retval);
		retval = EX_USAGE;
		goto out;
	}

	// 设备串确定挂载语法，并补充或覆盖选项阶段取得的字段。
	retval = parse_dev(dev, &cmi, &opt_pos);
	if (retval) {
		fprintf(stderr, "unable to parse mount device string: %d\n", retval);
		retval = EX_USAGE;
		goto out;
	}

	/*
	 * We don't care if this errors out, since this is best-effort.
	 * note that this fetches v1 or v2 addr depending on @v2_addr
	 * flag.
	 */
	// 允许配置只补出部分字段，后续各阶段再按实际所需检查。
	fetch_config_info(&cmi);

	/* Ensure the ceph key_type is available */
	// 在尝试向内核添加 ceph 类型密钥前请求加载相应模块。
	modprobe();

	// 先准备凭据选项，无法导入且不允许兼容处理时不发起挂载。
	retval = append_key_or_secret_option(&cmi);
	if (retval) {
		fprintf(stderr, "couldn't append secret option: %d\n", retval);
		retval = EX_USAGE;
		goto out;
	}

	// 把挂载和可能的挂载表更新放在同一段信号屏蔽范围内。
	block_signals(SIG_BLOCK);
	// 由挂载流程决定是否切换地址协议、重试设备语法及追加记录。
	retval = do_mount(dev, node, &cmi);
	// 正常返回后解除这一组信号的屏蔽，再进入公共清理出口。
	block_signals(SIG_UNBLOCK);
out:
	// 解析失败与挂载返回共用清理路径，进程退出码沿用各阶段的结果。
	ceph_mount_info_free(&cmi);
	return retval;
}

