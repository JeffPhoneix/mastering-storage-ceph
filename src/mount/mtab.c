
/*
 * this code lifted from util-linux-ng, licensed GPLv2+,
 *
 *  git://git.kernel.org/pub/scm/utils/util-linux-ng/util-linux-ng.git
 *
 * whoever decided that each special mount program is responsible
 * for updating /etc/mtab should be spanked.
 *
 * <sage@newdream.net>
 */
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/vfs.h>
#include <time.h>
#include <mntent.h>
#include <stdarg.h>

// 本地路径展开仅用于挂载表的目录字段。
#include "mount/canonicalize.c"


/* Updating mtab ----------------------------------------------*/

/* Flag for already existing lock file. */
// 只有创建公共硬链接的进程才有权更新挂载表并删除锁名。
static int we_created_lockfile = 0;
// 持有公共锁文件的描述符，关闭后释放附着在该文件上的记录锁。
static int lockfile_fd = -1;

/* Flag to indicate that signals have been set up. */
// 信号处理方式属于整个进程，重复取锁时沿用首次安装的处理函数。
static int signals_have_been_setup = 0;

/* Ensure that the lock is released if we are interrupted.  */
extern char *strsignal(int sig);	/* not always in <string.h> */

// 空处理函数让已送达的闹钟信号有机会中断阻塞的记录锁请求。
static void
setlkw_timeout (int sig) {
     /* nothing, fcntl will fail anyway */
}

#define _PATH_MOUNTED "/etc/mtab"
#define _PATH_MOUNTED_LOCK "/etc/mtab~"
#define PROC_SUPER_MAGIC      0x9fa0

/* exit status - bits below are ORed */
#define EX_USAGE        1       /* incorrect invocation or permission */
#define EX_SYSERR       2       /* out of memory, cannot fork, ... */
#define EX_SOFTWARE     4       /* internal mount bug or wrong version */
#define EX_USER         8       /* user interrupt */
#define EX_FILEIO      16       /* problems writing, locking, ... mtab/fstab */
#define EX_FAIL        32       /* mount failure */
#define EX_SOMEOK      64       /* some mount succeeded */

// 锁协议出错时直接退出进程，此前成功的内核挂载不会随之撤销。
int die(int err, const char *fmt, ...) {
        va_list args;

        va_start(args, fmt);
        vfprintf(stderr, fmt, args);
        fprintf(stderr, "\n");
        va_end(args);

        exit(err);
}

// 收到由此处理函数接管的信号时以用户中断状态退出。
static void
handler (int sig) {
	die(EX_USER, "%s", strsignal(sig));
}

/* Remove lock file.  */
// 释放记录锁后再移除公共锁名，其他进程仍需自己创建链接才能写表。
void
unlock_mtab (void) {
	// 未抢到公共锁名的等待者不能替当前持有者删除它。
	if (we_created_lockfile) {
		close(lockfile_fd);
		lockfile_fd = -1;
		// 公共名称消失后，下一轮硬链接竞争才可能成功。
		unlink (_PATH_MOUNTED_LOCK);
		we_created_lockfile = 0;
	}
}

/* Create the lock file.
   The lock file will be removed if we catch a signal or when we exit. */
/* The old code here used flock on a lock file /etc/mtab~ and deleted
   this lock file afterwards. However, as rgooch remarks, that has a
   race: a second mount may be waiting on the lock and proceed as
   soon as the lock file is deleted by the first mount, and immediately
   afterwards a third mount comes, creates a new /etc/mtab~, applies
   flock to that, and also proceeds, so that the second and third mount
   now both are scribbling in /etc/mtab.
   The new code uses a link() instead of a creat(), where we proceed
   only if it was us that created the lock, and hence we always have
   to delete the lock afterwards. Now the use of flock() is in principle
   superfluous, but avoids an arbitrary sleep(). */

/* Where does the link point to? Obvious choices are mtab and mtab~~.
   HJLu points out that the latter leads to races. Right now we use
   mtab~.<pid> instead. Use 20 as upper bound for the length of %d. */
// 以进程号区分各自的源文件，所有更新者竞争同一个目标名称。
#define MOUNTLOCK_LINKTARGET		_PATH_MOUNTED_LOCK "%d"
#define MOUNTLOCK_LINKTARGET_LTH	(sizeof(_PATH_MOUNTED_LOCK)+20)

/*
 * The original mount locking code has used sleep(1) between attempts and
 * maximal number of attempts has been 5.
 *
 * There was very small number of attempts and extremely long waiting (1s)
 * that is useless on machines with large number of concurret mount processes.
 *
 * Now we wait few thousand microseconds between attempts and we have global
 * time limit (30s) rather than limit for number of attempts. The advantage
 * is that this method also counts time which we spend in fcntl(F_SETLKW) and
 * number of attempts is not so much restricted.
 *
 * -- kzak@redhat.com [2007-Mar-2007]
 */

/* maximum seconds between first and last attempt */
#define MOUNTLOCK_MAXTIME		30

/* sleep time (in microseconds, max=999999) between attempts */
#define MOUNTLOCK_WAITTIME		5000

// 用硬链接决定谁能追加挂载表，用文件记录锁减少竞争者的轮询。
void
lock_mtab (void) {
	int i;
	struct timespec waittime;
	struct timeval maxtime;
	char linktargetfile[MOUNTLOCK_LINKTARGET_LTH];

	// 首次取锁才设置信号处理函数，这一步不会解除调用者的信号屏蔽。
	if (!signals_have_been_setup) {
		int sig = 0;
		struct sigaction sa;

		sa.sa_handler = handler;
		sa.sa_flags = 0;
		sigfillset (&sa.sa_mask);

		// 按信号编号安装处理函数，遇到 SIGCHLD 即停止遍历。
		while (sigismember (&sa.sa_mask, ++sig) != -1
		       && sig != SIGCHLD) {
			// 闹钟用于打断等待，其他被接管的信号走退出路径。
			if (sig == SIGALRM)
				sa.sa_handler = setlkw_timeout;
			else
				sa.sa_handler = handler;
			sigaction (sig, &sa, (struct sigaction *) 0);
		}
		signals_have_been_setup = 1;
	}

	// 每次重试都复用当前进程专属的硬链接源文件名。
	snprintf(linktargetfile, sizeof(linktargetfile), MOUNTLOCK_LINKTARGET,
		 getpid ());

	// 创建仅属主可读写的源文件，失败时尚未取得公共锁名。
	i = open (linktargetfile, O_WRONLY|O_CREAT, S_IRUSR|S_IWUSR);
	if (i < 0) {
		int errsv = errno;
		/* linktargetfile does not exist (as a file)
		   and we cannot create it. Read-only filesystem?
		   Too many files open in the system?
		   Filesystem full? */
		die (EX_FILEIO, "can't create lock file %s: %s "
		     "(use -n flag to override)",
		     linktargetfile, strerror (errsv));
	}
	// 后续按文件名创建硬链接，无需持有源文件描述符。
	close(i);

	// 以首次尝试前的墙钟时间加 30 秒作为各轮共用的截止时间。
	gettimeofday(&maxtime, NULL);
	maxtime.tv_sec += MOUNTLOCK_MAXTIME;

	waittime.tv_sec = 0;
	// 把 5000 微秒换算成纳秒供竞争者短暂休眠。
	waittime.tv_nsec = (1000 * MOUNTLOCK_WAITTIME);

	/* Repeat until it was us who made the link */
	// 即使等到了记录锁也要重新竞争公共名称，防止旧文件和新文件各有写者。
	while (!we_created_lockfile) {
		struct timeval now;
		struct flock flock;
		int errsv, j;

		// 目标名已存在时硬链接创建失败，只有一个进程能原子地占用这个名字。
		j = link(linktargetfile, _PATH_MOUNTED_LOCK);
		errsv = errno;

		// 只有本轮创建链接成功才能结束竞争并进入写表阶段。
		if (j == 0)
			we_created_lockfile = 1;

		// 名称冲突可以等待，其他错误须删除自己的源文件并退出。
		if (j < 0 && errsv != EEXIST) {
			(void) unlink(linktargetfile);
			die (EX_FILEIO, "can't link lock file %s: %s "
			     "(use -n flag to override)",
			     _PATH_MOUNTED_LOCK, strerror (errsv));
		}

		// 打开此刻公共名称指向的文件，供创建者上锁或竞争者等待。
		lockfile_fd = open (_PATH_MOUNTED_LOCK, O_WRONLY);

		if (lockfile_fd < 0) {
			/* Strange... Maybe the file was just deleted? */
			int errsv = errno;
			gettimeofday(&now, NULL);
			// 若持有者刚删除锁名且尚未超时，清除所有权标记再抢一次。
			if (errno == ENOENT && now.tv_sec < maxtime.tv_sec) {
				we_created_lockfile = 0;
				continue;
			}
			// 无法继续等待时只清理自己的源文件。
			(void) unlink(linktargetfile);
			die (EX_FILEIO, "can't open lock file %s: %s "
			     "(use -n flag to override)",
			     _PATH_MOUNTED_LOCK, strerror (errsv));
		}

		// 从文件起点锁到末尾，长度零还覆盖以后扩展的区域。
		flock.l_type = F_WRLCK;
		flock.l_whence = SEEK_SET;
		flock.l_start = 0;
		flock.l_len = 0;

		// 创建者已独占公共名称，尝试非阻塞加锁以便其他进程等待。
		if (j == 0) {
			/* We made the link. Now claim the lock. */
			if (fcntl (lockfile_fd, F_SETLK, &flock) == -1) {
				/* proceed, since it was us who created the lockfile anyway */
			}
			// 公共硬链接仍引用同一文件，删除私有名称不会解除占用。
			(void) unlink(linktargetfile);
		} else {
			/* Someone else made the link. Wait. */
			gettimeofday(&now, NULL);
			// 按整秒检查剩余时间，已到期就放弃本轮等待。
			if (now.tv_sec < maxtime.tv_sec) {
				// 挂载主流程此时屏蔽了 SIGALRM，不能保证闹钟按时打断阻塞。
				alarm(maxtime.tv_sec - now.tv_sec);
				// 等待当前文件的写锁，失败则删除私有名称并以文件错误退出。
				if (fcntl (lockfile_fd, F_SETLKW, &flock) == -1) {
					int errsv = errno;
					(void) unlink(linktargetfile);
					die (EX_FILEIO, "can't lock lock file %s: %s",
					     _PATH_MOUNTED_LOCK, (errno == EINTR) ?
					     "timed out" : strerror (errsv));
				}
				// 记录锁已取得，取消本轮尚未触发的闹钟。
				alarm(0);

				// 给原持有者留出删除公共名称的时间再尝试创建链接。
				nanosleep(&waittime, NULL);
			} else {
				// 超时后保留别人的公共锁名，只撤销自己的竞争文件。
				(void) unlink(linktargetfile);
				die (EX_FILEIO, "Cannot create link %s\n"
				     "Perhaps there is a stale lock file?\n",
					 _PATH_MOUNTED_LOCK);
			}
			// 关闭旧描述符后再竞争，不能凭旧文件上的记录锁直接写表。
			close(lockfile_fd);
		}
	}
}

// 挂载流程返回成功后按需追加本地记录，写表失败不会触发卸载。
static void
update_mtab_entry(const char *spec, const char *node, const char *type,
		  const char *opts, int flags, int freq, int pass) {
	struct statfs buf;
	// 跟随挂载表路径检查实际文件系统，查询失败时放弃此次记账。
	int err = statfs(_PATH_MOUNTED, &buf);
	if (err) {
		printf("mount: can't statfs %s: %s", _PATH_MOUNTED,
		       strerror (err));
		return;
	}
	/* /etc/mtab is symbol link to /proc/self/mounts? */
	// 位于 procfs 的挂载表由内核维护，无需另行写入。
	if (buf.f_type == PROC_SUPER_MAGIC)
		return;

	// 只在选项指针为空时补 rw，已有空串也会原样保留。
	if (!opts)
		opts = "rw";

	struct mntent mnt;
	// 记录调用者提供的原始挂载源，保留用户输入的设备语法。
	mnt.mnt_fsname = strdup(spec);
	// 仅规范化本地挂载点，远端 CephFS 子路径仍属于挂载源。
	mnt.mnt_dir = canonicalize_path(node);
	mnt.mnt_type = strdup(type);
	// 直接保存最终选项串，此处没有从 flags 反推通用挂载标志。
	mnt.mnt_opts = strdup(opts);
	// 挂载调用方将备份频率和文件系统检查次序都传为零。
	mnt.mnt_freq = freq;
	mnt.mnt_passno = pass;

	FILE *fp;
	
	// 在锁外准备好记录，再串行执行打开、追加和关闭。
	lock_mtab();
	// 以追加方式保留其他挂载记录，打开失败也会进入统一清理。
	fp = setmntent(_PATH_MOUNTED, "a+");
	if (fp == NULL) {
		int errsv = errno;
		printf("mount: can't open %s: %s", _PATH_MOUNTED,
		       strerror (errsv));
	} else {
		// 写入失败只报告错误，函数没有向挂载调用方返回错误码。
		if ((addmntent (fp, &mnt)) == 1) {
			int errsv = errno;
			printf("mount: error writing %s: %s",
			      _PATH_MOUNTED, strerror (errsv));
		}
	}
	// 结束挂载表访问后才交出公共锁名。
	endmntent(fp);
	// 释放公共名称，让仍在等待的更新者重新竞争。
	unlock_mtab();

	// 记录中的字符串各有独立副本，不影响调用者随后清理挂载参数。
	free(mnt.mnt_fsname);
	free(mnt.mnt_dir);
	free(mnt.mnt_type);
	free(mnt.mnt_opts);
}
