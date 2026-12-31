#include <windows.h>
#include <syslog.h>
#include "event_logging.h"
#include "common/code_environment.h"

// 进程内复用一个事件源句柄，本文件只注销竞争中多建的副本。
static HANDLE g_event_source = NULL;

// 首次写入时才尝试注册事件源，已有句柄可直接复用。
bool get_event_source()
{
  // 多个线程可能同时看到空值，最终归属由后面的原子交换决定。
  if (!g_event_source) {
    // 以当前进程名向本机事件日志注册，先把新句柄保存在当前线程。
    HANDLE temp = RegisterEventSourceA(NULL, get_process_name_cpp().c_str());
    // 注册失败让本次写入放弃，后续调用仍可尝试注册。
    if (!temp)
      return false;

    // 仅当全局槽位仍为空时发布新句柄，返回非空旧值说明已有线程抢先发布。
    if (InterlockedCompareExchangePointer(&g_event_source, temp, NULL)) {
      // There already was an event source, let's cleanup the one that we've
      // just created.
      // 只注销本线程未发布的句柄，保留共享句柄供其他写入者使用。
      DeregisterEventSource(temp);
    }
  }

  return true;
}

// 将日志级别映射为事件模板和类型，再提交一条窄字符串消息。
void write_event_log_entry(int level, const char* msg)
{
  // 没有可用事件源就丢弃本条消息，调用方仍负责释放文本。
  if (!get_event_source()) {
    return;
  }

  WORD type;
  DWORD event_id;
  switch (level) {
    // 调试消息使用成功事件模板。
    case LOG_DEBUG:
      event_id = SUCCESS_EVENTMSG;
      type = EVENTLOG_SUCCESS;
      break;

    // 普通信息和通知共用信息事件类型。
    case LOG_INFO:
    case LOG_NOTICE:
      event_id = INFO_EVENTMSG;
      type = EVENTLOG_INFORMATION_TYPE;
      break;

    // 警告使用独立模板，避免落入默认错误分支。
    case LOG_WARNING:
      event_id = WARN_EVENTMSG;
      type = EVENTLOG_WARNING_TYPE;
      break;

    // 其余级别统一作为错误上报。
    default:
      event_id = ERROR_EVENTMSG;
      type = EVENTLOG_ERROR_TYPE;
  }

  // 传入一个替换字符串且不附加二进制数据，未检查系统是否接受事件。
  ReportEventA(g_event_source, type,
	       0, event_id, NULL, 1, 0, &msg, NULL);
}

// 把变参日志格式化到本次调用独占的缓冲区，再交给事件日志接口。
void syslog(int priority, const char* format, ...)
{
  va_list args;
  va_start(args, format);

  // 先计算格式化所需的字节数，另留一个字节存放终止符。
  size_t length = (size_t)_vscprintf(format, args) + 1;

  char* buffer = (char*) malloc(length);
  // 分配失败也要结束变参访问，本条日志不会上报。
  if (NULL == buffer) {
    va_end(args);
    return;
  }

  // 限制正文最多占容量减一的字节数，此处未检查格式化返回值。
  vsnprintf_s(buffer, length, length - 1, format, args);
  va_end(args);

  // 去掉设施位后按优先级选择事件类型，调用返回后即可释放消息缓冲区。
  write_event_log_entry(LOG_PRI(priority), buffer);
  // 即使注册事件源失败，格式化缓冲区也在此归还。
  free(buffer);
}
