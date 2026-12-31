#include "dout.h"

#include <iostream>

// 线程创建等紧急路径可直接传入以零结尾的消息，无需取得日志队列锁。
void dout_emergency(const char * const str)
{
  std::cerr << str;
  // 返回前显式刷新标准错误流，不向普通日志队列提交条目。
  std::cerr.flush();
}

// 直接使用字符串对象的长度输出，保留其中可能存在的零字节。
void dout_emergency(const std::string &str)
{
  std::cerr << str;
  // 在调用方继续执行错误收尾前请求刷新标准错误流。
  std::cerr.flush();
}
