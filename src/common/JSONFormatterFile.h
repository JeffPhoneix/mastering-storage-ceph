// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "JSONFormatter.h"

#include <fstream>

namespace ceph {

  // 复用 JSON 的结构与转义逻辑，将编码结果直接写入文件。
  class JSONFormatterFile : public JSONFormatter {
public:
    // 构造时以截断模式打开路径，调用方可通过文件流检查打开结果。
    JSONFormatterFile(const std::string& path, bool pretty=false) :
      JSONFormatter(pretty),
      path(path),
      file(path, std::ios::out | std::ios::trunc)
    {
    }
    // 在文件成员析构关闭前收齐最后一个流字段。
    ~JSONFormatterFile() {
      flush();
    }

    // 满足基类刷新接口，输出仍留在文件中，传入的流不会收到副本。
    void flush(std::ostream& os) override {
      flush();
    }
    // 将暂存字段及文件流缓冲依次刷出。
    void flush() {
      // 先让基类把待写字符串转义到文件流。
      JSONFormatter::finish_pending_string();
      // 刷新流缓冲，不能据此断言数据已经持久化。
      file.flush();
    }

    // 从同一路径重新开始输出，原文件内容会被截断。
    void reset() override {
      // 先重置内存中的 JSON 层次与文本。
      JSONFormatter::reset();
      // 以新文件流替换原流，重新打开的结果由流状态反映。
      file = std::ofstream(path, std::ios::out | std::ios::trunc);
    }
    // 通过文件写位置报告长度，失败时可能返回负值。
    int get_len() const override {
      return file.tellp();
    }
    // 借出只读引用供调用者检查打开状态，不移交文件所有权。
    std::ofstream const& get_ofstream() const {
      return file;
    }

protected:
    // 将基类的括号、分隔符以及字段值统一引向文件。
    std::ostream& get_ss() override {
      return file;
    }

private:
    // 保存路径副本以便重置时重新打开。
    std::string path;
    // 文件由本对象持有，允许在常量方法中查询位置。
    mutable std::ofstream file; // mutable for get_len
  };

}

