// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <boost/intrusive_ptr.hpp>
#include <mutex>
#include "include/ceph_assert.h" // boost header clobbers our assert.h

#include "rgw_coroutine.h"
#include "rgw_rest_conn.h"


// 拼接协程在源端解码和目标端准备请求之间传递的对象信息。
struct rgw_rest_obj {
  // 保留源对象名称及版本等键信息。
  rgw_obj_key key;
  // 正文字节数需由读端填入，单独调用 init 不会设置长度。
  uint64_t content_len;
  // 以响应头名为键保存可供目标端转换的属性。
  std::map<std::string, std::string> attrs;
  // 单独预留自定义属性表，默认解码只填充 attrs。
  std::map<std::string, std::string> custom_attrs;
  // 保存源对象元数据中解出的访问控制策略。
  RGWAccessControlPolicy acls;

  // 在发起读取前先固定源对象键，其他信息待响应到达后补齐。
  void init(const rgw_obj_key& _key) {
    key = _key;
  }
};

// 用简单协程提交出站资源读取，完成事件到达后再提取响应。
class RGWReadRawRESTResourceCR : public RGWSimpleCoroutine {
  // 包含首次在内最多尝试二十次，只有完成阶段返回指定内部错误才会重试。
  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;

  // 原始响应写入调用方提供的缓冲，无此参数的构造路径需重写取结果方法。
  bufferlist *result;
 protected:
  // 借用提供远端地址和请求签名密钥的连接。
  RGWRESTConn *conn;
  // 将每次新建的读取请求交给该 HTTP 管理器。
  RGWHTTPManager *http_manager;
  // 保存远端资源路径，供每次尝试重新构造请求。
  std::string path;
  // 复制查询参数，避免挂起后再访问调用方的参数数组。
  param_vec_t params;
  // 随读取请求提交的附加头，未提供时为空。
  param_vec_t extra_headers;
public:
  // 提交成功后持有操作，直到完成处理或提前清理。
  boost::intrusive_ptr<RGWRESTReadResource> http_op;
  // 原始读取把响应直接交给外部缓冲，无需解析业务对象。
  RGWReadRawRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                           RGWHTTPManager *_http_manager, const std::string& _path,
                           rgw_http_param_pair *params, bufferlist *_result)
    : RGWSimpleCoroutine(_cct, NUM_ENPOINT_IOERROR_RETRIES), result(_result), conn(_conn), http_manager(_http_manager),
    path(_path), params(make_param_list(params))
  {}

 // 供派生类自行保存结果指针，基类只准备请求参数。
 RGWReadRawRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                          RGWHTTPManager *_http_manager, const std::string& _path,
                          rgw_http_param_pair *params)
   : RGWSimpleCoroutine(_cct, NUM_ENPOINT_IOERROR_RETRIES), conn(_conn), http_manager(_http_manager),
    path(_path), params(make_param_list(params))
  {}

  // 从现成的键值序列复制附加请求头，结果由派生类接收。
  RGWReadRawRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                           RGWHTTPManager *_http_manager, const std::string& _path,
                           rgw_http_param_pair *params, param_vec_t &hdrs)
    : RGWSimpleCoroutine(_cct, NUM_ENPOINT_IOERROR_RETRIES), conn(_conn), http_manager(_http_manager),
      path(_path), params(make_param_list(params)),
      extra_headers(hdrs)
  {}

 // 将映射形式的头转换为请求使用的键值序列。
 RGWReadRawRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                          RGWHTTPManager *_http_manager, const std::string& _path,
                          rgw_http_param_pair *params,
                          std::map <std::string, std::string> *hdrs)
   : RGWSimpleCoroutine(_cct, NUM_ENPOINT_IOERROR_RETRIES), conn(_conn), http_manager(_http_manager),
    path(_path), params(make_param_list(params)),
    extra_headers(make_param_list(hdrs))
    {}


  // 协程提前销毁时释放尚未由完成路径取走的操作。
  ~RGWReadRawRESTResourceCR() override {
    request_cleanup();
  }

  // 每次尝试创建独立的读取对象，交由基类等待完成事件。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 依据连接和保存的路径、查询参数及附加头构造本次请求。
    auto op = boost::intrusive_ptr<RGWRESTReadResource>(
        new RGWRESTReadResource(conn, path, params, &extra_headers, http_manager));

    // 在提交前关联协程栈并分配事件编号。
    init_new_io(op.get());

    // 通过连接密钥发起异步读取，返回成功只表示提交成功。
    int ret = op->aio_read(dpp);
    // 提交阶段出错直接交给基类终止，不进入完成阶段重试。
    if (ret < 0) {
      log_error() << "failed to send http operation: " << op->to_str()
          << " ret=" << ret << std::endl;
      // 释放新建对象的初始引用，局部智能指针退出时再释放其引用。
      op->put();
      return ret;
    }
    // 将本轮操作留给恢复后的完成方法，局部指针不再持有它。
    std::swap(http_op, op); // store reference in http_op on success
    return 0;
  }



  // 默认等待路径检查传输和请求状态，成功才复制原始响应。
  virtual int wait_result(const DoutPrefixProvider* dpp) {
    return http_op->wait(dpp, result, null_yield);
  }

  // 在协程收到完成事件后提取结果并结清本次操作的引用。
  int request_complete() override {
    auto dpp = NoDoutPrefix{cct, ceph_subsys_rgw};
    // 通过虚方法选择原始缓冲或类型化结果的等待路径。
    int ret = wait_result(&dpp);

    // 先移走成员引用，后续清理不会重复释放本轮操作。
    auto op = std::move(http_op); // release ref on return
    // 失败时保留操作描述和 HTTP 状态，返回值供基类判定能否重试。
    if (ret < 0) {
      error_stream << "http operation failed: " << op->to_str()
                   << " status=" << op->get_http_status() << std::endl;
      // 失败分支也要平衡初始引用，再由局部指针完成释放。
      op->put();
      return ret;
    }
    // 正常完成同样交还初始引用，结果已写入外部对象。
    op->put();
    return 0;
  }

  // 回收未经过正常完成路径的读取操作。
  void request_cleanup() override {
    // 仅成员仍有值时才需同时释放初始引用和智能指针引用。
    if (http_op) {
      http_op->put();
      http_op = NULL;
    }
  }

};


// 沿用原始读取的发送流程，在完成阶段把响应解码到指定类型。
template <class T>
class RGWReadRESTResourceCR : public RGWReadRawRESTResourceCR {
  // 目标对象由调用方保持到解码完成。
  T *result;
 public:
 // 不附加请求头时只向基类传入路径和查询参数。
 RGWReadRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                       RGWHTTPManager *_http_manager, const std::string& _path,
                       rgw_http_param_pair *params, T *_result)
   : RGWReadRawRESTResourceCR(_cct, _conn, _http_manager, _path, params), result(_result)
  {}

  // 需要自定义请求头时交由基类复制，结果指针保留在本层。
  RGWReadRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                        RGWHTTPManager *_http_manager, const std::string& _path,
                        rgw_http_param_pair *params,
                        std::map <std::string, std::string> *hdrs,
                        T *_result)
    : RGWReadRawRESTResourceCR(_cct, _conn, _http_manager, _path, params, hdrs), result(_result)
  {}

  // 选取类型化等待重载，检查请求状态后解码响应 JSON。
  int wait_result(const DoutPrefixProvider* dpp) override {
    return http_op->wait(dpp, result, null_yield);
  }

};

// 为不同 HTTP 方法共用异步提交、响应提取和失败清理流程。
template <class T, class E = int>
class RGWSendRawRESTResourceCR: public RGWSimpleCoroutine {
  // 基类最多发起二十次尝试，提交失败不走完成阶段的重试分支。
  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;

 protected:
  // 每次创建发送操作时从连接取得端点和签名所需信息。
  RGWRESTConn *conn;
  // 借用负责推进异步传输的管理器。
  RGWHTTPManager *http_manager;
  // 由具体包装类指定的请求方法，如 PUT 或 POST。
  std::string method;
  // 在协程挂起期间持有目标资源路径。
  std::string path;
  // 保存构造时复制的查询参数。
  param_vec_t params;
  // 由属性映射生成的请求头副本，发送时使用这份序列。
  param_vec_t headers;
  // 保留原属性表指针，实际构造操作时传递的是 headers。
  std::map<std::string, std::string> *attrs;
  // 调用方提供的成功响应目标，具体等待重载决定如何填充。
  T *result;
  // 可选错误响应目标，有值时交给等待接口尝试解析错误内容。
  E *err_result;
  // 待发正文由 aio_send 交换到请求中，后续尝试不会在这里自动重建正文。
  bufferlist input_bl;
  // 保存构造参数，但下层发送时直接按缓冲长度设置发送字节数。
  bool send_content_length=false;
  // 跨越异步等待持有本轮已提交的发送操作。
  boost::intrusive_ptr<RGWRESTSendResource> http_op;

 public:
 // 接收已编码的正文，复制缓冲链和请求头供稍后提交。
 RGWSendRawRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                          RGWHTTPManager *_http_manager,
                          const std::string& _method, const std::string& _path,
                          rgw_http_param_pair *_params,
                          std::map<std::string, std::string> *_attrs,
                          bufferlist& _input, T *_result,
                          bool _send_content_length,
                          E *_err_result = nullptr)
   : RGWSimpleCoroutine(_cct, NUM_ENPOINT_IOERROR_RETRIES), conn(_conn), http_manager(_http_manager),
     method(_method), path(_path), params(make_param_list(_params)),
     headers(make_param_list(_attrs)), attrs(_attrs),
     result(_result), err_result(_err_result),
     input_bl(_input), send_content_length(_send_content_length) {}

  // 不传原始正文时保留空缓冲，派生类可在构造期间追加编码结果。
  RGWSendRawRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                          RGWHTTPManager *_http_manager,
                          const std::string& _method, const std::string& _path,
                          rgw_http_param_pair *_params, std::map<std::string, std::string> *_attrs,
                          T *_result, E *_err_result = nullptr)
   : RGWSimpleCoroutine(_cct, NUM_ENPOINT_IOERROR_RETRIES), conn(_conn), http_manager(_http_manager),
    method(_method), path(_path), params(make_param_list(_params)), headers(make_param_list(_attrs)), attrs(_attrs), result(_result),
    err_result(_err_result) {}

  // 析构时兜底释放尚未收尾的发送操作。
  ~RGWSendRawRESTResourceCR() override {
    request_cleanup();
  }

  // 从保存的方法和目标参数创建本轮异步发送操作。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 每轮重新构造请求，沿用已复制的查询参数及请求头。
    auto op = boost::intrusive_ptr<RGWRESTSendResource>(
        new RGWRESTSendResource(conn, method, path, params, &headers, http_manager));

    // 在请求可能产生完成通知前绑定协程栈。
    init_new_io(op.get());

    // 下层按当前正文长度配置请求，并交换取得正文缓冲。
    int ret = op->aio_send(dpp, input_bl);
    // 提交失败时不把操作留给等待路径。
    if (ret < 0) {
      ldpp_subdout(dpp, rgw, 0) << "ERROR: failed to send request" << dendl;
      // 交还初始引用，局部指针在返回时释放剩余引用。
      op->put();
      return ret;
    }
    // 成员接管已提交的操作，等待基类调度完成阶段。
    std::swap(http_op, op); // store reference in http_op on success
    return 0;
  }

  // 根据调用方是否需要结果选择等待接口，最终释放本轮操作。
  int request_complete() override {
    auto dpp = NoDoutPrefix{cct, ceph_subsys_rgw};
    int ret;
    // 任一结果指针存在都把二者传给等待重载，类型化成功解码会使用 result。
    if (result || err_result) {
      ret = http_op->wait(&dpp, result, null_yield, err_result);
    } else {
      // 未要求返回内容时仍需用临时缓冲接收响应并取得请求状态。
      bufferlist bl;
      ret = http_op->wait(&dpp, &bl, null_yield);
    }
    // 将持有权转到局部，确保退出后成员不再指向已完成操作。
    auto op = std::move(http_op); // release ref on return
    // 等待返回负值时保留 HTTP 状态并把错误传给基类。
    if (ret < 0) {
      error_stream << "http operation failed: " << op->to_str()
          << " status=" << op->get_http_status() << std::endl;
      lsubdout(cct, rgw, 5) << "failed to wait for op, ret=" << ret
          << ": " << op->to_str() << dendl;
      // 错误返回前释放初始引用，局部智能指针随后析构。
      op->put();
      return ret;
    }
    // 成功分支也需平衡创建时的初始引用。
    op->put();
    return 0;
  }

  // 清理提前中止时仍由成员持有的发送对象。
  void request_cleanup() override {
    // 正常完成已经移走指针，重复调用清理时不再释放。
    if (http_op) {
      http_op->put();
      http_op = NULL;
    }
  }
};

// 在通用发送协程上增加输入对象到 JSON 正文的转换。
template <class S, class T, class E = int>
class RGWSendRESTResourceCR : public RGWSendRawRESTResourceCR<T, E> {
 public:
  // 继承目标方法、路径及结果指针，在提交前同步完成序列化。
  RGWSendRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                           RGWHTTPManager *_http_manager,
                           const std::string& _method, const std::string& _path,
                        rgw_http_param_pair *_params, std::map<std::string, std::string> *_attrs,
                        S& _input, T *_result, E *_err_result = nullptr)
    : RGWSendRawRESTResourceCR<T, E>(_cct, _conn, _http_manager, _method, _path, _params, _attrs, _result, _err_result) {

    // 通过 JSON 格式器按 data 名称编码输入对象。
    JSONFormatter jf;
    encode_json("data", _input, &jf);
    std::stringstream ss;
    // 将格式器中的内容输出到流，取得待发送的文本。
    jf.flush(ss);
    //bufferlist bl;
    // 将生成的字节留在基类缓冲中，挂起后无需再借用输入对象。
    this->input_bl.append(ss.str());
  }

};

// 以 POST 提交结构化输入，响应和错误类型可分别指定。
template <class S, class T, class E = int>
class RGWPostRESTResourceCR : public RGWSendRESTResourceCR<S, T, E> {
public:
  // 固定请求方法并省略额外属性头，正文由上层模板编码。
  RGWPostRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                        RGWHTTPManager *_http_manager,
                        const std::string& _path,
                        rgw_http_param_pair *_params, S& _input,
                        T *_result, E *_err_result = nullptr)
    : RGWSendRESTResourceCR<S, T, E>(_cct, _conn, _http_manager,
                            "POST", _path,
                            _params, nullptr, _input,
                            _result, _err_result) {}
};

// 使用 PUT 发送调用方已准备好的字节链。
template <class T, class E = int>
class RGWPutRawRESTResourceCR: public RGWSendRawRESTResourceCR <T, E> {
 public:
  // 不附加属性头，直接传入原始正文及成功、错误结果目标。
  RGWPutRawRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                          RGWHTTPManager *_http_manager,
                          const std::string& _path,
                          rgw_http_param_pair *_params, bufferlist& _input,
                          T *_result, E *_err_result = nullptr)
    : RGWSendRawRESTResourceCR<T, E>(_cct, _conn, _http_manager, "PUT", _path,
                                  _params, nullptr, _input, _result, true, _err_result) {}

};

// 使用 POST 传输已编码内容并允许附加请求头。
template <class T, class E = int>
class RGWPostRawRESTResourceCR: public RGWSendRawRESTResourceCR <T, E> {
 public:
  // 把属性表和正文一并交给通用发送路径，无需再次编码。
  RGWPostRawRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                          RGWHTTPManager *_http_manager,
                          const std::string& _path,
                          rgw_http_param_pair *_params,
                          std::map<std::string, std::string> * _attrs,
                          bufferlist& _input,
                          T *_result, E *_err_result = nullptr)
    : RGWSendRawRESTResourceCR<T, E>(_cct, _conn, _http_manager, "POST", _path,
                                  _params, _attrs, _input, _result, true, _err_result) {}

};


// 将结构化对象编码为 JSON 后通过 PUT 提交。
template <class S, class T, class E = int>
class RGWPutRESTResourceCR : public RGWSendRESTResourceCR<S, T, E> {
public:
  // 无额外属性时传入空头表指针。
  RGWPutRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                        RGWHTTPManager *_http_manager,
                        const std::string& _path,
                        rgw_http_param_pair *_params, S& _input,
                        T *_result, E *_err_result = nullptr)
    : RGWSendRESTResourceCR<S, T, E>(_cct, _conn, _http_manager,
                                  "PUT", _path,
                                  _params, nullptr, _input,
                                  _result, _err_result) {}

  // 需要携带属性时由发送基类将映射复制为请求头。
  RGWPutRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                       RGWHTTPManager *_http_manager,
                       const std::string& _path,
                       rgw_http_param_pair *_params,
                       std::map<std::string, std::string> *_attrs,
                       S& _input, T *_result, E *_err_result = nullptr)
    : RGWSendRESTResourceCR<S, T, E>(_cct, _conn, _http_manager,
                                  "PUT", _path,
                                  _params, _attrs, _input,
                                  _result, _err_result) {}

};

// 删除远端资源时使用独立的无正文请求，仅向上层返回执行结果。
class RGWDeleteRESTResourceCR : public RGWSimpleCoroutine {
  // 删除请求也受简单协程的二十次总尝试上限约束。
  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;

  // 借用目标连接来选择端点和签署请求。
  RGWRESTConn *conn;
  // 管理异步删除请求的 HTTP 执行环境。
  RGWHTTPManager *http_manager;
  // 删除目标的资源路径副本。
  std::string path;
  // 保存目标查询参数，重新尝试时用于重建请求。
  param_vec_t params;

  // 持有本轮已提交的删除操作，直到取回状态或清理。
  boost::intrusive_ptr<RGWRESTDeleteResource> http_op;

public:
  // 复制资源定位信息，暂不发出删除请求。
  RGWDeleteRESTResourceCR(CephContext *_cct, RGWRESTConn *_conn,
                        RGWHTTPManager *_http_manager,
                        const std::string& _path,
                        rgw_http_param_pair *_params)
    : RGWSimpleCoroutine(_cct, NUM_ENPOINT_IOERROR_RETRIES), conn(_conn), http_manager(_http_manager),
      path(_path), params(make_param_list(_params))
  {}

  // 在协程提前销毁时释放未完成清理的请求引用。
  ~RGWDeleteRESTResourceCR() override {
    request_cleanup();
  }

  // 每次尝试创建新的 DELETE 操作并关联协程事件。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 删除请求沿用资源路径和查询参数，不附加自定义头。
    auto op = boost::intrusive_ptr<RGWRESTDeleteResource>(
        new RGWRESTDeleteResource(conn, path, params, nullptr, http_manager));

    // 在提交前准备完成通知所需的栈和事件编号。
    init_new_io(op.get());

    // 用空缓冲向通用发送接口表达零字节请求体。
    bufferlist bl;

    // 提交异步删除，远端结果仍要在完成阶段取得。
    int ret = op->aio_send(dpp, bl);
    // 提交失败直接返回，基类不会再阻塞等待该操作。
    if (ret < 0) {
      ldpp_subdout(dpp, rgw, 0) << "ERROR: failed to send DELETE request" << dendl;
      // 交还初始引用后由局部指针负责最后一次释放。
      op->put();
      return ret;
    }
    // 成功提交才把引用保留到协程恢复。
    std::swap(http_op, op); // store reference in http_op on success
    return 0;
  }

  // 接收并丢弃删除响应体，把等待结果交还基类。
  int request_complete() override {
    auto dpp = NoDoutPrefix{cct, ceph_subsys_rgw};
    bufferlist bl;
    // 用临时缓冲取得响应，删除接口只关心返回状态。
    int ret = http_op->wait(&dpp, &bl, null_yield);
    // 从成员移出引用，避免随后清理再次处理同一操作。
    auto op = std::move(http_op); // release ref on return
    // 出错时附上远端状态，保留返回码供基类决定后续动作。
    if (ret < 0) {
      error_stream << "http operation failed: " << op->to_str()
          << " status=" << op->get_http_status() << std::endl;
      lsubdout(cct, rgw, 5) << "failed to wait for op, ret=" << ret
          << ": " << op->to_str() << dendl;
      // 错误路径同时依赖显式释放初始引用和局部指针析构。
      op->put();
      return ret;
    }
    // 正常路径在局部指针销毁前交还初始引用。
    op->put();
    return 0;
  }

  // 为提前退出的删除请求补做引用清理。
  void request_cleanup() override {
    // 成员仍持有操作才释放并置空，后续析构可重复调用。
    if (http_op) {
      http_op->put();
      http_op = NULL;
    }
  }
};

// 在 HTTP 接收线程与读取协程之间暂存前置元数据和正文。
class RGWCRHTTPGetDataCB : public RGWHTTPStreamRWRequest::ReceiveCB {
  // 串行化回调追加与协程取走缓冲的操作，锁外查询不持有这把锁。
  ceph::mutex lock = ceph::make_mutex("RGWCRHTTPGetDataCB");
  // 借用协程环境向管理器投递可读通知。
  RGWCoroutinesEnv *env;
  // 需要被唤醒的调用协程，与请求关联到同一协程栈。
  RGWCoroutine *cr;
  // 借用读端拥有的请求，消费积压后通过它请求恢复接收。
  RGWHTTPStreamRWRequest *req;
  // 保存源请求的读取和控制事件标识。
  rgw_io_id io_id;
  // 尚未被读取协程取走的正文字节链。
  bufferlist data;
  // 按响应头指定的长度从流开头分离的元数据。
  bufferlist extra_data;
  // 前缀累计字节数等于声明长度时置位。
  bool got_all_extra_data{false};
  // 记录曾经请求暂停接收，本实现恢复调用后未清除此标记。
  bool paused{false};
  // 达到通知阈值后抑制重复通知，积压下降后才重新允许。
  bool notified{false};
public:
  // 取得请求的事件标识并向请求注册当前接收回调。
  RGWCRHTTPGetDataCB(RGWCoroutinesEnv *_env, RGWCoroutine *_cr, RGWHTTPStreamRWRequest *_req);

  // 消费输入并通过输出参数要求暂停后续接收，返回零表示本批已接收。
  int handle_data(bufferlist& bl, bool *pause) override;

  // 从正文队首转移至多 max 字节，积压下降后尝试恢复接收。
  void claim_data(bufferlist *dest, uint64_t max);

  // 返回前缀缓冲的引用，读端收齐后会接管其内容。
  bufferlist& get_extra_data() {
    return extra_data;
  }

  // 只判断是否还有正文，前置元数据不计入。
  bool has_data() {
    return (data.length() > 0);
  }

  // 允许读端区分前缀尚缺字节和已经可以解码。
  bool has_all_extra_data() {
    return got_all_extra_data;
  }
};


// 定义流式源端从启动到分批交付正文及属性的接口。
class RGWStreamReadResourceCRF {
protected:
  // 保存读取方法的挂起位置，下一次调用从该处恢复。
  boost::asio::coroutine read_state;

public:
  // 准备并启动源端请求，失败时停止拼接。
  virtual int init(const DoutPrefixProvider *dpp) = 0;
  // 按字节上限取数据，输出标志为真时调用方需保留缓冲并重入。
  virtual int read(const DoutPrefixProvider *dpp, bufferlist *data, uint64_t max, bool *need_retry) = 0; /* reentrant */
  // 从响应头和前置数据中提取目标端需要的对象信息。
  virtual int decode_rest_obj(const DoutPrefixProvider *dpp, std::map<std::string, std::string>& headers, bufferlist& extra_data) = 0;
  // 表示是否已进入能够提供属性的阶段。
  virtual bool has_attrs() = 0;
  // 将源响应头交给调用方，具体实现可移走内部内容。
  virtual void get_attrs(std::map<std::string, std::string> *attrs) = 0;
  // 允许经读接口销毁持有底层请求的实现。
  virtual ~RGWStreamReadResourceCRF() = default;
};

// 定义目标端准备请求、交付各批正文和等待结束的顺序。
class RGWStreamWriteResourceCRF {
protected:
  // 保存当前一批正文等待队列空间的位置。
  boost::asio::coroutine write_state;
  // 单独保存结束输入后等待最终响应的位置。
  boost::asio::coroutine drain_state;

public:
  // 由具体目标端准备请求对象。
  virtual int init() = 0;
  // 在提交前把源对象信息转换为发送长度和请求头。
  virtual void send_ready(const DoutPrefixProvider *dpp, const rgw_rest_obj& rest_obj) = 0;
  // 启动目标请求，正文仍可分批追加。
  virtual int send() = 0;
  // 交付当前缓冲，遇到背压时通过输出标志要求重入。
  virtual int write(bufferlist& data, bool *need_retry) = 0; /* reentrant */
  // 声明输入完毕并持续重入直到取得目标端完成结果。
  virtual int drain_writes(bool *need_retry) = 0; /* reentrant */

  // 通过写接口释放具体实现持有的传输资源。
  virtual ~RGWStreamWriteResourceCRF() = default;
};

// 把异步 HTTP 接收回调转换为拼接协程可重入的读取接口。
class RGWStreamReadHTTPResourceCRF : public RGWStreamReadResourceCRF {
  // 为请求收尾和解码错误提供网关上下文。
  CephContext *cct;
  // 访问当前栈和投递事件的协程管理器。
  RGWCoroutinesEnv *env;
  // 在数据不足时通过调用协程挂起所在栈。
  RGWCoroutine *caller;
  // 启动源端请求所用的 HTTP 管理器。
  RGWHTTPManager *http_manager;

  // 由派生类安装，读端析构时取消、等待并删除。
  RGWHTTPStreamRWRequest *req{nullptr};

  // 请求取得事件编号后才构造回调，保持其地址供请求使用。
  std::optional<RGWCRHTTPGetDataCB> in_cb;

  // 从回调取出的完整元数据前缀，独立于正文缓冲。
  bufferlist extra_data;

  // 读流程越过等待点后置位，供拼接协程检查。
  bool got_attrs{false};
  // 需要前缀时只在成功解码后置位，避免重复取走响应头。
  bool got_extra_data{false};

  // 限定为源请求的读取或控制事件，避免与写端混淆。
  rgw_io_id io_read_mask;

protected:
  // 由源端填充并在目标请求启动前传出的对象信息。
  rgw_rest_obj rest_obj;

  // 分片同步可指定只取源对象的一段字节。
  struct range_info {
    // 未设置时派生读端无需生成范围参数。
    bool is_set{false};
    // 范围起点在源对象中的字节偏移。
    uint64_t ofs;
    // 范围字节数，派生类据此计算包含末字节的终点。
    uint64_t size;
  } range;

  // 为派生读取实现保留的对象修改时间。
  ceph::real_time mtime;
  // 为派生读取实现保留的实体标签。
  std::string etag;

public:
  // 绑定读端依赖并预置源对象键，请求稍后由具体实现安装。
  RGWStreamReadHTTPResourceCRF(CephContext *_cct,
                               RGWCoroutinesEnv *_env,
                               RGWCoroutine *_caller,
                               RGWHTTPManager *_http_manager,
                               const rgw_obj_key& _src_key) : cct(_cct),
                                                                env(_env),
                                                                caller(_caller),
                                                                http_manager(_http_manager) {
    // 此时只知道源键，长度和属性要等响应解码。
    rest_obj.init(_src_key);
  }
  // 在接收回调成员销毁前结束并释放源请求。
  ~RGWStreamReadHTTPResourceCRF();

  // 关联协程栈并安装回调后提交已准备的请求。
  int init(const DoutPrefixProvider *dpp) override;
  // 区分等待读取事件和已交付正文两种返回情况。
  int read(const DoutPrefixProvider *dpp, bufferlist *data, uint64_t max, bool *need_retry) override; /* reentrant */
  // 默认复制响应头，特定源端可重写以解码前缀。
  int decode_rest_obj(const DoutPrefixProvider *dpp, std::map<std::string, std::string>& headers, bufferlist& extra_data) override;
  // 查询读流程的属性阶段标记。
  bool has_attrs() override;
  // 从当前请求取走响应头。
  void get_attrs(std::map<std::string, std::string> *attrs) override;
  // 查询请求结束状态，不包含回调缓冲是否为空。
  bool is_done();
  // 默认不解码前缀，要求源端元数据的实现需显式开启。
  virtual bool need_extra_data() { return false; }

  // 接管派生类创建的请求，须在基类初始化前设置。
  void set_req(RGWHTTPStreamRWRequest *r) {
    req = r;
  }

  // 将已准备的源对象信息交给目标端配置请求。
  rgw_rest_obj& get_rest_obj() {
    return rest_obj;
  }

  // 在发起范围读取前同时保存起点和长度。
  void set_range(uint64_t ofs, uint64_t size) {
    // 置位后派生读端才会使用下方两个字节参数。
    range.is_set = true;
    range.ofs = ofs;
    range.size = size;
  }
};

// 用 HTTP 待发队列和排空回调驱动流式写入。
class RGWStreamWriteHTTPResourceCRF : public RGWStreamWriteResourceCRF {
protected:
  // 供取消后等待和状态记录使用的上下文。
  CephContext *cct;
  // 用于绑定请求和通知写协程的共享环境。
  RGWCoroutinesEnv *env;
  // 队列满或等待最终结果时挂起的调用协程。
  RGWCoroutine *caller;
  // 启动目标端异步传输的管理器。
  RGWHTTPManager *http_manager;

  // 将阻塞标记的加锁范围限制在局部作用域。
  using lock_guard = std::lock_guard<std::mutex>;

  // 协调写端登记等待与发送回调检查、清除等待标记。
  std::mutex blocked_lock;
  // 队列满时置真，通知后清零，此处未指定初值。
  bool is_blocked;

  // 写端接管的目标请求，析构前需停止引用成员回调。
  RGWHTTPStreamRWRequest *req{nullptr};

  // 记录目标为分片上传时需要的上传会话和分片信息。
  struct multipart_info {
    // 默认为普通上传，设置分片信息后改用分片参数。
    bool is_multipart{false};
    // 标识各分片共同所属的上传会话。
    std::string upload_id;
    // 目标端请求使用的分片编号，设置前为零。
    int part_num{0};
    // 本片字节数，由设置分片信息的调用方提供。
    uint64_t part_size;
  } multipart;

  // 将请求发送队列的消耗通知转回持有等待状态的写端。
  class WriteDrainNotify : public RGWWriteDrainCB {
    // 借用包含本回调成员的写端实例。
    RGWStreamWriteHTTPResourceCRF *crf;
  public:
    // 在写端构造时绑定回调接收者。
    explicit WriteDrainNotify(RGWStreamWriteHTTPResourceCRF *_crf) : crf(_crf) {}
    // 参数是发送后仍在排队的字节数。
    void notify(uint64_t pending_size) override;
  } write_drain_notify_cb;

public:
  // 绑定协程环境和回调，具体目标请求稍后才创建。
  RGWStreamWriteHTTPResourceCRF(CephContext *_cct,
                               RGWCoroutinesEnv *_env,
                               RGWCoroutine *_caller,
                               RGWHTTPManager *_http_manager)
    : cct(_cct),
      env(_env),
      caller(_caller),
      http_manager(_http_manager),
      write_drain_notify_cb(this)
  {}
  // 取消并等待目标请求后再释放请求内存。
  virtual ~RGWStreamWriteHTTPResourceCRF();

  // 基类不创建目标请求，派生类须在提交前完成准备。
  int init() override {
    return 0;
  }
  // 默认按源对象长度和属性配置目标请求。
  void send_ready(const DoutPrefixProvider *dpp, const rgw_rest_obj& rest_obj) override;
  // 安装写入消耗回调后启动异步请求。
  int send() override;
  // 当队列达到窗口时先挂起，恢复后再交付本批。
  int write(bufferlist& data, bool *need_retry) override; /* reentrant */
  // 积压降到唤醒阈值以下时通知已阻塞的调用协程。
  void write_drain_notify(uint64_t pending_size);
  // 等待目标应答并提取响应头，最终返回请求完成码。
  int drain_writes(bool *need_retry) override; /* reentrant */

  // 默认忽略响应头，分片实现可在此保存实体标签。
  virtual void handle_headers(const std::map<std::string, std::string>& headers) {}

  // 接管目标请求，后续准备和发送均使用该实例。
  void set_req(RGWHTTPStreamRWRequest *r) {
    req = r;
  }

  // 由分片同步调用方在初始化目标请求前指定本片信息。
  void set_multipart(const std::string& upload_id, int part_num, uint64_t part_size) {
    // 启用分片路径并保存会话标识、编号和字节数。
    multipart.is_multipart = true;
    multipart.upload_id = upload_id;
    multipart.part_num = part_num;
    multipart.part_size = part_size;
  }
};

// 驱动一对 HTTP 读写端，逐批转发对象并等待目标端收尾。
class RGWStreamSpliceCR : public RGWCoroutine {
  // 用于记录拼接过程的网关上下文。
  CephContext *cct;
  // 保存构造时传入的管理器指针，实际提交由两端各自执行。
  RGWHTTPManager *http_manager;
  // 预留的地址字段，当前拼接流程由两端请求确定目标。
  std::string url;
  // 共享源端所有权，保留接收回调和跨批读取状态。
  std::shared_ptr<RGWStreamReadHTTPResourceCRF> in_crf;
  // 共享目标端所有权，使排空期间请求及通知回调保持有效。
  std::shared_ptr<RGWStreamWriteHTTPResourceCRF> out_crf;
  // 跨挂起点保留当前批次，写端接管后才能进入下一轮。
  bufferlist bl;
  // 当前阶段要求重入时为真，区别于重新发起 HTTP 请求。
  bool need_retry{false};
  // 成功提交目标请求后置位，后续批次无需再准备属性。
  bool sent_attrs{false};
  // 累加读出的正文字节数，不能据此确定远端写入成功。
  uint64_t total_read{0};
  // 保存跨越让出点的读写返回值，与协程自身的 retcode 分开。
  int ret{0};
public:
  // 保存两端共享引用，由首次调度启动源端。
  RGWStreamSpliceCR(CephContext *_cct, RGWHTTPManager *_mgr,
                    std::shared_ptr<RGWStreamReadHTTPResourceCRF>& _in_crf,
                    std::shared_ptr<RGWStreamWriteHTTPResourceCRF>& _out_crf);
  // 释放共享引用，端点实际销毁取决于其他持有者。
  ~RGWStreamSpliceCR();

  // 驱动读取、一次性提交目标请求、分批写入和最终排空。
  int operate(const DoutPrefixProvider *dpp) override;
};
