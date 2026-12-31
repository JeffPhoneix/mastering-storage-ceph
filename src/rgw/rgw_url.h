// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <string>
namespace rgw {
// parse a URL of the form: http|https|amqp|amqps|kafka://[user:password@]<host>[:port]
// 解析成功后主机串保留显式端口，用户和密码分别输出。
bool parse_url_authority(const std::string& url, std::string& host, std::string& user, std::string& password);
// 仅提取端点凭据，返回真时两个字段仍可为空。
bool parse_url_userinfo(const std::string& url, std::string& user, std::string& password);
// parse the host and port of a URL of the form: scheme://[user:password@]<host>[:port][/path]
// an IPv6 host is returned without the enclosing brackets. port is set to
// default_port when the URL does not specify one
// 解析失败或主机为空时返回假，并保留原输出。
bool parse_url_host_port(const std::string& url, std::string& host, uint16_t& port, uint16_t default_port);
}

