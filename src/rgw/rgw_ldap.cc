// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_ldap.h"

#include "common/ceph_crypto.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "common/dout.h"
#include "common/safe_io.h"
#include <boost/algorithm/string.hpp>

#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 为目录查询账户读取绑定密码，用户提交的密码另由认证入口接收。
std::string parse_rgw_ldap_bindpw(CephContext* ctx)
{
  string ldap_bindpw;
  // 配置项保存的是密码文件路径。
  string ldap_secret = ctx->_conf->rgw_ldap_secret;

  // 未配置文件时保持空密码，交给绑定调用处理。
  if (ldap_secret.empty()) {
    ldout(ctx, 10)
      << __func__ << " LDAP auth no rgw_ldap_secret file found in conf"
      << dendl;
    } else {
      // FIPS zeroization audit 20191116: this memset is not intended to
      // wipe out a secret after use.
      // 预先清零缓冲区，为最长 1023 字节的内容保留终止符。
      char bindpw[1024];
      memset(bindpw, 0, 1024);
      // 只读取一次，返回值表示实际读取字节数或负错误码。
      int pwlen = safe_read_file("" /* base */, ldap_secret.c_str(),
				 bindpw, 1023);
      // 空文件或读取失败均不向结果字符串复制内容。
      if (pwlen > 0) {
        ldap_bindpw = bindpw;
        // 去掉首尾空白后可能得到空串，下一步取末字符依赖非空前提。
        boost::algorithm::trim(ldap_bindpw);
        if (ldap_bindpw.back() == '\n')
          ldap_bindpw.pop_back();
      }
      // 无论读取是否成功都擦除栈缓冲区，返回的字符串副本仍保留。
      ::ceph::crypto::zeroize_for_security(bindpw, sizeof(bindpw));
  }

  // 调用方取得查询连接使用的密码副本。
  return ldap_bindpw;
}

// 下方认证入口以用户编号构造查询，默认按配置属性匹配，微软目录分支改用专用属性。
// 自定义过滤器有用户名占位符时只替换首处，否则与属性匹配条件取交集。
// 互斥锁覆盖共享连接的子树搜索、用户绑定和结果释放，重连期间其他请求不能使用旧句柄。
// 仅搜索失败会在锁内重绑并重试一次，重绑返回值未单独检查。
// 搜索成功只取首个条目的完整名称，在临时连接上用请求密码绑定，随后释放名称和查询结果。
// 没有匹配项或用户绑定失败均不重试，最终将非成功状态统一映射为拒绝访问。
#if defined(HAVE_OPENLDAP)
namespace rgw {

  int LDAPHelper::auth(const std::string &uid, const std::string &pwd) {
    int ret;
    std::string filter;
    if (msad) {
      filter = "(&(objectClass=user)(sAMAccountName=";
      filter += uid;
      filter += "))";
    } else {
      /* openldap */
      if (searchfilter.empty()) {
        /* no search filter provided in config, we construct our own */
        filter = "(";
        filter += dnattr;
        filter += "=";
        filter += uid;
        filter += ")";
      } else {
        if (searchfilter.find("@USERNAME@") != std::string::npos) {
        /* we need to substitute the @USERNAME@ placeholder */
	  filter = searchfilter;
          filter.replace(searchfilter.find("@USERNAME@"), std::string("@USERNAME@").length(), uid);
        } else {
        /* no placeholder for username, so we need to append our own username filter to the custom searchfilter */
          filter = "(&(";
          filter += searchfilter;
          filter += ")(";
          filter += dnattr;
          filter += "=";
          filter += uid;
          filter += "))";
        }
      }
    }
    ldout(g_ceph_context, 12)
      << __func__ << " search filter: " << filter
      << dendl;
    char *attrs[] = { const_cast<char*>(dnattr.c_str()), nullptr };
    LDAPMessage *answer = nullptr, *entry = nullptr;
    bool once = true;

    lock_guard guard(mtx);

  retry_bind:
    ret = ldap_search_s(ldap, searchdn.c_str(), LDAP_SCOPE_SUBTREE,
			filter.c_str(), attrs, 0, &answer);
    if (ret == LDAP_SUCCESS) {
      entry = ldap_first_entry(ldap, answer);
      if (entry) {
	char *dn = ldap_get_dn(ldap, entry);
	ret = simple_bind(dn, pwd);
	if (ret != LDAP_SUCCESS) {
	  ldout(g_ceph_context, 10)
	    << __func__ << " simple_bind failed uid=" << uid
	    << "ldap err=" << ret
	    << dendl;
	}
	ldap_memfree(dn);
      } else {
	ldout(g_ceph_context, 12)
	  << __func__ << " ldap_search_s no user matching uid=" << uid
	  << dendl;
	ret = LDAP_NO_SUCH_ATTRIBUTE; // fixup result
      }
      ldap_msgfree(answer);
    } else {
      ldout(g_ceph_context, 5)
	<< __func__ << " ldap_search_s error uid=" << uid
	<< " ldap err=" << ret
	<< dendl;
      /* search should never fail--try to rebind */
      if (once) {
	rebind();
	once = false;
	goto retry_bind;
      }
    }
    return (ret == LDAP_SUCCESS) ? ret : -EACCES;
  } /* LDAPHelper::auth */
}

#endif /* defined(HAVE_OPENLDAP) */
