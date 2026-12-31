#include <errno.h>
#include <winsock2.h>
#include <wincrypt.h>
#include <iphlpapi.h>
#include <ws2tcpip.h>
#include <ifaddrs.h>
#include <stdio.h>

#include "include/compat.h"

// 把 Windows 适配器快照展开为逐地址链表，成功后由调用者逐节点释放。
int getifaddrs(struct ifaddrs **ifap)
{
  int ret = 0;

  DWORD size, res = 0;
  // 第一次不提供缓冲区，同时询问两种地址族及前缀信息所需的字节数。
  res = GetAdaptersAddresses(
    AF_UNSPEC, GAA_FLAG_INCLUDE_PREFIX,
    NULL, NULL, &size);
  // 只有容量不足才按探测成功处理，其他结果统一报内存不足。
  if (res != ERROR_BUFFER_OVERFLOW) {
    errno = ENOMEM;
    return -1;
  }

  // 按系统返回的大小分配临时快照，此处未单独判断分配结果。
  PIP_ADAPTER_ADDRESSES adapter_addrs = (PIP_ADAPTER_ADDRESSES)malloc(size);
  // 第二次使用相同筛选条件填充快照，期间适配器列表仍可能变化。
  res = GetAdaptersAddresses(
    AF_UNSPEC, GAA_FLAG_INCLUDE_PREFIX,
    NULL, adapter_addrs, &size);
  // 读取失败直接报错，不重新探测容量，也未释放已分配的快照。
  if (res != ERROR_SUCCESS) {
    errno = ENOMEM;
    return -1;
  }

  // 空链表也可以是成功结果，例如没有处于运行状态的接口。
  struct ifaddrs *out_list_head = NULL;
  struct ifaddrs *out_list_curr;

  // 逐个检查适配器，同一适配器的多个单播地址会分别生成节点。
  for (PIP_ADAPTER_ADDRESSES curr_addrs = adapter_addrs;
       curr_addrs != NULL;
       curr_addrs = curr_addrs->Next) {
    // 只保留运行状态为启用的适配器，后续节点统一带有 IFF_UP。
    if (curr_addrs->OperStatus != 1)
      continue;

    // 沿当前适配器的单播链遍历，跳过没有单播地址的接口。
    for (PIP_ADAPTER_UNICAST_ADDRESS unicast_addrs = curr_addrs->FirstUnicastAddress;
         unicast_addrs != NULL;
         unicast_addrs = unicast_addrs->Next) {
      // 地址指针借自临时快照，返回前必须把所需内容复制到节点内。
      SOCKADDR* unicast_sockaddr = unicast_addrs->Address.lpSockaddr;
      // 下方只有 IPv4 和 IPv6 两种存储布局，其他地址族不进入结果。
      if (unicast_sockaddr->sa_family != AF_INET &&
          unicast_sockaddr->sa_family != AF_INET6)
        continue;
      // 每个节点单独分配并清零，未显式填充的字段保持零值。
      out_list_curr = (struct ifaddrs*)calloc(sizeof(*out_list_curr), 1);
      // 分配失败后不再生成新节点，转入公共退出路径。
      if (!out_list_curr) {
        errno = ENOMEM;
        ret = -1;
        goto out;
      }

      // 先把节点插到表头，结果顺序与遍历顺序相反。
      out_list_curr->ifa_next = out_list_head;
      out_list_head = out_list_curr;

      out_list_curr->ifa_flags = IFF_UP;
      // 回环接口额外设置标志，供地址选择方区分本地回环地址。
      if (curr_addrs->IfType == IF_TYPE_SOFTWARE_LOOPBACK)
        out_list_curr->ifa_flags |= IFF_LOOPBACK;

      // 三个对外指针都指向节点内部，释放系统快照不会使它们悬空。
      out_list_curr->ifa_addr = (struct sockaddr *) &out_list_curr->in_addrs;
      out_list_curr->ifa_netmask = (struct sockaddr *) &out_list_curr->in_netmasks;
      out_list_curr->ifa_name = out_list_curr->ad_name;

      // IPv4 需要把以位计的链路前缀长度展开为子网掩码。
      if (unicast_sockaddr->sa_family == AF_INET) {
        ULONG subnet_mask = 0;
        // 转换失败时当前节点已经挂到表头，以无可用数据结束枚举。
        if (ConvertLengthToIpv4Mask(unicast_addrs->OnLinkPrefixLength, &subnet_mask)) {
          errno = ENODATA;
          ret = -1;
          goto out;
        }
        // 地址和掩码各占一块内嵌空间，均按 IPv4 布局写入。
        struct sockaddr_in *addr4 = (struct sockaddr_in *) &out_list_curr->in_addrs;
        struct sockaddr_in *netmask4 = (struct sockaddr_in *) &out_list_curr->in_netmasks;
        // 同时设置地址族，使调用者能按相同类型解释两块存储。
        netmask4->sin_family = unicast_sockaddr->sa_family;
        addr4->sin_family = unicast_sockaddr->sa_family;
        // 分别复制转换后的掩码和原始单播地址，端口保持为零。
        netmask4->sin_addr.S_un.S_addr = subnet_mask;
        addr4->sin_addr = ((struct sockaddr_in*) unicast_sockaddr)->sin_addr;
      } else {
        // IPv6 复制完整地址结构，保留作用域编号，掩码存储仍为零。
        struct sockaddr_in6 *addr6 = (struct sockaddr_in6 *) &out_list_curr->in_addrs;
        (*addr6) = *(struct sockaddr_in6 *) unicast_sockaddr;
      }
      // 同一接口的节点共用该接口的发送链路速率，单位为比特每秒。
      out_list_curr->speed = curr_addrs->TransmitLinkSpeed;
      // TODO maybe use friendly name instead of adapter GUID
      // 将适配器名写入节点自带的定长数组，供接口名筛选使用。
      sprintf_s(out_list_curr->ad_name,
                sizeof(out_list_curr->ad_name),
                curr_addrs->AdapterName);
    }
  }
  ret = 0;
out:
  // 临时快照与返回链表分开分配，在此释放快照。
  free(adapter_addrs);
  // 中途出错且已有节点时只释放表头，后续节点未被遍历释放。
  if (ret && out_list_head)
    free(out_list_head);
  // 只有提供输出位置才会写回表头，调用者应在成功后接管整条链。
  else if (ifap)
    *ifap = out_list_head;

  return ret;
}

// 正常消费完地址列表后从表头逐个释放，空指针无需特殊处理。
void freeifaddrs(struct ifaddrs *ifa)
{
  while (ifa) {
    // 先保存后继再释放当前节点，内嵌地址、掩码和名称随之失效。
    struct ifaddrs *next = ifa->ifa_next;
    free(ifa);
    ifa = next;
  }
}
