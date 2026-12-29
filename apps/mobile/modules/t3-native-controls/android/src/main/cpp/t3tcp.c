#include <jni.h>
#include <linux/tcp.h>
#include <netinet/in.h>
#include <stddef.h>
#include <sys/socket.h>

JNIEXPORT jlongArray JNICALL
Java_expo_modules_t3nativecontrols_TcpStats_read(JNIEnv *env, jobject self, jint fd) {
  struct tcp_info info = {0};
  socklen_t size = sizeof(info);
  if (getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &size) != 0 ||
      size < offsetof(struct tcp_info, tcpi_segs_in) + sizeof(info.tcpi_segs_in)) {
    return NULL;
  }
  // Older Android kernels return only the prefix of tcp_info.
  const int sent = size >= offsetof(struct tcp_info, tcpi_bytes_retrans) + sizeof(info.tcpi_bytes_retrans);
  jlong values[] = {info.tcpi_bytes_acked, info.tcpi_bytes_received, info.tcpi_total_retrans,
                    info.tcpi_segs_out, info.tcpi_segs_in, info.tcpi_rtt,
                    sent ? (jlong)info.tcpi_bytes_sent : -1,
                    sent ? (jlong)info.tcpi_bytes_retrans : -1};
  jlongArray result = (*env)->NewLongArray(env, 8);
  if (result) (*env)->SetLongArrayRegion(env, result, 0, 8, values);
  return result;
}
