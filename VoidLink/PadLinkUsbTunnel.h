//
//  PadLinkUsbTunnel.h
//  PadLink: Transparent USB-C (usbmuxd) TCP+UDP Multiplexing Tunnel for VoidLink/Moonlight
//

#ifndef PadLinkUsbTunnel_h
#define PadLinkUsbTunnel_h

#import <Foundation/Foundation.h>
#import <UIKit/UIKit.h>
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static const uint16_t kPadLinkTunnelPort = 47900;
static const uint32_t kPadLinkMaxPayload = 1024 * 1024;
static const uint8_t kPadLinkMsgTcpOpen = 0x01;
static const uint8_t kPadLinkMsgTcpData = 0x02;
static const uint8_t kPadLinkMsgTcpClose = 0x03;
static const uint8_t kPadLinkMsgUdpDatagram = 0x10;
static const uint8_t kPadLinkMsgPing = 0x20;
static const uint8_t kPadLinkMsgPong = 0x21;

@interface PadLinkUsbTunnel : NSObject
+ (instancetype)shared;
- (void)start;
@end

@implementation PadLinkUsbTunnel {
    BOOL _started;
    int _tunnelFd;
    pthread_mutex_t _writeMutex;
    pthread_mutex_t _tcpMapMutex;
    NSMutableDictionary<NSNumber *, NSNumber *> *_tcpFdByChannel;
    NSMutableDictionary<NSNumber *, NSNumber *> *_udpFdByPort;
    uint16_t _nextChannelId;
}

+ (instancetype)shared {
    static PadLinkUsbTunnel *instance = nil;
    static dispatch_once_t onceToken;
    dispatch_once(&onceToken, ^{
        instance = [[PadLinkUsbTunnel alloc] init];
    });
    return instance;
}

- (instancetype)init {
    self = [super init];
    if (self) {
        _started = NO;
        _tunnelFd = -1;
        pthread_mutex_init(&_writeMutex, NULL);
        pthread_mutex_init(&_tcpMapMutex, NULL);
        _tcpFdByChannel = [NSMutableDictionary dictionary];
        _udpFdByPort = [NSMutableDictionary dictionary];
        _nextChannelId = 1;
    }
    return self;
}

- (void)start {
    if (_started) return;
    _started = YES;

    dispatch_async(dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0), ^{
        [self startTunnelListener];
    });

    uint16_t tcpPorts[] = { 47984, 47989, 48010 };
    for (size_t i = 0; i < sizeof(tcpPorts) / sizeof(tcpPorts[0]); i++) {
        uint16_t port = tcpPorts[i];
        dispatch_async(dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0), ^{
            [self startLocalTcpForwarderOnPort:port];
        });
    }

    uint16_t udpPorts[] = { 47998, 47999, 48000, 48002, 48010 };
    for (size_t i = 0; i < sizeof(udpPorts) / sizeof(udpPorts[0]); i++) {
        uint16_t port = udpPorts[i];
        dispatch_async(dispatch_get_global_queue(QOS_CLASS_USER_INTERACTIVE, 0), ^{
            [self startLocalUdpForwarderOnPort:port];
        });
    }

    NSLog(@"[PadLinkUsbTunnel] Started USB tunnel listener on 127.0.0.1:%u", kPadLinkTunnelPort);
}

static int padlink_configure_tcp(int fd) {
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
    int bufSize = 2 * 1024 * 1024;
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bufSize, sizeof(bufSize));
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufSize, sizeof(bufSize));
    return 0;
}

static BOOL padlink_read_exact(int fd, uint8_t *buf, size_t len) {
    size_t got = 0;
    while (got < len) {
        ssize_t n = recv(fd, buf + got, len - got, 0);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            return NO;
        }
        got += (size_t)n;
    }
    return YES;
}

static BOOL padlink_write_all(int fd, const uint8_t *buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, buf + sent, len - sent, 0);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            return NO;
        }
        sent += (size_t)n;
    }
    return YES;
}

- (BOOL)sendFrameType:(uint8_t)type
            channelId:(uint16_t)channelId
           targetPort:(uint16_t)targetPort
              payload:(const uint8_t *)payload
           payloadLen:(uint32_t)payloadLen {
    uint8_t hdr[9];
    hdr[0] = type;
    hdr[1] = (uint8_t)(channelId & 0xFF);
    hdr[2] = (uint8_t)((channelId >> 8) & 0xFF);
    hdr[3] = (uint8_t)(targetPort & 0xFF);
    hdr[4] = (uint8_t)((targetPort >> 8) & 0xFF);
    hdr[5] = (uint8_t)(payloadLen & 0xFF);
    hdr[6] = (uint8_t)((payloadLen >> 8) & 0xFF);
    hdr[7] = (uint8_t)((payloadLen >> 16) & 0xFF);
    hdr[8] = (uint8_t)((payloadLen >> 24) & 0xFF);

    pthread_mutex_lock(&_writeMutex);
    int fd = _tunnelFd;
    BOOL ok = NO;
    if (fd >= 0) {
        ok = padlink_write_all(fd, hdr, sizeof(hdr));
        if (ok && payloadLen > 0 && payload != NULL) {
            ok = padlink_write_all(fd, payload, payloadLen);
        }
    }
    pthread_mutex_unlock(&_writeMutex);
    return ok;
}

- (void)startTunnelListener {
    int srv = socket(AF_INET, SOCK_STREAM, 0);
    if (srv < 0) return;

    int one = 1;
    setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    setsockopt(srv, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(kPadLinkTunnelPort);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (bind(srv, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(srv, 4) != 0) {
        NSLog(@"[PadLinkUsbTunnel] Failed to bind tunnel port %u (errno=%d)", kPadLinkTunnelPort, errno);
        close(srv);
        return;
    }

    while (YES) {
        struct sockaddr_in cliAddr;
        socklen_t cliLen = sizeof(cliAddr);
        int cli = accept(srv, (struct sockaddr *)&cliAddr, &cliLen);
        if (cli < 0) {
            if (errno == EINTR) continue;
            usleep(100000);
            continue;
        }

        padlink_configure_tcp(cli);
        NSLog(@"[PadLinkUsbTunnel] Windows USB bridge connected!");

        pthread_mutex_lock(&_writeMutex);
        int oldFd = _tunnelFd;
        _tunnelFd = cli;
        pthread_mutex_unlock(&_writeMutex);
        if (oldFd >= 0) {
            shutdown(oldFd, SHUT_RDWR);
            close(oldFd);
        }

        [self runTunnelReadLoopForFd:cli];

        pthread_mutex_lock(&_writeMutex);
        if (_tunnelFd == cli) {
            _tunnelFd = -1;
        }
        pthread_mutex_unlock(&_writeMutex);
        close(cli);
        [self closeAllTcpChannels];
        NSLog(@"[PadLinkUsbTunnel] Windows USB bridge disconnected.");
    }
}

- (void)runTunnelReadLoopForFd:(int)fd {
    uint8_t hdr[9];
    uint8_t *buf = (uint8_t *)malloc(kPadLinkMaxPayload);
    if (!buf) return;

    while (padlink_read_exact(fd, hdr, sizeof(hdr))) {
        uint8_t type = hdr[0];
        uint16_t channelId = (uint16_t)hdr[1] | ((uint16_t)hdr[2] << 8);
        uint16_t targetPort = (uint16_t)hdr[3] | ((uint16_t)hdr[4] << 8);
        uint32_t payloadLen = (uint32_t)hdr[5]
                            | ((uint32_t)hdr[6] << 8)
                            | ((uint32_t)hdr[7] << 16)
                            | ((uint32_t)hdr[8] << 24);

        if (payloadLen > kPadLinkMaxPayload) {
            break;
        }
        if (payloadLen > 0 && !padlink_read_exact(fd, buf, payloadLen)) {
            break;
        }

        if (type == kPadLinkMsgUdpDatagram) {
            NSNumber *udpFdNum = nil;
            @synchronized(_udpFdByPort) {
                udpFdNum = _udpFdByPort[@(targetPort)];
            }
            if (udpFdNum != nil && payloadLen > 0) {
                int ufd = udpFdNum.intValue;
                struct sockaddr_in dst;
                memset(&dst, 0, sizeof(dst));
                dst.sin_family = AF_INET;
                dst.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
                dst.sin_port = htons(channelId);
                sendto(ufd, buf, payloadLen, 0, (struct sockaddr *)&dst, sizeof(dst));
            }
        } else if (type == kPadLinkMsgTcpData) {
            int localFd = -1;
            pthread_mutex_lock(&_tcpMapMutex);
            NSNumber *n = _tcpFdByChannel[@(channelId)];
            if (n) localFd = n.intValue;
            pthread_mutex_unlock(&_tcpMapMutex);

            if (localFd >= 0 && payloadLen > 0) {
                if (!padlink_write_all(localFd, buf, payloadLen)) {
                    [self closeTcpChannel:channelId];
                }
            }
        } else if (type == kPadLinkMsgTcpClose) {
            [self closeTcpChannel:channelId];
        } else if (type == kPadLinkMsgPing) {
            [self sendFrameType:kPadLinkMsgPong channelId:0 targetPort:0 payload:NULL payloadLen:0];
        }
    }

    free(buf);
}

- (void)closeTcpChannel:(uint16_t)channelId {
    int fd = -1;
    pthread_mutex_lock(&_tcpMapMutex);
    NSNumber *n = _tcpFdByChannel[@(channelId)];
    if (n) {
        fd = n.intValue;
        [_tcpFdByChannel removeObjectForKey:@(channelId)];
    }
    pthread_mutex_unlock(&_tcpMapMutex);
    if (fd >= 0) {
        shutdown(fd, SHUT_RDWR);
        close(fd);
    }
}

- (void)closeAllTcpChannels {
    NSArray<NSNumber *> *fds = nil;
    pthread_mutex_lock(&_tcpMapMutex);
    fds = [_tcpFdByChannel allValues];
    [_tcpFdByChannel removeAllObjects];
    pthread_mutex_unlock(&_tcpMapMutex);
    for (NSNumber *n in fds) {
        int fd = n.intValue;
        if (fd >= 0) {
            shutdown(fd, SHUT_RDWR);
            close(fd);
        }
    }
}

- (void)startLocalTcpForwarderOnPort:(uint16_t)port {
    int srv = socket(AF_INET, SOCK_STREAM, 0);
    if (srv < 0) return;

    int one = 1;
    setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    setsockopt(srv, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (bind(srv, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(srv, 16) != 0) {
        NSLog(@"[PadLinkUsbTunnel] Failed to bind local TCP %u (errno=%d)", port, errno);
        close(srv);
        return;
    }

    while (YES) {
        int cli = accept(srv, NULL, NULL);
        if (cli < 0) {
            if (errno == EINTR) continue;
            usleep(50000);
            continue;
        }
        padlink_configure_tcp(cli);

        pthread_mutex_lock(&_tcpMapMutex);
        uint16_t ch = _nextChannelId++;
        if (ch == 0) ch = _nextChannelId++;
        _tcpFdByChannel[@(ch)] = @(cli);
        pthread_mutex_unlock(&_tcpMapMutex);

        if (![self sendFrameType:kPadLinkMsgTcpOpen channelId:ch targetPort:port payload:NULL payloadLen:0]) {
            [self closeTcpChannel:ch];
            continue;
        }

        dispatch_async(dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0), ^{
            uint8_t buf[65536];
            while (YES) {
                ssize_t n = recv(cli, buf, sizeof(buf), 0);
                if (n <= 0) {
                    if (n < 0 && errno == EINTR) continue;
                    break;
                }
                if (![self sendFrameType:kPadLinkMsgTcpData channelId:ch targetPort:port payload:buf payloadLen:(uint32_t)n]) {
                    break;
                }
            }
            [self sendFrameType:kPadLinkMsgTcpClose channelId:ch targetPort:port payload:NULL payloadLen:0];
            [self closeTcpChannel:ch];
        });
    }
}

- (void)startLocalUdpForwarderOnPort:(uint16_t)port {
    int ufd = socket(AF_INET, SOCK_DGRAM, 0);
    if (ufd < 0) return;

    int one = 1;
    setsockopt(ufd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    int bufSize = 4 * 1024 * 1024;
    setsockopt(ufd, SOL_SOCKET, SO_SNDBUF, &bufSize, sizeof(bufSize));
    setsockopt(ufd, SOL_SOCKET, SO_RCVBUF, &bufSize, sizeof(bufSize));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (bind(ufd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        NSLog(@"[PadLinkUsbTunnel] Failed to bind local UDP %u (errno=%d)", port, errno);
        close(ufd);
        return;
    }

    @synchronized(_udpFdByPort) {
        _udpFdByPort[@(port)] = @(ufd);
    }

    uint8_t *buf = (uint8_t *)malloc(65536);
    if (!buf) return;

    while (YES) {
        struct sockaddr_in src;
        socklen_t srcLen = sizeof(src);
        ssize_t n = recvfrom(ufd, buf, 65536, 0, (struct sockaddr *)&src, &srcLen);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            continue;
        }
        uint16_t srcPort = ntohs(src.sin_port);
        [self sendFrameType:kPadLinkMsgUdpDatagram
                  channelId:srcPort
                 targetPort:port
                    payload:buf
                 payloadLen:(uint32_t)n];
    }

    free(buf);
}

@end

#endif /* PadLinkUsbTunnel_h */
