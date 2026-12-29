# -*- coding: utf-8 -*-
"""
udpclient.py —— 实验 3《UDP socket 文件传输》发送端（client）

功能：
  1. 以二进制方式读入文件（rb），按 1024 字节切成若干块；
  2. 先发“头块”告诉 server 文件名、总块数、文件总字节数，再逐块发送数据；
  3. L1 模式：只管发，不等 ACK、不重传（对应 T2）；
     L2 模式：停等 + 超时重传 —— 每发一块就等它的 ACK，2 秒等不到就重发，
              一直重发到收到 ACK 为止（对应 T3）；
  4. 结束时打印统计：发送块数、ACK 数、重传次数、总用时，以及本地文件 MD5。

用法（注意端口写 9000：那是 channel 的端口，channel 再转给 server 的 9001）：
  python udpclient.py data.txt                  # 默认 127.0.0.1:9000，L2
  python udpclient.py data.txt --mode L1        # L1（不可靠版）
  python udpclient.py data.txt --host 127.0.0.1 --port 9000
"""

import argparse
import hashlib
import os
import struct
import time
from socket import *

# ---------------- 报文格式（和 udpserver.py 必须完全一致） ----------------
#  +---------+--------+----------+---------+----------------+
#  | MAGIC   | TYPE   | SEQ      | LEN     | PAYLOAD        |
#  | 2 bytes | 1 byte | 4 bytes  | 2 bytes | LEN bytes      |
#  +---------+--------+----------+---------+----------------+
MAGIC = b'UD'
T_HEADER, T_DATA, T_ACK = 1, 2, 3
HDR_FMT = '!2sBIH'
HDR_SIZE = struct.calcsize(HDR_FMT)        # 9 字节
CHUNK = 1024                                # 每块 1024 字节
ACK_HEADER = 0xFFFFFFFF                     # 头块的“块号”，用来认出对头块的 ACK
TIMEOUT = 2.0                               # 固定 2 秒超时（实验要求）


def pack_packet(typ, seq, payload=b''):
    """打包一个报文：9 字节头 + payload"""
    return struct.pack(HDR_FMT, MAGIC, typ, seq, len(payload)) + payload


def parse_packet(pkt):
    """拆包；不是本协议的报文返回 None"""
    if len(pkt) < HDR_SIZE:
        return None
    magic, typ, seq, length = struct.unpack(HDR_FMT, pkt[:HDR_SIZE])
    if magic != MAGIC:
        return None
    return typ, seq, pkt[HDR_SIZE:HDR_SIZE + length]


def md5_of(path):
    """算文件 MD5，用来和 server 打印的值比对"""
    h = hashlib.md5()
    with open(path, 'rb') as f:
        for piece in iter(lambda: f.read(65536), b''):
            h.update(piece)
    return h.hexdigest()


def wait_ack(sock, want_seq):
    """等一个“块号为 want_seq”的 ACK。

    返回 True 表示等到了；返回 False 表示 2 秒超时（调用者据此重传）。
    期间收到的其它 ACK（比如上一块迟到的重复 ACK）直接丢弃，不影响当前这一块。
    """
    while True:
        try:
            data, _ = sock.recvfrom(65535)
        except timeout:
            return False
        r = parse_packet(data)
        if r is None:
            continue
        typ, seq, _payload = r
        if typ == T_ACK and seq == want_seq:
            return True
        # 其它情况：迟到的旧 ACK / 重复 ACK，忽略，继续等


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('file', help='要传送的文件，例如 data.txt')
    ap.add_argument('--host', default='127.0.0.1')
    ap.add_argument('--port', type=int, default=9000)     # 9000 是 channel 的监听端口
    ap.add_argument('--mode', choices=['L1', 'L2'], default='L2')
    args = ap.parse_args()

    # 1) 读文件并按 1024 字节切块（用 rb 二进制读，所以文本/图片/mp3 都能传）
    with open(args.file, 'rb') as f:
        data = f.read()
    blocks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)] or [b'']
    total = len(blocks)
    name = os.path.basename(args.file)
    print('[client] 文件 %s，%d 字节，切成 %d 块，模式 %s'
          % (name, len(data), total, args.mode))
    print('[client] 本地 MD5: %s' % md5_of(args.file))

    sock = socket(AF_INET, SOCK_DGRAM)
    sock.settimeout(TIMEOUT)
    addr = (args.host, args.port)

    # 2) 头块：告诉 server 文件名 / 总块数 / 总字节数
    header = pack_packet(T_HEADER, 0,
                         struct.pack('!II', total, len(data)) + name.encode('utf-8'))

    sent_blocks = 0      # 首次发送的数据块数
    acks = 0             # 收到的 ACK 个数（含头块的 ACK）
    retrans = 0          # 重传次数
    t0 = time.time()

    if args.mode == 'L1':
        # ---------------- L1：只管发，不等确认 ----------------
        sock.sendto(header, addr)
        for i, chunk in enumerate(blocks):
            sock.sendto(pack_packet(T_DATA, i, chunk), addr)   # 块间不加延时
            sent_blocks += 1
        time.sleep(0.5)                                        # 等一下让最后的包发完
        print('[client] L1 发送结束：发出 %d 块，未做确认与重传' % sent_blocks)
        return

    # ---------------- L2：停等 + 超时重传 ----------------
    sock.sendto(header, addr)
    while not wait_ack(sock, ACK_HEADER):
        retrans += 1
        print('[client] 头块 2 秒未确认，第 %d 次重传' % retrans)
        sock.sendto(header, addr)
    acks += 1
    print('[client] 头块已被 server 确认，开始逐块发送')

    for i, chunk in enumerate(blocks):
        pkt = pack_packet(T_DATA, i, chunk)
        sock.sendto(pkt, addr)
        sent_blocks += 1
        while True:
            if wait_ack(sock, i):
                acks += 1
                break
            # 超时：重传同一块，然后接着等（重传一次不够就再等再传）
            retrans += 1
            print('[client] 块 #%d 2 秒未确认，第 %d 次重传' % (i, retrans))
            sock.sendto(pkt, addr)

    elapsed = time.time() - t0
    print('[client] ===== 传输结束 =====')
    print('[client] 发送数据块数 : %d' % sent_blocks)
    print('[client] 收到 ACK 数  : %d（含头块 ACK 1 个）' % acks)
    print('[client] 重传次数     : %d' % retrans)
    print('[client] 总用时       : %.2f 秒' % elapsed)
    print('[client] 本地 MD5     : %s' % md5_of(args.file))


if __name__ == '__main__':
    main()
