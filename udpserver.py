# -*- coding: utf-8 -*-
"""
udpserver.py —— 实验 3《UDP socket 文件传输》接收端（server）

功能：
  1. 绑定 9001 端口，等待 client 发来的“头块”和“数据块”；
  2. 头块里带了文件名、总块数、文件总字节数，收到后按这个文件名新建文件；
  3. 数据块按块号写到文件的对应偏移处（seek 写），这样即使块乱序到达也能写对；
  4. 收到重复块（块号已经收过）时不重复写盘，只补发一次 ACK，并打印出来；
  5. L1 模式：不做确认、不去重，按到达顺序直接往文件里追加（对应 T2 的“不可靠版”）；
     L2 模式：每收到一个块就回 ACK，块号去重、按偏移写（对应 T3 的“可靠版”）。

用法：
  python udpserver.py                 # 默认：端口 9001，L2 模式
  python udpserver.py --mode L1       # L1（不可靠版）
  python udpserver.py --port 9001 --outdir .
"""

import argparse
import hashlib
import os
import struct
import time
from socket import *

# ---------------- 报文格式（和 udpclient.py 必须完全一致） ----------------
#  +---------+--------+----------+---------+----------------+
#  | MAGIC   | TYPE   | SEQ      | LEN     | PAYLOAD        |
#  | 2 bytes | 1 byte | 4 bytes  | 2 bytes | LEN bytes      |
#  +---------+--------+----------+---------+----------------+
#  MAGIC  : b'UD'，用来认自己家的报文（防止把别的程序的数据当成本协议的）
#  TYPE   : 1=头块(元信息)  2=数据块  3=ACK
#  SEQ    : 数据块号（从 0 开始）；头块用 0；ACK 里放“我收到的是第几块”
#  LEN    : PAYLOAD 的字节数（不含头部 9 字节）
MAGIC = b'UD'
T_HEADER, T_DATA, T_ACK = 1, 2, 3
HDR_FMT = '!2sBIH'
HDR_SIZE = struct.calcsize(HDR_FMT)        # 2+1+4+2 = 9 字节
CHUNK = 1024                                # 每块数据固定 1024 字节（实验要求）
ACK_HEADER = 0xFFFFFFFF                     # 头块的 ACK 用这个“块号”，和真实块号区分开


def pack_packet(typ, seq, payload=b''):
    """把一个报文打成字节串：9 字节头 + payload"""
    return struct.pack(HDR_FMT, MAGIC, typ, seq, len(payload)) + payload


def parse_packet(pkt):
    """拆包：返回 (type, seq, payload)；不是本协议的包返回 None"""
    if len(pkt) < HDR_SIZE:
        return None
    magic, typ, seq, length = struct.unpack(HDR_FMT, pkt[:HDR_SIZE])
    if magic != MAGIC:
        return None
    return typ, seq, pkt[HDR_SIZE:HDR_SIZE + length]


def md5_of(path):
    """算文件的 MD5，用来和 client 那边对比，验证“文件完整到达”"""
    h = hashlib.md5()
    with open(path, 'rb') as f:
        for piece in iter(lambda: f.read(65536), b''):
            h.update(piece)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--host', default='127.0.0.1')
    ap.add_argument('--port', type=int, default=9001)   # 真 server 的端口是 9001
    ap.add_argument('--mode', choices=['L1', 'L2'], default='L2')
    ap.add_argument('--outdir', default='received')
    args = ap.parse_args()

    os.makedirs(args.outdir, exist_ok=True)   # 收下来的文件放进 received 子目录，不弄坏原文件

    sock = socket(AF_INET, SOCK_DGRAM)
    sock.bind((args.host, args.port))                   # server 必须先 bind，再 recvfrom
    print('[server] 已在 %s:%d 监听，模式 %s' % (args.host, args.port, args.mode))

    # 一次传输的“会话状态”，收到新的头块就重置
    state = None       # 字典：文件名、总块数、总字节、已收块集合、文件句柄、重复计数等

    while True:
        pkt, addr = sock.recvfrom(65535)                # 缓冲区开大一点，免得把块截断
        parsed = parse_packet(pkt)
        if parsed is None:
            print('[server] 收到无法解析的报文，已忽略，长度', len(pkt))
            continue
        typ, seq, payload = parsed

        # ---------------- 头块：拿到文件名 / 总块数 / 文件大小 ----------------
        if typ == T_HEADER:
            total, fsize = struct.unpack('!II', payload[:8])   # 总块数、文件总字节
            fname = payload[8:].decode('utf-8')                # 文件名（UTF-8）
            out_path = os.path.join(args.outdir, os.path.basename(fname))
            fh = open(out_path, 'wb')
            state = {
                'name': os.path.basename(fname), 'path': out_path,
                'total': total, 'size': fsize,
                'got': set(),          # 已经收到的块号集合（用来判重复）
                'fh': fh, 'dup': 0, 'ooo': 0, 'printed_gap': False,
                't0': time.time(), 'done': False,
            }
            print('[server] 头块：文件名=%s 总块数=%d 文件大小=%d 字节' % (state['name'], total, fsize))
            if args.mode == 'L2':
                sock.sendto(pack_packet(T_ACK, ACK_HEADER), addr)   # 头块也要确认
            continue

        # ---------------- 数据块 ----------------
        if typ == T_DATA:
            if state is None:
                print('[server] 还没收到头块就来了数据块，丢弃：块号', seq)
                continue

            if args.mode == 'L1':
                # L1：不编号、不去重、不按偏移，来一块就往后追加一块（T2 用）
                state['fh'].write(payload)
                state['got'].add(seq)
                print('[server] L1 收到块 %d，长度 %d' % (seq, len(payload)))
                # 收齐了就收尾，并报 MD5 给报告用作对比
                if len(state['got']) == state['total'] and not state['done']:
                    state['fh'].flush()
                    state['fh'].close()
                    state['done'] = True
                    print('[server] ===== L1 接收结束 =====')
                    print('[server] 文件名 : %s，共 %d 块，用时 %.2f 秒'
                          % (state['name'], state['total'], time.time() - state['t0']))
                    print('[server] MD5    : %s' % md5_of(state['path']))
                continue

            # ---- L2：按块号去重 + 按偏移写 ----
            if seq in state['got']:
                # 重复块：多半是 client 超时重传了，或者是重复包
                state['dup'] += 1
                print('[server] 重复块 #%d：已经收过，不重写文件，只补发 ACK（累计重复 %d 次）'
                      % (seq, state['dup']))
                sock.sendto(pack_packet(T_ACK, seq), addr)      # 必须再 ACK，不然 client 一直重传
                continue

            # 乱序检测：如果收到的块号不是“到目前为止最小的未收块号”，说明有洞
            expected = len(state['got'])              # 已经连续收到的块数
            if seq != expected:
                state['ooo'] += 1
                print('[server] 乱序/跳块：期望 #%d，实际收到 #%d' % (expected, seq))

            state['fh'].seek(seq * CHUNK)             # 关键：写到该块在文件中的绝对位置
            state['fh'].write(payload)
            state['got'].add(seq)

            # 打印块号序列（报告 T4 要求抄一段），每块都打印块号
            print('[server] 收到块 #%d（%d 字节），累计 %d/%d'
                  % (seq, len(payload), len(state['got']), state['total']))

            sock.sendto(pack_packet(T_ACK, seq), addr)           # 回 ACK：我收到第 seq 块了

            # 全部收齐 → 收尾
            if len(state['got']) == state['total'] and not state['done']:
                state['fh'].flush()
                state['fh'].close()
                state['done'] = True
                print('[server] ===== 文件接收完成 =====')
                print('[server] 文件名 : %s' % state['name'])
                print('[server] 总块数 : %d（重复块 %d 个，乱序 %d 次）'
                      % (state['total'], state['dup'], state['ooo']))
                print('[server] 用时   : %.2f 秒' % (time.time() - state['t0']))
                print('[server] MD5    : %s' % md5_of(state['path']))
            continue

        # ---------------- ACK（server 不会收到 ACK，收到就忽略） ----------------
        print('[server] 收到未知类型报文 type=%d，已忽略' % typ)


if __name__ == '__main__':
    main()
