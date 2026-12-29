# test_client.py —— T0 自检客户端：发一句 hello 给 channel(9000)，看能不能收到回声
# 运行：python test_client.py
import socket

c = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
c.settimeout(2)                                     # 2 秒收不到就报错，免得一直卡住
c.sendto(b"hello", ("127.0.0.1", 9000))             # 注意：发给 channel 的 9000，不是 server 的 9001
print("收到回声:", c.recvfrom(1024))                # 能打印出 b'hello' 就说明整条链路通了
