# echo.py —— T0 自检用的“回声服务器”：收到什么就原样回什么
# 运行：python echo.py      （先跑它，再跑 channel.py，最后跑 test_client.py）
import socket

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(("127.0.0.1", 9001))          # 监听 9001，等 channel 转发过来
print("echo server 已启动，监听 127.0.0.1:9001")

while True:
    data, addr = s.recvfrom(1024)    # 收一个包（data 是内容，addr 是对方的地址端口）
    print("收到:", data, "来自", addr)
    s.sendto(data, addr)             # 原样发回去
