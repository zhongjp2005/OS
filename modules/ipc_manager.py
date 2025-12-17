import logging
import time
import random
from flask import jsonify

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class IPCMessage:
    def __init__(self, sender, receiver, content, msg_type="text"):
        self.id = time.time_ns()  # 使用纳秒时间戳作为唯一ID
        self.sender = sender
        self.receiver = receiver
        self.content = content
        self.type = msg_type
        self.timestamp = time.time()
        self.delivered = False
        self.delivery_time = None
    
    def to_dict(self):
        return {
            'id': self.id,
            'sender': self.sender,
            'receiver': self.receiver,
            'content': self.content,
            'type': self.type,
            'timestamp': self.timestamp,
            'delivered': self.delivered,
            'delivery_time': self.delivery_time,
            'formatted_time': time.strftime('%H:%M:%S', time.localtime(self.timestamp))
        }

class IPCManager:
    def __init__(self):
        self.processes = {}  # 模拟进程
        self.messages = []   # 消息队列
        self.message_queue = []  # 消息缓冲区
        self.shared_memory = {}  # 共享内存
        self.message_id_counter = 0
        self.pipe_connections = {}  # 管道连接
        self.max_queue_size = 10    # 消息队列最大容量
        logging.info("IPC管理模块初始化完成")
    
    def create_ipc_pair(self):
        """创建一对可以进行通信的进程"""
        try:
            # 清空现有数据
            self.processes.clear()
            self.messages.clear()
            self.message_queue.clear()
            self.shared_memory.clear()
            
            # 创建两个进程：生产者和消费者
            producer = {
                'pid': 1,
                'name': '生产者进程',
                'type': 'producer',
                'color': '#4CAF50',  # 绿色
                'status': 'ready'
            }
            
            consumer = {
                'pid': 2,
                'name': '消费者进程',
                'type': 'consumer',
                'color': '#2196F3',  # 蓝色
                'status': 'ready'
            }
            
            self.processes[1] = producer
            self.processes[2] = consumer
            
            # 创建一个管道连接
            self.pipe_connections['producer-consumer'] = {
                'from': 1,
                'to': 2,
                'type': 'pipe',
                'status': 'open',
                'buffer': []
            }
            
            # 初始化共享内存
            self.shared_memory['buffer'] = {
                'size': 5,
                'content': [],
                'mutex': False  # 模拟互斥锁
            }
            
            logging.info("创建了生产者-消费者进程对")
            return {
                "success": True,
                "message": "生产者-消费者进程对创建成功",
                "processes": [producer, consumer],
                "pipe": self.pipe_connections['producer-consumer'],
                "shared_memory": self.shared_memory['buffer']
            }
            
        except Exception as e:
            logging.error(f"创建IPC进程对时出错: {str(e)}")
            return {
                "success": False,
                "error": str(e)
            }
    
    def send_message(self, sender_id, receiver_id, message_content):
        """发送消息"""
        try:
            sender_id = int(sender_id)
            receiver_id = int(receiver_id)
            
            # 检查进程是否存在
            if sender_id not in self.processes or receiver_id not in self.processes:
                return {
                    "success": False,
                    "error": "发送方或接收方进程不存在"
                }
            
            sender = self.processes[sender_id]
            receiver = self.processes[receiver_id]
            
            # 创建消息
            message = IPCMessage(sender['name'], receiver['name'], message_content)
            self.message_id_counter += 1
            
            # 检查消息队列是否已满
            if len(self.message_queue) >= self.max_queue_size:
                return {
                    "success": False,
                    "error": "消息队列已满，无法发送消息",
                    "queue_size": len(self.message_queue),
                    "max_size": self.max_queue_size
                }
            
            # 添加到消息队列
            self.message_queue.append(message)
            self.messages.append(message)
            
            # 记录发送日志
            logging.info(f"消息发送: {sender['name']} -> {receiver['name']}: {message_content}")
            
            # 模拟消息传输延迟
            time.sleep(0.1)  # 模拟网络/传输延迟
            
            # 模拟接收
            message.delivered = True
            message.delivery_time = time.time()
            
            # 更新共享内存（模拟）
            if len(self.shared_memory['buffer']['content']) < self.shared_memory['buffer']['size']:
                self.shared_memory['buffer']['content'].append({
                    'message': message_content,
                    'from': sender['name'],
                    'to': receiver['name'],
                    'timestamp': time.time()
                })
            
            return {
                "success": True,
                "message": "消息发送成功",
                "message_id": message.id,
                "sender": sender['name'],
                "receiver": receiver['name'],
                "content": message_content,
                "queue_size": len(self.message_queue),
                "shared_memory": self.shared_memory['buffer']['content']
            }
            
        except Exception as e:
            logging.error(f"发送消息时出错: {str(e)}")
            return {
                "success": False,
                "error": str(e)
            }
    
    def clear_messages(self):
        """清空所有消息"""
        try:
            self.messages.clear()
            self.message_queue.clear()
            self.shared_memory['buffer']['content'].clear()
            logging.info("已清空所有消息")
            return {
                "success": True,
                "message": "所有消息已清空"
            }
        except Exception as e:
            logging.error(f"清空消息时出错: {str(e)}")
            return {
                "success": False,
                "error": str(e)
            }
    
    def get_status(self):
        """获取IPC系统状态"""
        try:
            # 创建消息历史
            message_history = []
            for msg in self.messages[-10:]:  # 只返回最近10条消息
                message_history.append(msg.to_dict())
            
            # 创建消息队列状态
            queue_status = []
            for msg in self.message_queue:
                queue_status.append({
                    'id': msg.id,
                    'content': msg.content[:50],  # 只显示前50个字符
                    'sender': msg.sender,
                    'receiver': msg.receiver,
                    'delivered': msg.delivered
                })
            
            return {
                "success": True,
                "processes": list(self.processes.values()),
                "message_count": len(self.messages),
                "queue_size": len(self.message_queue),
                "max_queue_size": self.max_queue_size,
                "queue_usage_percent": (len(self.message_queue) / self.max_queue_size) * 100,
                "recent_messages": message_history,
                "queue_status": queue_status,
                "shared_memory": self.shared_memory['buffer'] if 'buffer' in self.shared_memory else {},
                "pipe_connections": list(self.pipe_connections.values())
            }
        except Exception as e:
            logging.error(f"获取IPC状态时出错: {str(e)}")
            return {
                "success": False,
                "error": str(e)
            }
    
    def simulate_producer_consumer(self, num_messages=5):
        """模拟生产者-消费者交互"""
        try:
            # 确保有进程对
            if len(self.processes) < 2:
                self.create_ipc_pair()
            
            results = []
            for i in range(num_messages):
                # 生产者发送消息
                message_content = f"产品-{i+1}-{random.randint(1000, 9999)}"
                result = self.send_message(1, 2, message_content)
                results.append(result)
                time.sleep(0.3)  # 模拟生产时间
            
            return {
                "success": True,
                "message": f"成功模拟了 {num_messages} 次生产者-消费者交互",
                "results": results
            }
        except Exception as e:
            logging.error(f"模拟生产者-消费者时出错: {str(e)}")
            return {
                "success": False,
                "error": str(e)
            }