import logging
import time
import threading
from flask import jsonify
import random

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class Semaphore:
    """信号量类，模拟P/V操作"""
    def __init__(self, initial_value=1, name="未命名信号量"):
        self.value = initial_value
        self.name = name
        self.waiting_queue = []  # 等待队列，存储等待的进程ID
        self.history = []        # 操作历史记录
        self.lock = threading.Lock()  # 用于线程安全
        
    def P(self, process_id, process_name):
        """P操作（等待/申请资源）"""
        with self.lock:
            log_entry = {
                'time': time.time(),
                'operation': 'P',
                'process_id': process_id,
                'process_name': process_name,
                'before_value': self.value,
                'success': False
            }
            
            if self.value > 0:
                self.value -= 1
                log_entry['after_value'] = self.value
                log_entry['success'] = True
                logging.info(f"信号量 {self.name}: 进程 {process_name}({process_id}) P操作成功，值: {self.value}")
            else:
                if process_id not in self.waiting_queue:
                    self.waiting_queue.append(process_id)
                log_entry['after_value'] = self.value
                log_entry['waiting_queue'] = self.waiting_queue.copy()
                logging.info(f"信号量 {self.name}: 进程 {process_name}({process_id}) P操作阻塞，加入等待队列")
            
            self.history.append(log_entry)
            return log_entry['success']
    
    def V(self, process_id, process_name):
        """V操作（释放资源/唤醒）"""
        with self.lock:
            log_entry = {
                'time': time.time(),
                'operation': 'V',
                'process_id': process_id,
                'process_name': process_name,
                'before_value': self.value,
                'success': False
            }
            
            if self.waiting_queue:
                # 唤醒等待队列中的第一个进程
                awakened_id = self.waiting_queue.pop(0)
                log_entry['awakened_process'] = awakened_id
                log_entry['waiting_queue'] = self.waiting_queue.copy()
                logging.info(f"信号量 {self.name}: 进程 {process_name}({process_id}) V操作，唤醒进程 {awakened_id}")
            else:
                self.value += 1
                log_entry['awakened_process'] = None
            
            log_entry['after_value'] = self.value
            log_entry['success'] = True
            self.history.append(log_entry)
            return log_entry
    
    def get_status(self):
        """获取信号量状态"""
        with self.lock:
            return {
                'name': self.name,
                'value': self.value,
                'waiting_queue': self.waiting_queue.copy(),
                'history': self.history[-10:]  # 返回最近10条记录
            }

class Process:
    """进程类，用于模拟执行同步操作"""
    def __init__(self, pid, name, process_type="generic"):
        self.pid = pid
        self.name = name
        self.type = process_type
        self.state = "ready"  # ready, running, blocked, terminated
        self.progress = 0
        self.current_operation = None
        self.start_time = time.time()
        self.state_history = []
        self.color = self._get_color_by_type()
        
    def _get_color_by_type(self):
        """根据进程类型返回颜色"""
        colors = {
            "producer": "#4CAF50",      # 绿色
            "consumer": "#2196F3",      # 蓝色
            "reader": "#9C27B0",        # 紫色
            "writer": "#FF9800",        # 橙色
            "philosopher": "#F44336",   # 红色
            "generic": "#607D8B"        # 灰色
        }
        return colors.get(self.type, "#607D8B")
    
    def change_state(self, new_state, reason=None):
        """改变进程状态"""
        old_state = self.state
        self.state = new_state
        
        log_entry = {
            'time': time.time(),
            'from_state': old_state,
            'to_state': new_state,
            'reason': reason
        }
        self.state_history.append(log_entry)
        
        logging.info(f"进程 {self.name}({self.pid}) 状态: {old_state} -> {new_state} ({reason})")
    
    def update_operation(self, operation):
        """更新当前操作"""
        self.current_operation = operation
    
    def update_progress(self, increment=10):
        """更新进度"""
        self.progress = min(100, self.progress + increment)
    
    def to_dict(self):
        """转换为字典，用于JSON序列化"""
        return {
            'pid': self.pid,
            'name': self.name,
            'type': self.type,
            'state': self.state,
            'progress': self.progress,
            'current_operation': self.current_operation,
            'color': self.color,
            'start_time': self.start_time
        }

class SyncManager:
    """同步机制管理器"""
    def __init__(self):
        self.semaphores = {}      # 信号量字典
        self.processes = {}       # 进程字典
        self.active_problem = None  # 当前活动的问题
        self.problem_state = {}   # 问题状态
        self.next_pid = 1
        self.simulation_speed = 1.0  # 模拟速度
        logging.info("进程同步模块初始化完成")
    
    # ==================== 生产者-消费者问题 ====================
    def setup_producer_consumer(self):
        """设置生产者-消费者问题"""
        self.active_problem = "producer_consumer"
        
        # 清空现有数据
        self.semaphores.clear()
        self.processes.clear()
        self.next_pid = 1
        
        # 创建信号量
        # mutex: 互斥信号量，保护缓冲区
        # empty: 缓冲区空槽位数
        # full: 缓冲区产品数
        self.semaphores['mutex'] = Semaphore(1, "互斥锁(mutex)")
        self.semaphores['empty'] = Semaphore(5, "空缓冲区(empty)")
        self.semaphores['full'] = Semaphore(0, "产品数(full)")
        
        # 创建生产者进程
        for i in range(3):
            pid = self.next_pid
            self.next_pid += 1
            producer = Process(pid, f"生产者-{i+1}", "producer")
            self.processes[pid] = producer
        
        # 创建消费者进程
        for i in range(2):
            pid = self.next_pid
            self.next_pid += 1
            consumer = Process(pid, f"消费者-{i+1}", "consumer")
            self.processes[pid] = consumer
        
        # 初始化缓冲区
        self.problem_state = {
            'buffer': [],           # 缓冲区内容
            'buffer_size': 5,       # 缓冲区大小
            'produced_count': 0,    # 生产总数
            'consumed_count': 0,    # 消费总数
            'operations': []        # 操作记录
        }
        
        logging.info("生产者-消费者问题初始化完成")
        return {
            "success": True,
            "message": "生产者-消费者问题初始化完成",
            "semaphores": {k: s.get_status() for k, s in self.semaphores.items()},
            "processes": [p.to_dict() for p in self.processes.values()],
            "problem_state": self.problem_state
        }
    
    def producer_operation(self, producer_id):
        """生产者执行一次操作"""
        if producer_id not in self.processes:
            return {"success": False, "error": "进程不存在"}
        
        producer = self.processes[producer_id]
        if producer.type != "producer":
            return {"success": False, "error": "不是生产者进程"}
        
        # 更新进程状态
        producer.change_state("running", "开始生产")
        producer.update_operation("等待空缓冲区")
        
        # P(empty): 等待空缓冲区
        empty_success = self.semaphores['empty'].P(producer_id, producer.name)
        if not empty_success:
            producer.change_state("blocked", "等待空缓冲区")
            return {
                "success": True,
                "message": "生产者等待空缓冲区",
                "process_state": producer.to_dict(),
                "semaphore_state": self.semaphores['empty'].get_status()
            }
        
        producer.update_operation("申请互斥锁")
        
        # P(mutex): 申请互斥锁
        mutex_success = self.semaphores['mutex'].P(producer_id, producer.name)
        if not mutex_success:
            producer.change_state("blocked", "等待互斥锁")
            return {
                "success": True,
                "message": "生产者等待互斥锁",
                "process_state": producer.to_dict(),
                "semaphore_state": self.semaphores['mutex'].get_status()
            }
        
        # 生产产品
        producer.update_operation("生产中")
        time.sleep(0.5 / self.simulation_speed)  # 模拟生产时间
        
        product_id = self.problem_state['produced_count'] + 1
        product_name = f"产品-{product_id}"
        self.problem_state['buffer'].append({
            'id': product_id,
            'name': product_name,
            'producer': producer.name,
            'time': time.time()
        })
        self.problem_state['produced_count'] = product_id
        
        producer.update_progress(10)
        producer.update_operation("释放互斥锁")
        
        # V(mutex): 释放互斥锁
        self.semaphores['mutex'].V(producer_id, producer.name)
        
        producer.update_operation("增加产品计数")
        
        # V(full): 增加产品计数
        self.semaphores['full'].V(producer_id, producer.name)
        
        producer.change_state("ready", "生产完成")
        producer.update_operation("就绪")
        
        # 记录操作
        self.problem_state['operations'].append({
            'time': time.time(),
            'type': 'produce',
            'process': producer.name,
            'product': product_name,
            'buffer_size': len(self.problem_state['buffer'])
        })
        
        return {
            "success": True,
            "message": f"生产者 {producer.name} 生产了 {product_name}",
            "process_state": producer.to_dict(),
            "semaphore_states": {k: s.get_status() for k, s in self.semaphores.items()},
            "problem_state": self.problem_state
        }
    
    def consumer_operation(self, consumer_id):
        """消费者执行一次操作"""
        if consumer_id not in self.processes:
            return {"success": False, "error": "进程不存在"}
        
        consumer = self.processes[consumer_id]
        if consumer.type != "consumer":
            return {"success": False, "error": "不是消费者进程"}
        
        # 更新进程状态
        consumer.change_state("running", "开始消费")
        consumer.update_operation("等待产品")
        
        # P(full): 等待产品
        full_success = self.semaphores['full'].P(consumer_id, consumer.name)
        if not full_success:
            consumer.change_state("blocked", "等待产品")
            return {
                "success": True,
                "message": "消费者等待产品",
                "process_state": consumer.to_dict(),
                "semaphore_state": self.semaphores['full'].get_status()
            }
        
        consumer.update_operation("申请互斥锁")
        
        # P(mutex): 申请互斥锁
        mutex_success = self.semaphores['mutex'].P(consumer_id, consumer.name)
        if not mutex_success:
            consumer.change_state("blocked", "等待互斥锁")
            return {
                "success": True,
                "message": "消费者等待互斥锁",
                "process_state": consumer.to_dict(),
                "semaphore_state": self.semaphores['mutex'].get_status()
            }
        
        # 消费产品
        consumer.update_operation("消费中")
        time.sleep(0.5 / self.simulation_speed)  # 模拟消费时间
        
        if self.problem_state['buffer']:
            product = self.problem_state['buffer'].pop(0)
            self.problem_state['consumed_count'] += 1
            
            consumer.update_progress(10)
            consumer.update_operation("释放互斥锁")
            
            # V(mutex): 释放互斥锁
            self.semaphores['mutex'].V(consumer_id, consumer.name)
            
            consumer.update_operation("增加空缓冲区")
            
            # V(empty): 增加空缓冲区
            self.semaphores['empty'].V(consumer_id, consumer.name)
            
            consumer.change_state("ready", "消费完成")
            consumer.update_operation("就绪")
            
            # 记录操作
            self.problem_state['operations'].append({
                'time': time.time(),
                'type': 'consume',
                'process': consumer.name,
                'product': product['name'],
                'buffer_size': len(self.problem_state['buffer'])
            })
            
            return {
                "success": True,
                "message": f"消费者 {consumer.name} 消费了 {product['name']}",
                "process_state": consumer.to_dict(),
                "semaphore_states": {k: s.get_status() for k, s in self.semaphores.items()},
                "problem_state": self.problem_state
            }
        else:
            # 缓冲区为空，回滚操作
            self.semaphores['mutex'].V(consumer_id, consumer.name)
            self.semaphores['full'].V(consumer_id, consumer.name)
            consumer.change_state("ready", "缓冲区为空")
            return {
                "success": False,
                "message": "缓冲区为空，无法消费",
                "process_state": consumer.to_dict()
            }
    
    # ==================== 读者-写者问题 ====================
    def setup_reader_writer(self):
        """设置读者-写者问题"""
        self.active_problem = "reader_writer"
        
        # 清空现有数据
        self.semaphores.clear()
        self.processes.clear()
        self.next_pid = 1
        
        # 创建信号量
        # rw_mutex: 读写互斥锁
        # mutex: 保护read_count
        self.semaphores['rw_mutex'] = Semaphore(1, "读写互斥锁(rw_mutex)")
        self.semaphores['mutex'] = Semaphore(1, "读者计数锁(mutex)")
        
        # 创建读者进程
        for i in range(3):
            pid = self.next_pid
            self.next_pid += 1
            reader = Process(pid, f"读者-{i+1}", "reader")
            self.processes[pid] = reader
        
        # 创建写者进程
        for i in range(2):
            pid = self.next_pid
            self.next_pid += 1
            writer = Process(pid, f"写者-{i+1}", "writer")
            self.processes[pid] = writer
        
        # 初始化问题状态
        self.problem_state = {
            'data': "初始数据",
            'read_count': 0,
            'read_operations': 0,
            'write_operations': 0,
            'readers_active': [],
            'writer_active': None,
            'operations': []
        }
        
        logging.info("读者-写者问题初始化完成")
        return {
            "success": True,
            "message": "读者-写者问题初始化完成",
            "semaphores": {k: s.get_status() for k, s in self.semaphores.items()},
            "processes": [p.to_dict() for p in self.processes.values()],
            "problem_state": self.problem_state
        }
    
    def reader_operation(self, reader_id):
        """读者执行一次操作"""
        if reader_id not in self.processes:
            return {"success": False, "error": "进程不存在"}
        
        reader = self.processes[reader_id]
        if reader.type != "reader":
            return {"success": False, "error": "不是读者进程"}
        
        # 更新进程状态
        reader.change_state("running", "开始读取")
        reader.update_operation("申请读者计数锁")
        
        # P(mutex): 保护read_count
        mutex_success = self.semaphores['mutex'].P(reader_id, reader.name)
        if not mutex_success:
            reader.change_state("blocked", "等待读者计数锁")
            return {
                "success": True,
                "message": "读者等待读者计数锁",
                "process_state": reader.to_dict(),
                "semaphore_state": self.semaphores['mutex'].get_status()
            }
        
        # 更新读者计数
        self.problem_state['read_count'] += 1
        if self.problem_state['read_count'] == 1:
            # 第一个读者，需要获取读写锁
            reader.update_operation("第一个读者，申请读写锁")
            rw_mutex_success = self.semaphores['rw_mutex'].P(reader_id, reader.name)
            if not rw_mutex_success:
                # 回滚
                self.problem_state['read_count'] -= 1
                self.semaphores['mutex'].V(reader_id, reader.name)
                reader.change_state("blocked", "等待读写锁")
                return {
                    "success": True,
                    "message": "第一个读者等待读写锁",
                    "process_state": reader.to_dict(),
                    "semaphore_state": self.semaphores['rw_mutex'].get_status()
                }
        
        # V(mutex): 释放读者计数锁
        self.semaphores['mutex'].V(reader_id, reader.name)
        
        # 读取数据
        reader.update_operation("读取数据中")
        time.sleep(0.5 / self.simulation_speed)  # 模拟读取时间
        self.problem_state['readers_active'].append(reader.name)
        self.problem_state['read_operations'] += 1
        
        reader.update_progress(10)
        reader.update_operation("释放读者计数锁")
        
        # P(mutex): 保护read_count
        self.semaphores['mutex'].P(reader_id, reader.name)
        
        # 更新读者计数
        self.problem_state['read_count'] -= 1
        self.problem_state['readers_active'].remove(reader.name)
        if self.problem_state['read_count'] == 0:
            # 最后一个读者，释放读写锁
            reader.update_operation("最后一个读者，释放读写锁")
            self.semaphores['rw_mutex'].V(reader_id, reader.name)
        
        # V(mutex): 释放读者计数锁
        self.semaphores['mutex'].V(reader_id, reader.name)
        
        reader.change_state("ready", "读取完成")
        reader.update_operation("就绪")
        
        # 记录操作
        self.problem_state['operations'].append({
            'time': time.time(),
            'type': 'read',
            'process': reader.name,
            'data': self.problem_state['data']
        })
        
        return {
            "success": True,
            "message": f"读者 {reader.name} 读取了数据: {self.problem_state['data']}",
            "process_state": reader.to_dict(),
            "semaphore_states": {k: s.get_status() for k, s in self.semaphores.items()},
            "problem_state": self.problem_state
        }
    
    def writer_operation(self, writer_id):
        """写者执行一次操作"""
        if writer_id not in self.processes:
            return {"success": False, "error": "进程不存在"}
        
        writer = self.processes[writer_id]
        if writer.type != "writer":
            return {"success": False, "error": "不是写者进程"}
        
        # 更新进程状态
        writer.change_state("running", "开始写入")
        writer.update_operation("申请读写锁")
        
        # P(rw_mutex): 申请读写锁
        rw_mutex_success = self.semaphores['rw_mutex'].P(writer_id, writer.name)
        if not rw_mutex_success:
            writer.change_state("blocked", "等待读写锁")
            return {
                "success": True,
                "message": "写者等待读写锁",
                "process_state": writer.to_dict(),
                "semaphore_state": self.semaphores['rw_mutex'].get_status()
            }
        
        # 写入数据
        writer.update_operation("写入数据中")
        time.sleep(0.5 / self.simulation_speed)  # 模拟写入时间
        
        # 更新数据
        new_data = f"数据-{self.problem_state['write_operations'] + 1}"
        self.problem_state['data'] = new_data
        self.problem_state['writer_active'] = writer.name
        self.problem_state['write_operations'] += 1
        
        writer.update_progress(10)
        writer.update_operation("释放读写锁")
        
        # V(rw_mutex): 释放读写锁
        self.semaphores['rw_mutex'].V(writer_id, writer.name)
        
        self.problem_state['writer_active'] = None
        writer.change_state("ready", "写入完成")
        writer.update_operation("就绪")
        
        # 记录操作
        self.problem_state['operations'].append({
            'time': time.time(),
            'type': 'write',
            'process': writer.name,
            'new_data': new_data
        })
        
        return {
            "success": True,
            "message": f"写者 {writer.name} 写入新数据: {new_data}",
            "process_state": writer.to_dict(),
            "semaphore_states": {k: s.get_status() for k, s in self.semaphores.items()},
            "problem_state": self.problem_state
        }
    
    # ==================== 哲学家就餐问题 ====================
    def setup_dining_philosophers(self):
        """设置哲学家就餐问题"""
        self.active_problem = "dining_philosophers"
        
        # 清空现有数据
        self.semaphores.clear()
        self.processes.clear()
        self.next_pid = 1
        
        # 创建5个哲学家
        philosopher_names = ["亚里士多德", "柏拉图", "苏格拉底", "孔子", "庄子"]
        
        for i in range(5):
            pid = self.next_pid
            self.next_pid += 1
            philosopher = Process(pid, philosopher_names[i], "philosopher")
            self.processes[pid] = philosopher
        
        # 创建5个叉子（信号量）
        for i in range(5):
            self.semaphores[f'fork_{i}'] = Semaphore(1, f"叉子-{i}")
        
        # 初始化问题状态
        self.problem_state = {
            'philosophers': [],
            'forks': [{'id': i, 'state': 'available', 'holder': None} for i in range(5)],
            'eating_count': 0,
            'thinking_count': 5,
            'hungry_count': 0,
            'deadlock_detected': False,
            'operations': []
        }
        
        # 初始化哲学家状态
        for pid, philosopher in self.processes.items():
            self.problem_state['philosophers'].append({
                'id': pid,
                'name': philosopher.name,
                'state': 'thinking',
                'left_fork': pid - 1,
                'right_fork': pid % 5,
                'meals_eaten': 0
            })
        
        logging.info("哲学家就餐问题初始化完成")
        return {
            "success": True,
            "message": "哲学家就餐问题初始化完成",
            "semaphores": {k: s.get_status() for k, s in self.semaphores.items()},
            "processes": [p.to_dict() for p in self.processes.values()],
            "problem_state": self.problem_state
        }
    
    def philosopher_operation(self, philosopher_id):
        """哲学家执行一次操作"""
        if philosopher_id not in self.processes:
            return {"success": False, "error": "哲学家不存在"}
        
        philosopher = self.processes[philosopher_id]
        
        # 查找哲学家的状态
        philosopher_state = None
        for p in self.problem_state['philosophers']:
            if p['id'] == philosopher_id:
                philosopher_state = p
                break
        
        if not philosopher_state:
            return {"success": False, "error": "哲学家状态不存在"}
        
        # 根据当前状态决定操作
        if philosopher_state['state'] == 'thinking':
            # 开始饥饿，尝试拿叉子
            philosopher.change_state("running", "感到饥饿")
            philosopher.update_operation("尝试拿左叉子")
            
            # 尝试拿左叉子
            left_fork = philosopher_state['left_fork']
            left_fork_success = self.semaphores[f'fork_{left_fork}'].P(philosopher_id, philosopher.name)
            
            if not left_fork_success:
                philosopher.change_state("blocked", "等待左叉子")
                philosopher_state['state'] = 'hungry'
                self.problem_state['thinking_count'] -= 1
                self.problem_state['hungry_count'] += 1
                return {
                    "success": True,
                    "message": f"哲学家 {philosopher.name} 等待左叉子",
                    "process_state": philosopher.to_dict(),
                    "semaphore_state": self.semaphores[f'fork_{left_fork}'].get_status(),
                    "problem_state": self.problem_state
                }
            
            # 更新叉子状态
            for fork in self.problem_state['forks']:
                if fork['id'] == left_fork:
                    fork['state'] = 'taken'
                    fork['holder'] = philosopher.name
            
            philosopher.update_operation("尝试拿右叉子")
            
            # 尝试拿右叉子
            right_fork = philosopher_state['right_fork']
            right_fork_success = self.semaphores[f'fork_{right_fork}'].P(philosopher_id, philosopher.name)
            
            if not right_fork_success:
                # 释放左叉子
                self.semaphores[f'fork_{left_fork}'].V(philosopher_id, philosopher.name)
                for fork in self.problem_state['forks']:
                    if fork['id'] == left_fork:
                        fork['state'] = 'available'
                        fork['holder'] = None
                
                philosopher.change_state("blocked", "等待右叉子")
                philosopher_state['state'] = 'hungry'
                self.problem_state['thinking_count'] -= 1
                self.problem_state['hungry_count'] += 1
                return {
                    "success": True,
                    "message": f"哲学家 {philosopher.name} 等待右叉子",
                    "process_state": philosopher.to_dict(),
                    "semaphore_state": self.semaphores[f'fork_{right_fork}'].get_status(),
                    "problem_state": self.problem_state
                }
            
            # 更新叉子状态
            for fork in self.problem_state['forks']:
                if fork['id'] == right_fork:
                    fork['state'] = 'taken'
                    fork['holder'] = philosopher.name
            
            # 开始进餐
            philosopher.update_operation("进餐中")
            time.sleep(0.5 / self.simulation_speed)
            
            philosopher_state['state'] = 'eating'
            philosopher_state['meals_eaten'] += 1
            self.problem_state['thinking_count'] -= 1
            self.problem_state['eating_count'] += 1
            if philosopher_state['state'] == 'hungry':
                self.problem_state['hungry_count'] -= 1
            
            philosopher.update_progress(10)
            philosopher.change_state("running", "进餐中")
            
            # 记录操作
            self.problem_state['operations'].append({
                'time': time.time(),
                'type': 'start_eating',
                'philosopher': philosopher.name,
                'forks': [left_fork, right_fork],
                'meals_eaten': philosopher_state['meals_eaten']
            })
            
            return {
                "success": True,
                "message": f"哲学家 {philosopher.name} 开始进餐（使用叉子 {left_fork} 和 {right_fork}）",
                "process_state": philosopher.to_dict(),
                "semaphore_states": {
                    f'fork_{left_fork}': self.semaphores[f'fork_{left_fork}'].get_status(),
                    f'fork_{right_fork}': self.semaphores[f'fork_{right_fork}'].get_status()
                },
                "problem_state": self.problem_state
            }
        
        elif philosopher_state['state'] == 'eating':
            # 结束进餐，放回叉子
            philosopher.update_operation("结束进餐，放回叉子")
            
            left_fork = philosopher_state['left_fork']
            right_fork = philosopher_state['right_fork']
            
            # 放回右叉子
            self.semaphores[f'fork_{right_fork}'].V(philosopher_id, philosopher.name)
            for fork in self.problem_state['forks']:
                if fork['id'] == right_fork:
                    fork['state'] = 'available'
                    fork['holder'] = None
            
            # 放回左叉子
            self.semaphores[f'fork_{left_fork}'].V(philosopher_id, philosopher.name)
            for fork in self.problem_state['forks']:
                if fork['id'] == left_fork:
                    fork['state'] = 'available'
                    fork['holder'] = None
            
            # 开始思考
            philosopher.update_operation("思考中")
            time.sleep(0.3 / self.simulation_speed)
            
            philosopher_state['state'] = 'thinking'
            self.problem_state['eating_count'] -= 1
            self.problem_state['thinking_count'] += 1
            
            philosopher.update_progress(5)
            philosopher.change_state("ready", "思考中")
            philosopher.update_operation("就绪")
            
            # 记录操作
            self.problem_state['operations'].append({
                'time': time.time(),
                'type': 'finish_eating',
                'philosopher': philosopher.name,
                'forks': [left_fork, right_fork]
            })
            
            # 检查死锁
            self._check_deadlock()
            
            return {
                "success": True,
                "message": f"哲学家 {philosopher.name} 结束进餐，开始思考",
                "process_state": philosopher.to_dict(),
                "problem_state": self.problem_state
            }
        
        elif philosopher_state['state'] == 'hungry':
            # 饥饿状态，重新尝试
            return self.philosopher_operation(philosopher_id)
    
    def _check_deadlock(self):
        """检查死锁"""
        # 简单的死锁检测：如果所有哲学家都拿着一个叉子在等待另一个叉子
        hungry_count = 0
        for philosopher in self.problem_state['philosophers']:
            if philosopher['state'] == 'hungry':
                hungry_count += 1
        
        if hungry_count >= 4:  # 大多数哲学家都在饥饿状态
            self.problem_state['deadlock_detected'] = True
            logging.warning("检测到可能的死锁状态！")
        else:
            self.problem_state['deadlock_detected'] = False
    
    # ==================== 通用方法 ====================
    def reset_problem(self):
        """重置当前问题"""
        if self.active_problem == "producer_consumer":
            return self.setup_producer_consumer()
        elif self.active_problem == "reader_writer":
            return self.setup_reader_writer()
        elif self.active_problem == "dining_philosophers":
            return self.setup_dining_philosophers()
        else:
            return {"success": False, "error": "没有活动的问题"}
    
    def get_status(self):
        """获取当前状态"""
        if not self.active_problem:
            return {
                "success": False,
                "error": "没有活动的问题",
                "active_problem": None
            }
        
        # 获取所有进程状态
        processes_status = []
        for pid, process in self.processes.items():
            processes_status.append(process.to_dict())
        
        # 获取所有信号量状态
        semaphores_status = {}
        for name, semaphore in self.semaphores.items():
            semaphores_status[name] = semaphore.get_status()
        
        return {
            "success": True,
            "active_problem": self.active_problem,
            "processes": processes_status,
            "semaphores": semaphores_status,
            "problem_state": self.problem_state,
            "simulation_speed": self.simulation_speed
        }
    
    def set_simulation_speed(self, speed):
        """设置模拟速度"""
        if 0.1 <= speed <= 5.0:
            self.simulation_speed = speed
            return {"success": True, "simulation_speed": self.simulation_speed}
        else:
            return {"success": False, "error": "速度必须在0.1到5.0之间"}
    
    def auto_step(self, problem_type=None):
        """自动执行一步操作（随机选择一个进程）"""
        if problem_type:
            self.active_problem = problem_type
        
        if not self.active_problem:
            return {"success": False, "error": "请先初始化一个问题"}
        
        # 根据问题类型选择进程
        available_processes = []
        for pid, process in self.processes.items():
            if process.state == "ready" or process.state == "blocked":
                available_processes.append((pid, process))
        
        if not available_processes:
            return {"success": False, "error": "没有可用的进程"}
        
        # 随机选择一个进程
        import random
        pid, process = random.choice(available_processes)
        
        # 执行对应操作
        if self.active_problem == "producer_consumer":
            if process.type == "producer":
                return self.producer_operation(pid)
            else:
                return self.consumer_operation(pid)
        elif self.active_problem == "reader_writer":
            if process.type == "reader":
                return self.reader_operation(pid)
            else:
                return self.writer_operation(pid)
        elif self.active_problem == "dining_philosophers":
            return self.philosopher_operation(pid)
        else:
            return {"success": False, "error": "未知的问题类型"}