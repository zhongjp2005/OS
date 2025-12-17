import logging
import time
import threading
from flask import jsonify
import random

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class Process:
    """进程类"""
    def __init__(self, pid, name, arrival_time, burst_time, priority=0):
        self.pid = pid
        self.name = name
        self.arrival_time = arrival_time
        self.burst_time = burst_time
        self.remaining_time = burst_time
        self.priority = priority
        self.waiting_time = 0
        self.turnaround_time = 0
        self.response_time = -1
        self.start_time = -1
        self.completion_time = -1
        self.state = 'created'  # created, ready, running, completed
        self.execution_history = []
        
    def update_execution_history(self, time_slot, event):
        """更新执行历史"""
        self.execution_history.append({
            'time': time_slot,
            'event': event
        })
    
    def calculate_metrics(self, current_time):
        """计算进程的各项指标"""
        if self.completion_time != -1:
            self.turnaround_time = self.completion_time - self.arrival_time
            self.waiting_time = self.turnaround_time - self.burst_time
        else:
            # 如果还没完成，使用当前时间估算
            if self.start_time != -1:
                self.turnaround_time = current_time - self.arrival_time
                self.waiting_time = self.turnaround_time - (self.burst_time - self.remaining_time)
    
    def to_dict(self):
        """转换为字典格式"""
        return {
            'pid': self.pid,
            'name': self.name,
            'arrival_time': self.arrival_time,
            'burst_time': self.burst_time,
            'remaining_time': self.remaining_time,
            'priority': self.priority,
            'waiting_time': round(self.waiting_time, 2),
            'turnaround_time': round(self.turnaround_time, 2),
            'response_time': round(self.response_time, 2) if self.response_time != -1 else -1,
            'start_time': self.start_time,
            'completion_time': self.completion_time,
            'state': self.state
        }

class ScheduleManager:
    """CPU调度管理器"""
    def __init__(self):
        self.processes = {}
        self.ready_queue = []
        self.completed_processes = []
        self.current_time = 0
        self.next_pid = 1
        self.is_running = False
        self.scheduling_algorithm = None
        self.scheduling_log = []
        self.gantt_chart = []
        self.algorithm_results = {}
        self.quantum = 4  # 时间片长度，用于RR算法
        
        logging.info("CPU调度管理模块初始化完成")
    
    def create_sample_processes(self, count=5):
        """创建示例进程"""
        self.processes.clear()
        self.ready_queue.clear()
        self.completed_processes.clear()
        self.current_time = 0
        self.next_pid = 1
        self.scheduling_log.clear()
        self.gantt_chart.clear()
        self.algorithm_results.clear()
        
        names = ["Word", "Excel", "Chrome", "VSCode", "Photoshop"]
        
        for i in range(count):
            pid = self.next_pid
            self.next_pid += 1
            
            # 生成随机参数
            arrival_time = random.randint(0, 5)
            burst_time = random.randint(3, 10)
            priority = random.randint(1, 5)  # 1为最高优先级
            
            process = Process(pid, names[i % len(names)], arrival_time, burst_time, priority)
            self.processes[pid] = process
            
            # 如果到达时间为0，则放入就绪队列
            if arrival_time <= self.current_time:
                self.ready_queue.append(process)
                process.state = 'ready'
        
        logging.info(f"创建了 {count} 个示例进程")
        return {
            "success": True,
            "message": f"成功创建 {count} 个示例进程",
            "processes": [p.to_dict() for p in self.processes.values()]
        }
    
    def fcfs_scheduling(self):
        """先来先服务调度算法"""
        self.scheduling_algorithm = 'FCFS'
        self.reset_simulation()
        
        # 按到达时间排序
        sorted_processes = sorted(self.processes.values(), key=lambda x: x.arrival_time)
        
        current_time = 0
        gantt_chart = []
        scheduling_log = []
        
        for process in sorted_processes:
            # 等待进程到达
            if current_time < process.arrival_time:
                current_time = process.arrival_time
            
            # 记录开始时间
            process.start_time = current_time
            process.state = 'running'
            process.response_time = current_time - process.arrival_time
            
            scheduling_log.append({
                'time': current_time,
                'event': f'进程 {process.name}({process.pid}) 开始执行',
                'algorithm': 'FCFS'
            })
            
            # 执行进程
            start_time = current_time
            current_time += process.burst_time
            process.completion_time = current_time
            process.state = 'completed'
            
            # 更新指标
            process.calculate_metrics(current_time)
            
            # 添加到甘特图
            gantt_chart.append({
                'pid': process.pid,
                'name': process.name,
                'start_time': start_time,
                'end_time': current_time,
                'duration': process.burst_time
            })
            
            scheduling_log.append({
                'time': current_time,
                'event': f'进程 {process.name}({process.pid}) 执行完成',
                'algorithm': 'FCFS'
            })
        
        # 计算平均值
        avg_waiting_time = sum(p.waiting_time for p in sorted_processes) / len(sorted_processes) if sorted_processes else 0
        avg_turnaround_time = sum(p.turnaround_time for p in sorted_processes) / len(sorted_processes) if sorted_processes else 0
        avg_response_time = sum(p.response_time for p in sorted_processes if p.response_time != -1) / len([p for p in sorted_processes if p.response_time != -1]) if any(p.response_time != -1 for p in sorted_processes) else 0
        
        self.gantt_chart = gantt_chart
        self.scheduling_log = scheduling_log
        
        self.algorithm_results = {
            'algorithm': 'FCFS',
            'gantt_chart': gantt_chart,
            'scheduling_log': scheduling_log,
            'avg_waiting_time': round(avg_waiting_time, 2),
            'avg_turnaround_time': round(avg_turnaround_time, 2),
            'avg_response_time': round(avg_response_time, 2),
            'processes': [p.to_dict() for p in sorted_processes]
        }
        
        return self.algorithm_results
    
    def sjf_scheduling(self):
        """最短作业优先调度算法（非抢占式）"""
        self.scheduling_algorithm = 'SJF'
        self.reset_simulation()
        
        # 创建进程副本以便调度
        processes = list(self.processes.values())
        remaining_processes = processes[:]
        completed = []
        current_time = 0
        gantt_chart = []
        scheduling_log = []
        
        while remaining_processes:
            # 找到所有已到达的进程中执行时间最短的
            available_processes = [p for p in remaining_processes if p.arrival_time <= current_time]
            
            if not available_processes:
                # 如果没有已到达的进程，跳转到下一个进程的到达时间
                next_arrival = min(p.arrival_time for p in remaining_processes)
                current_time = next_arrival
                continue
            
            # 选择执行时间最短的进程
            shortest_process = min(available_processes, key=lambda p: p.burst_time)
            
            # 记录开始时间
            if shortest_process.start_time == -1:
                shortest_process.start_time = current_time
                shortest_process.response_time = current_time - shortest_process.arrival_time
            
            shortest_process.state = 'running'
            
            scheduling_log.append({
                'time': current_time,
                'event': f'SJF: 进程 {shortest_process.name}({shortest_process.pid}) 开始执行',
                'algorithm': 'SJF'
            })
            
            # 执行进程
            start_time = current_time
            current_time += shortest_process.burst_time
            shortest_process.completion_time = current_time
            shortest_process.state = 'completed'
            
            # 更新指标
            shortest_process.calculate_metrics(current_time)
            
            # 添加到甘特图
            gantt_chart.append({
                'pid': shortest_process.pid,
                'name': shortest_process.name,
                'start_time': start_time,
                'end_time': current_time,
                'duration': shortest_process.burst_time
            })
            
            scheduling_log.append({
                'time': current_time,
                'event': f'SJF: 进程 {shortest_process.name}({shortest_process.pid}) 执行完成',
                'algorithm': 'SJF'
            })
            
            # 从待处理列表中移除
            remaining_processes.remove(shortest_process)
            completed.append(shortest_process)
        
        # 计算平均值
        avg_waiting_time = sum(p.waiting_time for p in completed) / len(completed) if completed else 0
        avg_turnaround_time = sum(p.turnaround_time for p in completed) / len(completed) if completed else 0
        avg_response_time = sum(p.response_time for p in completed if p.response_time != -1) / len([p for p in completed if p.response_time != -1]) if any(p.response_time != -1 for p in completed) else 0
        
        self.gantt_chart = gantt_chart
        self.scheduling_log = scheduling_log
        
        self.algorithm_results = {
            'algorithm': 'SJF',
            'gantt_chart': gantt_chart,
            'scheduling_log': scheduling_log,
            'avg_waiting_time': round(avg_waiting_time, 2),
            'avg_turnaround_time': round(avg_turnaround_time, 2),
            'avg_response_time': round(avg_response_time, 2),
            'processes': [p.to_dict() for p in completed]
        }
        
        return self.algorithm_results
    
    def rr_scheduling(self, quantum=None):
        """时间片轮转调度算法"""
        if quantum is None:
            quantum = self.quantum
        else:
            self.quantum = quantum
        
        self.scheduling_algorithm = 'RR'
        self.reset_simulation()
        
        # 创建进程副本并按到达时间排序
        processes = sorted(list(self.processes.values()), key=lambda x: x.arrival_time)
        remaining_processes = processes[:]
        completed = []
        current_time = 0
        gantt_chart = []
        scheduling_log = []
        ready_queue = []
        
        while remaining_processes or ready_queue:
            # 将已到达的进程加入就绪队列
            newly_arrived = [p for p in remaining_processes if p.arrival_time <= current_time]
            for p in newly_arrived:
                ready_queue.append(p)
                remaining_processes.remove(p)
                if p.start_time == -1:
                    p.start_time = current_time
                    p.response_time = current_time - p.arrival_time
                    p.state = 'ready'
            
            if ready_queue:
                # 取出队首进程
                current_process = ready_queue.pop(0)
                
                if current_process.state != 'running':
                    current_process.state = 'running'
                
                scheduling_log.append({
                    'time': current_time,
                    'event': f'RR: 进程 {current_process.name}({current_process.pid}) 开始执行',
                    'algorithm': 'RR'
                })
                
                # 计算实际执行时间（时间片或剩余时间，取较小值）
                execution_time = min(quantum, current_process.remaining_time)
                
                # 执行进程
                start_time = current_time
                current_time += execution_time
                current_process.remaining_time -= execution_time
                
                # 添加到甘特图
                gantt_chart.append({
                    'pid': current_process.pid,
                    'name': current_process.name,
                    'start_time': start_time,
                    'end_time': current_time,
                    'duration': execution_time
                })
                
                # 检查是否完成
                if current_process.remaining_time == 0:
                    current_process.completion_time = current_time
                    current_process.state = 'completed'
                    current_process.calculate_metrics(current_time)
                    
                    scheduling_log.append({
                        'time': current_time,
                        'event': f'RR: 进程 {current_process.name}({current_process.pid}) 执行完成',
                        'algorithm': 'RR'
                    })
                    
                    completed.append(current_process)
                else:
                    # 进程未完成，重新加入就绪队列末尾
                    # 检查是否有新的进程到达
                    newly_arrived = [p for p in remaining_processes if p.arrival_time <= current_time]
                    for p in newly_arrived:
                        ready_queue.append(p)
                        remaining_processes.remove(p)
                        if p.start_time == -1:
                            p.start_time = current_time
                            p.response_time = current_time - p.arrival_time
                            p.state = 'ready'
                    
                    ready_queue.append(current_process)
            else:
                # 没有就绪进程，跳转到下一个到达时间
                if remaining_processes:
                    current_time = min(p.arrival_time for p in remaining_processes)
        
        # 计算平均值
        avg_waiting_time = sum(p.waiting_time for p in completed) / len(completed) if completed else 0
        avg_turnaround_time = sum(p.turnaround_time for p in completed) / len(completed) if completed else 0
        avg_response_time = sum(p.response_time for p in completed if p.response_time != -1) / len([p for p in completed if p.response_time != -1]) if any(p.response_time != -1 for p in completed) else 0
        
        self.gantt_chart = gantt_chart
        self.scheduling_log = scheduling_log
        
        self.algorithm_results = {
            'algorithm': 'RR',
            'gantt_chart': gantt_chart,
            'scheduling_log': scheduling_log,
            'avg_waiting_time': round(avg_waiting_time, 2),
            'avg_turnaround_time': round(avg_turnaround_time, 2),
            'avg_response_time': round(avg_response_time, 2),
            'processes': [p.to_dict() for p in completed],
            'quantum': quantum
        }
        
        return self.algorithm_results
    
    def priority_scheduling(self):
        """优先级调度算法（非抢占式）"""
        self.scheduling_algorithm = 'Priority'
        self.reset_simulation()
        
        # 创建进程副本
        processes = list(self.processes.values())
        remaining_processes = processes[:]
        completed = []
        current_time = 0
        gantt_chart = []
        scheduling_log = []
        
        while remaining_processes:
            # 找到所有已到达的进程中优先级最高的
            available_processes = [p for p in remaining_processes if p.arrival_time <= current_time]
            
            if not available_processes:
                # 如果没有已到达的进程，跳转到下一个进程的到达时间
                next_arrival = min(p.arrival_time for p in remaining_processes)
                current_time = next_arrival
                continue
            
            # 选择优先级最高的进程（数字小表示优先级高）
            highest_priority_process = min(available_processes, key=lambda p: p.priority)
            
            # 记录开始时间
            if highest_priority_process.start_time == -1:
                highest_priority_process.start_time = current_time
                highest_priority_process.response_time = current_time - highest_priority_process.arrival_time
            
            highest_priority_process.state = 'running'
            
            scheduling_log.append({
                'time': current_time,
                'event': f'优先级调度: 进程 {highest_priority_process.name}({highest_priority_process.pid}) 开始执行(优先级: {highest_priority_process.priority})',
                'algorithm': 'Priority'
            })
            
            # 执行进程
            start_time = current_time
            current_time += highest_priority_process.burst_time
            highest_priority_process.completion_time = current_time
            highest_priority_process.state = 'completed'
            
            # 更新指标
            highest_priority_process.calculate_metrics(current_time)
            
            # 添加到甘特图
            gantt_chart.append({
                'pid': highest_priority_process.pid,
                'name': highest_priority_process.name,
                'start_time': start_time,
                'end_time': current_time,
                'duration': highest_priority_process.burst_time
            })
            
            scheduling_log.append({
                'time': current_time,
                'event': f'优先级调度: 进程 {highest_priority_process.name}({highest_priority_process.pid}) 执行完成',
                'algorithm': 'Priority'
            })
            
            # 从待处理列表中移除
            remaining_processes.remove(highest_priority_process)
            completed.append(highest_priority_process)
        
        # 计算平均值
        avg_waiting_time = sum(p.waiting_time for p in completed) / len(completed) if completed else 0
        avg_turnaround_time = sum(p.turnaround_time for p in completed) / len(completed) if completed else 0
        avg_response_time = sum(p.response_time for p in completed if p.response_time != -1) / len([p for p in completed if p.response_time != -1]) if any(p.response_time != -1 for p in completed) else 0
        
        self.gantt_chart = gantt_chart
        self.scheduling_log = scheduling_log
        
        self.algorithm_results = {
            'algorithm': 'Priority',
            'gantt_chart': gantt_chart,
            'scheduling_log': scheduling_log,
            'avg_waiting_time': round(avg_waiting_time, 2),
            'avg_turnaround_time': round(avg_turnaround_time, 2),
            'avg_response_time': round(avg_response_time, 2),
            'processes': [p.to_dict() for p in completed]
        }
        
        return self.algorithm_results
    
    def reset_simulation(self):
        """重置模拟状态"""
        # 重置所有进程状态
        for process in self.processes.values():
            process.waiting_time = 0
            process.turnaround_time = 0
            process.response_time = -1
            process.start_time = -1
            process.completion_time = -1
            process.remaining_time = process.burst_time
            process.state = 'created' if process.arrival_time > 0 else 'ready'
            process.execution_history = []
    
    def compare_algorithms(self):
        """比较所有调度算法"""
        results = {}
        
        # 保存原始进程数据
        original_processes = {}
        for pid, process in self.processes.items():
            original_processes[pid] = {
                'arrival_time': process.arrival_time,
                'burst_time': process.burst_time,
                'priority': process.priority
            }
        
        # 运行FCFS
        results['FCFS'] = self.fcfs_scheduling()
        
        # 恢复原始进程数据
        for pid, data in original_processes.items():
            if pid in self.processes:
                self.processes[pid].arrival_time = data['arrival_time']
                self.processes[pid].burst_time = data['burst_time']
                self.processes[pid].priority = data['priority']
        
        # 运行SJF
        results['SJF'] = self.sjf_scheduling()
        
        # 恢复原始进程数据
        for pid, data in original_processes.items():
            if pid in self.processes:
                self.processes[pid].arrival_time = data['arrival_time']
                self.processes[pid].burst_time = data['burst_time']
                self.processes[pid].priority = data['priority']
        
        # 运行RR
        results['RR'] = self.rr_scheduling()
        
        # 恢复原始进程数据
        for pid, data in original_processes.items():
            if pid in self.processes:
                self.processes[pid].arrival_time = data['arrival_time']
                self.processes[pid].burst_time = data['burst_time']
                self.processes[pid].priority = data['priority']
        
        # 运行优先级调度
        results['Priority'] = self.priority_scheduling()
        
        # 恢复原始进程数据
        for pid, data in original_processes.items():
            if pid in self.processes:
                self.processes[pid].arrival_time = data['arrival_time']
                self.processes[pid].burst_time = data['burst_time']
                self.processes[pid].priority = data['priority']
        
        comparison_result = {
            'algorithms': results,
            'comparison': {
                'avg_waiting_times': {alg: res['avg_waiting_time'] for alg, res in results.items()},
                'avg_turnaround_times': {alg: res['avg_turnaround_time'] for alg, res in results.items()},
                'avg_response_times': {alg: res['avg_response_time'] for alg, res in results.items()}
            }
        }
        
        return {
            "success": True,
            "message": "算法比较完成",
            "comparison_result": comparison_result
        }
    
    def get_current_status(self):
        """获取当前调度状态"""
        return {
            "success": True,
            "current_time": self.current_time,
            "scheduling_algorithm": self.scheduling_algorithm,
            "processes": [p.to_dict() for p in self.processes.values()],
            "gantt_chart": self.gantt_chart,
            "scheduling_log": self.scheduling_log,
            "algorithm_results": self.algorithm_results,
            "completed_count": len(self.completed_processes),
            "total_count": len(self.processes)
        }
    
    def get_algorithm_result(self, algorithm):
        """获取特定算法的结果"""
        if algorithm.upper() == 'FCFS':
            return self.fcfs_scheduling()
        elif algorithm.upper() == 'SJF':
            return self.sjf_scheduling()
        elif algorithm.upper() == 'RR':
            return self.rr_scheduling()
        elif algorithm.upper() == 'PRIORITY':
            return self.priority_scheduling()
        else:
            return {
                "success": False,
                "error": "不支持的算法"
            }