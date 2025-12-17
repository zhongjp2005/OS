import logging
import random
import time

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class Process:
    states = ['created', 'ready', 'running', 'blocked', 'terminated']
    valid_transitions = {
        'created': ['ready'],
        'ready': ['running'],
        'running': ['ready', 'blocked', 'terminated'],
        'blocked': ['ready']
    }

    def __init__(self, pid, name, priority, arrival_time, burst_time):
        self.pid = pid
        self.name = name
        self.state = 'created'
        self.priority = priority
        self.arrival_time = arrival_time
        self.burst_time = burst_time
        self.remaining_time = burst_time
        self.creation_time = time.time()
        self.start_time = None
        self.completion_time = None
        self.logical_start_time = None
        self.logical_completion_time = None
        self.state_history = []

    def change_state(self, new_state, reason=None):
        if new_state not in self.valid_transitions.get(self.state, []):
            raise ValueError(f"Invalid state transition from {self.state} to {new_state}")
        
        logging.info(f"进程 {self.pid} 状态从 {self.state} 变为 {new_state}")
        old_state = self.state
        self.state = new_state
        timestamp = time.time()
        self.state_history.append({
            'from_state': old_state,
            'to_state': new_state,
            'timestamp': timestamp,
            'reason': reason
        })

        if new_state == 'running':
            self.logical_start_time = self.arrival_time
        elif new_state == 'terminated':
            if self.logical_start_time is not None:
                self.logical_completion_time = self.logical_start_time + self.burst_time
            else:
                self.logical_completion_time = self.arrival_time + self.burst_time

    def waiting_time(self):
        if self.logical_start_time is None:
            return 0
        return max(0, self.logical_start_time - self.arrival_time)

    def turnaround_time(self):
        if self.logical_completion_time is None:
            return 0
        return max(0, self.logical_completion_time - self.arrival_time)
    
    def to_dict(self):
        return {
            'pid': self.pid,
            'name': self.name,
            'state': self.state,
            'priority': self.priority,
            'arrival_time': self.arrival_time,
            'burst_time': self.burst_time,
            'remaining_time': self.remaining_time,
            'waiting_time': round(self.waiting_time(), 2),
            'turnaround_time': round(self.turnaround_time(), 2)
        }

class ProcessManager:
    def __init__(self):
        self.processes = {}
        self.ready_queue = []
        self.running_process = None
        self.blocked_queue = []
        self.next_pid = 0
        logging.info("进程管理模块初始化完成")
    
    def create_process(self, name, priority, arrival_time, burst_time):
        pid = self.next_pid
        self.next_pid += 1
        
        process = Process(pid, name, priority, arrival_time, burst_time)
        self.processes[pid] = process
        self.ready_queue.append(process)
        process.change_state('ready')
        
        logging.info(f"创建进程: PID={pid}, 名称={name}")
        return process
    
    def get_all_processes(self):
        processes_list = list(self.processes.values())
        return {
            "success": True,
            "processes": [process.to_dict() for process in processes_list]
        }
    
    def clear_all_processes(self):
        self.processes.clear()
        self.ready_queue.clear()
        self.running_process = None
        self.blocked_queue.clear()
        self.next_pid = 0
        logging.info("已清空所有进程")
        return {
            "success": True,
            "message": "所有进程已清空"
        }
    
    def create_sample_processes(self):
        try:
            logging.info("开始创建示例进程")
            
            self.clear_all_processes()
            
            sample_processes = []
            for i in range(5):
                pid = i
                name = f"进程-{i}"
                priority = random.randint(1, 10)
                arrival_time = random.randint(0, 10)
                burst_time = random.randint(1, 10)
                
                process = Process(pid, name, priority, arrival_time, burst_time)
                self.processes[pid] = process
                self.ready_queue.append(process)
                process.change_state('ready')
                
                sample_processes.append(process.to_dict())
                logging.info(f"创建了进程 {pid}: {name}")
            
            self.next_pid = 5
            
            logging.info(f"成功创建了 {len(sample_processes)} 个示例进程")
            return {
                "success": True,
                "message": "示例进程创建成功",
                "count": len(sample_processes),
                "processes": sample_processes
            }
            
        except Exception as e:
            logging.error(f"创建示例进程时出错: {str(e)}")
            return {
                "success": False,
                "error": str(e)
            }
    
    def run_fcfs_simulation(self):
        try:
            processes = list(self.processes.values())
            
            if not processes:
                return {
                    "success": False,
                    "message": "没有进程可以模拟"
                }
            
            for process in processes:
                if process.state == 'created':
                    process.change_state('ready')
            
            processes.sort(key=lambda p: p.arrival_time)
            
            current_time = 0
            schedule_timeline = []
            
            for process in processes:
                if process.arrival_time > current_time:
                    current_time = process.arrival_time
                
                process.change_state('running')
                process.logical_start_time = current_time
                
                current_time += process.burst_time
                process.change_state('terminated')
                process.logical_completion_time = current_time
                
                schedule_timeline.append({
                    'pid': process.pid,
                    'name': process.name,
                    'start_time': process.logical_start_time,
                    'completion_time': process.logical_completion_time,
                    'waiting_time': round(process.waiting_time(), 2),
                    'turnaround_time': round(process.turnaround_time(), 2)
                })
            
            if processes:
                avg_waiting = sum(p.waiting_time() for p in processes) / len(processes)
                avg_turnaround = sum(p.turnaround_time() for p in processes) / len(processes)
            else:
                avg_waiting = 0
                avg_turnaround = 0
            
            return {
                "success": True,
                "message": "模拟运行完成",
                "timeline": schedule_timeline,
                "average_waiting_time": round(avg_waiting, 2),
                "average_turnaround_time": round(avg_turnaround, 2)
            }
            
        except Exception as e:
            logging.error(f"运行模拟时出错: {str(e)}")
            return {
                "success": False,
                "error": str(e)
            }
    
    def get_stats(self):
        try:
            processes = list(self.processes.values())
            
            state_counts = {state: 0 for state in Process.states}
            for process in processes:
                state_counts[process.state] += 1
            
            return {
                "success": True,
                "total": len(processes),
                "states": state_counts
            }
        except Exception as e:
            logging.error(f"获取统计信息时出错: {str(e)}")
            return {
                "success": False,
                "error": str(e)
            }