from flask import Flask, jsonify, request, render_template
import logging
import os

# 创建Flask应用实例
app = Flask(__name__, 
            template_folder='templates',
            static_folder='static')

# 设置调试模式和端口配置
app.config['DEBUG'] = True
app.config['PORT'] = 5000
app.config['SECRET_KEY'] = 'your-secret-key-here'

# 设置日志记录
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# 导入各个模块
try:
    from modules.process_manager import ProcessManager
    from modules.ipc_manager import IPCManager
    from modules.sync_manager import SyncManager
    from modules.schedule_manager import ScheduleManager
    logging.info("所有模块导入成功")
except ImportError as e:
    logging.warning(f"模块导入警告: {e}")

# 创建各个模块的实例
process_manager = None
ipc_manager = None
sync_manager = None
schedule_manager = None

try:
    process_manager = ProcessManager()
    ipc_manager = IPCManager()
    sync_manager = SyncManager()
    schedule_manager = ScheduleManager()
    logging.info("所有模块管理器实例化成功")
except Exception as e:
    logging.warning(f"模块管理器实例化警告: {e}")

# 辅助函数：如果管理器已初始化则调用指定方法，否则返回 500 错误
def _call_mgr_or_500(mgr, method, *args, **kwargs):
    if not mgr:
        return jsonify({"success": False, "error": "模块未初始化"}), 500
    if isinstance(method, str):
        func = getattr(mgr, method)
    else:
        func = method
    return func(*args, **kwargs)

# 主页路由 - 模块选择界面
@app.route('/')
def home():
    return render_template('index.html')

# 模块1：进程与线程管理
@app.route('/module1')
def module1():
    return render_template('module1_process.html')

@app.route('/api/module1/create-sample', methods=['POST'])
def create_sample_processes():
    return _call_mgr_or_500(process_manager, 'create_sample_processes')

@app.route('/api/module1/processes', methods=['GET'])
def get_processes():
    return _call_mgr_or_500(process_manager, 'get_all_processes')

@app.route('/api/module1/run-fcfs', methods=['POST'])
def run_fcfs():
    return _call_mgr_or_500(process_manager, 'run_fcfs_simulation')

@app.route('/api/module1/clear', methods=['POST'])
def clear_processes():
    return _call_mgr_or_500(process_manager, 'clear_all_processes')

@app.route('/api/module1/stats', methods=['GET'])
def get_process_stats():
    return _call_mgr_or_500(process_manager, 'get_stats')

# 模块2：进程间通信 (IPC)
@app.route('/module2')
def module2():
    return render_template('module2_ipc.html')

# IPC API 路由
@app.route('/api/module2/create-pair', methods=['POST'])
def create_ipc_pair():
    return _call_mgr_or_500(ipc_manager, 'create_ipc_pair')

@app.route('/api/module2/send-message', methods=['POST'])
def send_ipc_message():
    data = request.json or {}
    sender = data.get('sender')
    receiver = data.get('receiver')
    message = data.get('message')
    return _call_mgr_or_500(ipc_manager, lambda: ipc_manager.send_message(sender, receiver, message))

@app.route('/api/module2/clear-messages', methods=['POST'])
def clear_ipc_messages():
    return _call_mgr_or_500(ipc_manager, 'clear_messages')

@app.route('/api/module2/status', methods=['GET'])
def get_ipc_status():
    return _call_mgr_or_500(ipc_manager, 'get_status')

# 模块3：进程同步
@app.route('/module3')
def module3():
    return render_template('module3_sync.html')

# 同步机制API路由
@app.route('/api/module3/setup-producer-consumer', methods=['POST'])
def setup_producer_consumer():
    return _call_mgr_or_500(sync_manager, 'setup_producer_consumer')

@app.route('/api/module3/setup-reader-writer', methods=['POST'])
def setup_reader_writer():
    return _call_mgr_or_500(sync_manager, 'setup_reader_writer')

@app.route('/api/module3/setup-dining-philosophers', methods=['POST'])
def setup_dining_philosophers():
    return _call_mgr_or_500(sync_manager, 'setup_dining_philosophers')

@app.route('/api/module3/producer-operation/<int:pid>', methods=['POST'])
def producer_operation(pid):
    return _call_mgr_or_500(sync_manager, lambda: sync_manager.producer_operation(pid))

@app.route('/api/module3/consumer-operation/<int:pid>', methods=['POST'])
def consumer_operation(pid):
    return _call_mgr_or_500(sync_manager, lambda: sync_manager.consumer_operation(pid))

@app.route('/api/module3/reader-operation/<int:pid>', methods=['POST'])
def reader_operation(pid):
    return _call_mgr_or_500(sync_manager, lambda: sync_manager.reader_operation(pid))

@app.route('/api/module3/writer-operation/<int:pid>', methods=['POST'])
def writer_operation(pid):
    return _call_mgr_or_500(sync_manager, lambda: sync_manager.writer_operation(pid))

@app.route('/api/module3/philosopher-operation/<int:pid>', methods=['POST'])
def philosopher_operation(pid):
    return _call_mgr_or_500(sync_manager, lambda: sync_manager.philosopher_operation(pid))

@app.route('/api/module3/auto-step', methods=['POST'])
def auto_step():
    data = request.json or {}
    problem_type = data.get('problem_type')
    return _call_mgr_or_500(sync_manager, lambda: sync_manager.auto_step(problem_type))

@app.route('/api/module3/reset', methods=['POST'])
def reset_sync_problem():
    return _call_mgr_or_500(sync_manager, 'reset_problem')

@app.route('/api/module3/status', methods=['GET'])
def get_sync_status():
    return _call_mgr_or_500(sync_manager, 'get_status')

@app.route('/api/module3/set-speed', methods=['POST'])
def set_simulation_speed():
    data = request.json or {}
    speed = data.get('speed', 1.0)
    return _call_mgr_or_500(sync_manager, lambda: sync_manager.set_simulation_speed(speed))

# 模块4：CPU调度
@app.route('/module4')
def module4():
    return render_template('module4_schedule.html')

@app.route('/api/module4/create-sample', methods=['POST'])
def create_schedule_sample():
    data = request.json or {}
    count = data.get('count', 5)
    return _call_mgr_or_500(schedule_manager, lambda: schedule_manager.create_sample_processes(count))

@app.route('/api/module4/processes', methods=['GET'])
def get_schedule_processes():
    return _call_mgr_or_500(schedule_manager, 'get_current_status')

@app.route('/api/module4/fcfs', methods=['POST'])
def run_fcfs_algorithm():
    return _call_mgr_or_500(schedule_manager, 'fcfs_scheduling')

@app.route('/api/module4/sjf', methods=['POST'])
def run_sjf_algorithm():
    return _call_mgr_or_500(schedule_manager, 'sjf_scheduling')

@app.route('/api/module4/rr', methods=['POST'])
def run_rr_algorithm():
    data = request.json or {}
    quantum = data.get('quantum')
    return _call_mgr_or_500(schedule_manager, lambda: schedule_manager.rr_scheduling(quantum))

@app.route('/api/module4/priority', methods=['POST'])
def run_priority_algorithm():
    return _call_mgr_or_500(schedule_manager, 'priority_scheduling')

@app.route('/api/module4/compare', methods=['POST'])
def compare_algorithms():
    return _call_mgr_or_500(schedule_manager, 'compare_algorithms')

@app.route('/api/module4/clear', methods=['POST'])
def clear_schedule_data():
    if not schedule_manager:
        return jsonify({"success": False, "error": "调度模块未初始化"}), 500
    schedule_manager.__init__()
    return jsonify({"success": True, "message": "调度数据已清空"})

# 通用测试路由
@app.route('/api/test', methods=['GET'])
def test_api():
    return jsonify({
        "success": True,
        "message": "API服务正常运行",
        "modules": {
            "process": process_manager is not None,
            "ipc": ipc_manager is not None,
            "sync": sync_manager is not None,
            "schedule": schedule_manager is not None
        }
    })

# 创建必要的文件夹
def create_folders():
    folders = ['templates', 'static/css', 'static/js', 'modules']
    for folder in folders:
        if not os.path.exists(folder):
            os.makedirs(folder)
            logging.info(f"创建文件夹: {folder}")

if __name__ == '__main__':
    create_folders()
    logging.info(f"服务器启动在端口 {app.config['PORT']}")
    logging.info(f"请在浏览器中打开: http://localhost:{app.config['PORT']}")
    app.run(host='0.0.0.0', port=app.config['PORT'], debug=app.config['DEBUG'])