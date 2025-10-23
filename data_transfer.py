import pandas as pd
from sqlalchemy import create_engine, text
import time
import queue
import threading

# ==============================================================================
# 1. 配置源数据库和目标数据库连接信息
# 请根据您的实际情况修改下面的连接参数
# ==============================================================================

# 源数据库信息 (Source)
SOURCE_DB_CONFIG = {
    "user": "readonly_cas25_test",
    "password": "readonly_cas25_test",  # <--- 在这里填写源数据库密码
    "host": "10.128.21.148", # 从截图"信息"中看，主机IP可能是这个
    "port": "5431",
    "database": "cas25_test",
}

# 目标数据库信息 (Target)
TARGET_DB_CONFIG = {
    "user": "cas25_qa",
    "password": "cas25_qa",  # <--- 在这里填写目标数据库密码
    "host": "10.128.21.134",
    "port": "5432",
    "database": "cas25_test_qa",
}

# ==============================================================================
# 2. 配置传输的数据表和批次大小
# ==============================================================================

# 源表信息
SOURCE_SCHEMA = "bi_to_cas25"
SOURCE_TABLE = "pi_policy_data_info_mon"  # <--- 已根据您的要求更新

# 目标表信息
TARGET_SCHEMA = "zh"  # 注意：这个schema名字比较特殊，如果脚本运行不成功，请检查名字是否正确
TARGET_TABLE = "pi_policy_data_info_mon"  # <--- 已根据您的要求更新

# 批次大小 (每次读取和写入的行数)
CHUNK_SIZE = 10000  # <--- 您可以根据内存和网络情况调整这个值

# ==============================================================================
# 3. 异步执行数据传输 (代码结构重构)
# ==============================================================================

def get_db_engine(config):
    """根据配置创建SQLAlchemy数据库引擎"""
    user = config["user"]
    password = config["password"]
    host = config["host"]
    port = config["port"]
    database = config["database"]
    return create_engine(f"postgresql://{user}:{password}@{host}:{port}/{database}", pool_size=5, max_overflow=5)

def reader_task(source_engine, table_name, start_date, end_date, total_rows_to_transfer, data_queue, error_event):
    """
    生产者(读取者)线程: 从源数据库分页读取数据，并放入队列。
    """
    try:
        print("[读取者] 线程已启动。")
        total_rows_read = 0
        last_id = ''

        while total_rows_read < total_rows_to_transfer:
            if error_event.is_set():
                print("[读取者] 检测到写入错误，提前终止读取。")
                break

            paginated_query = f"""
                SELECT * FROM {table_name}
                WHERE stat_date >= '{start_date}' AND stat_date < '{end_date}'
                  AND id > '{last_id}'
                ORDER BY id
                LIMIT {CHUNK_SIZE}
            """
            
            chunk_df = pd.read_sql_query(paginated_query, source_engine)

            if chunk_df.empty:
                break

            last_id = chunk_df['id'].iloc[-1]
            total_rows_read += len(chunk_df)
            data_queue.put(chunk_df) # 将数据块放入队列

        print("[读取者] 所有数据读取完毕，正在通知写入者...")
        data_queue.put(None)  # 发送结束信号
    except Exception as e:
        print(f"[读取者] 线程发生致命错误: {e}")
        error_event.set() # 发生错误，设置事件通知其他线程
        data_queue.put(None)

def writer_task(target_engine, total_rows_to_transfer, data_queue, error_event):
    """
    消费者(写入者)线程: 从队列中获取数据，并写入目标数据库。
    """
    try:
        print("[写入者] 线程已启动，等待数据...")
        total_rows_written = 0
        chunk_num = 0
        total_chunks = (total_rows_to_transfer // CHUNK_SIZE) + (1 if total_rows_to_transfer % CHUNK_SIZE > 0 else 0)

        while not error_event.is_set():
            chunk_df = data_queue.get() # 从队列获取数据，如果队列为空则会阻塞等待

            if chunk_df is None:
                print("[写入者] 收到结束信号。")
                break # 结束信号
            
            chunk_num += 1
            num_rows = len(chunk_df)

            # 将数据写入目标数据库
            chunk_df.to_sql(
                name=TARGET_TABLE,
                con=target_engine,
                schema=TARGET_SCHEMA,
                if_exists="append",
                index=False,
                method="multi",
            )
            total_rows_written += num_rows
            progress = (total_rows_written / total_rows_to_transfer) * 100
            print(f"  [进度] 第 {chunk_num}/{total_chunks} 批数据写入完成 ({num_rows}行)，总进度: {progress:.2f}%")
            
        if total_rows_written == total_rows_to_transfer:
             print("[写入者] 所有数据均已成功写入。")

    except Exception as e:
        print(f"[写入者] 线程发生致命错误: {e}")
        error_event.set() # 发生错误，设置事件通知其他线程

def transfer_data():
    """主函数: 设置并协调生产者和消费者线程"""
    start_time = time.time()
    print("开始异步数据传输...")

    source_engine = get_db_engine(SOURCE_DB_CONFIG)
    target_engine = get_db_engine(TARGET_DB_CONFIG)

    # 步骤 1: 清空并验证目标表
    target_table_full_name = f'"{TARGET_SCHEMA}"."{TARGET_TABLE}"'
    try:
        print(f"准备清空目标表 {target_table_full_name}...")
        with target_engine.connect() as connection:
            with connection.begin():
                connection.execute(text(f"TRUNCATE TABLE {target_table_full_name}"))
        print("目标表清空操作已提交。")

        with target_engine.connect() as connection:
            count_result = connection.execute(text(f"SELECT COUNT(*) FROM {target_table_full_name}")).scalar()
        if count_result != 0:
            print(f"!!! 验证失败：目标表在 TRUNCATE 后仍包含 {count_result} 行数据！脚本终止。")
            return
        print("验证成功：目标表当前行数为 0。")
    except Exception as e:
        print(f"清空或验证目标表时出错: {e}")
        return

    # 步骤 2: 计算总行数
    table_name = f'"{SOURCE_SCHEMA}"."{SOURCE_TABLE}"'
    start_date = "2024-12-01"
    end_date = "2025-01-01"
    try:
        count_query = f"SELECT COUNT(*) FROM {table_name} WHERE stat_date >= '{start_date}' AND stat_date < '{end_date}'"
        print("正在计算需要传输的总行数...")
        total_rows_to_transfer = pd.read_sql_query(count_query, source_engine).iloc[0, 0]
        if total_rows_to_transfer == 0:
            print("源表中没有找到 '202412' 月份的数据，无需传输。")
            return
        print(f"查询到 {total_rows_to_transfer} 行数据需要传输。")
    except Exception as e:
        print(f"计算总行数时出错: {e}")
        return

    # 步骤 3: 设置队列和事件，并启动线程
    data_queue = queue.Queue(maxsize=10) # 设置队列，最多缓存10个批次的数据
    error_event = threading.Event()

    reader = threading.Thread(target=reader_task, args=(source_engine, table_name, start_date, end_date, total_rows_to_transfer, data_queue, error_event))
    writer = threading.Thread(target=writer_task, args=(target_engine, total_rows_to_transfer, data_queue, error_event))

    reader.start()
    writer.start()

    reader.join() # 等待读取者线程结束
    writer.join() # 等待写入者线程结束

    # 步骤 4: 结束并报告
    end_time = time.time()
    if error_event.is_set():
        print("\n数据传输因发生错误而提前中止。")
    else:
        print("\n数据传输完成！")
        print(f"总耗时: {end_time - start_time:.2f} 秒。")

if __name__ == "__main__":
    transfer_data()
