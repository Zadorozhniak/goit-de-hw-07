# Повний код DAG для підрахунку медалей з розгалуженням, затримкою та сенсором свіжості

from datetime import datetime, timedelta
import random
import time

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.python import PythonSensor
from airflow.providers.mysql.hooks.mysql import MySqlHook

# КОНФІГУРАЦІЯ
DEFAULT_ARGS = {
    'owner': 'student',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(seconds=30),
}

# Ім'я з'єднання з MySQL (має бути створене в Airflow Admin -> Connections)
MYSQL_CONN_ID = 'mysql_default'

# Назва таблиці, яку створить DAG (цільова таблиця)
TARGET_TABLE = 'medal_counts'

# Назва джерела даних (ваша таблиця з олімпійськими результатами)
SOURCE_TABLE = 'olympic_dataset.athlete_event_results'

# ФУНКЦІЇ ДЛЯ ЗАВДАНЬ 
def create_table_if_not_exists():
    """Пункт 1: створення таблиці medal_counts (якщо не існує) з полями id, medal_type, count, created_at"""
    hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
        id INT AUTO_INCREMENT PRIMARY KEY,
        medal_type VARCHAR(10) NOT NULL,
        count INT NOT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    hook.run(create_sql)
    print(f"Таблиця {TARGET_TABLE} перевірена/створена")

def branch_random_medal(**context):
    """Пункти 2 і 3: випадковий вибір медалі та повернення імені гілки"""
    medal = random.choice(['Bronze', 'Silver', 'Gold'])
    # Відповідно до обраної медалі повертаємо назву завдання, яке має виконатись
    task_id = f'count_{medal.lower()}'
    print(f"Обрано тип медалі: {medal} -> перехід до завдання {task_id}")
    return task_id

def count_and_insert(medal_type, **context):
    """Пункт 4: підрахунок кількості записів із вказаною медаллю та вставка в цільову таблицю"""
    hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
    
    # Підрахунок кількості рядків у таблиці-джерелі з фільтром по medal
    count_sql = f"SELECT COUNT(*) FROM {SOURCE_TABLE} WHERE medal = '{medal_type}';"
    result = hook.get_first(count_sql)
    cnt = result[0] if result else 0
    
    # Вставка отриманого значення в цільову таблицю
    insert_sql = f"""
        INSERT INTO {TARGET_TABLE} (medal_type, count, created_at)
        VALUES ('{medal_type}', {cnt}, NOW());
    """
    hook.run(insert_sql)
    print(f"Вставлено: {medal_type}, кількість = {cnt}")

def delay_35_seconds():
    """Пункт 5: затримка виконання на 35 секунд (імітація довгого процесу)"""
    print("Початок затримки на 35 секунд...")
    time.sleep(35)
    print("Затримка завершена")

def check_last_record_freshness():
    """
    Пункт 6: перевіряє, чи найновіший запис у цільовій таблиці має created_at не старше 30 секунд.
    Повертає True, якщо вік <= 30 секунд, інакше False.
    """
    hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
    query = f"""
        SELECT MAX(created_at) FROM {TARGET_TABLE};
    """
    result = hook.get_first(query)
    if not result or result[0] is None:
        print("Таблиця порожня – свіжість неможливо перевірити.")
        return False
    
    latest_ts = result[0]  # datetime об'єкт з бази даних
    # Поточна дата/час у UTC (Airflow та MySQL зазвичай використовують UTC)
    age_seconds = (datetime.utcnow() - latest_ts).total_seconds()
    print(f"Останній запис від {latest_ts}, вік: {age_seconds:.2f} сек")
    return age_seconds <= 30

# ВИЗНАЧЕННЯ DAG 
with DAG(
    dag_id='medal_count_branching_dag',
    default_args=DEFAULT_ARGS,
    schedule_interval=None,        # вручну, без розкладу
    catchup=False,
    tags=['homework', 'mysql', 'branching'],
) as dag:
    
    # 1. Завдання створення таблиці
    create_table = PythonOperator(
        task_id='create_table',
        python_callable=create_table_if_not_exists,
    )
    
    # 2. Розгалуження на основі випадкового вибору медалі
    branch_task = BranchPythonOperator(
        task_id='branch_choice',
        python_callable=branch_random_medal,
    )
    
    # 3. Три завдання підрахунку (кожне для свого типу медалі)
    count_bronze = PythonOperator(
        task_id='count_bronze',
        python_callable=count_and_insert,
        op_kwargs={'medal_type': 'Bronze'},
    )
    
    count_silver = PythonOperator(
        task_id='count_silver',
        python_callable=count_and_insert,
        op_kwargs={'medal_type': 'Silver'},
    )
    
    count_gold = PythonOperator(
        task_id='count_gold',
        python_callable=count_and_insert,
        op_kwargs={'medal_type': 'Gold'},
    )
    
    # 4. Точка об'єднання гілок (виконується після того, як будь-яка з трьох гілок завершиться)
    join = DummyOperator(
        task_id='join',
        trigger_rule='one_success'   # достатньо одного успішного завдання з гілок
    )
    
    # 5. Завдання затримки на 35 секунд
    delay = PythonOperator(
        task_id='delay_35_seconds',
        python_callable=delay_35_seconds,
        trigger_rule='one_success'   # також виконується після успіху однієї з гілок
    )
    
    # 6. Сенсор, який перевіряє свіжість останнього запису (тайм-аут 30 секунд)
    freshness_sensor = PythonSensor(
        task_id='check_last_record_freshness',
        python_callable=check_last_record_freshness,
        mode='poke',
        timeout=30,          # якщо за 30 секунд умова не стане True → fall
        poke_interval=5,
        soft_fail=False,     # жорстка помилка (task fails)
    )
    
    # ПОБУДОВА ЗВ'ЯЗКІВ (DAG GRAPH)
    create_table >> branch_task
    
    branch_task >> [count_bronze, count_silver, count_gold]
    
    [count_bronze, count_silver, count_gold] >> join
    join >> delay >> freshness_sensor