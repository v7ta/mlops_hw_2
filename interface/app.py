import streamlit as st
import pandas as pd
from kafka import KafkaProducer
import json
import time
import os
import uuid
import psycopg2
import matplotlib.pyplot as plt

# Конфигурация Kafka
KAFKA_CONFIG = {
    "bootstrap_servers": os.getenv("KAFKA_BROKERS", "kafka:9092"),
    "topic": os.getenv("KAFKA_TOPIC", "transactions")
}

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "postgres"),
    "port": os.getenv("DB_PORT", "5432"),
    "dbname": os.getenv("DB_NAME", "fraud_detection"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres")
}


def get_db_connection():
    return psycopg2.connect(**DB_CONFIG)


def load_file(uploaded_file):
    """Загрузка CSV файла в DataFrame"""
    try:
        return pd.read_csv(uploaded_file)
    except Exception as e:
        st.error(f"Ошибка загрузки файла: {str(e)}")
        return None

def send_to_kafka(df, topic, bootstrap_servers):
    """Отправка данных в Kafka с уникальным ID транзакции"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            security_protocol="PLAINTEXT"
        )
        
        # Генерация уникальных ID для всех транзакций
        df['transaction_id'] = [str(uuid.uuid4()) for _ in range(len(df))]
        
        progress_bar = st.progress(0)
        total_rows = len(df)
        
        for idx, row in df.iterrows():
            # Отправляем данные вместе с ID
            producer.send(
                topic, 
                value={
                    "transaction_id": row['transaction_id'],
                    "data": row.drop('transaction_id').to_dict()
                }
            )
            progress_bar.progress((idx + 1) / total_rows)
            time.sleep(0.01)
            
        producer.flush()
     
        return True
    except Exception as e:
        st.error(f"Ошибка отправки данных: {str(e)}")
        return False


def get_fraud_transactions():
    try:
        conn = get_db_connection()
        query = """
            SELECT transaction_id, score, fraud_flag, created_at
            FROM transactions_scores
            WHERE fraud_flag = 1
            ORDER BY created_at DESC
            LIMIT 10
        """
        df = pd.read_sql(query, conn)
        conn.close()
        return df
    except Exception as e:
        st.error(f"Ошибка получения данных: {str(e)}")
        return pd.DataFrame()


def get_score_distribution():
    try:
        conn = get_db_connection()
        query = """
            SELECT score
            FROM transactions_scores
            ORDER BY created_at DESC
            LIMIT 100
        """
        df = pd.read_sql(query, conn)
        conn.close()
        return df
    except Exception as e:
        st.error(f"Ошибка получения данных: {str(e)}")
        return pd.DataFrame()


if "uploaded_files" not in st.session_state:
    st.session_state.uploaded_files = {}

st.set_page_config(
    page_title="Fraud Detection System",
    page_icon="🔍",
    layout="wide"
)

tab1, tab2 = st.tabs(["📤 Отправка данных", "📊 Результаты"])

with tab1:
    st.title("📤 Отправка данных в Kafka")

    # Блок загрузки файлов
    uploaded_file = st.file_uploader(
        "Загрузите CSV файл с транзакциями",
        type=["csv"]
    )

    if uploaded_file and uploaded_file.name not in st.session_state.uploaded_files:
        # Добавляем файл в состояние
        st.session_state.uploaded_files[uploaded_file.name] = {
            "status": "Загружен",
            "df": load_file(uploaded_file)
        }
        st.success(f"Файл {uploaded_file.name} успешно загружен!")

    # Список загруженных файлов
    if st.session_state.uploaded_files:
        st.subheader("🗂 Список загруженных файлов")
        
        for file_name, file_data in st.session_state.uploaded_files.items():
            cols = st.columns([4, 2, 2])
            
            with cols[0]:
                st.markdown(f"**Файл:** `{file_name}`")
                st.markdown(f"**Статус:** `{file_data['status']}`")
            
            with cols[2]:
                if st.button(f"Отправить {file_name}", key=f"send_{file_name}"):
                    if file_data["df"] is not None:
                        with st.spinner("Отправка..."):
                            success = send_to_kafka(
                                file_data["df"],
                                KAFKA_CONFIG["topic"],
                                KAFKA_CONFIG["bootstrap_servers"]
                            )
                            if success:
                                st.session_state.uploaded_files[file_name]["status"] = "Отправлен"
                                st.rerun()
                    else:
                        st.error("Файл не содержит данных")

with tab2:
    st.title("📊 Результаты скоринга")
    
    if st.button("Посмотреть результаты", type="primary"):
        st.subheader("Последние 10 транзакций с флагом мошенничества")
        
        fraud_df = get_fraud_transactions()
        
        if not fraud_df.empty:
            st.dataframe(
                fraud_df,
                use_container_width=True,
                column_config={
                    "transaction_id": "ID транзакции",
                    "score": st.column_config.NumberColumn("Скор", format="%.4f"),
                    "fraud_flag": "Флаг фрода",
                    "created_at": st.column_config.DatetimeColumn("Время", format="DD.MM.YYYY HH:mm:ss")
                }
            )
        else:
            st.info("Транзакции с флагом мошенничества не найдены")
        
        st.subheader("Распределение скоров (последние 100 транзакций)")
        
        scores_df = get_score_distribution()
        
        if not scores_df.empty:
            fig, ax = plt.subplots(figsize=(10, 5))
            ax.hist(scores_df['score'], bins=20, color='#FF6B6B', edgecolor='white', alpha=0.8)
            ax.set_xlabel('Score', fontsize=12)
            ax.set_ylabel('Количество', fontsize=12)
            ax.set_title(f'Распределение скоров ({len(scores_df)} транзакций)', fontsize=14)
            ax.set_facecolor('#0E1117')
            fig.patch.set_facecolor('#0E1117')
            ax.tick_params(colors='white')
            ax.xaxis.label.set_color('white')
            ax.yaxis.label.set_color('white')
            ax.title.set_color('white')
            for spine in ax.spines.values():
                spine.set_color('white')
            st.pyplot(fig)
            plt.close()
        else:
            st.info("Данные для построения гистограммы отсутствуют")