"""
Streamlit дашборд для визуализации метрик покупательского поведения.
"""

import os
import pandas as pd
import streamlit as st
from sqlalchemy import create_engine
import plotly.express as px
import plotly.graph_objects as go

# Параметры подключения к PostgreSQL
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "dwh")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

# Строка подключения
CONNECTION_STRING = (
    f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@"
    f"{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)


@st.cache_data(ttl=300)
def load_data():
    """Загружает данные из PostgreSQL."""
    try:
        engine = create_engine(CONNECTION_STRING)
        query = "SELECT * FROM customer_metrics ORDER BY total_spent DESC"
        df = pd.read_sql(query, engine)
        df["last_purchase"] = pd.to_datetime(df["last_purchase"])
        return df
    except Exception as e:
        st.error(f"Ошибка загрузки данных: {e}")
        return pd.DataFrame()


def main():
    st.set_page_config(
        page_title="Анализ покупательского поведения",
        page_icon="📊",
        layout="wide"
    )
    
    st.title("📊 Анализ покупательского поведения")
    st.markdown("---")
    
    # Загружаем данные
    df = load_data()
    
    if df.empty:
        st.warning("Данные не найдены. Убедитесь, что DAG в Airflow выполнен успешно.")
        return
    
    # Боковая панель с фильтрами
    st.sidebar.header("🔍 Фильтры")
    
    # Фильтр по дате последней покупки
    if not df.empty:
        min_date = df["last_purchase"].min().date()
        max_date = df["last_purchase"].max().date()
        
        date_range = st.sidebar.date_input(
            "Период последней покупки",
            value=(min_date, max_date),
            min_value=min_date,
            max_value=max_date
        )
        
        if isinstance(date_range, tuple) and len(date_range) == 2:
            start_date, end_date = date_range
            df = df[
                (df["last_purchase"].dt.date >= start_date) &
                (df["last_purchase"].dt.date <= end_date)
            ]
        
        # Фильтр по категории
        categories = ["Все"] + sorted(df["top_category"].unique().tolist())
        selected_category = st.sidebar.selectbox("Категория", categories)
        
        if selected_category != "Все":
            df = df[df["top_category"] == selected_category]
    
    # Основные метрики
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Всего клиентов", len(df))
    
    with col2:
        total_revenue = df["total_spent"].sum() if not df.empty else 0
        st.metric("Общая выручка", f"{total_revenue:,.2f} ₽")
    
    with col3:
        avg_revenue = df["total_spent"].mean() if not df.empty else 0
        st.metric("Средняя выручка на клиента", f"{avg_revenue:,.2f} ₽")
    
    with col4:
        avg_ticket = df["avg_ticket"].mean() if not df.empty else 0
        st.metric("Средний чек", f"{avg_ticket:,.2f} ₽")
    
    st.markdown("---")
    
    # Топ-10 клиентов
    st.header("🏆 Топ-10 клиентов по выручке")
    
    if not df.empty:
        top_customers = df.nlargest(10, "total_spent")[
            ["user_id", "total_spent", "avg_ticket", "purchase_count", "top_category"]
        ]
        
        fig = px.bar(
            top_customers,
            x="user_id",
            y="total_spent",
            color="top_category",
            labels={"user_id": "ID клиента", "total_spent": "Выручка, ₽"},
            title="Топ-10 клиентов"
        )
        fig.update_xaxes(tickangle=-45)
        st.plotly_chart(fig, use_container_width=True)
        
        st.dataframe(top_customers, use_container_width=True)
    
    st.markdown("---")
    
    # Распределение по категориям
    col1, col2 = st.columns(2)
    
    with col1:
        st.header("📦 Распределение по категориям")
        if not df.empty:
            category_dist = df["top_category"].value_counts()
            fig_pie = px.pie(
                values=category_dist.values,
                names=category_dist.index,
                title="Распределение клиентов по категориям"
            )
            st.plotly_chart(fig_pie, use_container_width=True)
    
    with col2:
        st.header("💰 Выручка по категориям")
        if not df.empty:
            category_revenue = df.groupby("top_category")["total_spent"].sum().sort_values(ascending=False)
            fig_bar = px.bar(
                x=category_revenue.index,
                y=category_revenue.values,
                labels={"x": "Категория", "y": "Выручка, ₽"},
                title="Выручка по категориям"
            )
            st.plotly_chart(fig_bar, use_container_width=True)
    
    st.markdown("---")
    
    # Полная таблица данных
    st.header("📋 Все данные")
    st.dataframe(df, use_container_width=True, height=400)
    
    # Кнопка обновления данных
    if st.button("🔄 Обновить данные"):
        st.cache_data.clear()
        st.rerun()


if __name__ == "__main__":
    main()

