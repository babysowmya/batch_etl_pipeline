import streamlit as st
import psycopg2
import pandas as pd
import plotly.express as px

st.set_page_config(page_title="ETL Pipeline Dashboard", layout="wide")
st.title("📊 Batch ETL Pipeline Dashboard")

@st.cache_resource
def get_connection():
    return psycopg2.connect(
        host="postgres", database="airflow",
        user="airflow", password="airflow"
    )

@st.cache_data(ttl=60)
def load_data(query):
    conn = get_connection()
    return pd.read_sql(query, conn)

# --- Metric 1: Events by type ---
st.subheader("Events by Type")
df_evt = load_data("SELECT event_type, SUM(event_count) as total FROM events_by_type GROUP BY event_type ORDER BY total DESC")
if not df_evt.empty:
    fig = px.bar(df_evt, x="event_type", y="total", color="event_type", title="Total Events by Type")
    st.plotly_chart(fig, use_container_width=True)

# --- Metric 2: Revenue by product ---
st.subheader("Revenue by Product")
df_rev = load_data("SELECT product, SUM(total_revenue) as revenue FROM revenue_by_product GROUP BY product ORDER BY revenue DESC")
if not df_rev.empty:
    fig2 = px.pie(df_rev, names="product", values="revenue", title="Revenue Share by Product")
    st.plotly_chart(fig2, use_container_width=True)

# --- Metric 3: Top countries ---
st.subheader("Top Countries by Users")
df_ctry = load_data("SELECT country, SUM(users) as users FROM top_countries GROUP BY country ORDER BY users DESC LIMIT 10")
if not df_ctry.empty:
    fig3 = px.bar(df_ctry, x="country", y="users", title="Users by Country")
    st.plotly_chart(fig3, use_container_width=True)

st.caption("Data refreshes every 60 seconds. Powered by PostgreSQL + Streamlit.")