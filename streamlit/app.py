import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from clickhouse_driver import Client
import redis
import json
import os
import sqlglot
from datetime import datetime

st.set_page_config(
    page_title="StadiumPulse Analytics",
    page_icon="🏟️",
    layout="wide",
    initial_sidebar_state="expanded"
)

@st.cache_resource
def get_clickhouse():
    return Client(host='localhost', port=9000, database='stadiumdb')

@st.cache_resource
def get_redis():
    return redis.Redis(host='localhost', port=6379, decode_responses=True)

clickhouse = get_clickhouse()
redis_client = get_redis()

def query_df(sql):
    try:
        result = clickhouse.execute(sql, with_column_types=True)
        rows = result[0]
        columns = [col[0] for col in result[1]]
        return pd.DataFrame(rows, columns=columns)
    except Exception as e:
        st.error(f"Query failed: {e}")
        return pd.DataFrame()

def model_metric(model, metric):
    """Measured metric written by the ml/ evaluation scripts (None if that model has not been evaluated)."""
    try:
        r = clickhouse.execute("SELECT value FROM stadiumdb.model_metrics WHERE model = %(m)s AND metric = %(k)s "
                               "ORDER BY evaluated_at DESC LIMIT 1", {"m": model, "k": metric})
        return r[0][0] if r else None
    except Exception:
        return None

def run_query(sql):
    try:
        result = clickhouse.execute(sql.strip(), with_column_types=True)
        rows = result[0]
        columns = [col[0] for col in result[1]]
        return pd.DataFrame(rows, columns=columns), None
    except Exception as e:
        return None, str(e)

from rag_sql import KEYWORD_PAIRS, KNOWN_SCHEMA, keyword_match, validate_sql, generate_sql  # noqa: E402,F401

with st.sidebar:
    st.title("🏟️ StadiumPulse")
    st.caption("Real-Time Stadium Analytics")
    st.divider()
    st.subheader("Pipeline Health")
    try:
        last_event = redis_client.get('pipeline:last_event')
        events_processed = redis_client.get('pipeline:events_processed')
        dlq_count = redis_client.get('pipeline:dlq_count') or '0'
        lag_alert = redis_client.get('pipeline:lag_alert') or 'false'
        if lag_alert == 'true':
            st.error("⚠️ Consumer lag alert!")
        else:
            st.success("✅ Pipeline healthy")
        st.metric("Events processed", events_processed or '0')
        st.metric("DLQ failures", dlq_count)
        if last_event:
            st.caption(f"Last event: {last_event[:19]}")
    except:
        st.warning("Redis not connected")
    st.divider()
    if st.button("🔄 Refresh data"):
        st.cache_data.clear()
        st.rerun()

st.title("StadiumPulse — Analyst Dashboard")
st.caption(f"Last loaded: {datetime.now().strftime('%H:%M:%S')}")

tab1, tab2, tab3, tab4 = st.tabs([
    "🚨 Churn Risk",
    "📈 Demand Forecast",
    "👥 Cohort Analysis",
    "💬 RAG Chat"
])

with tab1:
    st.header("Season Ticket Churn Risk")
    _auc, _base = model_metric("xgboost_churn", "auc"), model_metric("xgboost_churn", "baseline_auc")
    _p, _r = model_metric("xgboost_churn", "precision"), model_metric("xgboost_churn", "recall")
    st.caption(f"XGBoost model — held-out AUC {_auc:.3f} (attendance-only baseline {_base:.3f}), "
               f"precision {_p:.2f}, recall {_r:.2f} — trained on games 1-20, label = no-show in games 24-30 "
               "(simulated season)" if _auc is not None else "XGBoost model — not evaluated yet (run ml/xgboost_churn.py)")
    col1, col2, col3, col4 = st.columns(4)
    total_fans = query_df("SELECT count(DISTINCT fan_id) as n FROM stadiumdb.churn_scores")
    high_risk = query_df("SELECT count(DISTINCT fan_id) as n FROM stadiumdb.churn_scores WHERE risk_level = 'high'")
    medium_risk = query_df("SELECT count(DISTINCT fan_id) as n FROM stadiumdb.churn_scores WHERE risk_level = 'medium'")
    avg_prob = query_df("SELECT round(avg(churn_probability) * 100, 1) as n FROM stadiumdb.churn_scores")
    with col1:
        st.metric("Total fans scored", total_fans['n'].iloc[0] if len(total_fans) > 0 else 0)
    with col2:
        st.metric("High risk fans 🔴", high_risk['n'].iloc[0] if len(high_risk) > 0 else 0)
    with col3:
        st.metric("Medium risk fans 🟡", medium_risk['n'].iloc[0] if len(medium_risk) > 0 else 0)
    with col4:
        st.metric("Avg churn probability", f"{avg_prob['n'].iloc[0] if len(avg_prob) > 0 else 0}%")
    st.divider()
    st.subheader("Top 50 At-Risk Fans")
    top_fans = query_df("""
        SELECT fan_id, round(churn_probability * 100, 1) as churn_pct,
            risk_level, games_attended, round(avg_spend, 2) as avg_spend, section_zone
        FROM stadiumdb.churn_scores
        ORDER BY churn_probability DESC LIMIT 50
    """)
    if len(top_fans) > 0:
        st.dataframe(top_fans, use_container_width=True, hide_index=True)
    st.divider()
    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Risk Level Distribution")
        risk_dist = query_df("SELECT risk_level, count(*) as count FROM stadiumdb.churn_scores GROUP BY risk_level")
        if len(risk_dist) > 0:
            fig = px.pie(risk_dist, values='count', names='risk_level',
                color='risk_level',
                color_discrete_map={'high': '#EF4444', 'medium': '#F59E0B', 'low': '#22C55E'},
                title="Fan Risk Distribution")
            st.plotly_chart(fig, use_container_width=True)
    with col2:
        st.subheader("Churn by Section Zone")
        zone_churn = query_df("""
            SELECT section_zone, round(avg(churn_probability) * 100, 1) as avg_churn_pct
            FROM stadiumdb.churn_scores GROUP BY section_zone
        """)
        if len(zone_churn) > 0:
            fig = px.bar(zone_churn, x='section_zone', y='avg_churn_pct',
                color='section_zone',
                color_discrete_map={'upper_deck': '#EF4444', 'lower_bowl': '#22C55E'},
                title="Average Churn % by Section Zone")
            st.plotly_chart(fig, use_container_width=True)
    st.divider()
    st.subheader("SHAP Feature Importance — Why Fans Churn")
    shap_importance = query_df("""
        SELECT feature_name, round(avg(abs(shap_value)), 4) as avg_importance
        FROM stadiumdb.churn_shap_values GROUP BY feature_name ORDER BY avg_importance DESC
    """)
    if len(shap_importance) > 0:
        fig = px.bar(shap_importance, x='avg_importance', y='feature_name',
            orientation='h', title="Feature Importance (SHAP)",
            color='avg_importance', color_continuous_scale='Reds')
        fig.update_layout(yaxis={'categoryorder': 'total ascending'})
        st.plotly_chart(fig, use_container_width=True)
    st.subheader("Individual Fan SHAP Explanation")
    fan_id_input = st.number_input("Enter Fan ID", min_value=1000, max_value=9999, value=1000)
    fan_score = query_df(f"SELECT churn_probability, risk_level, games_attended, avg_spend, section_zone FROM stadiumdb.churn_scores WHERE fan_id = {fan_id_input} LIMIT 1")
    fan_shap = query_df(f"SELECT feature_name, shap_value FROM stadiumdb.churn_shap_values WHERE fan_id = {fan_id_input} ORDER BY abs(shap_value) DESC LIMIT 10")
    if len(fan_score) > 0:
        row = fan_score.iloc[0]
        col1, col2, col3 = st.columns(3)
        with col1:
            st.metric("Churn probability", f"{round(row['churn_probability']*100, 1)}%")
        with col2:
            st.metric("Risk level", row['risk_level'].upper())
        with col3:
            st.metric("Games attended", row['games_attended'])
    if len(fan_shap) > 0:
        colors = ['#EF4444' if v > 0 else '#22C55E' for v in fan_shap['shap_value']]
        fig = go.Figure(go.Bar(x=fan_shap['shap_value'], y=fan_shap['feature_name'],
            orientation='h', marker_color=colors))
        fig.update_layout(title=f"SHAP Waterfall — Fan #{fan_id_input}",
            xaxis_title="SHAP value (red = increases churn risk)",
            yaxis={'categoryorder': 'total ascending'})
        st.plotly_chart(fig, use_container_width=True)

with tab2:
    st.header("Concession Demand Forecast")
    _mape, _naive = model_metric("prophet_demand", "mape_best"), model_metric("prophet_demand", "mape_naive")
    st.caption(f"Prophet model — held-out MAPE {_mape:.1f}% vs {_naive:.1f}% for a last-game baseline, "
               "10-minute buckets, test games 25-30 (simulated season)" if _mape is not None
               else "Prophet model — not evaluated yet (run ml/prophet_model.py)")
    st.subheader("Live Stockout Alerts")
    alerts_found = False
    for stand_id in ["A1", "B2", "C1", "D3", "E2"]:
        try:
            alert_data = redis_client.get(f"alert:stockout:{stand_id}")
            if alert_data:
                alert = json.loads(alert_data)
                st.error(f"🚨 Stand {stand_id} — {alert['message']}")
                alerts_found = True
        except:
            pass
    if not alerts_found:
        st.success("✅ No stockout alerts — all stands have sufficient inventory")
    st.divider()
    st.subheader("Next-Game Forecast per Stand (10-minute buckets)")
    forecasts = query_df("""
        SELECT stand_id, forecast_time, round(predicted_units, 0) as predicted_units,
            round(lower_bound, 0) as lower_bound, round(upper_bound, 0) as upper_bound
        FROM stadiumdb.prophet_forecasts ORDER BY stand_id, forecast_time
    """)
    if len(forecasts) > 0:
        fig = px.line(forecasts, x='forecast_time', y='predicted_units', color='stand_id', markers=True,
            title="Predicted units per 10 minutes, next game (halftime peak)")
        st.plotly_chart(fig, use_container_width=True)
        peaks = forecasts.loc[forecasts.groupby('stand_id').predicted_units.idxmax()]
        st.dataframe(peaks.rename(columns={'forecast_time': 'peak_bucket'}), use_container_width=True, hide_index=True)
    st.divider()
    st.subheader("Historical Stand Performance")
    stand_perf = query_df("""
        SELECT stand_id, round(sum(total_revenue), 2) as total_revenue,
            sum(total_units_sold) as total_units
        FROM stadiumdb.gold_stand_hour GROUP BY stand_id ORDER BY total_revenue DESC
    """)
    if len(stand_perf) > 0:
        col1, col2 = st.columns(2)
        with col1:
            fig = px.bar(stand_perf, x='stand_id', y='total_revenue',
                title="Total Revenue per Stand", color='total_revenue', color_continuous_scale='Blues')
            st.plotly_chart(fig, use_container_width=True)
        with col2:
            fig = px.bar(stand_perf, x='stand_id', y='total_units',
                title="Total Units Sold per Stand", color='total_units', color_continuous_scale='Greens')
            st.plotly_chart(fig, use_container_width=True)

with tab3:
    st.header("Fan Cohort Analysis")
    st.subheader("Section Density Over Time")
    density_over_time = query_df("""
        SELECT hour_bucket, round(avg(avg_density_pct), 1) as avg_density,
            round(max(peak_density_pct), 1) as peak_density
        FROM stadiumdb.gold_section_hour GROUP BY hour_bucket ORDER BY hour_bucket ASC LIMIT 48
    """)
    if len(density_over_time) > 0:
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=density_over_time['hour_bucket'], y=density_over_time['avg_density'],
            name='Average Density', line=dict(color='#3B82F6', width=2)))
        fig.add_trace(go.Scatter(x=density_over_time['hour_bucket'], y=density_over_time['peak_density'],
            name='Peak Density', line=dict(color='#EF4444', width=2, dash='dash')))
        fig.update_layout(title="Stadium Density Over Time", hovermode='x unified')
        st.plotly_chart(fig, use_container_width=True)
    st.divider()
    st.subheader("Churn Risk vs Games Attended")
    churn_vs_games = query_df("""
        SELECT games_attended, round(avg(churn_probability) * 100, 1) as avg_churn_pct, count(*) as fan_count
        FROM stadiumdb.churn_scores GROUP BY games_attended ORDER BY games_attended ASC
    """)
    if len(churn_vs_games) > 0:
        fig = px.scatter(churn_vs_games, x='games_attended', y='avg_churn_pct', size='fan_count',
            title="Churn Risk vs Games Attended", color='avg_churn_pct', color_continuous_scale='Reds')
        st.plotly_chart(fig, use_container_width=True)

with tab4:
    st.header("RAG Chat — Ask Your Data")
    _acc = model_metric("rag_sql", "execution_accuracy")
    st.caption("Hybrid keyword matcher + local Mistral 7B + sqlglot validation"
               + (f" — {_acc:.0f}% execution accuracy on the held-out question set" if _acc is not None else "")
               + " — zero cloud exposure")
    st.info("💡 Try: 'which stand has highest sales', 'most crowded section', 'high risk fans', 'best selling item'")

    if "messages" not in st.session_state:
        st.session_state.messages = []

    for message in st.session_state.messages:
        with st.chat_message(message["role"]):
            st.markdown(message["content"])
            if "dataframe" in message:
                st.dataframe(message["dataframe"], use_container_width=True, hide_index=True)

    if prompt := st.chat_input("Ask about your stadium data..."):
        st.session_state.messages.append({"role": "user", "content": prompt})
        with st.chat_message("user"):
            st.markdown(prompt)

        with st.chat_message("assistant"):
            with st.spinner("Thinking..."):

                # FAST PATH — keyword matcher
                sql = keyword_match(prompt)
                if sql:
                    st.caption("✅ Fast path — keyword matcher")
                    df, error = run_query(sql)
                    if error:
                        response = f"Query failed: {error}"
                        st.error(response)
                        st.session_state.messages.append({"role": "assistant", "content": response})
                    elif df is not None and len(df) > 0:
                        response = f"Here's what I found for: **{prompt}**"
                        st.markdown(response)
                        st.dataframe(df, use_container_width=True, hide_index=True)
                        st.session_state.messages.append({"role": "assistant", "content": response, "dataframe": df})
                    else:
                        response = "No data found for that query."
                        st.warning(response)
                        st.session_state.messages.append({"role": "assistant", "content": response})

                else:
                    # SLOW PATH — Mistral + sqlglot validation
                    st.caption("🤖 Slow path — Mistral 7B + sqlglot validation")
                    try:
                        import ollama  # noqa: F401  (ImportError -> friendly message below)
                        generated_sql = generate_sql(prompt, check=lambda s: run_query(s)[1])

                        # sqlglot validation — 3 layers of defense
                        is_valid, error_msg = validate_sql(generated_sql)

                        if not is_valid:
                            response = f"Query blocked by sqlglot: {error_msg}"
                            st.warning(response)
                            st.session_state.messages.append({"role": "assistant", "content": response})
                        else:
                            st.caption("✅ sqlglot validation passed")
                            df, error = run_query(generated_sql)
                            if error:
                                response = f"Query failed: {error}. Try rephrasing."
                                st.error(response)
                                st.session_state.messages.append({"role": "assistant", "content": response})
                            elif df is not None and len(df) > 0:
                                response = f"Here's what Mistral found: **{prompt}**"
                                st.markdown(response)
                                st.dataframe(df, use_container_width=True, hide_index=True)
                                st.session_state.messages.append({"role": "assistant", "content": response, "dataframe": df})
                            else:
                                response = "No data found. Try rephrasing your question."
                                st.warning(response)
                                st.session_state.messages.append({"role": "assistant", "content": response})

                    except ImportError:
                        response = "Ollama not available. Try: 'which stand has highest sales', 'most crowded section', or 'high risk fans'"
                        st.warning(response)
                        st.session_state.messages.append({"role": "assistant", "content": response})
                    except Exception as e:
                        response = f"Error: {e}. Try rephrasing."
                        st.error(response)
                        st.session_state.messages.append({"role": "assistant", "content": response})