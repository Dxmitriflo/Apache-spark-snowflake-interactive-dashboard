
import streamlit as st
import snowflake.connector
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

st.set_page_config(
    page_title="Weather Analytics Dashboard",
    layout="wide"
)

@st.cache_resource
def get_connection():
    return snowflake.connector.connect(
        account   = "taawdin-pt83341",
        user      = "DXMITRIFLO",
        password  = "Flofloflo041203",
        warehouse = "COMPUTE_WH",
        database  = "WEATHER_DB",
        schema    = "WEATHER_SCHEMA"
    )

@st.cache_data(ttl=300)
def run_query(query):
    conn = get_connection()
    cur  = conn.cursor()
    cur.execute(query)
    cols = [desc[0] for desc in cur.description]
    rows = cur.fetchall()
    return pd.DataFrame(rows, columns=cols)

df_monthly  = run_query("SELECT * FROM AGG_MONTHLY_WEATHER ORDER BY MONTH")
df_yearly   = run_query("SELECT * FROM AGG_YEARLY_TEMP ORDER BY YEAR")
df_wind     = run_query("SELECT * FROM AGG_WIND_BY_CONDITION ORDER BY AVG_WIND_KMH DESC")
df_precip   = run_query("SELECT * FROM AGG_RAIN_VS_SNOW")
df_rank     = run_query("SELECT * FROM WINDOW_MONTHLY_RANK ORDER BY YEAR, MONTH")
df_mom      = run_query("SELECT * FROM WINDOW_MOM_TEMP_CHANGE ORDER BY YEAR, MONTH")
df_cumul    = run_query("SELECT * FROM WINDOW_CUMULATIVE_PRECIP ORDER BY YEAR, MONTH")

st.sidebar.title(" Weather Dashboard")
st.sidebar.markdown("---")

all_years = sorted(df_yearly["YEAR"].unique().tolist())
selected_years = st.sidebar.multiselect(
    "Select Years", all_years, default=all_years
)

month_range = st.sidebar.slider(
    "Month Range", min_value=1, max_value=12, value=(1, 12)
)

precip_filter = st.sidebar.selectbox(
    "Precipitation Type", ["Both", "rain", "snow"]
)

st.sidebar.markdown("---")
st.sidebar.caption("Data: Weather History 2006–2016 | 95,165 hourly records")

df_yearly_f  = df_yearly[df_yearly["YEAR"].isin(selected_years)]
df_rank_f    = df_rank[
    df_rank["YEAR"].isin(selected_years) &
    df_rank["MONTH"].between(month_range[0], month_range[1])
]
df_mom_f     = df_mom[
    df_mom["YEAR"].isin(selected_years) &
    df_mom["MONTH"].between(month_range[0], month_range[1])
]
df_monthly_f = df_monthly[
    df_monthly["MONTH"].between(month_range[0], month_range[1])
]
if precip_filter != "Both":
    df_cumul_f = df_cumul[
        df_cumul["YEAR"].isin(selected_years) &
        (df_cumul["PRECIP_TYPE"] == precip_filter)
    ]
else:
    df_cumul_f = df_cumul[df_cumul["YEAR"].isin(selected_years)]

st.title(" Weather History Analytics Dashboard")
st.markdown("Interactive analysis of 10 years of hourly weather data (2006–2016)")
st.markdown("---")

k1, k2, k3, k4 = st.columns(4)
k1.metric(" Years Selected",    len(selected_years))
k2.metric(" Avg Temp (°C)",     f"{df_rank_f['AVG_TEMP_C'].mean():.1f}" if not df_rank_f.empty else "—")
k3.metric(" Avg Wind (km/h)",   f"{df_monthly_f['AVG_WIND_KMH'].mean():.1f}" if not df_monthly_f.empty else "—")
k4.metric(" Avg Humidity",      f"{df_monthly_f['AVG_HUMIDITY'].mean():.2f}" if not df_monthly_f.empty else "—")

st.markdown("---")

col1, col2 = st.columns(2)

with col1:
    st.subheader(" Average Temperature by Month")
    fig1 = px.bar(
        df_monthly_f,
        x="MONTH", y="AVG_TEMP_C",
        color="AVG_TEMP_C",
        color_continuous_scale="RdYlBu_r",
        labels={"MONTH": "Month", "AVG_TEMP_C": "Avg Temp (°C)"},
        text_auto=".1f"
    )
    fig1.update_layout(showlegend=False, height=350)
    st.plotly_chart(fig1, use_container_width=True)

with col2:
    st.subheader(" Yearly Temperature Trend")
    fig2 = go.Figure()
    fig2.add_trace(go.Scatter(
        x=df_yearly_f["YEAR"], y=df_yearly_f["AVG_TEMP_C"],
        mode="lines+markers", name="Avg Temp",
        line=dict(color="#4C9BE8", width=2)
    ))
    fig2.add_trace(go.Scatter(
        x=df_yearly_f["YEAR"], y=df_yearly_f["MAX_TEMP_C"],
        mode="lines", name="Max Temp",
        line=dict(color="#E84C4C", dash="dash")
    ))
    fig2.add_trace(go.Scatter(
        x=df_yearly_f["YEAR"], y=df_yearly_f["MIN_TEMP_C"],
        mode="lines", name="Min Temp",
        line=dict(color="#4CE8C0", dash="dash")
    ))
    fig2.update_layout(
        xaxis_title="Year", yaxis_title="Temperature (°C)", height=350
    )
    st.plotly_chart(fig2, use_container_width=True)

col3, col4 = st.columns(2)

with col3:
    st.subheader(" Top 10 Windiest Weather Conditions")
    fig3 = px.bar(
        df_wind.head(10),
        x="AVG_WIND_KMH", y="SUMMARY",
        orientation="h",
        color="AVG_WIND_KMH",
        color_continuous_scale="Blues",
        labels={"AVG_WIND_KMH": "Avg Wind (km/h)", "SUMMARY": "Condition"},
        text_auto=".1f"
    )
    fig3.update_layout(showlegend=False, height=380, yaxis=dict(autorange="reversed"))
    st.plotly_chart(fig3, use_container_width=True)

with col4:
    st.subheader("Rain vs Snow — Weather Profile")
    categories = ["AVG_TEMP_C", "AVG_HUMIDITY", "AVG_WIND_KMH", "AVG_VISIBILITY_KM", "AVG_PRESSURE_MB"]
    labels     = ["Temp (°C)",  "Humidity",     "Wind (km/h)",  "Visibility (km)",    "Pressure (mb)"]

    fig4 = go.Figure()
    for _, row in df_precip.iterrows():
        vals = [row[c] for c in categories]
        maxv = [40, 1, 30, 15, 1020]
        norm = [v / m for v, m in zip(vals, maxv)]
        fig4.add_trace(go.Scatterpolar(
            r=norm + [norm[0]],
            theta=labels + [labels[0]],
            fill="toself",
            name=row["PRECIP_TYPE"]
        ))
    fig4.update_layout(
        polar=dict(radialaxis=dict(visible=True, range=[0, 1])),
        height=380
    )
    st.plotly_chart(fig4, use_container_width=True)

col5, col6 = st.columns(2)

with col5:
    st.subheader(" Month-over-Month Temperature Change")
    fig5 = px.bar(
        df_mom_f,
        x="MONTH", y="TEMP_CHANGE_C",
        color="TEMP_CHANGE_C",
        color_continuous_scale="RdBu",
        facet_col="YEAR" if len(selected_years) <= 4 else None,
        labels={"MONTH": "Month", "TEMP_CHANGE_C": "Temp Change (°C)"},
        barmode="group"
    )
    fig5.update_layout(height=350)
    st.plotly_chart(fig5, use_container_width=True)

with col6:
    st.subheader(" Cumulative Precipitation Hours")
    fig6 = px.line(
        df_cumul_f,
        x="MONTH", y="CUMULATIVE_HOURS",
        color="PRECIP_TYPE",
        facet_col="YEAR" if len(selected_years) <= 4 else None,
        markers=True,
        labels={"MONTH": "Month", "CUMULATIVE_HOURS": "Cumulative Hours", "PRECIP_TYPE": "Type"}
    )
    fig6.update_layout(height=350)
    st.plotly_chart(fig6, use_container_width=True)

st.markdown("---")
with st.expander(" View Raw Monthly Data"):
    st.dataframe(df_monthly_f, use_container_width=True)

with st.expander(" View Raw Yearly Data"):
    st.dataframe(df_yearly_f, use_container_width=True)

with st.expander(" View Window Function — Monthly Rankings"):
    st.dataframe(df_rank_f, use_container_width=True)