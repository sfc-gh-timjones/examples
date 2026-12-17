# Import python packages
import json
import os

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

# Set page config for wide layout
st.set_page_config(page_title="Highway Weather Visualization", layout="wide")

# Write directly to the app
st.title("🛣️ Los Angeles Highway System Visualization")
st.write("Interactive visualization of Los Angeles highway data with geospatial analysis")
st.info("🌴 **Displaying highways for city: Los Angeles** from `demo.geospatial.national_highway_system_subset`")

# Snowflake connection (embedded identity in Streamlit in Snowflake)
conn = st.connection("snowflake", ttl=os.getenv("SNOWFLAKE_CONNECTION_TTL"))

# Hour filter for weather data
st.sidebar.subheader("⏰ Time Filter")

# Initialize session state for hour range and map view
if "hour_slider" not in st.session_state:
    st.session_state.hour_slider = (0, 23)
if "map_view_state" not in st.session_state:
    st.session_state.map_view_state = {
        "latitude": 34.0522,
        "longitude": -118.2437,
        "zoom": 9,
        "pitch": 0,
    }


def set_hours(start, end):
    st.session_state.hour_slider = (start, end)


# Quick time presets in sidebar
st.sidebar.markdown("**Quick Presets:**")
col1, col2 = st.sidebar.columns(2)
with col1:
    st.button("12 AM - 4 AM", key="preset1", on_click=set_hours, args=(0, 3))
    st.button("8 AM - 12 PM", key="preset3", on_click=set_hours, args=(8, 11))
    st.button("4 PM - 8 PM", key="preset5", on_click=set_hours, args=(16, 19))
with col2:
    st.button("4 AM - 8 AM", key="preset2", on_click=set_hours, args=(4, 7))
    st.button("12 PM - 4 PM", key="preset4", on_click=set_hours, args=(12, 15))
    st.button("8 PM - 12 AM", key="preset6", on_click=set_hours, args=(20, 23))

st.sidebar.button("All Hours", key="preset_all", on_click=set_hours, args=(0, 23))

hour_range = st.sidebar.slider(
    "Select hour range for weather data",
    min_value=0,
    max_value=23,
    help="Filter weather data by hour of day (0 = midnight, 23 = 11 PM)",
    key="hour_slider",
)


# Highway segments do not depend on the hour filter, so they are loaded once and cached
@st.cache_data(ttl="1h")
def load_highway_data() -> pd.DataFrame:
    return conn.query(
        """
        SELECT
            OBJECT_ID,
            SIGN1,
            MILES::FLOAT AS MILES,
            SPEED_LIMIT::INT AS SPEED_LIMIT,
            YEAR::INT AS YEAR,
            TRIM(TO_CHAR(AVERAGE_ANNUAL_DAILY_TRAFFIC, '999,999,999')) AS AVERAGE_ANNUAL_DAILY_TRAFFIC,
            GEOJSON::VARCHAR AS GEOJSON_GEOMETRY
        FROM DEMO.GEOSPATIAL.NATIONAL_HIGHWAY_SYSTEM_SUBSET
        WHERE CITY_NAME = 'Los Angeles'
        """,
        ttl=0,
    )


# Weather aggregated by hour of day in SQL, filtered by the selected hour range
@st.cache_data(ttl="1h")
def load_hourly_weather(hour_start: int, hour_end: int) -> pd.DataFrame:
    return conn.query(
        """
        SELECT
            DATE_PART('HH', DATETIME)::INT AS HOUR_OF_DAY,
            ROUND(AVG(HUMIDITY_RELATIVE), 1)::FLOAT AS HUMIDITY_RELATIVE,
            ROUND(AVG(TEMPERATURE), 1)::FLOAT AS TEMPERATURE,
            ROUND(AVG(WIND_SPEED), 1)::FLOAT AS WIND_SPEED,
            ROUND(AVG(WIND_GUST), 1)::FLOAT AS WIND_GUST,
            ROUND(SUM(RAIN_LWE), 2)::FLOAT AS RAIN_LWE,
            SUM(MINUTES_OF_PRECIPITATION)::INT AS MINUTES_OF_PRECIPITATION,
            MAX(DATE(DATETIME)) AS LATEST_DATE
        FROM ACCUWEATHERS_HISTORICAL_WEATHER_DATA_SAMPLE.PUBLIC.VW_CITY_HOURLY_IMPERIAL_V1_0
        WHERE LOCATION_NAME = 'Los Angeles'
          AND DATE_PART('HH', DATETIME) BETWEEN ? AND ?
        GROUP BY HOUR_OF_DAY
        ORDER BY HOUR_OF_DAY
        """,
        params=[hour_start, hour_end],
        ttl=0,
    )


# Convert GeoJSON strings to coordinate arrays for PathLayer
def parse_geojson_coordinates(geojson_value):
    try:
        geojson = json.loads(geojson_value) if isinstance(geojson_value, str) else geojson_value
        coords = []
        if geojson["type"] == "LineString":
            coords = geojson["coordinates"]
        elif geojson["type"] == "MultiLineString":
            # For MultiLineString, return the first linestring
            coords = geojson["coordinates"][0] if geojson["coordinates"] else []
        # Simplify coordinates to reduce data size (keep ~10 points max)
        if len(coords) > 20:
            step = max(1, len(coords) // 10)
            coords = coords[::step]
        return coords
    except (TypeError, KeyError, ValueError, IndexError):
        return []


@st.cache_data(ttl="1h")
def build_paths(highways: pd.DataFrame) -> pd.DataFrame:
    out = highways.copy()
    out["path"] = out["GEOJSON_GEOMETRY"].apply(parse_geojson_coordinates)
    out = out[out["path"].apply(len) > 0].drop(columns=["GEOJSON_GEOMETRY"])
    return out


# Load data
with st.spinner("Loading highway and weather data..."):
    df = load_highway_data()
    hourly_weather = load_hourly_weather(hour_range[0], hour_range[1])

if df.empty:
    st.warning("No highway data found with the current filters. Try expanding your search criteria.")
    st.stop()

hour_text = (
    f"Hours {hour_range[0]}:00-{hour_range[1]}:00"
    if hour_range[0] != hour_range[1]
    else f"Hour {hour_range[0]}:00"
)

# Display summary statistics
col1, col2, col3 = st.columns(3)
with col1:
    st.metric("Total Linestring Segments", f"{len(df):,}")
with col2:
    st.metric("Total Roadway Miles", f"{df['MILES'].sum():.0f} mi")
with col3:
    # Only calculate avg speed limit for speeds > 0
    speed_data = df[df["SPEED_LIMIT"] > 0]["SPEED_LIMIT"]
    st.metric("Avg Speed Limit", f"{speed_data.mean():.0f} mph" if len(speed_data) > 0 else "N/A")

# Create tabs for different visualizations
tab1, tab2, tab3 = st.tabs(["🗺️ Map View", "🌤️ Weather Trends", "📊 Analytics"])

with tab1:
    st.subheader("Highway Network Map")
    st.info(f"**Current Time Filter:** {hour_text} (Use sidebar to change)")

    with st.spinner("Processing highway geometries..."):
        df_with_paths = build_paths(df)

    if len(df_with_paths) == 0:
        st.error("❌ No valid highway geometries found for mapping.")
        st.stop()

    # Weather summary for the selected hours, shown in every segment's tooltip
    if not hourly_weather.empty:
        weather_summary = {
            "LATEST_DATE": str(hourly_weather["LATEST_DATE"].max()),
            "TOTAL_PRECIPITATION": round(float(hourly_weather["RAIN_LWE"].sum()), 2),
            "TOTAL_PRECIP_MINUTES": int(hourly_weather["MINUTES_OF_PRECIPITATION"].sum()),
            "AVG_TEMPERATURE": round(float(hourly_weather["TEMPERATURE"].mean()), 1),
            "AVG_WIND_SPEED": round(float(hourly_weather["WIND_SPEED"].mean()), 1),
            "AVG_HUMIDITY": round(float(hourly_weather["HUMIDITY_RELATIVE"].mean()), 1),
        }
    else:
        weather_summary = dict.fromkeys(
            ["LATEST_DATE", "TOTAL_PRECIPITATION", "TOTAL_PRECIP_MINUTES",
             "AVG_TEMPERATURE", "AVG_WIND_SPEED", "AVG_HUMIDITY"],
            "N/A",
        )

    map_df = df_with_paths.assign(**weather_summary)
    # Ensure all data is serializable for PyDeck
    map_df["AVERAGE_ANNUAL_DAILY_TRAFFIC"] = map_df["AVERAGE_ANNUAL_DAILY_TRAFFIC"].fillna("N/A")
    map_df["SIGN1"] = map_df["SIGN1"].fillna("N/A")
    for col in ["MILES", "SPEED_LIMIT", "YEAR", "OBJECT_ID"]:
        map_df[col] = pd.to_numeric(map_df[col], errors="coerce").fillna(0).astype(float)

    total_coords = int(map_df["path"].apply(len).sum())
    st.write(
        f"✅ Mapped {len(map_df):,} of {len(df):,} highway segments "
        f"({total_coords:,} coordinate points)"
    )

    # Highway lines layer - GREEN roads with BLUE hover highlighting using PathLayer
    highway_layer = pdk.Layer(
        "PathLayer",
        data=map_df,
        get_path="path",
        get_color=[34, 139, 34, 200],
        get_width=8,
        width_min_pixels=4,
        width_max_pixels=20,
        pickable=True,
        auto_highlight=True,
        highlight_color=[0, 100, 255, 220],
    )

    view_state = pdk.ViewState(**st.session_state.map_view_state)

    tooltip_text = f"""Highway: {{SIGN1}} - {{SPEED_LIMIT}} mph speed limit
Segment Length: {{MILES}} miles
Avg Daily Traffic: {{AVERAGE_ANNUAL_DAILY_TRAFFIC}} vehicles
Latest Weather Date: {{LATEST_DATE}}
--- Weather Data ({hour_text}) ---
Total Precipitation: {{TOTAL_PRECIPITATION}} in
Precip Minutes: {{TOTAL_PRECIP_MINUTES}} min
Avg Temperature: {{AVG_TEMPERATURE}}°F
Avg Wind Speed: {{AVG_WIND_SPEED}} mph
Avg Humidity: {{AVG_HUMIDITY}}%"""

    deck = pdk.Deck(
        layers=[highway_layer],
        initial_view_state=view_state,
        map_style="light",
        tooltip={"text": tooltip_text},
        height=800,
    )
    st.pydeck_chart(deck, height=800, key="highway_map")

with tab2:
    st.subheader(f"Weather Trends - Los Angeles ({hour_text})")

    if not hourly_weather.empty:
        hour_axis = alt.X("HOUR_OF_DAY:O", title="Hour of Day")
        col1, col2 = st.columns(2)

        with col1:
            # Temperature and Humidity (dual axis)
            base = alt.Chart(hourly_weather).encode(x=hour_axis)
            temp_line = base.mark_line(point=True, color="red").encode(
                y=alt.Y("TEMPERATURE:Q", title="Temperature (°F)", scale=alt.Scale(zero=False)),
                tooltip=[alt.Tooltip("HOUR_OF_DAY:O", title="Hour"),
                         alt.Tooltip("TEMPERATURE:Q", title="Temp (°F)", format=".1f")],
            )
            humid_line = base.mark_line(point=True, color="blue").encode(
                y=alt.Y("HUMIDITY_RELATIVE:Q", title="Humidity (%)", scale=alt.Scale(zero=False)),
                tooltip=[alt.Tooltip("HOUR_OF_DAY:O", title="Hour"),
                         alt.Tooltip("HUMIDITY_RELATIVE:Q", title="Humidity (%)", format=".1f")],
            )
            st.altair_chart(
                alt.layer(temp_line, humid_line)
                .resolve_scale(y="independent")
                .properties(title="Temperature (red) & Humidity (blue) by Hour", height=400),
                width="stretch",
            )

            # Precipitation
            st.altair_chart(
                alt.Chart(hourly_weather).mark_bar().encode(
                    x=hour_axis,
                    y=alt.Y("RAIN_LWE:Q", title="Precipitation (inches)"),
                    tooltip=[alt.Tooltip("HOUR_OF_DAY:O", title="Hour"),
                             alt.Tooltip("RAIN_LWE:Q", title="Inches", format=".2f")],
                ).properties(title="Precipitation by Hour", height=350),
                width="stretch",
            )

        with col2:
            # Wind Speed and Gusts
            wind_long = hourly_weather.melt(
                id_vars="HOUR_OF_DAY",
                value_vars=["WIND_SPEED", "WIND_GUST"],
                var_name="MEASURE",
                value_name="MPH",
            )
            wind_long["MEASURE"] = wind_long["MEASURE"].map(
                {"WIND_SPEED": "Wind Speed (mph)", "WIND_GUST": "Wind Gust (mph)"}
            )
            st.altair_chart(
                alt.Chart(wind_long).mark_line(point=True).encode(
                    x=hour_axis,
                    y=alt.Y("MPH:Q", title="Speed (mph)"),
                    color=alt.Color(
                        "MEASURE:N",
                        title=None,
                        scale=alt.Scale(range=["orange", "green"]),
                        legend=alt.Legend(orient="bottom"),
                    ),
                    tooltip=[alt.Tooltip("HOUR_OF_DAY:O", title="Hour"), "MEASURE:N",
                             alt.Tooltip("MPH:Q", format=".1f")],
                ).properties(title="Wind Speed & Gusts by Hour", height=400),
                width="stretch",
            )

            # Precipitation Minutes
            st.altair_chart(
                alt.Chart(hourly_weather).mark_bar().encode(
                    x=hour_axis,
                    y=alt.Y("MINUTES_OF_PRECIPITATION:Q", title="Minutes"),
                    tooltip=[alt.Tooltip("HOUR_OF_DAY:O", title="Hour"),
                             alt.Tooltip("MINUTES_OF_PRECIPITATION:Q", title="Minutes")],
                ).properties(title="Minutes of Precipitation by Hour", height=350),
                width="stretch",
            )

        # Weather summary statistics
        st.write("**📅 Weather Summary:**")
        col1, col2, col3, col4 = st.columns(4)
        with col1:
            st.metric("Avg Temperature", f"{hourly_weather['TEMPERATURE'].mean():.1f}°F")
        with col2:
            st.metric("Avg Humidity", f"{hourly_weather['HUMIDITY_RELATIVE'].mean():.1f}%")
        with col3:
            st.metric("Total Precipitation", f"{hourly_weather['RAIN_LWE'].sum():.2f} in")
        with col4:
            st.metric("Avg Wind Speed", f"{hourly_weather['WIND_SPEED'].mean():.1f} mph")
    else:
        st.warning("No weather data available for Los Angeles.")

with tab3:
    st.subheader("Highway Analytics")

    col1, col2 = st.columns(2)

    with col1:
        # Linestring length distribution (zoom/pan enabled, starts at 0-0.5 miles)
        st.altair_chart(
            alt.Chart(df).mark_bar().encode(
                x=alt.X("MILES:Q", bin=alt.Bin(step=0.01), title="Linestring Length (miles)",
                        scale=alt.Scale(domain=[0, 0.5])),
                y=alt.Y("count():Q", title="Number of Linestrings"),
            ).properties(title="Linestring Length Distribution", height=400).interactive(bind_y=False),
            width="stretch",
        )

        st.write("**📊 Data Summary:**")
        col_a, col_b, col_c, col_d = st.columns(4)
        with col_a:
            st.metric("Records w/ Year", f"{int(df['YEAR'].notna().sum()):,}")
        with col_b:
            st.metric("Longest Segment", f"{df['MILES'].max():.1f} mi")
        with col_c:
            st.metric("Shortest Segment", f"{df['MILES'].min():.1f} mi")
        with col_d:
            st.metric("Avg Segment", f"{df['MILES'].mean():.1f} mi")

    with col2:
        # Speed limit distribution
        st.altair_chart(
            alt.Chart(df).mark_bar().encode(
                x=alt.X("SPEED_LIMIT:Q", bin=alt.Bin(step=5), title="Speed Limit (mph)"),
                y=alt.Y("count():Q", title="Number of Highways"),
            ).properties(title="Speed Limit Distribution", height=400),
            width="stretch",
        )

        st.write("**📈 Speed Limit Statistics:**")
        speed_stats = df[df["SPEED_LIMIT"] > 0]["SPEED_LIMIT"]
        if len(speed_stats) > 0:
            col_a, col_b, col_c = st.columns(3)
            with col_a:
                st.metric("Most Common", f"{speed_stats.mode().iloc[0]:.0f} mph")
            with col_b:
                st.metric("Highest", f"{speed_stats.max():.0f} mph")
            with col_c:
                st.metric("Lowest", f"{speed_stats.min():.0f} mph")
        else:
            st.write("No speed limit data available")

# Footer
st.markdown("---")
st.markdown("**Data Source:** National Highway System GeoJSON + AccuWeather Historical Data | **Built with:** Streamlit + Snowflake")
